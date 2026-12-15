//go:build !plan9

// Package nfs provides access to NFSv3 exports over TCP.
package nfs

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"os"
	"path"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/lib/encoder"
	nfsclient "github.com/willscott/go-nfs-client/nfs"
	"github.com/willscott/go-nfs-client/nfs/rpc"
)

const maxExportLength = 1024 // MNTPATHLEN in RFC 1813, section 5.1.4

// Options configures a single NFS export.
type Options struct {
	// Host is the server name or IP address.
	Host string `config:"host"`
	// Port is the TCP port shared by MOUNT and NFS.
	Port int `config:"port"`
	// Export is the absolute path passed to MOUNT.
	Export string `config:"export"`
}

// Fs represents a directory within an NFS export.
type Fs struct {
	root, addr, export string
	lifetime           context.Context
	cancel             context.CancelFunc

	mu     sync.Mutex
	target *nfsclient.Target // idle session
}

type entry struct {
	remote string
	attr   *nfsclient.Fattr
}

func validPath(p string) bool {
	return !strings.ContainsRune(p, 0) && !slices.Contains(strings.Split(p, "/"), "..")
}

func newFs(ctx context.Context, root string, opt Options) (*Fs, error) {
	if strings.TrimSpace(opt.Host) == "" {
		return nil, errors.New("NFS host is required")
	}
	if opt.Port < 1 || opt.Port > math.MaxUint16 {
		return nil, errors.New("NFS port must be between 1 and 65535")
	}
	if len(opt.Export) > maxExportLength {
		return nil, fmt.Errorf("NFS export path exceeds %d bytes", maxExportLength)
	}
	if !path.IsAbs(opt.Export) || !validPath(opt.Export) {
		return nil, fmt.Errorf("invalid NFS export %q", opt.Export)
	}
	if !validPath(root) {
		return nil, fmt.Errorf("invalid NFS root %q", root)
	}

	addr := net.JoinHostPort(opt.Host, strconv.Itoa(opt.Port))
	target, err := mount(ctx, addr, opt.Export)
	if err != nil {
		return nil, err
	}
	f := &Fs{
		root:   strings.TrimPrefix(path.Clean("/"+root), "/"),
		addr:   addr,
		export: opt.Export,
		target: target,
	}
	f.lifetime, f.cancel = context.WithCancel(context.Background())
	if f.root != "" {
		_, err = f.lookupFile(ctx, "")
		switch err {
		case fs.ErrorIsDir, fs.ErrorObjectNotFound:
			// A missing root can be created later.
		case nil:
			parent, _ := path.Split(f.root)
			f.root = strings.TrimSuffix(parent, "/")
			return f, fs.ErrorIsFile
		default:
			f.close()
			return nil, err
		}
	}
	return f, nil
}

func mount(ctx context.Context, addr, export string) (*nfsclient.Target, error) {
	if timeout := time.Duration(fs.GetConfig(ctx).ConnectTimeout); timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	client, err := rpc.DialTCPContext(ctx, "tcp", addr, false)
	if err != nil {
		return nil, fmt.Errorf("dial NFS server %q: %w", addr, err)
	}

	// Mount runs MNT and FSINFO on the same connection when Addr is empty.
	// Only the handshake belongs to ctx. The session outlives it.
	stop := context.AfterFunc(ctx, client.Close)
	m := nfsclient.Mount{Client: client}
	target, err := m.Mount(export, rpc.AuthNull)
	stop()
	if ctxErr := ctx.Err(); ctxErr != nil {
		err = ctxErr
	}
	if err != nil {
		client.Close()
		return nil, fmt.Errorf("mount NFS export %q on %q: %w", export, addr, err)
	}
	return target, nil
}

// The client can only interrupt an RPC by closing its connection. Lend
// each operation its own session and keep one idle for the next call.
func (f *Fs) withTarget(ctx context.Context, fn func(*nfsclient.Target) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, fs.GetConfig(ctx).TimeoutOrInfinite())
	defer cancel()
	stop := context.AfterFunc(f.lifetime, cancel)
	defer stop()

	f.mu.Lock()
	if f.lifetime.Err() != nil {
		f.mu.Unlock()
		return net.ErrClosed
	}
	target := f.target
	f.target = nil
	f.mu.Unlock()
	if target == nil {
		var err error
		target, err = mount(ctx, f.addr, f.export)
		if err != nil {
			return err
		}
	}

	stopClose := context.AfterFunc(ctx, target.Close)
	err := fn(target)
	stopClose()
	f.mu.Lock()
	defer f.mu.Unlock()
	switch {
	case f.lifetime.Err() != nil:
		err = net.ErrClosed
	case ctx.Err() != nil:
		err = ctx.Err()
	case f.target == nil:
		f.target = target
		return err
	}
	target.Close()
	return err
}

func (f *Fs) close() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.cancel()
	if f.target != nil {
		f.target.Close()
	}
}

// Shutdown closes the connection and interrupts pending RPCs.
func (f *Fs) Shutdown(ctx context.Context) error {
	f.close()
	return nil
}

func nfsError(err, notFound error) error {
	switch {
	case errors.Is(err, os.ErrNotExist):
		return notFound
	case errors.Is(err, os.ErrPermission):
		return fs.ErrorPermissionDenied
	}
	var status *nfsclient.Error
	if errors.As(err, &status) {
		switch status.ErrorNum {
		case nfsclient.NFS3ErrAcces:
			return fs.ErrorPermissionDenied
		case nfsclient.NFS3ErrNotDir:
			// A parent component is a file, so the requested path doesn't exist.
			return notFound
		case nfsclient.NFS3ErrIsDir:
			return fs.ErrorIsDir
		}
	}
	return err
}

func lookupAttr(target *nfsclient.Target, name string) (*nfsclient.Fattr, error) {
	info, handle, err := target.Lookup(name)
	if err != nil {
		return nil, err
	}
	// LOOKUP returns a zero value when the server omits post-op attributes.
	if attr, ok := info.(*nfsclient.Fattr); ok && attr != nil && attr.Type != 0 {
		return attr, nil
	}
	return target.GetAttr(handle)
}

func entryAttr(target *nfsclient.Target, dir string, e *nfsclient.EntryPlus) (*nfsclient.Fattr, error) {
	if e.FileName == "" || e.FileName == "." || e.FileName == ".." || strings.ContainsAny(e.FileName, "/\x00") {
		return nil, os.ErrInvalid
	}
	if e.Attr.IsSet {
		return &e.Attr.Attr, nil
	}
	if e.Handle.IsSet && len(e.Handle.FH) != 0 {
		return target.GetAttr(e.Handle.FH)
	}
	return lookupAttr(target, path.Join(dir, e.FileName))
}

func checkFile(attr *nfsclient.Fattr) error {
	switch attr.Type {
	case nfsclient.NF3Dir:
		return fs.ErrorIsDir
	case nfsclient.NF3Reg:
		if attr.Filesize > math.MaxInt64 {
			return fmt.Errorf("NFS file size %d exceeds int64", attr.Filesize)
		}
		return nil
	case nfsclient.NF3Blk, nfsclient.NF3Chr, nfsclient.NF3Lnk, nfsclient.NF3Sock, nfsclient.NF3FIFO:
		return fs.ErrorNotAFile
	default:
		return fmt.Errorf("invalid NFS file type %d", attr.Type)
	}
}

func (f *Fs) lookupFile(ctx context.Context, remote string) (*nfsclient.Fattr, error) {
	if !validPath(remote) {
		return nil, os.ErrInvalid
	}
	name := encoder.Base.FromStandardPath(path.Join(f.root, remote))
	var attr *nfsclient.Fattr
	err := f.withTarget(ctx, func(target *nfsclient.Target) error {
		var err error
		attr, err = lookupAttr(target, name)
		return err
	})
	if err != nil {
		return nil, nfsError(err, fs.ErrorObjectNotFound)
	}
	if err := checkFile(attr); err != nil {
		return nil, err
	}
	return attr, nil
}

func (f *Fs) list(ctx context.Context, dir string) ([]entry, error) {
	if !validPath(dir) {
		return nil, os.ErrInvalid
	}
	name := encoder.Base.FromStandardPath(path.Join(f.root, dir))
	var entries []entry
	err := f.withTarget(ctx, func(target *nfsclient.Target) error {
		attr, err := lookupAttr(target, name)
		if err != nil {
			return nfsError(err, fs.ErrorDirNotFound)
		}
		if !attr.IsDir() {
			return fs.ErrorIsFile
		}
		children, err := target.ReadDirPlus(name)
		if err != nil {
			return nfsError(err, fs.ErrorDirNotFound)
		}
		entries = make([]entry, 0, len(children))
		for _, child := range children {
			attr, err := entryAttr(target, name, child)
			if err != nil {
				return fmt.Errorf("read attributes of %q: %w", child.FileName, nfsError(err, fs.ErrorObjectNotFound))
			}
			switch err := checkFile(attr); err {
			case fs.ErrorNotAFile:
				continue
			case nil, fs.ErrorIsDir:
				base := encoder.Base.ToStandardName(child.FileName)
				// Don't list a name that would open a different file on lookup.
				if encoder.Base.FromStandardName(base) != child.FileName {
					return fmt.Errorf("ambiguous NFS file name %q", child.FileName)
				}
				entries = append(entries, entry{remote: path.Join(dir, base), attr: attr})
			default:
				return fmt.Errorf("invalid attributes of %q: %w", child.FileName, err)
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return entries, nil
}

var _ fs.Shutdowner = (*Fs)(nil)
