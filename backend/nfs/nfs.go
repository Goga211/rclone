//go:build !plan9

// Package nfs provides access to NFSv3 exports over TCP.
package nfs

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"path"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/rclone/rclone/fs"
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
	root   string
	target *nfsclient.Target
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
	return &Fs{root: strings.Trim(root, "/"), target: target}, nil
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

// Shutdown closes the connection and interrupts pending RPCs.
func (f *Fs) Shutdown(ctx context.Context) error {
	f.target.Close()
	return nil
}

var _ fs.Shutdowner = (*Fs)(nil)
