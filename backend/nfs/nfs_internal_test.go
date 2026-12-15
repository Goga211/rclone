//go:build !plan9

package nfs

import (
	"context"
	"fmt"
	"io"
	"math"
	"net"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/go-git/go-billy/v5"
	"github.com/rclone/rclone/fs"
	"github.com/stretchr/testify/require"
	nfsserver "github.com/willscott/go-nfs"
	nfsclient "github.com/willscott/go-nfs-client/nfs"
	"github.com/willscott/go-nfs/helpers"
	"github.com/willscott/go-nfs/helpers/memfs"
)

type exportHandler struct {
	nfsserver.Handler
}

func (h exportHandler) Mount(ctx context.Context, conn net.Conn, req nfsserver.MountRequest) (nfsserver.MountStatus, billy.Filesystem, []nfsserver.AuthFlavor) {
	status, root, auth := h.Handler.Mount(ctx, conn, req)
	if string(req.Dirpath) != "/data" {
		return nfsserver.MountStatusErrAcces, root, nil
	}
	return status, root, auth
}

func listen(t *testing.T) (*net.TCPListener, Options) {
	t.Helper()
	ln, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	require.NoError(t, err)
	addr := ln.Addr().(*net.TCPAddr)
	return ln, Options{Host: addr.IP.String(), Port: addr.Port, Export: "/data"}
}

func serve(t *testing.T, mem billy.Filesystem) Options {
	t.Helper()
	handler := helpers.NewCachingHandler(helpers.NewNullAuthHandler(mem), 128)
	server := &nfsserver.Server{Handler: exportHandler{handler}}
	ln, opt := listen(t)
	done := make(chan error, 1)
	go func() { done <- server.Serve(ln) }()
	t.Cleanup(func() {
		require.NoError(t, server.Close())
		require.ErrorIs(t, <-done, nfsserver.ErrServerClosed)
	})
	return opt
}

func TestNewFs(t *testing.T) {
	mem := memfs.New()
	require.NoError(t, mem.MkdirAll("/subdir", 0755))
	opt := serve(t, mem)

	ctx, cancel := context.WithCancel(t.Context())
	f, err := newFs(ctx, "/subdir/", opt)
	cancel()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, f.Shutdown(t.Context())) })
	require.Equal(t, "subdir", f.root)
	info, err := f.target.FSInfo()
	require.NoError(t, err)
	require.Positive(t, info.RTMax)

	require.NoError(t, f.Shutdown(t.Context()))
	_, err = f.target.FSInfo()
	require.ErrorIs(t, err, net.ErrClosed)

	opt.Export = "/private"
	_, err = newFs(t.Context(), "", opt)
	require.ErrorContains(t, err, "MNT3ERR_ACCES")

	// A maximum-length export should still reach the server.
	opt.Export = "/" + strings.Repeat("x", nfsserver.MntPathLen-1)
	_, err = newFs(t.Context(), "", opt)
	require.ErrorContains(t, err, "MNT3ERR_ACCES")
}

func testTree(t *testing.T) billy.Filesystem {
	t.Helper()
	mem := memfs.New()
	require.NoError(t, mem.MkdirAll("/root/empty", 0755))
	for i := range 32 {
		file, err := mem.Create(fmt.Sprintf("/root/файл-%02d", i))
		require.NoError(t, err)
		_, err = io.WriteString(file, "data")
		require.NoError(t, err)
		require.NoError(t, file.Close())
	}
	return mem
}

func openTestFs(t *testing.T, opt Options, root string) *Fs {
	t.Helper()
	f, err := newFs(t.Context(), root, opt)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, f.Shutdown(t.Context())) })
	return f
}

func TestList(t *testing.T) {
	ctx := t.Context()
	mem := testTree(t)
	wantInfo, err := mem.Stat("/root/файл-00")
	require.NoError(t, err)
	f := openTestFs(t, serve(t, mem), "root")
	entries, err := f.list(ctx, "")
	require.NoError(t, err)
	want := []string{"empty"}
	for i := range 32 {
		want = append(want, fmt.Sprintf("файл-%02d", i))
	}
	var names []string
	for _, e := range entries {
		names = append(names, e.remote)
		if e.remote == "empty" {
			require.True(t, e.attr.IsDir())
		} else {
			require.Equal(t, int64(4), e.attr.Size())
		}
	}
	require.ElementsMatch(t, want, names)
	empty, err := f.list(ctx, "empty")
	require.NoError(t, err)
	require.Empty(t, empty)
	attr, err := f.lookupFile(ctx, "файл-00")
	require.NoError(t, err)
	require.True(t, wantInfo.ModTime().Equal(attr.ModTime()))
	require.Equal(t, wantInfo.Size(), attr.Size())
}

func TestRootAndLookup(t *testing.T) {
	ctx := t.Context()
	opt := serve(t, testTree(t))
	f, err := newFs(ctx, "root/файл-00", opt)
	require.ErrorIs(t, err, fs.ErrorIsFile)
	require.NotNil(t, f)
	t.Cleanup(func() { require.NoError(t, f.Shutdown(ctx)) })
	require.Equal(t, "root", f.root)
	_, err = f.lookupFile(ctx, "файл-00")
	require.NoError(t, err)
	_, err = f.lookupFile(ctx, "empty")
	require.ErrorIs(t, err, fs.ErrorIsDir)
	_, err = f.lookupFile(ctx, "missing")
	require.ErrorIs(t, err, fs.ErrorObjectNotFound)
	_, err = f.list(ctx, "missing")
	require.ErrorIs(t, err, fs.ErrorDirNotFound)
	_, err = f.list(ctx, "файл-00")
	require.ErrorIs(t, err, fs.ErrorIsFile)
	_, err = f.lookupFile(ctx, "../file")
	require.ErrorIs(t, err, os.ErrInvalid)
	_, err = f.lookupFile(ctx, "файл-00/child")
	require.ErrorIs(t, err, fs.ErrorObjectNotFound)
	belowFile := openTestFs(t, opt, "root/файл-00/child")
	_, err = belowFile.list(ctx, "")
	require.ErrorIs(t, err, fs.ErrorDirNotFound)
	missing := openTestFs(t, opt, "new/subdir")
	_, err = missing.list(ctx, "")
	require.ErrorIs(t, err, fs.ErrorDirNotFound)
}

func TestNestedList(t *testing.T) {
	ctx := t.Context()
	mem := testTree(t)
	require.NoError(t, mem.Symlink("файл-00", "/root/link"))
	opt := serve(t, mem)
	f := openTestFs(t, opt, "")
	entries, err := f.list(ctx, "root")
	require.NoError(t, err)
	require.Len(t, entries, 33)
	for _, e := range entries {
		require.True(t, strings.HasPrefix(e.remote, "root/"))
	}
	_, err = f.list(ctx, "root/../root")
	require.ErrorIs(t, err, os.ErrInvalid)
	_, err = f.lookupFile(ctx, "root/link")
	require.ErrorIs(t, err, fs.ErrorNotAFile)
	_, err = newFs(ctx, "root/link", opt)
	require.ErrorIs(t, err, fs.ErrorNotAFile)
}

func TestEntryWithoutAttributes(t *testing.T) {
	f := openTestFs(t, serve(t, testTree(t)), "root")
	_, handle, err := f.target.Lookup("root/файл-00")
	require.NoError(t, err)
	entry := &nfsclient.EntryPlus{FileName: "файл-00"}
	attr, err := entryAttr(f.target, "root", entry)
	require.NoError(t, err)
	require.Equal(t, int64(4), attr.Size())
	withHandle := &nfsclient.EntryPlus{FileName: "файл-00", Handle: nfsclient.PostOpFH3{IsSet: true, FH: handle}}
	attr, err = entryAttr(f.target, "missing", withHandle)
	require.NoError(t, err)
	require.Equal(t, int64(4), attr.Size())
}

func TestAmbiguousNames(t *testing.T) {
	mem := memfs.New()
	for _, name := range []string{"‛", "‛‛"} {
		file, err := mem.Create("/" + name)
		require.NoError(t, err)
		require.NoError(t, file.Close())
	}
	f := openTestFs(t, serve(t, mem), "")
	entries, err := f.list(t.Context(), "")
	require.ErrorContains(t, err, "name")
	require.Nil(t, entries)
}

func TestInvalidEntry(t *testing.T) {
	for _, name := range []string{"", ".", "..", "a/b", "a\x00b"} {
		child := &nfsclient.EntryPlus{FileName: name, Attr: nfsclient.PostOpAttr{IsSet: true}}
		_, err := entryAttr(nil, "root", child)
		require.ErrorIs(t, err, os.ErrInvalid, "name %q", name)
	}
	err := checkFile(&nfsclient.Fattr{Type: nfsclient.NF3Reg, Filesize: math.MaxUint64})
	require.ErrorContains(t, err, "size")
}

func TestNFSError(t *testing.T) {
	for _, test := range []struct {
		status        uint32
		missing, want error
	}{
		{nfsclient.NFS3ErrNotDir, fs.ErrorObjectNotFound, fs.ErrorObjectNotFound},
		{nfsclient.NFS3ErrNotDir, fs.ErrorDirNotFound, fs.ErrorDirNotFound},
		{nfsclient.NFS3ErrIsDir, fs.ErrorObjectNotFound, fs.ErrorIsDir},
		{nfsclient.NFS3ErrPerm, fs.ErrorObjectNotFound, fs.ErrorPermissionDenied},
		{nfsclient.NFS3ErrAcces, fs.ErrorObjectNotFound, fs.ErrorPermissionDenied},
	} {
		err := nfsclient.NFS3Error(test.status)
		require.Equal(t, test.want, nfsError(err, test.missing))
	}
}

type deniedFS struct{ billy.Filesystem }

func (deniedFS) ReadDir(string) ([]os.FileInfo, error) { return nil, os.ErrPermission }

func TestListPermissionDenied(t *testing.T) {
	f := openTestFs(t, serve(t, deniedFS{testTree(t)}), "root")
	_, err := f.list(t.Context(), "")
	require.ErrorIs(t, err, fs.ErrorPermissionDenied)
}

type blockedFS struct {
	billy.Filesystem
	entered chan struct{}
	release chan struct{}
}

func (b blockedFS) ReadDir(dir string) ([]os.FileInfo, error) {
	select {
	case b.entered <- struct{}{}:
		<-b.release
	case <-b.release:
	}
	return b.Filesystem.ReadDir(dir)
}

func (b blockedFS) startList(ctx context.Context, t *testing.T, f *Fs) <-chan error {
	t.Helper()
	done := make(chan error, 1)
	go func() {
		_, err := f.list(ctx, "")
		done <- err
	}()
	select {
	case <-b.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("server did not receive READDIRPLUS")
	}
	return done
}

func TestInterruptList(t *testing.T) {
	for _, action := range []string{"cancel", "shutdown", "timeout"} {
		t.Run(action, func(t *testing.T) {
			b := blockedFS{testTree(t), make(chan struct{}), make(chan struct{})}
			f := openTestFs(t, serve(t, b), "root")
			defer close(b.release)
			ctx, ci := fs.AddConfig(t.Context())
			if action == "timeout" {
				ci.Timeout = fs.Duration(500 * time.Millisecond)
			}
			ctx, cancel := context.WithCancel(ctx)
			defer cancel()
			done := b.startList(ctx, t, f)
			want := context.DeadlineExceeded
			switch action {
			case "cancel":
				_, err := f.lookupFile(t.Context(), "файл-00")
				require.NoError(t, err)
				cancel()
				want = context.Canceled
			case "shutdown":
				require.NoError(t, f.Shutdown(t.Context()))
				want = net.ErrClosed
			}
			select {
			case err := <-done:
				require.ErrorIs(t, err, want)
			case <-time.After(5 * time.Second):
				t.Fatal("list did not stop")
			}
			_, err := f.lookupFile(t.Context(), "файл-00")
			if action == "shutdown" {
				require.ErrorIs(t, err, net.ErrClosed)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func startMount(ctx context.Context, opt Options) <-chan error {
	done := make(chan error, 1)
	go func() {
		_, err := newFs(ctx, "", opt)
		done <- err
	}()
	return done
}

func TestMountTimeout(t *testing.T) {
	// The TCP handshake succeeds, but nobody answers MNT.
	ln, opt := listen(t)
	t.Cleanup(func() { require.NoError(t, ln.Close()) })
	ctx, ci := fs.AddConfig(t.Context())
	ci.ConnectTimeout = fs.Duration(500 * time.Millisecond)
	select {
	case err := <-startMount(ctx, opt):
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.ErrorContains(t, err, "mount NFS export")
	case <-time.After(5 * time.Second):
		t.Fatal("mount ignored the connect timeout")
	}
}

func TestCancelMount(t *testing.T) {
	ln, opt := listen(t)
	t.Cleanup(func() { require.NoError(t, ln.Close()) })
	deadline := time.Now().Add(5 * time.Second)
	require.NoError(t, ln.SetDeadline(deadline))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := startMount(ctx, opt)

	conn, err := ln.Accept()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	require.NoError(t, conn.SetReadDeadline(deadline))
	// Wait until the client has sent the start of MNT before cancelling.
	_, err = io.ReadFull(conn, make([]byte, 1))
	require.NoError(t, err)
	cancel()
	_, err = io.Copy(io.Discard, conn)
	require.NoError(t, err)
	select {
	case err = <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(time.Until(deadline)):
		t.Fatal("mount did not return after cancellation")
	}
}

func TestDialError(t *testing.T) {
	ln, opt := listen(t)
	require.NoError(t, ln.Close())
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := newFs(ctx, "", opt)
	require.ErrorIs(t, err, context.Canceled)

	_, err = newFs(t.Context(), "", opt)
	var opErr *net.OpError
	require.ErrorAs(t, err, &opErr)
}

func TestInvalidOptions(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	for _, test := range []struct {
		opt  Options
		root string
		want string
	}{
		{Options{Host: "", Port: 2049, Export: "/"}, "", "host"},
		{Options{Host: "localhost", Port: 0, Export: "/"}, "", "port"},
		{Options{Host: "localhost", Port: 65536, Export: "/"}, "", "port"},
		{Options{Host: "localhost", Port: 2049, Export: "data"}, "", "export"},
		{Options{Host: "localhost", Port: 2049, Export: "/data/../x"}, "", "export"},
		{Options{Host: "localhost", Port: 2049, Export: "/a\x00b"}, "", "export"},
		{Options{Host: "localhost", Port: 2049, Export: "/" + strings.Repeat("я", nfsserver.MntPathLen/2)}, "", "export"},
		{Options{Host: "localhost", Port: 2049, Export: "/"}, "../x", "root"},
		{Options{Host: "localhost", Port: 2049, Export: "/"}, "a\x00b", "root"},
	} {
		_, err := newFs(ctx, test.root, test.opt)
		require.ErrorContains(t, err, "NFS "+test.want)
	}
}
