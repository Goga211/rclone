//go:build !plan9

package nfs

import (
	"context"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/go-git/go-billy/v5"
	"github.com/rclone/rclone/fs"
	"github.com/stretchr/testify/require"
	nfsserver "github.com/willscott/go-nfs"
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

func TestNewFs(t *testing.T) {
	mem := memfs.New()
	require.NoError(t, mem.MkdirAll("/subdir", 0755))
	handler := helpers.NewCachingHandler(helpers.NewNullAuthHandler(mem), 8)
	server := &nfsserver.Server{Handler: exportHandler{handler}}
	ln, opt := listen(t)
	done := make(chan error, 1)
	go func() { done <- server.Serve(ln) }()
	t.Cleanup(func() {
		require.NoError(t, server.Close())
		require.ErrorIs(t, <-done, nfsserver.ErrServerClosed)
	})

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
