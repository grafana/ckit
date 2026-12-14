package gossiphttp

import (
	"context"
	"crypto/tls"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hashicorp/memberlist"
	"github.com/stretchr/testify/require"
	"golang.org/x/net/http2"
	"golang.org/x/net/http2/h2c"
)

type testEnvironment struct {
	Listener net.Listener
	Server   *httptest.Server
	Config   *memberlist.Config
}

func TestTransport(t *testing.T) {
	envA := newTestEnvironment(t)
	nodeA := envA.Start(t, nil)

	envB := newTestEnvironment(t)
	nodeB := envB.Start(t, []string{nodeA.LocalNode().Address()})

	envC := newTestEnvironment(t)
	nodeC := envC.Start(t, []string{nodeA.LocalNode().Address()})

	time.Sleep(500 * time.Millisecond)

	require.Len(t, nodeC.Members(), 3)
	require.Len(t, nodeB.Members(), 3)
	require.Len(t, nodeA.Members(), 3)
}

func TestTransport_Flush(t *testing.T) {
	t.Run("waits for queued packets", func(t *testing.T) {
		var received atomic.Int64
		started := make(chan struct{}, 5)
		release := make(chan struct{})
		srv := httptest.NewServer(h2c.NewHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			started <- struct{}{}
			<-release
			received.Add(1)
		}), &http2.Server{}))
		defer srv.Close()

		cli := &http.Client{
			Transport: &http2.Transport{
				AllowHTTP: true,
				DialTLS: func(network, addr string, _ *tls.Config) (net.Conn, error) {
					return net.Dial(network, addr)
				},
			},
		}
		tr, _, err := NewTransport(Options{
			Client:        cli,
			PacketTimeout: 5 * time.Second,
		})
		require.NoError(t, err)
		defer func() { require.NoError(t, tr.Shutdown()) }()

		// Runs before Shutdown and srv.Close so a failed test doesn't leave
		// handlers blocked.
		releaseHandlers := sync.OnceFunc(func() { close(release) })
		defer releaseHandlers()

		for range 5 {
			_, err := tr.WriteTo([]byte("hello"), srv.Listener.Addr().String())
			require.NoError(t, err)
		}

		// The first packet is in flight and the rest are queued behind it.
		<-started

		flushed := make(chan error, 1)
		go func() { flushed <- tr.Flush(context.Background()) }()

		select {
		case <-flushed:
			t.Fatal("Flush returned while packets were still queued")
		default:
		}

		releaseHandlers()
		require.NoError(t, <-flushed)
		require.Equal(t, int64(5), received.Load())
	})

	t.Run("returns when ctx is done", func(t *testing.T) {
		started := make(chan struct{}, 1)
		release := make(chan struct{})
		srv := httptest.NewServer(h2c.NewHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			started <- struct{}{}
			<-release
		}), &http2.Server{}))
		defer srv.Close()

		cli := &http.Client{
			Transport: &http2.Transport{
				AllowHTTP: true,
				DialTLS: func(network, addr string, _ *tls.Config) (net.Conn, error) {
					return net.Dial(network, addr)
				},
			},
		}
		tr, _, err := NewTransport(Options{
			Client:        cli,
			PacketTimeout: 5 * time.Second,
		})
		require.NoError(t, err)
		defer func() { require.NoError(t, tr.Shutdown()) }()

		// Runs before Shutdown and srv.Close so the blocked handler can return.
		defer close(release)

		_, err = tr.WriteTo([]byte("hello"), srv.Listener.Addr().String())
		require.NoError(t, err)

		// The packet stays in flight until cleanup, so Flush can only time out.
		<-started

		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		require.ErrorIs(t, tr.Flush(ctx), context.DeadlineExceeded)
	})
}

// newTestEnvironment generates a new unstarted test environment.
func newTestEnvironment(t *testing.T) *testEnvironment {
	t.Helper()

	cli := &http.Client{
		Transport: &http2.Transport{
			AllowHTTP: true,
			DialTLS: func(network, addr string, _ *tls.Config) (net.Conn, error) {
				return net.Dial(network, addr)
			},
			TLSClientConfig: &tls.Config{
				InsecureSkipVerify: true,
			},
		},
	}
	tr, _, err := NewTransport(Options{
		Client:        cli,
		PacketTimeout: 5 * time.Second,
	})
	require.NoError(t, err)

	baseRoute, handler := tr.Handler()
	srv := httptest.NewServer(h2c.NewHandler(handler, &http2.Server{}))
	mcfg := memberlist.DefaultLANConfig()
	mcfg.Name = srv.Listener.Addr().String()
	mcfg.Transport = tr
	mcfg.AdvertiseAddr = srv.Listener.Addr().(*net.TCPAddr).IP.String()
	mcfg.AdvertisePort = srv.Listener.Addr().(*net.TCPAddr).Port

	mux := http.NewServeMux()
	mux.Handle(baseRoute, h2c.NewHandler(handler, &http2.Server{}))

	return &testEnvironment{
		Listener: srv.Listener,
		Server:   srv,
		Config:   mcfg,
	}
}

// Start the test environment. The test environment will be terminated during
// test cleanup.
func (te *testEnvironment) Start(t *testing.T, peers []string) *memberlist.Memberlist {
	t.Helper()

	ml, err := memberlist.Create(te.Config)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, ml.Leave(5*time.Second))
		require.NoError(t, ml.Shutdown())
	})

	_, err = ml.Join(peers)
	require.NoError(t, err)

	return ml
}
