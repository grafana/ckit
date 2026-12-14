package gossiphttp

import (
	"io"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// chanStreamClient is a streamClient that receives messages from a channel.
type chanStreamClient struct{ in chan []byte }

func (c *chanStreamClient) Send([]byte) error { return nil }

func (c *chanStreamClient) Recv() ([]byte, error) {
	msg, ok := <-c.in
	if !ok {
		return nil, io.EOF
	}
	return msg, nil
}

// TestPacketsClientConn_ReadDoesNotMissMessages checks that a Read waiting for
// a message is woken up when the message arrives, rather than only when its
// read deadline fires.
//
// The message arrives a few microseconds after Read starts, much earlier than
// the deadline. A lost wake-up makes Read fail with os.ErrDeadlineExceeded
// although the message was received. The race window is tiny, so the test
// runs many reads.
func TestPacketsClientConn_ReadDoesNotMissMessages(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping stress test in short mode")
	}

	const (
		reads    = 2_000_000
		workers  = 32
		deadline = time.Second
	)

	var (
		m        = newMetrics()
		failures atomic.Int64
		wg       sync.WaitGroup
	)

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(seed int64) {
			defer wg.Done()
			rnd := rand.New(rand.NewSource(seed))
			buf := make([]byte, 16)

			for i := 0; i < reads/workers; i++ {
				cli := &chanStreamClient{in: make(chan []byte)}
				conn := newPacketsClientConn(cli, nil, m, nil, nil)
				require.NoError(t, conn.SetReadDeadline(time.Now().Add(deadline)))

				// Deliver the message after a short random delay, so that it
				// arrives at various points of Read.
				delay := rnd.Intn(3000)
				go func() {
					spin(delay)
					cli.in <- []byte("hello")
				}()

				n, err := conn.Read(buf)
				if err != nil {
					failures.Add(1)
				} else if string(buf[:n]) != "hello" {
					t.Errorf("unexpected message %q", buf[:n])
				}

				// Stop the deadline timer and the cli reader goroutine.
				require.NoError(t, conn.SetReadDeadline(time.Time{}))
				close(cli.in)
				close(conn.closed)
			}
		}(int64(w))
	}
	wg.Wait()

	require.Zero(t, failures.Load(), "Read failed although the message had arrived long before the deadline")
}

// spin busy-loops for about n iterations. It gives finer delays than
// time.Sleep.
func spin(n int) {
	x := 0
	for i := 0; i < n; i++ {
		x += i
	}
	_ = x
}
