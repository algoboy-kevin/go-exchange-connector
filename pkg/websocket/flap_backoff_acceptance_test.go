//go:build acceptance

// flap_backoff_acceptance_test.go keeps the wall-clock half of the flap-aware
// backoff proof: a venue that accepts the handshake and immediately closes must
// not reset the reconnect delay, so the dial count over a fixed window stays low.
//
// The decision function itself (nextDelayAfterDrop, and the disabled-window
// case) is pure logic and stays in flap_backoff_test.go in the default lane; it
// needs no clock. What needs a clock is the bound below — dials in 1.6 s — so it
// lives in the acceptance lane (`//go:build acceptance`, `make acceptance`) and
// is measured, never replaced by a fake clock that would prove nothing.
//
// The rejecting-server helper lives here because this file is its only caller.

package websocket

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	coderws "github.com/coder/websocket"
)

// fakeRejectingWSServer accepts the WebSocket handshake and then immediately
// closes the connection with a reason — the shape of a venue refusing us (per-IP
// connection cap, refused subscription) rather than dropping a healthy socket.
// Every accepted connection is counted.
func fakeRejectingWSServer(t *testing.T) (string, func() int) {
	t.Helper()
	var mu sync.Mutex
	count := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := coderws.Accept(w, r, nil)
		if err != nil {
			return
		}
		mu.Lock()
		count++
		mu.Unlock()
		_ = c.Close(coderws.StatusPolicyViolation, "Cannot open more than 15 connections.")
	}))
	t.Cleanup(srv.Close)

	return "ws" + strings.TrimPrefix(srv.URL, "http"), func() int {
		mu.Lock()
		defer mu.Unlock()
		return count
	}
}

func TestFlappingConnectionBacksOff(t *testing.T) {
	url, connections := fakeRejectingWSServer(t)

	ws := &BaseWebSocket{}
	opts := DefaultWSOptions()
	opts.ReconnectInterval = 50
	opts.ReconnectMaxInterval = 400
	opts.MinStableConnectionMs = 200 // every connection here dies far sooner
	opts.PingInterval = 0            // no keepalive: the server closes at once
	opts.DisableDataStaleWatchdog = true

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := ws.Connect(ctx, url, opts); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer ws.Close()

	time.Sleep(1600 * time.Millisecond)

	// The old behaviour reset the delay to 50ms after every accepted-but-closed
	// connection, yielding ~32 dials in 1.6s. Flap-aware backoff paces them
	// 50,100,200,400,400… so the count stays in single digits.
	got := connections()
	if got > 12 {
		t.Fatalf("connections = %d in 1.6s (want <= 12): the backoff is being reset by a connection that is accepted and then closed", got)
	}
	if got < 2 {
		t.Fatalf("connections = %d in 1.6s (want >= 2): the reconnect loop did not redial", got)
	}
}
