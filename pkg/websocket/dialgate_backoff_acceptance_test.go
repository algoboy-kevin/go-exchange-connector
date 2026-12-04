//go:build acceptance

// dialgate_backoff_acceptance_test.go keeps the wall-clock pacing proof for a
// denied redial: after the peer drops and the DialGate refuses every redial, the
// reconnect loop must escalate its backoff instead of spinning. Over a 500 ms
// window the gate must be consulted more than once (the loop kept retrying) but
// far fewer than a tight loop would manage (a denial treated as "retry now"
// calls it thousands of times).
//
// It lives in the acceptance lane (`//go:build acceptance`, `make acceptance`)
// because the assertion is a dial count inside a fixed time window: it measures
// how the backoff paces a real clock, and a loaded or race-instrumented runner
// moves that count. The default lane keeps the decision-function tests of the
// same backoff (nextDelayAfterDrop) and every non-timing DialGate assertion.
//
// Helpers (wsDropServer, quietOpts, closeWithin, errTestGateDenied) stay in the
// untagged files; they compile into this package when the tag is set. Move the
// measurement intact; never replace it with a fake clock that would prove
// nothing.

package websocket

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
)

func TestDialGateDeniesReconnectWithoutTightLoop(t *testing.T) {
	url, _ := wsDropServer(t, 10*time.Millisecond)

	var calls int32
	b := &BaseWebSocket{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	opts := quietOpts()
	opts.ReconnectInterval = 10
	opts.ReconnectMaxInterval = 40
	opts.DialGate = func(ctx context.Context) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		// Allow the initial dial, deny every redial.
		if atomic.AddInt32(&calls, 1) == 1 {
			return nil
		}
		return errTestGateDenied
	}

	disc := make(chan struct{}, 1)
	b.OnDisconnect = func(error) {
		select {
		case disc <- struct{}{}:
		default:
		}
	}
	if err := b.Connect(ctx, url, opts); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	select {
	case <-disc:
	case <-time.After(5 * time.Second):
		t.Fatal("OnDisconnect did not fire after the peer dropped the connection")
	}

	time.Sleep(500 * time.Millisecond)
	got := atomic.LoadInt32(&calls)
	// 1 initial + denials paced 10,20,40,40,40… ≈ 13 in 500ms. A denial that
	// was treated as "retry now" would call the gate thousands of times.
	if got > 16 {
		t.Fatalf("DialGate called %d times in 500ms after a denial: the denial did not escalate the backoff (tight loop)", got)
	}
	if got < 3 {
		t.Fatalf("DialGate called %d times in 500ms: the reconnect loop stopped retrying after a denial", got)
	}
	if st := b.Status(); st != StatusDisconnected {
		t.Fatalf("Status() = %q after a denied redial, want disconnected", st)
	}
	closeWithin(t, b, 2*time.Second)
}
