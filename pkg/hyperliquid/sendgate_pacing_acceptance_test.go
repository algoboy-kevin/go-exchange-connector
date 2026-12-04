//go:build acceptance

// sendgate_pacing_acceptance_test.go keeps the wall-clock half of the refused-ping
// proof: over a 400 ms window, in which a 30 ms application ping interval ticks
// several times, the venue must receive zero pings while the gate refuses them.
//
// The default lane asserts the same thing at a synchronized point (the gate call
// count proves the ping ticks ran and were turned away), so this file is not the
// only proof — it is the version that measures. It lives in the acceptance lane
// (`//go:build acceptance`, `make acceptance`) because "nothing arrived for
// 400 ms" is a property of the host's scheduler as much as of the code, and the
// race instrument jitters exactly that.
//
// The helpers (newGateVenue, gateRec, newGatedHL, trades, waitFor) stay in
// sendgate_test.go and subscribe_test.go; both files compile into this package
// when the tag is set. Move the measurement intact; never replace it with a fake
// clock that would prove nothing.

package hyperliquid

import (
	"context"
	"testing"
	"time"

	ws "github.com/algoboy-kevin/go-exchange-connector/pkg/websocket"
)

// TestSendGateRefusedPingsNeverReachTheVenue is the measurement behind
// TestSendGateErrorOnApplicationPingSkipsTheTick: the same refusal, held open
// for a fixed window so the absence of a ping is bounded in time rather than
// observed at one instant.
func TestSendGateRefusedPingsNeverReachTheVenue(t *testing.T) {
	v := newGateVenue(t)
	g := &gateRec{}
	g.denyPings.Store(true)
	h := newGatedHL(t, v.url, Options{SendGate: g.gate, AppPingIntervalMs: 30})
	ctx := context.Background()
	if err := h.Start(ctx, 0); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if err := h.Subscribe(ctx, trades("BTC")); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	waitFor(t, 5*time.Second, "the subscribe frame", func() bool { return v.count("subscribe") == 1 })

	time.Sleep(400 * time.Millisecond)
	if n := v.count("ping"); n != 0 {
		t.Fatalf("venue received %d pings in 400ms although the gate refused every one", n)
	}
	// 1 subscribe + refused ping ticks at 30 ms: the window must contain several.
	if n := g.calls.Load(); n < 4 {
		t.Fatalf("gate calls = %d in 400ms, want >= 4 (1 subscribe + several refused pings)", n)
	}
	if v.connCount() != 1 || h.Status() != ws.StatusConnected {
		t.Fatalf("connections=%d status=%s: a refused ping must not close the connection", v.connCount(), h.Status())
	}
}
