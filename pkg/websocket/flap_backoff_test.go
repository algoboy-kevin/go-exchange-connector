package websocket

import (
	"testing"
	"time"
)

// The flap-aware reconnect backoff is a pure decision function: the delay that
// follows a drop depends on how long the connection lived and on the current
// delay. These cases need no clock, so they stay in the default lane.
//
// The wall-clock half of the proof — a venue that accepts and immediately
// closes must not reset the delay, bounded as a dial count over 1.6 s — lives
// in flap_backoff_acceptance_test.go (`//go:build acceptance`).

func TestNextDelayAfterDrop(t *testing.T) {
	base := 500 * time.Millisecond
	max := 30 * time.Second
	stable := 5 * time.Second

	cases := []struct {
		name        string
		current     time.Duration
		lived       time.Duration
		want        time.Duration
		wantFlapped bool
	}{
		{"stable connection resets to base", 4 * time.Second, 30 * time.Second, base, false},
		{"exactly at the window counts as stable", 4 * time.Second, stable, base, false},
		{"flap doubles the current delay", base, 10 * time.Millisecond, time.Second, true},
		{"flap keeps compounding", 8 * time.Second, 10 * time.Millisecond, 16 * time.Second, true},
		{"flap caps at max", 20 * time.Second, 0, max, true},
	}
	for _, c := range cases {
		got, flapped := nextDelayAfterDrop(c.current, base, max, stable, c.lived)
		if got != c.want || flapped != c.wantFlapped {
			t.Errorf("%s: nextDelayAfterDrop(%v, lived=%v) = (%v, %v), want (%v, %v)",
				c.name, c.current, c.lived, got, flapped, c.want, c.wantFlapped)
		}
	}

	// A non-positive window disables the check: every successful dial resets
	// the backoff, i.e. the pre-0.7.2 behaviour.
	if got, flapped := nextDelayAfterDrop(8*time.Second, base, max, -1, 0); got != base || flapped {
		t.Errorf("minStable disabled: got (%v, %v), want (%v, false)", got, flapped, base)
	}
}
