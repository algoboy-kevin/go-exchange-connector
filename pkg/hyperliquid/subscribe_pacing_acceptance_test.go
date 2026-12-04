//go:build acceptance

package hyperliquid

// subscribe_pacing_acceptance_test.go holds the subscription-pacing proofs: the
// fake venue records the receive time of every subscribe frame, and these tests
// assert the sender's wall-clock spacing. They live in the acceptance lane
// (`//go:build acceptance`, `make acceptance`) because they measure the
// scheduler as well as the code: on a loaded or race-instrumented runner the
// receive timestamps jitter, which is a property of the host, not of the pacing.
//
// The helpers the default lane also uses (fakeVenue, newLiveHL, waitFor,
// tradeSubs, venueAck) stay in subscribe_test.go. assertGaps lives here because
// every caller is in this file. Move the measurement intact; never replace it
// with a fake clock that would prove nothing.

import (
	"context"
	"fmt"
	"testing"
	"time"

	connector "github.com/algoboy-kevin/go-exchange-connector"
	coderws "github.com/coder/websocket"
)

// assertGaps checks that frames were paced min apart. Receive timestamps on a
// loaded machine jitter by tens of milliseconds, so a per-gap bound at the
// full pace is a flaky test of the scheduler, not of the pacing. Two checks
// that jitter cannot defeat: no gap is a burst (every gap >= min/3), and the
// whole sequence is spread out (first to last >= (n-1)*min minus one jitter
// allowance), because the sender's spacing adds up while a single receive
// delay does not.
func assertGaps(t *testing.T, frames []venueFrame, min time.Duration) {
	t.Helper()
	if len(frames) < 2 {
		return
	}
	for i := 1; i < len(frames); i++ {
		if gap := frames[i].at.Sub(frames[i-1].at); gap < min/3 {
			t.Errorf("gap %d->%d = %v, want >= %v (frames look unpaced)", i-1, i, gap, min/3)
		}
	}
	const jitter = 40 * time.Millisecond
	span := frames[len(frames)-1].at.Sub(frames[0].at)
	if want := time.Duration(len(frames)-1)*min - jitter; span < want {
		t.Errorf("%d frames spread over %v, want >= %v at a %v pace", len(frames), span, want, min)
	}

	// The measurement itself, like the reconnect test's line: the bounds above
	// say pass/fail, this says what the host actually did.
	minGap := frames[1].at.Sub(frames[0].at)
	var sum time.Duration
	for i := 1; i < len(frames); i++ {
		g := frames[i].at.Sub(frames[i-1].at)
		sum += g
		if g < minGap {
			minGap = g
		}
	}
	t.Logf("pacing (%d frames, pace=%v): span=%v minGap=%v meanGap=%v",
		len(frames), min, span, minGap, sum/time.Duration(len(frames)-1))
}

func TestSubscribeManyPacing(t *testing.T) {
	v := newFakeVenue(t, nil, nil)
	h, _ := newLiveHL(t, v.url, 25)
	startHL(t, h)

	rep, err := h.SubscribeMany(context.Background(), tradeSubs(10), ManyOptions{AckTimeout: 2 * time.Second})
	if err != nil {
		t.Fatalf("SubscribeMany: %v", err)
	}
	if len(rep.Acked) != 10 {
		t.Fatalf("acked = %d, want 10: %+v", len(rep.Acked), rep)
	}
	frames := v.subscribes(0)
	if len(frames) != 10 {
		t.Fatalf("venue got %d subscribe frames, want 10", len(frames))
	}
	assertGaps(t, frames, 20*time.Millisecond)
}

func TestReconnectReplayPacedAndConnID(t *testing.T) {
	stale := Subscription{Type: ChannelTrades, Coin: "STALE"}
	reply := func(sub Subscription) string {
		if sub.Key() == stale.Key() {
			return ""
		}
		return venueAck(sub)
	}
	v := newFakeVenue(t, reply, nil)
	h, log := newLiveHL(t, v.url, 20)
	startHL(t, h)

	subs := tradeSubs(3)
	rep, err := h.SubscribeMany(context.Background(), subs, ManyOptions{AckTimeout: 2 * time.Second})
	if err != nil || len(rep.Acked) != 3 {
		t.Fatalf("SubscribeMany on conn 1 = %+v, %v", rep, err)
	}
	if h.ConnID() != 1 {
		t.Fatalf("ConnID = %d, want 1", h.ConnID())
	}

	v.closeConn(0)
	waitFor(t, 3*time.Second, "reconnect (ConnID 2)", func() bool { return h.ConnID() == 2 })
	waitFor(t, 2*time.Second, "3 replay frames on conn 2", func() bool { return len(v.subscribes(1)) == 3 })
	assertGaps(t, v.subscribes(1), 15*time.Millisecond)

	waitFor(t, 2*time.Second, "3 acks on conn 2", func() bool {
		n := 0
		for _, a := range log.ackList() {
			if a.ConnID == 2 {
				n++
			}
		}
		return n == 3
	})

	// A stale ack stamped with connection 1 must not confirm a sub sent on 2.
	type result struct {
		rep *SubscribeReport
		err error
	}
	done := make(chan result, 1)
	go func() {
		rep, err := h.SubscribeMany(context.Background(), []Subscription{stale}, ManyOptions{AckTimeout: 300 * time.Millisecond})
		done <- result{rep, err}
	}()
	waitFor(t, 2*time.Second, "STALE frame at the venue", func() bool {
		for _, f := range v.subscribes(1) {
			if f.sub.Key() == stale.Key() {
				return true
			}
		}
		return false
	})
	h.conn.eventCh <- frame{data: []byte(venueAck(stale)), rx: time.Now(), connID: 1}

	res := <-done
	if res.err != nil {
		t.Fatalf("SubscribeMany(STALE): %v", res.err)
	}
	if len(res.rep.Acked) != 0 || len(res.rep.Unconfirmed) != 1 {
		t.Fatalf("stale ack confirmed a sub on the new connection: %+v", res.rep)
	}
	// The callback still reports the stale ack, with its own ConnID.
	waitFor(t, time.Second, "stale ack callback", func() bool {
		for _, a := range log.ackList() {
			if a.Sub.Key() == stale.Key() && a.ConnID == 1 {
				return true
			}
		}
		return false
	})
}

func TestReplayDoesNotBlockReading(t *testing.T) {
	bbo := `{"channel":"bbo","data":{"coin":"C00","time":1,"bbo":[{"px":"1","sz":"1","n":1},null]}}`
	v := newFakeVenue(t, nil, func(_ int, c *coderws.Conn) {
		_ = c.Write(context.Background(), coderws.MessageText, []byte(bbo))
	})
	h, log := newLiveHL(t, v.url, 50)

	subs := make([]Subscription, 20)
	for i := range subs {
		subs[i] = Subscription{Type: ChannelBBO, Coin: fmt.Sprintf("C%02d", i)}
	}
	if err := h.Subscribe(context.Background(), subs...); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	t0 := time.Now()
	startHL(t, h)
	isBBO := func(ev any) bool { _, ok := ev.(*connector.HyperliquidBBOEvent); return ok }
	waitFor(t, 2*time.Second, "bbo event", func() bool { _, ok := log.firstOf(isBBO); return ok })
	bboAt, _ := log.firstOf(isBBO)
	if d := bboAt.Sub(t0); d >= 300*time.Millisecond {
		t.Errorf("bbo data frame dispatched %v after Start, want < 300ms (replay must not block reading)", d)
	}

	waitFor(t, 3*time.Second, "20 replay frames", func() bool { return len(v.subscribes(0)) == 20 })
	frames := v.subscribes(0)
	if d := frames[19].at.Sub(frames[0].at); d < 900*time.Millisecond {
		t.Errorf("replay took %v, want >= 900ms at a 50ms pace", d)
	}
	if !bboAt.Before(frames[19].at) {
		t.Error("bbo dispatched only after the replay finished")
	}
}

func TestNoDoubleSendDuringReplay(t *testing.T) {
	v := newFakeVenue(t, nil, nil)
	h, _ := newLiveHL(t, v.url, 50)
	if err := h.Subscribe(context.Background(), tradeSubs(10)...); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	startHL(t, h)
	waitFor(t, 2*time.Second, "2 replay frames", func() bool { return len(v.subscribes(0)) >= 2 })

	newSub := Subscription{Type: ChannelTrades, Coin: "NEW"}
	if err := h.Subscribe(context.Background(), newSub); err != nil {
		t.Fatalf("Subscribe(NEW): %v", err)
	}
	waitFor(t, 3*time.Second, "11 frames", func() bool { return len(v.subscribes(0)) >= 11 })
	time.Sleep(150 * time.Millisecond)

	count := map[string]int{}
	for _, f := range v.subscribes(-1) {
		count[f.sub.Key()]++
	}
	if count[newSub.Key()] != 1 {
		t.Errorf("NEW sent %d times, want exactly 1", count[newSub.Key()])
	}
	for k, n := range count {
		if n != 1 {
			t.Errorf("%s sent %d times, want 1", k, n)
		}
	}
	if len(count) != 11 {
		t.Errorf("distinct subscriptions sent = %d, want 11", len(count))
	}
	assertGaps(t, v.subscribes(0), 45*time.Millisecond)
}
