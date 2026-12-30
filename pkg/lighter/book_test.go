package lighter

import (
	"testing"
	"time"
)

func levelView(levels []BookLevel) []string {
	out := make([]string, len(levels))
	for i, l := range levels {
		out[i] = l.Price + "@" + l.Size
	}
	return out
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func TestLocalBookAppliesSnapshotThenIncrementalUpdates(t *testing.T) {
	b := newLocalBook(0)
	if got := b.view(); got.Seeded || len(got.Bids) != 0 || len(got.Asks) != 0 {
		t.Fatalf("fresh book = %+v, want unseeded and empty", got)
	}

	t0 := time.UnixMicro(1798568044794792)
	b.applySnapshot(10, 100, 0, t0,
		[]BookLevel{{Price: "100.50", Size: "1.0"}, {Price: "101.00", Size: "2.0"}},
		[]BookLevel{{Price: "102.00", Size: "3.0"}, {Price: "101.50", Size: "0.5"}},
	)
	got := b.view()
	if !got.Seeded || got.Nonce != 100 || got.BeginNonce != 0 || got.Offset != 10 || !got.LastUpdatedAt.Equal(t0) {
		t.Fatalf("snapshot state = %+v, want seeded nonce=100 begin=0 offset=10 updated=%v", got, t0)
	}
	if want := []string{"101.00@2.0", "100.50@1.0"}; !equalStrings(levelView(got.Bids), want) {
		t.Fatalf("bids = %v, want %v", levelView(got.Bids), want)
	}
	if want := []string{"101.50@0.5", "102.00@3.0"}; !equalStrings(levelView(got.Asks), want) {
		t.Fatalf("asks = %v, want %v", levelView(got.Asks), want)
	}

	t1 := time.UnixMicro(1798568045314280)
	outcome := b.applyUpdate(100, 105, 11, t1,
		[]BookLevel{{Price: "101.00", Size: "0.0000"}, {Price: "99.50", Size: "4.0"}},
		[]BookLevel{{Price: "102.00", Size: "0.0000"}, {Price: "101.60", Size: "0.25"}},
	)
	if outcome != updateApplied {
		t.Fatalf("chained update outcome = %v, want updateApplied", outcome)
	}
	got = b.view()
	if got.Nonce != 105 || got.BeginNonce != 100 || got.Offset != 11 || !got.LastUpdatedAt.Equal(t1) {
		t.Fatalf("update state = %+v, want nonce=105 begin=100 offset=11 updated=%v", got, t1)
	}
	if want := []string{"100.50@1.0", "99.50@4.0"}; !equalStrings(levelView(got.Bids), want) {
		t.Fatalf("bids after update = %v, want %v", levelView(got.Bids), want)
	}
	if want := []string{"101.50@0.5", "101.60@0.25"}; !equalStrings(levelView(got.Asks), want) {
		t.Fatalf("asks after update = %v, want %v", levelView(got.Asks), want)
	}
}

func TestLocalBookGapMarksBookUnseededUntilNextSnapshot(t *testing.T) {
	b := newLocalBook(7)
	now := time.UnixMicro(1798568044794792)
	if outcome := b.applyUpdate(1, 2, 0, now, nil, nil); outcome != updateUnseeded {
		t.Fatalf("update before snapshot = %v, want updateUnseeded", outcome)
	}

	b.applySnapshot(1, 50, 0, now,
		[]BookLevel{{Price: "10.0", Size: "1.0"}},
		[]BookLevel{{Price: "11.0", Size: "1.0"}},
	)
	if outcome := b.applyUpdate(49, 60, 2, now,
		[]BookLevel{{Price: "10.0", Size: "2.0"}},
		nil,
	); outcome != updateGap {
		t.Fatalf("gapped update = %v, want updateGap", outcome)
	}
	got := b.view()
	if got.Seeded {
		t.Fatalf("book still seeded after a gap: %+v", got)
	}
	if want := []string{"10.0@1.0"}; !equalStrings(levelView(got.Bids), want) {
		t.Fatalf("gapped update was applied: bids = %v, want unchanged %v", levelView(got.Bids), want)
	}
	if outcome := b.applyUpdate(50, 61, 3, now, nil, nil); outcome != updateUnseeded {
		t.Fatalf("update after gap = %v, want updateUnseeded until re-seeded", outcome)
	}

	b.applySnapshot(3, 70, 0, now,
		[]BookLevel{{Price: "10.5", Size: "3.0"}},
		[]BookLevel{{Price: "11.5", Size: "4.0"}},
	)
	if outcome := b.applyUpdate(70, 71, 4, now,
		[]BookLevel{{Price: "10.0", Size: "1.0"}},
		nil,
	); outcome != updateApplied {
		t.Fatalf("update after re-seed = %v, want updateApplied", outcome)
	}
}

func TestLocalBookOrdersExactDecimalStrings(t *testing.T) {
	b := newLocalBook(0)
	now := time.UnixMicro(1798568044794792)
	b.applySnapshot(1, 10, 0, now,
		[]BookLevel{
			{Price: "2", Size: "1"},
			{Price: "10", Size: "1"},
			{Price: "1.50", Size: "1"},
			{Price: "1.55", Size: "1"},
			{Price: "0.5", Size: "1"},
		},
		[]BookLevel{
			{Price: "2", Size: "1"},
			{Price: "10", Size: "1"},
			{Price: "1.5", Size: "1"},
			{Price: "1.55", Size: "1"},
			{Price: "0.5", Size: "1"},
		},
	)
	got := b.view()
	if want := []string{"10@1", "2@1", "1.55@1", "1.50@1", "0.5@1"}; !equalStrings(levelView(got.Bids), want) {
		t.Fatalf("bids = %v, want %v", levelView(got.Bids), want)
	}
	if want := []string{"0.5@1", "1.5@1", "1.55@1", "2@1", "10@1"}; !equalStrings(levelView(got.Asks), want) {
		t.Fatalf("asks = %v, want %v", levelView(got.Asks), want)
	}

	b.applyUpdate(10, 11, 2, now,
		[]BookLevel{{Price: "1.5", Size: "0.0000"}, {Price: "2.0", Size: "0"}},
		nil,
	)
	if want := []string{"10@1", "1.55@1", "0.5@1"}; !equalStrings(levelView(b.view().Bids), want) {
		t.Fatalf("bids after canonical-price removal = %v, want %v", levelView(b.view().Bids), want)
	}
}

func newTestReseedGate(minInterval time.Duration, perMin int) (*reseedGate, *time.Time) {
	now := time.Unix(1700000000, 0)
	g := newReseedGate(minInterval, perMin)
	g.staleAfter = 30 * time.Second
	g.now = func() time.Time { return now }
	return g, &now
}

func assertReseedLedgerBalances(t *testing.T, g *reseedGate) ReseedStats {
	t.Helper()
	st := g.snapshot()
	if st.Triggers != st.Reseeds+st.Coalesced+st.Deferred {
		t.Fatalf("reseed ledger unbalanced: %+v (want Triggers == Reseeds+Coalesced+Deferred)", st)
	}
	return st
}

func TestReseedGateSingleFlightCoalescesWhileInFlight(t *testing.T) {
	g, now := newTestReseedGate(time.Second, 10)
	if !g.admit(1) {
		t.Fatal("first trigger was not admitted")
	}
	for i := 0; i < 4; i++ {
		if g.admit(1) {
			t.Fatalf("trigger %d admitted while a re-seed was in flight", i+2)
		}
	}
	st := assertReseedLedgerBalances(t, g)
	if st.Reseeds != 1 || st.Coalesced != 4 || st.Deferred != 0 {
		t.Fatalf("stats = %+v, want Reseeds=1 Coalesced=4 Deferred=0", st)
	}

	g.complete(1)
	if st := g.snapshot(); st.Completed != 1 {
		t.Fatalf("Completed = %d, want 1", st.Completed)
	}
	*now = now.Add(2 * time.Second)
	if !g.admit(1) {
		t.Fatal("trigger after complete and min interval was not admitted")
	}
	st = assertReseedLedgerBalances(t, g)
	if st.Reseeds != 2 {
		t.Fatalf("Reseeds = %d, want 2", st.Reseeds)
	}
}

func TestReseedGateEnforcesPerMarketMinInterval(t *testing.T) {
	g, now := newTestReseedGate(time.Second, 10)
	if !g.admit(1) {
		t.Fatal("first trigger was not admitted")
	}
	g.complete(1)
	*now = now.Add(500 * time.Millisecond)
	if g.admit(1) {
		t.Fatal("trigger inside the min interval was admitted")
	}
	st := assertReseedLedgerBalances(t, g)
	if st.Deferred != 1 || st.Reseeds != 1 {
		t.Fatalf("stats = %+v, want Deferred=1 Reseeds=1", st)
	}
	*now = now.Add(600 * time.Millisecond)
	if !g.admit(1) {
		t.Fatal("trigger after the min interval was not admitted")
	}
}

func TestReseedGateSharedPerMinuteBudgetAcrossMarkets(t *testing.T) {
	g, now := newTestReseedGate(time.Millisecond, 3)
	for _, id := range []int{1, 2, 3} {
		if !g.admit(id) {
			t.Fatalf("market %d denied inside the budget", id)
		}
		g.complete(id)
		*now = now.Add(2 * time.Millisecond)
	}
	if g.admit(4) {
		t.Fatal("market 4 admitted past the shared per-minute budget")
	}
	st := assertReseedLedgerBalances(t, g)
	if st.Reseeds != 3 || st.Deferred != 1 {
		t.Fatalf("stats = %+v, want Reseeds=3 Deferred=1", st)
	}
	*now = now.Add(61 * time.Second)
	if !g.admit(4) {
		t.Fatal("market 4 not admitted after the budget window slid")
	}
}

func TestReseedGateAbortForgetAndStaleInflight(t *testing.T) {
	g, now := newTestReseedGate(time.Second, 10)
	if !g.admit(1) {
		t.Fatal("admit 1 failed")
	}
	g.abort(1)
	if st := g.snapshot(); st.Failed != 1 || st.Reseeds != 1 {
		t.Fatalf("after abort stats = %+v, want Failed=1 Reseeds=1", st)
	}
	*now = now.Add(2 * time.Second)
	if !g.admit(1) {
		t.Fatal("admit after abort and min interval failed")
	}

	*now = now.Add(31 * time.Second)
	if !g.admit(1) {
		t.Fatal("stale in-flight re-seed blocked the next admit")
	}
	st := assertReseedLedgerBalances(t, g)
	if st.Failed != 2 || st.Reseeds != 3 {
		t.Fatalf("after stale release stats = %+v, want Failed=2 Reseeds=3", st)
	}

	g.forget(1)
	if st := g.snapshot(); st.Failed != 3 {
		t.Fatalf("after forget stats = %+v, want Failed=3", st)
	}
	if !g.admit(1) {
		t.Fatal("admit after forget failed")
	}
	g.abortAll()
	if st := g.snapshot(); st.Failed != 4 {
		t.Fatalf("after abortAll stats = %+v, want Failed=4", st)
	}
}

func TestReseedGateDefaultsAndWindowBalance(t *testing.T) {
	g := newReseedGate(0, 0)
	if g.minInterval != defaultReseedMinInterval || g.perMin != defaultReseedPerMin {
		t.Fatalf("defaults = (%v, %d), want (%v, %d)", g.minInterval, g.perMin, defaultReseedMinInterval, defaultReseedPerMin)
	}
	now := time.Unix(1700000000, 0)
	g.now = func() time.Time { return now }
	for i := 0; i < defaultReseedPerMin; i++ {
		id := 100 + i
		if !g.admit(id) {
			t.Fatalf("market %d denied within the default budget", id)
		}
		g.complete(id)
	}
	for i := 0; i < 5; i++ {
		if g.admit(900 + i) {
			t.Fatalf("market %d admitted past the default per-minute budget", 900+i)
		}
	}
	st := assertReseedLedgerBalances(t, g)
	if st.Reseeds != defaultReseedPerMin || st.Deferred != 5 {
		t.Fatalf("stats = %+v, want Reseeds=%d Deferred=5", st, defaultReseedPerMin)
	}
}
