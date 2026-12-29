package lighter

import (
	"sort"
	"strings"
	"sync"
	"time"
)

// BookLevel is one price level of a Lighter order book, kept as the venue's
// exact decimal strings.
type BookLevel struct {
	Price string `json:"price"`
	Size  string `json:"size"`
}

// Book is a point-in-time copy of the locally maintained order book of one
// market: bids best-first (highest price), asks best-first (lowest price).
type Book struct {
	MarketID      int
	Bids          []BookLevel
	Asks          []BookLevel
	Offset        int64
	BeginNonce    int64
	Nonce         int64
	LastUpdatedAt time.Time
	Seeded        bool
}

type bookUpdateOutcome int

const (
	updateApplied bookUpdateOutcome = iota
	updateGap
	updateUnseeded
)

type localBook struct {
	mu            sync.Mutex
	marketID      int
	seeded        bool
	nonce         int64
	beginNonce    int64
	offset        int64
	lastUpdatedAt time.Time
	bids          map[string]BookLevel
	asks          map[string]BookLevel
}

func newLocalBook(marketID int) *localBook {
	return &localBook{
		marketID: marketID,
		bids:     make(map[string]BookLevel),
		asks:     make(map[string]BookLevel),
	}
}

func (b *localBook) applySnapshot(offset, nonce, beginNonce int64, lastUpdatedAt time.Time, bids, asks []BookLevel) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.bids = levelMap(bids)
	b.asks = levelMap(asks)
	b.offset = offset
	b.nonce = nonce
	b.beginNonce = beginNonce
	b.lastUpdatedAt = lastUpdatedAt
	b.seeded = true
}

// R22.2: an update chains only when its begin_nonce equals the previous
// update's nonce; a zero size removes the level.
func (b *localBook) applyUpdate(beginNonce, nonce, offset int64, lastUpdatedAt time.Time, bids, asks []BookLevel) bookUpdateOutcome {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.seeded {
		return updateUnseeded
	}
	if beginNonce != b.nonce {
		b.seeded = false
		return updateGap
	}
	applyLevels(b.bids, bids)
	applyLevels(b.asks, asks)
	b.offset = offset
	b.beginNonce = beginNonce
	b.nonce = nonce
	b.lastUpdatedAt = lastUpdatedAt
	return updateApplied
}

func (b *localBook) reset() {
	b.mu.Lock()
	b.seeded = false
	b.mu.Unlock()
}

func (b *localBook) view() Book {
	b.mu.Lock()
	defer b.mu.Unlock()
	return Book{
		MarketID:      b.marketID,
		Bids:          sortedLevels(b.bids, false),
		Asks:          sortedLevels(b.asks, true),
		Offset:        b.offset,
		BeginNonce:    b.beginNonce,
		Nonce:         b.nonce,
		LastUpdatedAt: b.lastUpdatedAt,
		Seeded:        b.seeded,
	}
}

func levelMap(levels []BookLevel) map[string]BookLevel {
	m := make(map[string]BookLevel, len(levels))
	applyLevels(m, levels)
	return m
}

func applyLevels(m map[string]BookLevel, levels []BookLevel) {
	for _, l := range levels {
		key := canonicalDecimal(l.Price)
		if isZeroSize(l.Size) {
			delete(m, key)
			continue
		}
		m[key] = l
	}
}

func sortedLevels(m map[string]BookLevel, ascending bool) []BookLevel {
	out := make([]BookLevel, 0, len(m))
	for _, l := range m {
		out = append(out, l)
	}
	sort.Slice(out, func(i, j int) bool {
		c := compareDecimal(canonicalDecimal(out[i].Price), canonicalDecimal(out[j].Price))
		if ascending {
			return c < 0
		}
		return c > 0
	})
	return out
}

func isZeroSize(size string) bool {
	return canonicalDecimal(size) == "0"
}

func canonicalDecimal(s string) string {
	s = strings.TrimSpace(s)
	neg := strings.HasPrefix(s, "-")
	if neg {
		s = s[1:]
	}
	intPart, frac, hasDot := strings.Cut(s, ".")
	intPart = strings.TrimLeft(intPart, "0")
	if intPart == "" {
		intPart = "0"
	}
	frac = strings.TrimRight(frac, "0")
	out := intPart
	if hasDot && frac != "" {
		out += "." + frac
	}
	if neg && out != "0" {
		out = "-" + out
	}
	return out
}

func compareDecimal(a, b string) int {
	negA, negB := strings.HasPrefix(a, "-"), strings.HasPrefix(b, "-")
	if negA != negB {
		if negA {
			return -1
		}
		return 1
	}
	magA, magB := a, b
	if negA {
		magA, magB = a[1:], b[1:]
	}
	c := compareMagnitude(magA, magB)
	if negA {
		return -c
	}
	return c
}

func compareMagnitude(a, b string) int {
	ai, af, _ := strings.Cut(a, ".")
	bi, bf, _ := strings.Cut(b, ".")
	if len(ai) != len(bi) {
		if len(ai) < len(bi) {
			return -1
		}
		return 1
	}
	if c := strings.Compare(ai, bi); c != 0 {
		return c
	}
	n := len(af)
	if len(bf) > n {
		n = len(bf)
	}
	af += strings.Repeat("0", n-len(af))
	bf += strings.Repeat("0", n-len(bf))
	return strings.Compare(af, bf)
}

// ReseedStats is the decision ledger of the gap-triggered order-book re-seed
// gate: Triggers always equals Reseeds + Coalesced + Deferred.
type ReseedStats struct {
	Triggers  uint64
	Reseeds   uint64
	Coalesced uint64
	Deferred  uint64
	Completed uint64
	Failed    uint64
}

const (
	defaultReseedMinInterval = time.Second
	defaultReseedPerMin      = 60
	reseedStaleAfter         = 30 * time.Second
)

// reseedGate enforces the R15 rule set for Lighter: one re-seed in flight per
// market, a per-market minimum interval and a per-minute budget shared by
// every market of the stream.
type reseedGate struct {
	minInterval time.Duration
	perMin      int
	staleAfter  time.Duration
	now         func() time.Time

	mu        sync.Mutex
	inflight  map[int]time.Time
	lastStart map[int]time.Time
	window    []time.Time
	stats     ReseedStats
}

func newReseedGate(minInterval time.Duration, perMin int) *reseedGate {
	if minInterval <= 0 {
		minInterval = defaultReseedMinInterval
	}
	if perMin <= 0 {
		perMin = defaultReseedPerMin
	}
	return &reseedGate{
		minInterval: minInterval,
		perMin:      perMin,
		staleAfter:  reseedStaleAfter,
		now:         time.Now,
		inflight:    make(map[int]time.Time),
		lastStart:   make(map[int]time.Time),
	}
}

func (g *reseedGate) admit(marketID int) bool {
	g.mu.Lock()
	defer g.mu.Unlock()

	g.stats.Triggers++
	now := g.now()

	if started, busy := g.inflight[marketID]; busy {
		if now.Sub(started) < g.staleAfter {
			g.stats.Coalesced++
			return false
		}
		delete(g.inflight, marketID)
		g.stats.Failed++
	}

	cut := now.Add(-time.Minute)
	drop := 0
	for drop < len(g.window) && !g.window[drop].After(cut) {
		drop++
	}
	if drop > 0 {
		g.window = g.window[drop:]
	}
	if len(g.window) >= g.perMin {
		g.stats.Deferred++
		return false
	}

	if last, ok := g.lastStart[marketID]; ok && now.Sub(last) < g.minInterval {
		g.stats.Deferred++
		return false
	}

	g.inflight[marketID] = now
	g.lastStart[marketID] = now
	g.window = append(g.window, now)
	g.stats.Reseeds++
	return true
}

func (g *reseedGate) complete(marketID int) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if _, ok := g.inflight[marketID]; ok {
		delete(g.inflight, marketID)
		g.stats.Completed++
	}
}

func (g *reseedGate) abort(marketID int) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if _, ok := g.inflight[marketID]; ok {
		delete(g.inflight, marketID)
		g.stats.Failed++
	}
}

func (g *reseedGate) abortAll() {
	g.mu.Lock()
	defer g.mu.Unlock()
	for id := range g.inflight {
		delete(g.inflight, id)
		g.stats.Failed++
	}
}

func (g *reseedGate) forget(marketID int) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if _, ok := g.inflight[marketID]; ok {
		delete(g.inflight, marketID)
		g.stats.Failed++
	}
	delete(g.lastStart, marketID)
}

func (g *reseedGate) snapshot() ReseedStats {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.stats
}
