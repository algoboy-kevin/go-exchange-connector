// Package testsoak holds the helpers the four pkg/*/soak_test.go chaos soaks
// share: the CONNECTOR_SOAK environment contract, the seeded PRNG every soak
// replays from, and the post-teardown goroutine-leak check.
//
// The three helpers were byte-identical in all four venues except for their
// names (soakParams / soakRNG / newSoakRNG / soakAssertNoLeak, plus
// assertNoLeak / stormRNG / newStormRNG in pkg/websocket). Keeping four copies
// meant one venue could drift from the others and assert something its peers
// no longer did, so they now live here and the four soak files hold only their
// fake venues and scenario bodies. The fake venues are the proof these soaks
// exist for; nothing in this package touches a venue, a connector or a
// scenario, and importing this package changes no production behaviour.
//
// It is test-only in practice but is an ordinary package rather than a
// _test.go helper: the soaks live in four different packages and a shared
// external test package would not give each of them its own test binary's
// view of the world. The "testing" import is what lets Params and AssertNoLeak
// accept both *testing.T (tests) and *testing.B (if a soak is ever run under
// go test -bench).
package testsoak

import (
	"os"
	"runtime"
	"runtime/pprof"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// Params reads the soak environment contract that every soak shares and
// returns the seed and the run length it selects:
//
//	CONNECTOR_SOAK must be "1", otherwise the test is skipped with
//	  "chaos soak: set CONNECTOR_SOAK=1 to run";
//	CONNECTOR_SOAK_SECONDS is the duration, default 20, and must be a positive
//	  integer or the test fails with
//	  "CONNECTOR_SOAK_SECONDS=%q: want a positive integer";
//	CONNECTOR_SOAK_SEED is the PRNG seed, default 1, and must be an int64 or
//	  the test fails with "CONNECTOR_SOAK_SEED=%q: %v".
//
// The seed and duration are the only inputs to a soak's random stream, so they
// are logged once here and never re-read: a soak that logs its own copy would
// be able to disagree with the one the stream was built from.
func Params(t testing.TB) (seed int64, dur time.Duration) {
	t.Helper()
	if os.Getenv("CONNECTOR_SOAK") != "1" {
		t.Skip("chaos soak: set CONNECTOR_SOAK=1 to run")
	}
	seed = 1
	if s := os.Getenv("CONNECTOR_SOAK_SEED"); s != "" {
		v, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			t.Fatalf("CONNECTOR_SOAK_SEED=%q: %v", s, err)
		}
		seed = v
	}
	secs := 20
	if s := os.Getenv("CONNECTOR_SOAK_SECONDS"); s != "" {
		v, err := strconv.Atoi(s)
		if err != nil || v <= 0 {
			t.Fatalf("CONNECTOR_SOAK_SECONDS=%q: want a positive integer", s)
		}
		secs = v
	}
	t.Logf("soak: seed=%d duration=%ds", seed, secs)
	return seed, time.Duration(secs) * time.Second
}

// RNG is a small xorshift64 seeded from a 64-bit value.
//
// It is deliberately not math/rand: math/rand's source algorithm is stable, but
// this keeps a soak's report byte-for-byte replayable on any Go version, which
// is the whole point of a seeded chaos soak. The seed is expanded through the
// splitmix64 gamma constants before the first draw so that adjacent seeds do
// not start from adjacent states.
//
// All methods take the lock: a soak hands one *RNG to the producer goroutine
// and to the consumer's dispatch callback, which run concurrently.
type RNG struct {
	mu sync.Mutex
	s  uint64
}

// NewRNG returns an RNG seeded by seed. A seed that expands to zero is
// replaced by the gamma constant, since an xorshift state of zero never leaves
// zero.
func NewRNG(seed int64) *RNG {
	s := uint64(seed)*0x9E3779B97F4A7C15 + 0x2545F4914F6CDD1D
	if s == 0 {
		s = 0x9E3779B97F4A7C15
	}
	return &RNG{s: s}
}

// Next returns the next uint64 from the stream.
func (r *RNG) Next() uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.s ^= r.s << 13
	r.s ^= r.s >> 7
	r.s ^= r.s << 17
	return r.s
}

// Intn returns a uniform value in [0, n), or 0 when n is not positive, matching
// the previous inline helper so a soak's random choices (and therefore its
// trajectory) do not change.
func (r *RNG) Intn(n int) int {
	if n <= 0 {
		return 0
	}
	return int(r.Next() % uint64(n))
}

// Duration returns a duration in [min, max), or min when max is not greater
// than min, matching the previous inline helper.
func (r *RNG) Duration(min, max time.Duration) time.Duration {
	if max <= min {
		return min
	}
	return min + time.Duration(r.Next()%uint64(max-min))
}

// AssertNoLeak fails unless the goroutine count has settled back to baseline,
// logging the settled count when it has. On timeout it dumps the goroutine
// profile and fails, which is what makes a leaked reader or reconnect loop
// diagnosable rather than just "the count was off".
func AssertNoLeak(t testing.TB, what string, baseline int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		n := runtime.NumGoroutine()
		if n <= baseline {
			t.Logf("%s: goroutines=%d (baseline %d) after teardown", what, n, baseline)
			return
		}
		if time.Now().After(deadline) {
			var b strings.Builder
			_ = pprof.Lookup("goroutine").WriteTo(&b, 1)
			t.Fatalf("%s: goroutines=%d after teardown, baseline=%d\n%s", what, n, baseline, b.String())
		}
		time.Sleep(10 * time.Millisecond)
	}
}
