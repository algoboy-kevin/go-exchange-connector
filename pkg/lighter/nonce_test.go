package lighter

import (
	"errors"
	"sort"
	"sync"
	"testing"
)

func TestNonceLaneUnseeded(t *testing.T) {
	key := LaneKey{AccountIndex: 3, APIKeyIndex: 4}
	lane := newNonceLane(key)
	if lane.IsSeeded() {
		t.Fatal("a new lane must not be seeded")
	}
	if got := lane.Key(); got != key {
		t.Errorf("Key = %+v, want %+v", got, key)
	}
	if _, err := lane.Next(); !errors.Is(err, ErrNonceUnseeded) {
		t.Errorf("Next before seed error = %v, want ErrNonceUnseeded", err)
	}
	if _, err := lane.NextN(2); !errors.Is(err, ErrNonceUnseeded) {
		t.Errorf("NextN before seed error = %v, want ErrNonceUnseeded", err)
	}
	if _, err := lane.Peek(); !errors.Is(err, ErrNonceUnseeded) {
		t.Errorf("Peek before seed error = %v, want ErrNonceUnseeded", err)
	}
}

func TestNonceLaneStrictlyIncremental(t *testing.T) {
	lane := newNonceLane(LaneKey{AccountIndex: 3, APIKeyIndex: 4})
	if err := lane.Seed(42); err != nil {
		t.Fatalf("Seed: %v", err)
	}
	for want := int64(42); want < 52; want++ {
		if !lane.IsSeeded() {
			t.Fatal("lane lost its seed")
		}
		got, err := lane.Next()
		if err != nil {
			t.Fatalf("Next: %v", err)
		}
		if got != want {
			t.Fatalf("Next = %d, want %d", got, want)
		}
	}
	peek, err := lane.Peek()
	if err != nil || peek != 52 {
		t.Errorf("Peek = %d (%v), want 52", peek, err)
	}
}

func TestNonceLaneBatchReservesConsecutiveNonces(t *testing.T) {
	lane := newNonceLane(LaneKey{AccountIndex: 3, APIKeyIndex: 4})
	if err := lane.Seed(100); err != nil {
		t.Fatalf("Seed: %v", err)
	}
	first, err := lane.NextN(3)
	if err != nil || first != 100 {
		t.Fatalf("NextN(3) = %d (%v), want 100", first, err)
	}
	next, err := lane.Next()
	if err != nil || next != 103 {
		t.Fatalf("Next after batch = %d (%v), want 103", next, err)
	}
	full, err := lane.NextN(MaxBatchSize)
	if err != nil || full != 104 {
		t.Fatalf("NextN(%d) = %d (%v), want 104", MaxBatchSize, full, err)
	}
	if peek, err := lane.Peek(); err != nil || peek != 104+MaxBatchSize {
		t.Errorf("Peek = %d (%v), want %d", peek, err, 104+MaxBatchSize)
	}
	if _, err := lane.NextN(0); !IsValidation(err) {
		t.Errorf("NextN(0) error = %v, want ValidationError", err)
	}
	if _, err := lane.NextN(MaxBatchSize + 1); !IsValidation(err) {
		t.Errorf("NextN(%d) error = %v, want ValidationError", MaxBatchSize+1, err)
	}
}

func TestNonceLaneSeedResyncMovesBothWays(t *testing.T) {
	lane := newNonceLane(LaneKey{AccountIndex: 3, APIKeyIndex: 4})
	if err := lane.Seed(42); err != nil {
		t.Fatalf("Seed: %v", err)
	}
	if n, err := lane.Next(); err != nil || n != 42 {
		t.Fatalf("Next = %d (%v), want 42", n, err)
	}
	if err := lane.Seed(100); err != nil {
		t.Fatalf("Seed forward: %v", err)
	}
	if n, err := lane.Next(); err != nil || n != 100 {
		t.Fatalf("Next after forward resync = %d (%v), want 100", n, err)
	}
	if err := lane.Seed(50); err != nil {
		t.Fatalf("Seed backward: %v", err)
	}
	if n, err := lane.Next(); err != nil || n != 50 {
		t.Fatalf("Next after backward resync = %d (%v), want 50", n, err)
	}
	if err := lane.Seed(-1); !IsValidation(err) {
		t.Errorf("Seed(-1) error = %v, want ValidationError", err)
	}
	if err := lane.Seed(MaxNonce + 1); !IsValidation(err) {
		t.Errorf("Seed(MaxNonce+1) error = %v, want ValidationError", err)
	}
}

func TestNonceLaneExhaustsAtTheCap(t *testing.T) {
	lane := newNonceLane(LaneKey{AccountIndex: 3, APIKeyIndex: 4})
	if err := lane.Seed(MaxNonce - 1); err != nil {
		t.Fatalf("Seed: %v", err)
	}
	first, err := lane.NextN(2)
	if err != nil || first != MaxNonce-1 {
		t.Fatalf("NextN(2) = %d (%v), want %d", first, err, MaxNonce-1)
	}
	if _, err := lane.Next(); !errors.Is(err, ErrNonceExhausted) {
		t.Errorf("Next past the cap error = %v, want ErrNonceExhausted", err)
	}
	if _, err := lane.NextN(2); !errors.Is(err, ErrNonceExhausted) {
		t.Errorf("NextN past the cap error = %v, want ErrNonceExhausted", err)
	}
	if err := lane.Seed(MaxNonce - 1); err != nil {
		t.Fatalf("Seed: %v", err)
	}
	if _, err := lane.NextN(2); err != nil {
		t.Fatalf("NextN(2) at the boundary: %v", err)
	}
	if err := lane.Seed(MaxNonce); err != nil {
		t.Fatalf("Seed: %v", err)
	}
	if _, err := lane.NextN(2); !errors.Is(err, ErrNonceExhausted) {
		t.Errorf("NextN(2) with one nonce left error = %v, want ErrNonceExhausted", err)
	}
}

func TestNonceLaneConcurrentCallersNeverShareOrSkipANonce(t *testing.T) {
	const (
		workers   = 16
		perWorker = 250
		seed      = int64(1000)
	)
	lane := newNonceLane(LaneKey{AccountIndex: 3, APIKeyIndex: 4})
	if err := lane.Seed(seed); err != nil {
		t.Fatalf("Seed: %v", err)
	}
	results := make(chan int64, workers*perWorker)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for i := 0; i < perWorker; i++ {
				nonce, err := lane.Next()
				if err != nil {
					t.Errorf("Next: %v", err)
					return
				}
				results <- nonce
			}
		}()
	}
	close(start)
	wg.Wait()
	close(results)
	seen := make([]int64, 0, workers*perWorker)
	for nonce := range results {
		seen = append(seen, nonce)
	}
	if len(seen) != workers*perWorker {
		t.Fatalf("handed out %d nonces, want %d", len(seen), workers*perWorker)
	}
	sort.Slice(seen, func(i, j int) bool { return seen[i] < seen[j] })
	for i, nonce := range seen {
		if want := seed + int64(i); nonce != want {
			t.Fatalf("nonce[%d] = %d, want %d: a nonce was reused or skipped", i, nonce, want)
		}
	}
	if next, err := lane.Peek(); err != nil || next != seed+workers*perWorker {
		t.Errorf("Peek = %d (%v), want %d", next, err, seed+workers*perWorker)
	}
}

func TestNonceLaneConcurrentBatchesStayDisjoint(t *testing.T) {
	const (
		workers   = 12
		batches   = 40
		seed      = int64(500)
		batchSize = 5
	)
	lane := newNonceLane(LaneKey{AccountIndex: 3, APIKeyIndex: 4})
	if err := lane.Seed(seed); err != nil {
		t.Fatalf("Seed: %v", err)
	}
	type span struct{ first, size int64 }
	spans := make(chan span, workers*batches)
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < batches; i++ {
				first, err := lane.NextN(batchSize)
				if err != nil {
					t.Errorf("NextN: %v", err)
					return
				}
				spans <- span{first: first, size: batchSize}
			}
		}()
	}
	wg.Wait()
	close(spans)
	reserved := make([]span, 0, workers*batches)
	for s := range spans {
		reserved = append(reserved, s)
	}
	if len(reserved) != workers*batches {
		t.Fatalf("reserved %d batches, want %d", len(reserved), workers*batches)
	}
	sort.Slice(reserved, func(i, j int) bool { return reserved[i].first < reserved[j].first })
	next := seed
	for i, s := range reserved {
		if s.first != next {
			t.Fatalf("batch[%d] starts at %d, want %d: batches overlap or skip nonces", i, s.first, next)
		}
		next += s.size
	}
	if peek, err := lane.Peek(); err != nil || peek != next {
		t.Errorf("Peek = %d (%v), want %d", peek, err, next)
	}
}
