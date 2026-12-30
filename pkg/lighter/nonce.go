package lighter

import (
	"errors"
	"sync"
)

const (
	// MaxNonce is the venue's absolute nonce cap (2^48 - 1).
	MaxNonce int64 = 1<<48 - 1
	// MaxBatchSize is the largest sendTxBatch a lane reserves nonces for.
	MaxBatchSize = 50
)

// LaneKey identifies one nonce lane: the venue queues transactions per API key.
type LaneKey struct {
	AccountIndex int64
	APIKeyIndex  uint8
}

// ErrNonceUnseeded is returned before the lane has been seeded with the venue's
// nextNonce.
var ErrNonceUnseeded = errors.New("lighter: nonce lane not seeded")

// ErrNonceExhausted is returned once the lane has passed the venue's nonce cap.
var ErrNonceExhausted = errors.New("lighter: nonce lane exhausted")

// NonceLane is one API key's strictly incremental nonce sequence, managed
// locally. It is safe for concurrent use: every hand-out is a distinct nonce
// and the sequence never skips.
type NonceLane struct {
	key    LaneKey
	mu     sync.Mutex
	next   int64
	seeded bool
}

func newNonceLane(key LaneKey) *NonceLane {
	return &NonceLane{key: key}
}

// Key is the (account, API key) lane of this sequence.
func (l *NonceLane) Key() LaneKey {
	return l.key
}

// Seed adopts the venue's nextNonce as the lane's next nonce. It is also the
// resync: the server value replaces the local one, forward or backward.
func (l *NonceLane) Seed(next int64) error {
	if next < 0 || next > MaxNonce {
		return invalidf("nonce %d is outside [0, %d]", next, MaxNonce)
	}
	l.mu.Lock()
	l.next = next
	l.seeded = true
	l.mu.Unlock()
	return nil
}

// Next hands out the next nonce and advances the lane by one.
func (l *NonceLane) Next() (int64, error) {
	return l.NextN(1)
}

// NextN reserves n consecutive nonces, one sendTxBatch, and returns the first.
func (l *NonceLane) NextN(n int) (int64, error) {
	if n < 1 || n > MaxBatchSize {
		return 0, invalidf("batch nonce count %d is outside [1, %d]", n, MaxBatchSize)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.seeded {
		return 0, ErrNonceUnseeded
	}
	if l.next > MaxNonce || int64(n-1) > MaxNonce-l.next {
		return 0, ErrNonceExhausted
	}
	first := l.next
	l.next += int64(n)
	return first, nil
}

// Peek returns the nonce Next would hand out without consuming it.
func (l *NonceLane) Peek() (int64, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.seeded {
		return 0, ErrNonceUnseeded
	}
	return l.next, nil
}

// IsSeeded reports whether the lane holds a nonce sequence.
func (l *NonceLane) IsSeeded() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.seeded
}
