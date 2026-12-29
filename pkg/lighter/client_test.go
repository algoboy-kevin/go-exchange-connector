package lighter

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func TestNewResolvesNetworksAndOverrides(t *testing.T) {
	c, err := New(Config{})
	if err != nil {
		t.Fatalf("New default: %v", err)
	}
	if c.BaseURL() != mainnetRESTURL || c.StreamURL() != mainnetStreamURL || c.ChainID() != MainnetChainID {
		t.Errorf("default endpoints = %s %s %d", c.BaseURL(), c.StreamURL(), c.ChainID())
	}
	if c.http.Timeout != defaultHTTPTimeout {
		t.Errorf("default timeout = %v, want %v", c.http.Timeout, defaultHTTPTimeout)
	}
	tc, err := New(Config{Network: Testnet, HTTPTimeout: 3 * time.Second})
	if err != nil {
		t.Fatalf("New testnet: %v", err)
	}
	if tc.BaseURL() != testnetRESTURL || tc.StreamURL() != testnetStreamURL || tc.ChainID() != TestnetChainID {
		t.Errorf("testnet endpoints = %s %s %d", tc.BaseURL(), tc.StreamURL(), tc.ChainID())
	}
	if tc.http.Timeout != 3*time.Second {
		t.Errorf("timeout = %v, want 3s", tc.http.Timeout)
	}
	oc, err := New(Config{
		Network:   Testnet,
		BaseURL:   "http://127.0.0.1:1234/",
		StreamURL: "ws://127.0.0.1:1234/stream/",
		HTTP:      &http.Client{Timeout: time.Second},
	})
	if err != nil {
		t.Fatalf("New overrides: %v", err)
	}
	if oc.BaseURL() != "http://127.0.0.1:1234" || oc.StreamURL() != "ws://127.0.0.1:1234/stream" {
		t.Errorf("overrides = %s %s", oc.BaseURL(), oc.StreamURL())
	}
	if _, err := New(Config{Network: "devnet"}); err == nil {
		t.Error("unknown network accepted")
	} else if _, ok := err.(*ConfigError); !ok {
		t.Errorf("unknown network error = %T, want *ConfigError", err)
	}
}

func TestNonceLaneIdentity(t *testing.T) {
	c, err := New(Config{BaseURL: "http://127.0.0.1:1"})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	a := c.NonceLane(3, 4)
	if a != c.NonceLane(3, 4) {
		t.Error("same (account, api key) returned two lanes")
	}
	if a == c.NonceLane(3, 5) || a == c.NonceLane(4, 4) {
		t.Error("distinct keys share a lane")
	}
}

func TestNextNonceSeedsAndResyncsOnly(t *testing.T) {
	var hits atomic.Int32
	var serverNonce atomic.Int64
	serverNonce.Store(722)
	var lastPath, lastQuery string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		lastPath = r.URL.Path
		lastQuery = r.URL.RawQuery
		fmt.Fprintf(w, `{"code":200,"nonce":%d}`, serverNonce.Load())
	}))
	defer srv.Close()

	c, err := New(Config{BaseURL: srv.URL})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	lane := c.NonceLane(3, 4)
	if _, err := lane.Next(); !errors.Is(err, ErrNonceUnseeded) {
		t.Fatalf("Next before seed error = %v, want ErrNonceUnseeded", err)
	}
	if hits.Load() != 0 {
		t.Fatalf("nextNonce called %d times before any seed", hits.Load())
	}

	seeded, err := c.SeedNonce(context.Background(), 3, 4)
	if err != nil {
		t.Fatalf("SeedNonce: %v", err)
	}
	if seeded != lane {
		t.Error("SeedNonce seeded a different lane than NonceLane returned")
	}
	if lastPath != "/api/v1/nextNonce" || lastQuery != "account_index=3&api_key_index=4" {
		t.Errorf("nextNonce request = %s?%s", lastPath, lastQuery)
	}
	want := int64(722)
	for i := 0; i < 10; i++ {
		nonce, err := lane.Next()
		if err != nil {
			t.Fatalf("Next: %v", err)
		}
		if nonce != want {
			t.Fatalf("Next = %d, want %d", nonce, want)
		}
		want++
	}
	if hits.Load() != 1 {
		t.Fatalf("nextNonce called %d times for one seed plus ten local nonces, want 1", hits.Load())
	}

	serverNonce.Store(800)
	if _, err := c.SeedNonce(context.Background(), 3, 4); err != nil {
		t.Fatalf("SeedNonce resync: %v", err)
	}
	if nonce, err := lane.Next(); err != nil || nonce != 800 {
		t.Errorf("Next after resync = %d (%v), want 800", nonce, err)
	}
	if hits.Load() != 2 {
		t.Errorf("nextNonce called %d times, want 2", hits.Load())
	}
}

func TestNextNonceFailureLeavesTheLaneUntouched(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(`{"code":23000,"message":"rate limit"}`))
	}))
	defer srv.Close()
	c, err := New(Config{BaseURL: srv.URL})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	lane := c.NonceLane(3, 4)
	if err := lane.Seed(10); err != nil {
		t.Fatalf("Seed: %v", err)
	}
	if _, err := c.SeedNonce(context.Background(), 3, 4); !IsRateLimited(err) {
		t.Fatalf("SeedNonce on 429 error = %v, want rate limited", err)
	}
	if nonce, err := lane.Next(); err != nil || nonce != 10 {
		t.Errorf("lane moved on a failed seed: Next = %d (%v)", nonce, err)
	}
}

func TestRESTErrorClassification(t *testing.T) {
	cases := []struct {
		name         string
		status       int
		header       map[string]string
		body         string
		wantCode     int
		wantMsg      string
		wantRetry    time.Duration
		wantRate     bool
		wantUncert   bool
		wantNonce    int64
		wantNoError  bool
		wantAPIError bool
	}{
		{name: "ok", status: 200, body: `{"code":200,"nonce":722}`, wantNonce: 722, wantNoError: true},
		{name: "429-retry-after-seconds", status: 429, header: map[string]string{"Retry-After": "7"}, body: `{"code":23000,"message":"rate limit"}`, wantCode: 23000, wantMsg: "rate limit", wantRetry: 7 * time.Second, wantRate: true, wantAPIError: true},
		{name: "429-plain-body", status: 429, body: "slow down", wantMsg: "slow down", wantRate: true, wantAPIError: true},
		{name: "500", status: 500, body: "internal error", wantMsg: "internal error", wantUncert: true, wantAPIError: true},
		{name: "503-envelope", status: 503, body: `{"code":503,"message":"overloaded"}`, wantCode: 503, wantMsg: "overloaded", wantUncert: true, wantAPIError: true},
		{name: "400-venue-code", status: 400, body: `{"code":20558,"message":"restricted jurisdiction"}`, wantCode: 20558, wantMsg: "restricted jurisdiction", wantAPIError: true},
		{name: "200-venue-rejection", status: 200, body: `{"code":23000,"message":"too many requests"}`, wantCode: 23000, wantMsg: "too many requests", wantRate: true, wantAPIError: true},
		{name: "200-unreadable", status: 200, body: `<html>oops</html>`, wantUncert: true},
		{name: "200-wrong-type", status: 200, body: `{"code":200,"nonce":"722"}`, wantUncert: true},
		{name: "200-empty", status: 200, body: ``, wantUncert: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				for k, v := range tc.header {
					w.Header().Set(k, v)
				}
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer srv.Close()
			c, err := New(Config{BaseURL: srv.URL})
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			nonce, err := c.NextNonce(context.Background(), 3, 4)
			if tc.wantNoError {
				if err != nil {
					t.Fatalf("NextNonce: %v", err)
				}
				if nonce != tc.wantNonce {
					t.Errorf("nonce = %d, want %d", nonce, tc.wantNonce)
				}
				return
			}
			if err == nil {
				t.Fatalf("NextNonce returned %d, want an error", nonce)
			}
			if IsRateLimited(err) != tc.wantRate {
				t.Errorf("IsRateLimited(%v) = %v, want %v", err, IsRateLimited(err), tc.wantRate)
			}
			if IsUncertain(err) != tc.wantUncert {
				t.Errorf("IsUncertain(%v) = %v, want %v", err, IsUncertain(err), tc.wantUncert)
			}
			var apiErr *APIError
			if !tc.wantAPIError {
				if errors.As(err, &apiErr) {
					t.Errorf("error is an *APIError (%v), want an unreadable-response error", err)
				}
				return
			}
			if !errors.As(err, &apiErr) {
				t.Fatalf("error %T is not an *APIError", err)
			}
			if apiErr.HTTPStatus != tc.status {
				t.Errorf("HTTPStatus = %d, want %d", apiErr.HTTPStatus, tc.status)
			}
			if apiErr.Code != tc.wantCode {
				t.Errorf("Code = %d, want %d", apiErr.Code, tc.wantCode)
			}
			if apiErr.Msg != tc.wantMsg {
				t.Errorf("Msg = %q, want %q", apiErr.Msg, tc.wantMsg)
			}
			if apiErr.RetryAfter != tc.wantRetry {
				t.Errorf("RetryAfter = %v, want %v", apiErr.RetryAfter, tc.wantRetry)
			}
		})
	}
}

func TestTransportAndContextFailuresAreUncertain(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	url := srv.URL
	srv.Close()
	c, err := New(Config{BaseURL: url, HTTPTimeout: 200 * time.Millisecond})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if _, err := c.NextNonce(context.Background(), 3, 4); !IsUncertain(err) || IsRateLimited(err) {
		t.Errorf("closed server error %v: uncertain %v rate limited %v", err, IsUncertain(err), IsRateLimited(err))
	}

	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))
	defer slow.Close()
	sc, err := New(Config{BaseURL: slow.URL})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := sc.NextNonce(ctx, 3, 4); !IsUncertain(err) {
		t.Errorf("cancelled context error %v: uncertain %v", err, IsUncertain(err))
	}
	deadline, cancelDeadline := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancelDeadline()
	if _, err := sc.NextNonce(deadline, 3, 4); !IsUncertain(err) {
		t.Errorf("deadline error %v: uncertain %v", err, IsUncertain(err))
	}
}

func TestPredicatesSeeThroughWrapping(t *testing.T) {
	limited := fmt.Errorf("seed: %w", &APIError{HTTPStatus: 429})
	if !IsRateLimited(limited) || IsUncertain(limited) {
		t.Errorf("wrapped 429: rate %v uncertain %v", IsRateLimited(limited), IsUncertain(limited))
	}
	uncertain := fmt.Errorf("seed: %w", &APIError{HTTPStatus: 502})
	if IsRateLimited(uncertain) || !IsUncertain(uncertain) {
		t.Errorf("wrapped 502: rate %v uncertain %v", IsRateLimited(uncertain), IsUncertain(uncertain))
	}
	rejected := fmt.Errorf("seed: %w", &ValidationError{Reason: "bad decimal"})
	if IsRateLimited(rejected) || IsUncertain(rejected) || !IsValidation(rejected) {
		t.Errorf("wrapped validation: rate %v uncertain %v validation %v", IsRateLimited(rejected), IsUncertain(rejected), IsValidation(rejected))
	}
	if IsRateLimited(nil) || IsUncertain(nil) || IsValidation(nil) {
		t.Error("nil error classified as a failure")
	}
}
