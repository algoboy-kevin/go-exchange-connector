package futures

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// ─────────────────────────────────────────────────────────────
// Fixtures and the request spy
// ─────────────────────────────────────────────────────────────

// bulkFixture reads one recorded venue payload from testdata. Provenance of
// every file is in testdata/SOURCES.md.
func bulkFixture(t *testing.T, name string) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		t.Fatalf("fixture %s: %v", name, err)
	}
	return b
}

// spyTransport answers every request with a fixed body and counts the requests
// that reached it. It is the instrument for the one-request claim: the bulk
// methods must issue ONE call for the whole universe, not one per symbol.
type spyTransport struct {
	calls  atomic.Int64
	mu     sync.Mutex
	reqs   []*http.Request
	body   []byte
	status int
	header http.Header
}

func (s *spyTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	s.calls.Add(1)
	s.mu.Lock()
	s.reqs = append(s.reqs, r.Clone(context.Background()))
	s.mu.Unlock()

	status := s.status
	if status == 0 {
		status = http.StatusOK
	}
	h := http.Header{}
	for k, v := range s.header {
		h[k] = v
	}
	if h.Get("Content-Type") == "" {
		h.Set("Content-Type", "application/json")
	}
	return &http.Response{
		StatusCode: status,
		Status:     http.StatusText(status),
		Header:     h,
		Body:       io.NopCloser(bytes.NewReader(s.body)),
		Request:    r,
	}, nil
}

// spyClient builds a Client whose HTTP client is the spy. BaseURL is a
// hostname that never resolves: every request must be answered by the spy or
// the test fails, so a hidden second request cannot slip out to the network.
func spyClient(t *testing.T, body []byte) (*Client, *spyTransport) {
	t.Helper()
	spy := &spyTransport{body: body}
	c, err := New(Config{BaseURL: "https://spy.invalid", HTTP: &http.Client{Transport: spy}})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return c, spy
}

// onlyRequest asserts exactly one request reached the spy and returns it.
func onlyRequest(t *testing.T, spy *spyTransport) *http.Request {
	t.Helper()
	if got := spy.calls.Load(); got != 1 {
		t.Fatalf("HTTP requests = %d, want 1 (the all-symbols form must be a single call)", got)
	}
	spy.mu.Lock()
	defer spy.mu.Unlock()
	return spy.reqs[0]
}

// ─────────────────────────────────────────────────────────────
// Ticker24h
// ─────────────────────────────────────────────────────────────

// TestTicker24hAllSymbols is the bulk path: no symbol, one request, every
// symbol decoded from the array form, no query parameter added.
func TestTicker24hAllSymbols(t *testing.T) {
	c, spy := spyClient(t, bulkFixture(t, "ticker24h.json"))

	got, err := c.Ticker24h(context.Background())
	if err != nil {
		t.Fatalf("Ticker24h: %v", err)
	}
	req := onlyRequest(t, spy)
	if req.Method != http.MethodGet || req.URL.Path != "/fapi/v1/ticker/24hr" {
		t.Fatalf("request = %s %s", req.Method, req.URL.Path)
	}
	if req.URL.RawQuery != "" {
		t.Fatalf("all-symbols query = %q, want none", req.URL.RawQuery)
	}
	if len(got) != 3 {
		t.Fatalf("symbols = %d, want 3", len(got))
	}
	btc := got[0]
	if btc.Symbol != "BTCUSDT" {
		t.Fatalf("symbol = %q, want BTCUSDT", btc.Symbol)
	}
	for _, f := range []struct {
		name string
		got  *string
		want string
	}{
		{"lastPrice", btc.LastPrice, "48472.60"},
		{"quoteVolume", btc.QuoteVolume, "7053964964.55"},
		{"volume", btc.Volume, "147185.723"},
		{"lastQty", btc.LastQty, "0.026"},
		{"priceChange", btc.PriceChange, "884.60"},
		{"priceChangePercent", btc.PriceChangePercent, "1.859"},
		{"weightedAvgPrice", btc.WeightedAvgPrice, "47925.61"},
		{"openPrice", btc.OpenPrice, "47588.00"},
		{"highPrice", btc.HighPrice, "48723.00"},
		{"lowPrice", btc.LowPrice, "47364.60"},
	} {
		if f.got == nil {
			t.Errorf("%s did not decode (nil)", f.name)
			continue
		}
		if *f.got != f.want {
			t.Errorf("%s = %q, want %q", f.name, *f.got, f.want)
		}
	}
	for _, f := range []struct {
		name string
		got  *int64
		want int64
	}{
		{"openTime", btc.OpenTime, 1797060360000},
		{"closeTime", btc.CloseTime, 1797146773163},
		{"firstId", btc.FirstID, 8508654956},
		{"lastId", btc.LastID, 8511896842},
		{"count", btc.Count, 3241260},
	} {
		if f.got == nil {
			t.Errorf("%s did not decode (nil)", f.name)
			continue
		}
		if *f.got != f.want {
			t.Errorf("%s = %d, want %d", f.name, *f.got, f.want)
		}
	}
}

// TestTicker24hOneSymbol is the narrowed path: the venue answers a single
// object, the caller gets a one-element slice, and only ?symbol= is sent.
func TestTicker24hOneSymbol(t *testing.T) {
	c, spy := spyClient(t, bulkFixture(t, "ticker24h_symbol.json"))

	got, err := c.Ticker24h(context.Background(), "BTCUSDT")
	if err != nil {
		t.Fatalf("Ticker24h: %v", err)
	}
	req := onlyRequest(t, spy)
	if req.URL.Path != "/fapi/v1/ticker/24hr" || req.URL.Query().Get("symbol") != "BTCUSDT" {
		t.Fatalf("request = %s?%s", req.URL.Path, req.URL.RawQuery)
	}
	if len(got) != 1 {
		t.Fatalf("elements = %d, want 1", len(got))
	}
	if got[0].Symbol != "BTCUSDT" || got[0].LastPrice == nil || *got[0].LastPrice != "48472.60" {
		t.Fatalf("single-symbol ticker = %+v", got[0])
	}
}

// ─────────────────────────────────────────────────────────────
// BookTicker
// ─────────────────────────────────────────────────────────────

// TestBookTickerAllSymbols proves the whole universe's top of book arrives in
// one request with no per-symbol loop.
func TestBookTickerAllSymbols(t *testing.T) {
	c, spy := spyClient(t, bulkFixture(t, "book_ticker.json"))

	got, err := c.BookTicker(context.Background())
	if err != nil {
		t.Fatalf("BookTicker: %v", err)
	}
	req := onlyRequest(t, spy)
	if req.URL.Path != "/fapi/v1/ticker/bookTicker" || req.URL.RawQuery != "" {
		t.Fatalf("request = %s?%s", req.URL.Path, req.URL.RawQuery)
	}
	if len(got) != 3 {
		t.Fatalf("symbols = %d, want 3", len(got))
	}
	btc := got[0]
	if btc.Symbol != "BTCUSDT" {
		t.Fatalf("symbol = %q", btc.Symbol)
	}
	for _, f := range []struct {
		name string
		got  *string
		want string
	}{
		{"bidPrice", btc.BidPrice, "48472.50"},
		{"bidQty", btc.BidQty, "2.404"},
		{"askPrice", btc.AskPrice, "48472.60"},
		{"askQty", btc.AskQty, "1.036"},
	} {
		if f.got == nil || *f.got != f.want {
			t.Errorf("%s = %v, want %q", f.name, f.got, f.want)
		}
	}
	if btc.Time == nil || *btc.Time != 1797146777007 {
		t.Errorf("time = %v, want 1797146777007", btc.Time)
	}
	if btc.LastUpdateID == nil || *btc.LastUpdateID != 12427517894661 {
		t.Errorf("lastUpdateId = %v, want 12427517894661", btc.LastUpdateID)
	}
}

// TestBookTickerOneSymbol checks the narrowed form and that the venue's
// single-object answer becomes a one-element slice.
func TestBookTickerOneSymbol(t *testing.T) {
	c, spy := spyClient(t, bulkFixture(t, "book_ticker_symbol.json"))

	got, err := c.BookTicker(context.Background(), "BTCUSDT")
	if err != nil {
		t.Fatalf("BookTicker: %v", err)
	}
	req := onlyRequest(t, spy)
	if req.URL.Path != "/fapi/v1/ticker/bookTicker" || req.URL.Query().Get("symbol") != "BTCUSDT" {
		t.Fatalf("request = %s?%s", req.URL.Path, req.URL.RawQuery)
	}
	if len(got) != 1 || got[0].Symbol != "BTCUSDT" {
		t.Fatalf("elements = %+v", got)
	}
}

// ─────────────────────────────────────────────────────────────
// PremiumIndex
// ─────────────────────────────────────────────────────────────

// TestPremiumIndexAllSymbols proves funding facts for the whole universe come
// in one request.
func TestPremiumIndexAllSymbols(t *testing.T) {
	c, spy := spyClient(t, bulkFixture(t, "premium_index.json"))

	got, err := c.PremiumIndex(context.Background())
	if err != nil {
		t.Fatalf("PremiumIndex: %v", err)
	}
	req := onlyRequest(t, spy)
	if req.URL.Path != "/fapi/v1/premiumIndex" || req.URL.RawQuery != "" {
		t.Fatalf("request = %s?%s", req.URL.Path, req.URL.RawQuery)
	}
	if len(got) != 3 {
		t.Fatalf("symbols = %d, want 3", len(got))
	}
	btc := got[0]
	if btc.Symbol != "BTCUSDT" {
		t.Fatalf("symbol = %q", btc.Symbol)
	}
	for _, f := range []struct {
		name string
		got  *string
		want string
	}{
		{"markPrice", btc.MarkPrice, "48472.61723913"},
		{"indexPrice", btc.IndexPrice, "48496.99043478"},
		{"estimatedSettlePrice", btc.EstimatedSettlePrice, "48440.40501208"},
		{"lastFundingRate", btc.LastFundingRate, "0.00000568"},
		{"interestRate", btc.InterestRate, "0.00010000"},
	} {
		if f.got == nil || *f.got != f.want {
			t.Errorf("%s = %v, want %q", f.name, f.got, f.want)
		}
	}
	if btc.NextFundingTime == nil || *btc.NextFundingTime != 1797148800000 {
		t.Errorf("nextFundingTime = %v", btc.NextFundingTime)
	}
	if btc.Time == nil || *btc.Time != 1797146776000 {
		t.Errorf("time = %v", btc.Time)
	}
}

// TestPremiumIndexOneSymbol checks the narrowed form.
func TestPremiumIndexOneSymbol(t *testing.T) {
	c, spy := spyClient(t, bulkFixture(t, "premium_index_symbol.json"))

	got, err := c.PremiumIndex(context.Background(), "BTCUSDT")
	if err != nil {
		t.Fatalf("PremiumIndex: %v", err)
	}
	req := onlyRequest(t, spy)
	if req.URL.Path != "/fapi/v1/premiumIndex" || req.URL.Query().Get("symbol") != "BTCUSDT" {
		t.Fatalf("request = %s?%s", req.URL.Path, req.URL.RawQuery)
	}
	if len(got) != 1 || got[0].MarkPrice == nil || *got[0].MarkPrice != "48472.60000000" {
		t.Fatalf("single-symbol premium index = %+v", got)
	}
}

// ─────────────────────────────────────────────────────────────
// Absence, Aster shape, errors
// ─────────────────────────────────────────────────────────────

// TestPremiumIndexAbsentFieldsStayNil is the no-zero-imputation proof: a field
// the venue left out decodes to nil, not to "" or 0, so a caller cannot mistake
// "not sent" for "zero".
func TestPremiumIndexAbsentFieldsStayNil(t *testing.T) {
	c, _ := spyClient(t, bulkFixture(t, "premium_index_partial.json"))

	got, err := c.PremiumIndex(context.Background())
	if err != nil {
		t.Fatalf("PremiumIndex: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("elements = %d, want 2", len(got))
	}
	eth := got[1]
	if eth.Symbol != "ETHUSDT" {
		t.Fatalf("symbol = %q", eth.Symbol)
	}
	if eth.EstimatedSettlePrice != nil {
		t.Errorf("estimatedSettlePrice = %q, want nil (the wire omitted it)", *eth.EstimatedSettlePrice)
	}
	if eth.LastFundingRate != nil {
		t.Errorf("lastFundingRate = %q, want nil (the wire omitted it)", *eth.LastFundingRate)
	}
	// The fields that WERE present must still decode: absence is per field.
	if eth.MarkPrice == nil || eth.IndexPrice == nil || eth.NextFundingTime == nil {
		t.Errorf("present fields lost: %+v", eth)
	}
}

// TestBulkMarketAsterShape is the Aster confirmation: Aster serves these paths
// from fapi.asterdex.com with the same JSON, so the same structs decode its
// payloads and no Aster-specific shim is needed. The key set of each recorded
// Aster payload must be covered by the struct's json tags — a key this client
// does not know would be dropped silently.
func TestBulkMarketAsterShape(t *testing.T) {
	cases := []struct {
		fixture string
		typ     reflect.Type
	}{
		{"aster_ticker24h.json", reflect.TypeOf(Ticker24h{})},
		{"aster_book_ticker.json", reflect.TypeOf(BookTicker{})},
		{"aster_premium_index.json", reflect.TypeOf(PremiumIndex{})},
	}
	for _, tc := range cases {
		t.Run(tc.fixture, func(t *testing.T) {
			tags := jsonTags(tc.typ)
			dec := json.NewDecoder(bytes.NewReader(bulkFixture(t, tc.fixture)))
			var raw []map[string]any
			if err := dec.Decode(&raw); err != nil {
				t.Fatalf("decode: %v", err)
			}
			if len(raw) == 0 {
				t.Fatal("fixture has no entries")
			}
			for _, entry := range raw {
				for k := range entry {
					if !tags[k] {
						t.Errorf("Aster key %q has no field on %s", k, tc.typ.Name())
					}
				}
			}
		})
	}

	// The recorded Aster payloads must decode into the shared types with the
	// values a consumer reads (mark, index, funding, top of book).
	c, _ := spyClient(t, bulkFixture(t, "aster_premium_index.json"))
	prem, err := c.PremiumIndex(context.Background())
	if err != nil {
		t.Fatalf("PremiumIndex(aster fixture): %v", err)
	}
	if len(prem) != 2 || prem[0].MarkPrice == nil || prem[0].LastFundingRate == nil || prem[0].NextFundingTime == nil {
		t.Fatalf("aster premium index = %+v", prem)
	}

	c, _ = spyClient(t, bulkFixture(t, "aster_book_ticker.json"))
	book, err := c.BookTicker(context.Background())
	if err != nil {
		t.Fatalf("BookTicker(aster fixture): %v", err)
	}
	if len(book) != 2 || book[0].BidPrice == nil || book[0].AskPrice == nil || book[0].LastUpdateID == nil {
		t.Fatalf("aster book ticker = %+v", book)
	}

	c, _ = spyClient(t, bulkFixture(t, "aster_ticker24h.json"))
	tick, err := c.Ticker24h(context.Background())
	if err != nil {
		t.Fatalf("Ticker24h(aster fixture): %v", err)
	}
	if len(tick) != 2 || tick[0].LastPrice == nil || tick[0].QuoteVolume == nil {
		t.Fatalf("aster ticker = %+v", tick)
	}
}

// jsonTags returns the JSON tag names of a struct type as a set.
func jsonTags(typ reflect.Type) map[string]bool {
	out := map[string]bool{}
	for i := 0; i < typ.NumField(); i++ {
		name, _, _ := strings.Cut(typ.Field(i).Tag.Get("json"), ",")
		if name != "" && name != "-" {
			out[name] = true
		}
	}
	return out
}

// TestBulkMarketRateLimitRetryAfter drives 429 and 418 through a real request
// and asserts the venue's Retry-After reaches the caller as a duration.
func TestBulkMarketRateLimitRetryAfter(t *testing.T) {
	cases := []struct {
		name       string
		status     int
		body       string
		retryAfter string
		want       time.Duration
	}{
		{"429 seconds", 429, `{"code":-1003,"msg":"Too many requests."}`, "3", 3 * time.Second},
		{"418 seconds", 418, `{"code":-1003,"msg":"I'm teapot. Please try again later."}`, "5", 5 * time.Second},
		{"429 no header", 429, `{"code":-1003,"msg":"Too many requests."}`, "", 0},
		{"429 garbage header", 429, `{"code":-1003,"msg":"Too many requests."}`, "soon", 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c, spy := spyClient(t, []byte(tc.body))
			spy.status = tc.status
			spy.header = http.Header{"Retry-After": []string{tc.retryAfter}}

			_, err := c.Ticker24h(context.Background())
			if err == nil {
				t.Fatal("expected an error")
			}
			if !IsRateLimited(err) {
				t.Errorf("IsRateLimited = false for HTTP %d: %v", tc.status, err)
			}
			var ae *APIError
			if !errors.As(err, &ae) {
				t.Fatalf("error is not *APIError: %T", err)
			}
			if ae.HTTPStatus != tc.status {
				t.Errorf("HTTPStatus = %d, want %d", ae.HTTPStatus, tc.status)
			}
			if ae.RetryAfter != tc.want {
				t.Errorf("RetryAfter = %v, want %v", ae.RetryAfter, tc.want)
			}
			if got := spy.calls.Load(); got != 1 {
				t.Errorf("requests = %d, want 1 (no retry inside the client)", got)
			}
		})
	}
}

// TestBulkMarketRetryAfterHTTPDate covers the other legal Retry-After form.
func TestBulkMarketRetryAfterHTTPDate(t *testing.T) {
	c, spy := spyClient(t, []byte(`{"code":-1003,"msg":"Too many requests."}`))
	spy.status = http.StatusTooManyRequests
	spy.header = http.Header{"Retry-After": []string{time.Now().Add(30 * time.Second).UTC().Format(http.TimeFormat)}}

	_, err := c.Ticker24h(context.Background())
	var ae *APIError
	if !errors.As(err, &ae) {
		t.Fatalf("error is not *APIError: %T (%v)", err, err)
	}
	if ae.RetryAfter < 25*time.Second || ae.RetryAfter > 30*time.Second {
		t.Fatalf("RetryAfter = %v, want ~30s", ae.RetryAfter)
	}
}

// TestBulkMarketSymbolsRejected covers the arguments these endpoints cannot
// take: more than one symbol is a local validation error and nothing is sent.
func TestBulkMarketSymbolsRejected(t *testing.T) {
	methods := map[string]func(*Client) error{
		"ticker24h":  func(c *Client) error { _, err := c.Ticker24h(context.Background(), "BTCUSDT", "ETHUSDT"); return err },
		"bookTicker": func(c *Client) error { _, err := c.BookTicker(context.Background(), "BTCUSDT", "ETHUSDT"); return err },
		"premiumIndex": func(c *Client) error {
			_, err := c.PremiumIndex(context.Background(), "BTCUSDT", "ETHUSDT")
			return err
		},
	}
	for name, call := range methods {
		t.Run(name, func(t *testing.T) {
			c, spy := spyClient(t, []byte(`[]`))
			err := call(c)
			if err == nil {
				t.Fatal("expected a validation error for two symbols")
			}
			if !IsValidation(err) {
				t.Fatalf("IsValidation = false: %v", err)
			}
			if got := spy.calls.Load(); got != 0 {
				t.Fatalf("requests = %d, want 0 (nothing may be sent for a bad argument)", got)
			}
		})
	}
}

// TestBulkMarketBadSymbolRejected checks a symbol that cannot be encoded is
// refused locally rather than sent.
func TestBulkMarketBadSymbolRejected(t *testing.T) {
	for _, symbol := range []string{"", "BTC USDT", "BTC&USDT", "BTC?USDT"} {
		c, spy := spyClient(t, []byte(`[]`))
		_, err := c.Ticker24h(context.Background(), symbol)
		if err == nil {
			t.Fatalf("symbol %q was accepted", symbol)
		}
		if !IsValidation(err) {
			t.Fatalf("symbol %q: IsValidation = false: %v", symbol, err)
		}
		if got := spy.calls.Load(); got != 0 {
			t.Fatalf("symbol %q: requests = %d, want 0", symbol, got)
		}
	}
}
