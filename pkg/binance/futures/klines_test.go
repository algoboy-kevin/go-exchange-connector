package futures

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"
)

// TestKlinesDecodesLiveAsterFixtures decodes the two captures recorded from
// fapi.asterdex.com (BTCUSDT and TSLAUSDT, 1d, limit 3) and pins the request
// the shared client builds for them.
func TestKlinesDecodesLiveAsterFixtures(t *testing.T) {
	cases := []struct {
		fixture string
		symbol  string
		want    Kline
	}{
		{
			fixture: "aster_klines_btcusdt.json",
			symbol:  "BTCUSDT",
			want: Kline{
				OpenTime:      1798243200000,
				Open:          "49871.3",
				High:          "50123.8",
				Low:           "48647.3",
				Close:         "49319.0",
				Volume:        "6481.691",
				CloseTime:     1798329599999,
				QuoteVolume:   "319427663.0772",
				Trades:        38661,
				TakerBuyBase:  "3229.048",
				TakerBuyQuote: "159120194.0830",
				Ignore:        "0",
			},
		},
		{
			fixture: "aster_klines_tslausdt.json",
			symbol:  "TSLAUSDT",
			want: Kline{
				OpenTime:      1798243200000,
				Open:          "392.330000",
				High:          "393.310000",
				Low:           "391.720000",
				Close:         "392.850000",
				Volume:        "546.47",
				CloseTime:     1798329599999,
				QuoteVolume:   "214546.84040000",
				Trades:        1122,
				TakerBuyBase:  "273.19",
				TakerBuyQuote: "107273.88230000",
				Ignore:        "0",
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.symbol, func(t *testing.T) {
			c, spy := spyClient(t, bulkFixture(t, tc.fixture))

			got, err := c.Klines(context.Background(), KlinesRequest{
				Symbol: tc.symbol, Interval: Interval1d, Limit: 3,
			})
			if err != nil {
				t.Fatalf("Klines: %v", err)
			}
			req := onlyRequest(t, spy)
			if req.Method != http.MethodGet || req.URL.Path != "/fapi/v1/klines" {
				t.Fatalf("request = %s %s, want GET /fapi/v1/klines", req.Method, req.URL.Path)
			}
			if q := req.URL.RawQuery; q != "symbol="+tc.symbol+"&interval=1d&limit=3" {
				t.Fatalf("query = %q, want symbol, interval and limit only", q)
			}
			if len(got) != 3 {
				t.Fatalf("bars = %d, want 3", len(got))
			}
			if got[0] != tc.want {
				t.Errorf("bar 0 = %+v, want %+v", got[0], tc.want)
			}
			if got[2].OpenTime != 1798416000000 {
				t.Errorf("bar 2 openTime = %d, want 1798416000000", got[2].OpenTime)
			}
		})
	}
}

// TestKlinesWindowQuery pins the parameter order and that a bounded window
// sends startTime and endTime while an open window omits them.
func TestKlinesWindowQuery(t *testing.T) {
	cases := []struct {
		name  string
		req   KlinesRequest
		query string
	}{
		{
			name: "start and end and limit",
			req: KlinesRequest{
				Symbol: "BTCUSDT", Interval: Interval1d,
				StartMs: 1798243200000, EndMs: 1798502399999, Limit: 500,
			},
			query: "symbol=BTCUSDT&interval=1d&startTime=1798243200000&endTime=1798502399999&limit=500",
		},
		{
			name: "start only leaves limit to the venue default",
			req: KlinesRequest{
				Symbol: "BTCUSDT", Interval: Interval1d, StartMs: 1798243200000,
			},
			query: "symbol=BTCUSDT&interval=1d&startTime=1798243200000",
		},
		{
			name: "end with limit sends no start",
			req: KlinesRequest{
				Symbol: "TSLAUSDT", Interval: Interval1M, EndMs: 1798502399999, Limit: 1,
			},
			query: "symbol=TSLAUSDT&interval=1M&endTime=1798502399999&limit=1",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c, spy := spyClient(t, []byte(`[]`))

			if _, err := c.Klines(context.Background(), tc.req); err != nil {
				t.Fatalf("Klines: %v", err)
			}
			req := onlyRequest(t, spy)
			if got := req.URL.RawQuery; got != tc.query {
				t.Fatalf("query = %q, want %q", got, tc.query)
			}
		})
	}
}

// TestKlinesStaysPublicUnderAnAPIPrefix checks the route is the literal
// /fapi/v1/klines even on a client configured for Aster's signed v3 prefix, and
// that the request carries no signature parameters.
func TestKlinesStaysPublicUnderAnAPIPrefix(t *testing.T) {
	spy := &spyTransport{body: bulkFixture(t, "aster_klines_btcusdt.json")}
	c, err := New(Config{
		BaseURL: "https://spy.invalid", APIKey: "TESTKEY", APISecret: testSecret,
		APIPrefix: "/fapi/v3", HTTP: &http.Client{Transport: spy},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	if _, err := c.Klines(context.Background(), KlinesRequest{Symbol: "BTCUSDT", Interval: Interval1d, Limit: 3}); err != nil {
		t.Fatalf("Klines: %v", err)
	}
	req := onlyRequest(t, spy)
	if req.URL.Path != "/fapi/v1/klines" {
		t.Errorf("path = %s, want the literal public /fapi/v1/klines", req.URL.Path)
	}
	for _, banned := range []string{"signature=", "timestamp=", "recvWindow=", "nonce=", "signer="} {
		if strings.Contains(req.URL.RawQuery, banned) {
			t.Errorf("query carries %s: %q", banned, req.URL.RawQuery)
		}
	}
}

// TestKlinesRejectsInvalidRequests covers every argument the client refuses
// before a request: nothing reaches the venue.
func TestKlinesRejectsInvalidRequests(t *testing.T) {
	cases := []struct {
		name string
		req  KlinesRequest
	}{
		{"empty symbol", KlinesRequest{Interval: Interval1d, Limit: 3}},
		{"symbol with a space", KlinesRequest{Symbol: "BTC USDT", Interval: Interval1d, Limit: 3}},
		{"symbol with an ampersand", KlinesRequest{Symbol: "BTC&USDT", Interval: Interval1d, Limit: 3}},
		{"empty interval", KlinesRequest{Symbol: "BTCUSDT", Limit: 3}},
		{"second interval", KlinesRequest{Symbol: "BTCUSDT", Interval: "1s", Limit: 3}},
		{"unknown interval", KlinesRequest{Symbol: "BTCUSDT", Interval: "2d", Limit: 3}},
		{"negative limit", KlinesRequest{Symbol: "BTCUSDT", Interval: Interval1d, Limit: -1}},
		{"limit above the venue max", KlinesRequest{Symbol: "BTCUSDT", Interval: Interval1d, Limit: KlinesMaxLimit + 1}},
		{"negative start", KlinesRequest{Symbol: "BTCUSDT", Interval: Interval1d, StartMs: -1}},
		{"negative end", KlinesRequest{Symbol: "BTCUSDT", Interval: Interval1d, EndMs: -1, Limit: 3}},
		{"inverted window", KlinesRequest{Symbol: "BTCUSDT", Interval: Interval1d, StartMs: 2000, EndMs: 1000}},
		{"no limit and no start", KlinesRequest{Symbol: "BTCUSDT", Interval: Interval1d}},
		{"end only", KlinesRequest{Symbol: "BTCUSDT", Interval: Interval1d, EndMs: 1000}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c, spy := spyClient(t, []byte(`[]`))

			_, err := c.Klines(context.Background(), tc.req)
			if err == nil {
				t.Fatal("expected a validation error")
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

// TestKlinesWeightBands pins the weights observed live on Aster (S3): the
// X-MBX-USED-WEIGHT-1M delta was 1 for limit 3 and 99, 2 for 100, 120 and 499,
// 5 for 500, and Binance documents 10 above 1000.
func TestKlinesWeightBands(t *testing.T) {
	cases := []struct {
		limit int
		want  int
	}{
		{0, 5},
		{-1, 0},
		{1, 1},
		{3, 1},
		{99, 1},
		{100, 2},
		{120, 2},
		{499, 2},
		{500, 5},
		{1000, 5},
		{1001, 10},
		{1500, 10},
		{1501, 0},
	}
	for _, tc := range cases {
		if got := KlinesWeight(tc.limit); got != tc.want {
			t.Errorf("KlinesWeight(%d) = %d, want %d", tc.limit, got, tc.want)
		}
	}
}

// TestKlinesChargesTheUsedWeightHeader checks the response's
// X-MBX-USED-WEIGHT-1M lands in the shared per-venue budget Usage reports.
func TestKlinesChargesTheUsedWeightHeader(t *testing.T) {
	c, spy := spyClient(t, bulkFixture(t, "aster_klines_btcusdt.json"))
	spy.header = http.Header{"X-Mbx-Used-Weight-1m": []string{"2"}}

	if _, err := c.Klines(context.Background(), KlinesRequest{Symbol: "BTCUSDT", Interval: Interval1d, Limit: 3}); err != nil {
		t.Fatalf("Klines: %v", err)
	}
	if got := c.Usage().UsedWeight1M; got != 2 {
		t.Errorf("Usage().UsedWeight1M = %d, want 2 from the response header", got)
	}
}

// TestKlinesRateLimitReturnsTypedError drives 429 and 418 through a real
// request and asserts the caller gets the typed rate-limit error.
func TestKlinesRateLimitReturnsTypedError(t *testing.T) {
	cases := []struct {
		name       string
		status     int
		body       string
		retryAfter string
		want       time.Duration
	}{
		{"429", http.StatusTooManyRequests, `{"code":-1003,"msg":"Too many requests."}`, "3", 3 * time.Second},
		{"418", http.StatusTeapot, `{"code":-1003,"msg":"I'm teapot. Please try again later."}`, "5", 5 * time.Second},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c, spy := spyClient(t, []byte(tc.body))
			spy.status = tc.status
			spy.header = http.Header{"Retry-After": []string{tc.retryAfter}}

			_, err := c.Klines(context.Background(), KlinesRequest{Symbol: "BTCUSDT", Interval: Interval1d, Limit: 3})
			if err == nil {
				t.Fatal("expected an error")
			}
			if !IsRateLimited(err) {
				t.Fatalf("IsRateLimited = false for HTTP %d: %v", tc.status, err)
			}
			var ae *APIError
			if !errors.As(err, &ae) {
				t.Fatalf("error is not *APIError: %T", err)
			}
			if ae.HTTPStatus != tc.status || ae.RetryAfter != tc.want {
				t.Errorf("APIError = %+v, want HTTP %d with RetryAfter %v", ae, tc.status, tc.want)
			}
			if got := spy.calls.Load(); got != 1 {
				t.Errorf("requests = %d, want 1 (no retry inside the client)", got)
			}
		})
	}
}

// TestKlinesRejectsMalformedRows proves the decode is strict: a row of the
// wrong width or a column of the wrong JSON type fails rather than guessing.
func TestKlinesRejectsMalformedRows(t *testing.T) {
	cases := []struct {
		name string
		body string
	}{
		{"eleven columns", `[[1798243200000,"49871.3","50123.8","48647.3","49319.0","6481.691",1798329599999,"319427663.0772",38661,"3229.048","159120194.0830"]]`},
		{"thirteen columns", `[[1798243200000,"49871.3","50123.8","48647.3","49319.0","6481.691",1798329599999,"319427663.0772",38661,"3229.048","159120194.0830","0","extra"]]`},
		{"close as a number", `[[1798243200000,"49871.3","50123.8","48647.3",49319.0,"6481.691",1798329599999,"319427663.0772",38661,"3229.048","159120194.0830","0"]]`},
		{"openTime as a string", `[["1798243200000","49871.3","50123.8","48647.3","49319.0","6481.691",1798329599999,"319427663.0772",38661,"3229.048","159120194.0830","0"]]`},
		{"trades as a decimal", `[[1798243200000,"49871.3","50123.8","48647.3","49319.0","6481.691",1798329599999,"319427663.0772",38661.5,"3229.048","159120194.0830","0"]]`},
		{"object instead of an array", `{"code":-1120,"msg":"Invalid interval."}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c, _ := spyClient(t, []byte(tc.body))

			if _, err := c.Klines(context.Background(), KlinesRequest{Symbol: "BTCUSDT", Interval: Interval1d, Limit: 3}); err == nil {
				t.Fatal("expected a decode error")
			}
		})
	}
}

// TestKlinesEmptyArray is the no-bars answer: an empty slice and no error.
func TestKlinesEmptyArray(t *testing.T) {
	c, _ := spyClient(t, []byte(`[]`))

	got, err := c.Klines(context.Background(), KlinesRequest{Symbol: "BTCUSDT", Interval: Interval1d, Limit: 3})
	if err != nil {
		t.Fatalf("Klines: %v", err)
	}
	if len(got) != 0 {
		t.Fatalf("bars = %d, want 0", len(got))
	}
}
