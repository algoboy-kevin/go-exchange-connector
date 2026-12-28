package futures

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"
)

// TestFundingRateHistoryDecodesLiveAsterFixture decodes the recorded
// fapi.asterdex.com capture (BTCUSDT, limit 3) and pins the request the shared
// client builds for it.
func TestFundingRateHistoryDecodesLiveAsterFixture(t *testing.T) {
	c, spy := spyClient(t, bulkFixture(t, "aster_funding_rate_btcusdt.json"))

	got, err := c.FundingRateHistory(context.Background(), FundingRateHistoryRequest{Symbol: "BTCUSDT", Limit: 3})
	if err != nil {
		t.Fatalf("FundingRateHistory: %v", err)
	}
	req := onlyRequest(t, spy)
	if req.Method != http.MethodGet || req.URL.Path != "/fapi/v1/fundingRate" {
		t.Fatalf("request = %s %s, want GET /fapi/v1/fundingRate", req.Method, req.URL.Path)
	}
	if q := req.URL.RawQuery; q != "symbol=BTCUSDT&limit=3" {
		t.Fatalf("query = %q, want symbol and limit only", q)
	}
	want := []FundingRate{
		{Symbol: "BTCUSDT", FundingTime: 1798387200000, FundingRate: "-0.00002792"},
		{Symbol: "BTCUSDT", FundingTime: 1798416000001, FundingRate: "0.00003200"},
		{Symbol: "BTCUSDT", FundingTime: 1798444800000, FundingRate: "0.00002491"},
	}
	if len(got) != len(want) {
		t.Fatalf("rows = %d, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("row %d = %+v, want %+v", i, got[i], want[i])
		}
	}
}

// TestFundingRateHistoryWindowQuery pins the parameter order and that an open
// bound is omitted.
func TestFundingRateHistoryWindowQuery(t *testing.T) {
	cases := []struct {
		name  string
		req   FundingRateHistoryRequest
		query string
	}{
		{
			name:  "start and end and limit",
			req:   FundingRateHistoryRequest{Symbol: "BTCUSDT", StartMs: 1798387200000, EndMs: 1798416000001, Limit: 2},
			query: "symbol=BTCUSDT&startTime=1798387200000&endTime=1798416000001&limit=2",
		},
		{
			name:  "start only",
			req:   FundingRateHistoryRequest{Symbol: "BTCUSDT", StartMs: 1798387200000},
			query: "symbol=BTCUSDT&startTime=1798387200000",
		},
		{
			name:  "bare symbol leaves the venue default page",
			req:   FundingRateHistoryRequest{Symbol: "BTCUSDT"},
			query: "symbol=BTCUSDT",
		},
		{
			name:  "end with the venue maximum limit",
			req:   FundingRateHistoryRequest{Symbol: "ETHUSDT", EndMs: 1798502399999, Limit: FundingRateHistoryMaxLimit},
			query: "symbol=ETHUSDT&endTime=1798502399999&limit=1000",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c, spy := spyClient(t, []byte(`[]`))

			if _, err := c.FundingRateHistory(context.Background(), tc.req); err != nil {
				t.Fatalf("FundingRateHistory: %v", err)
			}
			req := onlyRequest(t, spy)
			if got := req.URL.RawQuery; got != tc.query {
				t.Fatalf("query = %q, want %q", got, tc.query)
			}
		})
	}
}

// TestFundingRateHistoryStaysPublicUnderAnAPIPrefix checks the route is the
// literal /fapi/v1/fundingRate on a client configured for Aster's signed v3
// prefix, with no signature parameters.
func TestFundingRateHistoryStaysPublicUnderAnAPIPrefix(t *testing.T) {
	spy := &spyTransport{body: bulkFixture(t, "aster_funding_rate_btcusdt.json")}
	c, err := New(Config{
		BaseURL: "https://spy.invalid", APIKey: "TESTKEY", APISecret: testSecret,
		APIPrefix: "/fapi/v3", HTTP: &http.Client{Transport: spy},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	if _, err := c.FundingRateHistory(context.Background(), FundingRateHistoryRequest{Symbol: "BTCUSDT", Limit: 3}); err != nil {
		t.Fatalf("FundingRateHistory: %v", err)
	}
	req := onlyRequest(t, spy)
	if req.URL.Path != "/fapi/v1/fundingRate" {
		t.Errorf("path = %s, want the literal public /fapi/v1/fundingRate", req.URL.Path)
	}
	for _, banned := range []string{"signature=", "timestamp=", "recvWindow=", "nonce=", "signer="} {
		if strings.Contains(req.URL.RawQuery, banned) {
			t.Errorf("query carries %s: %q", banned, req.URL.RawQuery)
		}
	}
}

// TestFundingRateHistoryRejectsInvalidRequests covers every argument the client
// refuses before a request: nothing reaches the venue.
func TestFundingRateHistoryRejectsInvalidRequests(t *testing.T) {
	cases := []struct {
		name string
		req  FundingRateHistoryRequest
	}{
		{"empty symbol", FundingRateHistoryRequest{Limit: 3}},
		{"symbol with a space", FundingRateHistoryRequest{Symbol: "BTC USDT", Limit: 3}},
		{"symbol with an ampersand", FundingRateHistoryRequest{Symbol: "BTC&USDT", Limit: 3}},
		{"negative limit", FundingRateHistoryRequest{Symbol: "BTCUSDT", Limit: -1}},
		{"limit above the venue max", FundingRateHistoryRequest{Symbol: "BTCUSDT", Limit: FundingRateHistoryMaxLimit + 1}},
		{"negative start", FundingRateHistoryRequest{Symbol: "BTCUSDT", StartMs: -1}},
		{"negative end", FundingRateHistoryRequest{Symbol: "BTCUSDT", EndMs: -1, Limit: 3}},
		{"inverted window", FundingRateHistoryRequest{Symbol: "BTCUSDT", StartMs: 2000, EndMs: 1000}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c, spy := spyClient(t, []byte(`[]`))

			_, err := c.FundingRateHistory(context.Background(), tc.req)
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

// TestFundingRateHistoryRefusesMalformedRows proves the decode is strict: a row
// that is not exactly symbol, fundingTime (JSON integer) and fundingRate (a
// finite decimal JSON string) fails rather than reading as zero or "".
func TestFundingRateHistoryRefusesMalformedRows(t *testing.T) {
	cases := []struct {
		name string
		body string
	}{
		{"fundingRate as a number", `[{"symbol":"BTCUSDT","fundingTime":1798387200000,"fundingRate":-0.00002792}]`},
		{"fundingRate NaN", `[{"symbol":"BTCUSDT","fundingTime":1798387200000,"fundingRate":"NaN"}]`},
		{"fundingRate Inf", `[{"symbol":"BTCUSDT","fundingTime":1798387200000,"fundingRate":"Inf"}]`},
		{"fundingRate +Infinity", `[{"symbol":"BTCUSDT","fundingTime":1798387200000,"fundingRate":"+Infinity"}]`},
		{"fundingRate overflow", `[{"symbol":"BTCUSDT","fundingTime":1798387200000,"fundingRate":"1e400"}]`},
		{"fundingRate hex float", `[{"symbol":"BTCUSDT","fundingTime":1798387200000,"fundingRate":"0x1p-2"}]`},
		{"fundingRate empty string", `[{"symbol":"BTCUSDT","fundingTime":1798387200000,"fundingRate":""}]`},
		{"fundingRate not a number", `[{"symbol":"BTCUSDT","fundingTime":1798387200000,"fundingRate":"abc"}]`},
		{"fundingRate missing", `[{"symbol":"BTCUSDT","fundingTime":1798387200000}]`},
		{"fundingTime as a string", `[{"symbol":"BTCUSDT","fundingTime":"1798387200000","fundingRate":"0.0001"}]`},
		{"fundingTime as a decimal", `[{"symbol":"BTCUSDT","fundingTime":1798387200000.5,"fundingRate":"0.0001"}]`},
		{"fundingTime missing", `[{"symbol":"BTCUSDT","fundingRate":"0.0001"}]`},
		{"symbol missing", `[{"fundingTime":1798387200000,"fundingRate":"0.0001"}]`},
		{"symbol as a number", `[{"symbol":123,"fundingTime":1798387200000,"fundingRate":"0.0001"}]`},
		{"unknown key", `[{"symbol":"BTCUSDT","fundingTime":1798387200000,"fundingRate":"0.0001","extra":1}]`},
		{"wrong-case key", `[{"Symbol":"BTCUSDT","FundingTime":1798387200000,"FundingRate":"0.0001"}]`},
		{"null row", `[null]`},
		{"null body", `null`},
		{"object that is no error envelope", `{"foo":"bar"}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c, _ := spyClient(t, []byte(tc.body))

			if _, err := c.FundingRateHistory(context.Background(), FundingRateHistoryRequest{Symbol: "BTCUSDT", Limit: 3}); err == nil {
				t.Fatal("expected a decode error")
			}
		})
	}
}

// TestFundingRateHistoryEmptyArray is the unknown-symbol answer: an empty slice
// and no error.
func TestFundingRateHistoryEmptyArray(t *testing.T) {
	c, _ := spyClient(t, []byte(`[]`))

	got, err := c.FundingRateHistory(context.Background(), FundingRateHistoryRequest{Symbol: "NOSUCHSYMBOL"})
	if err != nil {
		t.Fatalf("FundingRateHistory: %v", err)
	}
	if len(got) != 0 {
		t.Fatalf("rows = %d, want 0", len(got))
	}
}

// TestFundingRateHistoryAsterErrorEnvelopeOnHTTP200 drives the recorded HTTP-200
// error envelope (the limit > 1000 answer) and a Binance-shaped error object on
// 200: each is a typed venue error, not an empty result.
func TestFundingRateHistoryAsterErrorEnvelopeOnHTTP200(t *testing.T) {
	t.Run("aster envelope", func(t *testing.T) {
		c, spy := spyClient(t, bulkFixture(t, "aster_funding_rate_limit_error.json"))

		_, err := c.FundingRateHistory(context.Background(), FundingRateHistoryRequest{Symbol: "BTCUSDT", Limit: 3})
		if err == nil {
			t.Fatal("expected a venue error, not an empty result")
		}
		var apiErr *APIError
		if !errors.As(err, &apiErr) {
			t.Fatalf("error is not *APIError: %T", err)
		}
		if apiErr.HTTPStatus != http.StatusOK || apiErr.Code != 2 || apiErr.Msg != "limit can not greater than 1000" {
			t.Errorf("APIError = %+v, want HTTP 200, code 2, the envelope message", apiErr)
		}
		if IsRateLimited(err) || IsValidation(err) {
			t.Errorf("envelope classified as rate limited or validation: %v", err)
		}
		if got := spy.calls.Load(); got != 1 {
			t.Errorf("requests = %d, want 1", got)
		}
	})
	t.Run("binance error object", func(t *testing.T) {
		c, _ := spyClient(t, []byte(`{"code":-1121,"msg":"Invalid symbol."}`))

		_, err := c.FundingRateHistory(context.Background(), FundingRateHistoryRequest{Symbol: "BTCUSDT", Limit: 3})
		var apiErr *APIError
		if !errors.As(err, &apiErr) {
			t.Fatalf("error is not *APIError: %v", err)
		}
		if apiErr.HTTPStatus != http.StatusOK || apiErr.Code != -1121 || apiErr.Msg != "Invalid symbol." {
			t.Errorf("APIError = %+v, want HTTP 200, code -1121", apiErr)
		}
	})
}

// TestFundingRateHistoryChargesConstantWeight checks the documented constant is
// charged when the response carries no X-MBX-USED-WEIGHT-1M header, and that a
// header, when a venue sends one, stays the budget of record.
func TestFundingRateHistoryChargesConstantWeight(t *testing.T) {
	if FundingRateHistoryWeight != 1 {
		t.Fatalf("FundingRateHistoryWeight = %d, want the S4 constant 1", FundingRateHistoryWeight)
	}
	t.Run("no header charges one per call", func(t *testing.T) {
		c, _ := spyClient(t, []byte(`[]`))

		for i := 1; i <= 2; i++ {
			if _, err := c.FundingRateHistory(context.Background(), FundingRateHistoryRequest{Symbol: "BTCUSDT", Limit: 3}); err != nil {
				t.Fatalf("FundingRateHistory: %v", err)
			}
			if got := c.Usage().UsedWeight1M; got != int64(i*FundingRateHistoryWeight) {
				t.Fatalf("call %d: Usage().UsedWeight1M = %d, want %d", i, got, i*FundingRateHistoryWeight)
			}
		}
	})
	t.Run("header present is not double charged", func(t *testing.T) {
		c, spy := spyClient(t, []byte(`[]`))
		spy.header = http.Header{"X-Mbx-Used-Weight-1m": []string{"7"}}

		if _, err := c.FundingRateHistory(context.Background(), FundingRateHistoryRequest{Symbol: "BTCUSDT", Limit: 3}); err != nil {
			t.Fatalf("FundingRateHistory: %v", err)
		}
		if got := c.Usage().UsedWeight1M; got != 7 {
			t.Errorf("Usage().UsedWeight1M = %d, want the header's 7", got)
		}
	})
}

// TestFundingRateHistoryRateLimitReturnsTypedError drives 429 and 418 through a
// real request and asserts the caller gets the typed rate-limit error.
func TestFundingRateHistoryRateLimitReturnsTypedError(t *testing.T) {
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

			_, err := c.FundingRateHistory(context.Background(), FundingRateHistoryRequest{Symbol: "BTCUSDT", Limit: 3})
			if err == nil {
				t.Fatal("expected an error")
			}
			if !IsRateLimited(err) {
				t.Fatalf("IsRateLimited = false for HTTP %d: %v", tc.status, err)
			}
			var apiErr *APIError
			if !errors.As(err, &apiErr) {
				t.Fatalf("error is not *APIError: %T", err)
			}
			if apiErr.HTTPStatus != tc.status || apiErr.RetryAfter != tc.want {
				t.Errorf("APIError = %+v, want HTTP %d with RetryAfter %v", apiErr, tc.status, tc.want)
			}
			if got := spy.calls.Load(); got != 1 {
				t.Errorf("requests = %d, want 1 (no retry inside the client)", got)
			}
		})
	}
}

// TestNextFundingRateStartMs pins the forward-pagination arithmetic: a full page
// pages from the last fundingTime plus one, a short page ends.
func TestNextFundingRateStartMs(t *testing.T) {
	page := []FundingRate{
		{FundingTime: 1798387200000},
		{FundingTime: 1798416000001},
		{FundingTime: 1798444800000},
	}
	cases := []struct {
		name      string
		rows      []FundingRate
		limit     int
		wantStart int64
		wantMore  bool
	}{
		{"full page", page, 3, 1798444800001, true},
		{"short page", page[:2], 3, 0, false},
		{"empty page", nil, 3, 0, false},
		{"limit 0 uses the venue default of 100 and is full", make([]FundingRate, FundingRateHistoryDefaultLimit), 0, 1, true},
		{"limit 0 uses the venue default of 100 and is short", make([]FundingRate, FundingRateHistoryDefaultLimit-1), 0, 0, false},
		{"single-row page", page[:1], 1, 1798387200001, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			start, more := NextFundingRateStartMs(tc.rows, tc.limit)
			if start != tc.wantStart || more != tc.wantMore {
				t.Errorf("NextFundingRateStartMs = (%d, %t), want (%d, %t)", start, more, tc.wantStart, tc.wantMore)
			}
		})
	}
}

// TestFundingRateHistoryPagesForwardWithNextStart checks the helper's StartMs
// reaches the venue as the next page's startTime, one millisecond past the last
// row so the inclusive bound neither repeats nor skips a settlement.
func TestFundingRateHistoryPagesForwardWithNextStart(t *testing.T) {
	c, spy := spyClient(t, bulkFixture(t, "aster_funding_rate_btcusdt.json"))
	first, err := c.FundingRateHistory(context.Background(), FundingRateHistoryRequest{Symbol: "BTCUSDT", Limit: 3})
	if err != nil {
		t.Fatalf("first page: %v", err)
	}
	next, more := NextFundingRateStartMs(first, 3)
	if !more {
		t.Fatal("full page reported no next page")
	}

	spy.body = []byte(`[]`)
	if _, err := c.FundingRateHistory(context.Background(), FundingRateHistoryRequest{Symbol: "BTCUSDT", StartMs: next, Limit: 3}); err != nil {
		t.Fatalf("second page: %v", err)
	}
	spy.mu.Lock()
	defer spy.mu.Unlock()
	if got := spy.reqs[1].URL.RawQuery; got != "symbol=BTCUSDT&startTime=1798444800001&limit=3" {
		t.Errorf("second-page query = %q, want startTime 1798444800001", got)
	}
}

// TestFundingRateHistoryLimits pins the venue limits the client enforces.
func TestFundingRateHistoryLimits(t *testing.T) {
	if FundingRateHistoryMaxLimit != 1000 {
		t.Errorf("FundingRateHistoryMaxLimit = %d, want 1000", FundingRateHistoryMaxLimit)
	}
	if FundingRateHistoryDefaultLimit != 100 {
		t.Errorf("FundingRateHistoryDefaultLimit = %d, want 100", FundingRateHistoryDefaultLimit)
	}
}

func TestFundingRateHistoryDecodesBothVenueFixtures(t *testing.T) {
	cases := []struct {
		name    string
		fixture string
		req     FundingRateHistoryRequest
		want    []FundingRate
	}{
		{
			name:    "binance five-key row",
			fixture: "binance_funding_rate_ctusdt.json",
			req:     FundingRateHistoryRequest{Symbol: "CTUSDT", Limit: 1000},
			want: []FundingRate{{
				Symbol:      "CTUSDT",
				FundingTime: 1797868800000,
				FundingRate: "0.00029054",
				MarkPrice:   "0.14779000",
				RateType:    "Regular",
			}},
		},
		{
			name:    "aster three-key rows",
			fixture: "aster_funding_rate_btcusdt.json",
			req:     FundingRateHistoryRequest{Symbol: "BTCUSDT", Limit: 3},
			want: []FundingRate{
				{Symbol: "BTCUSDT", FundingTime: 1798387200000, FundingRate: "-0.00002792"},
				{Symbol: "BTCUSDT", FundingTime: 1798416000001, FundingRate: "0.00003200"},
				{Symbol: "BTCUSDT", FundingTime: 1798444800000, FundingRate: "0.00002491"},
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c, _ := spyClient(t, bulkFixture(t, tc.fixture))

			got, err := c.FundingRateHistory(context.Background(), tc.req)
			if err != nil {
				t.Fatalf("FundingRateHistory: %v", err)
			}
			if len(got) != len(tc.want) {
				t.Fatalf("rows = %d, want %d", len(got), len(tc.want))
			}
			for i := range tc.want {
				if got[i] != tc.want[i] {
					t.Errorf("row %d = %+v, want %+v", i, got[i], tc.want[i])
				}
			}
		})
	}
}

func TestFundingRateHistoryRefusesRowsOutsideTheFiveKeyShape(t *testing.T) {
	cases := []struct {
		name string
		body string
	}{
		{"symbol missing", `[{"fundingTime":1797868800000,"fundingRate":"0.00029054","markPrice":"0.14779000","rateType":"Regular"}]`},
		{"fundingTime as a string", `[{"symbol":"CTUSDT","fundingTime":"1797868800000","fundingRate":"0.00029054","markPrice":"0.14779000","rateType":"Regular"}]`},
		{"fundingRate as a number", `[{"symbol":"CTUSDT","fundingTime":1797868800000,"fundingRate":0.00029054,"markPrice":"0.14779000","rateType":"Regular"}]`},
		{"markPrice as a number", `[{"symbol":"CTUSDT","fundingTime":1797868800000,"fundingRate":"0.00029054","markPrice":0.14779,"rateType":"Regular"}]`},
		{"markPrice null", `[{"symbol":"CTUSDT","fundingTime":1797868800000,"fundingRate":"0.00029054","markPrice":null,"rateType":"Regular"}]`},
		{"markPrice empty string", `[{"symbol":"CTUSDT","fundingTime":1797868800000,"fundingRate":"0.00029054","markPrice":"","rateType":"Regular"}]`},
		{"markPrice NaN", `[{"symbol":"CTUSDT","fundingTime":1797868800000,"fundingRate":"0.00029054","markPrice":"NaN","rateType":"Regular"}]`},
		{"markPrice not a number", `[{"symbol":"CTUSDT","fundingTime":1797868800000,"fundingRate":"0.00029054","markPrice":"abc","rateType":"Regular"}]`},
		{"markPrice wrong case", `[{"symbol":"CTUSDT","fundingTime":1797868800000,"fundingRate":"0.00029054","MarkPrice":"0.14779000","rateType":"Regular"}]`},
		{"rateType as a number", `[{"symbol":"CTUSDT","fundingTime":1797868800000,"fundingRate":"0.00029054","markPrice":"0.14779000","rateType":1}]`},
		{"rateType null", `[{"symbol":"CTUSDT","fundingTime":1797868800000,"fundingRate":"0.00029054","markPrice":"0.14779000","rateType":null}]`},
		{"rateType wrong case", `[{"symbol":"CTUSDT","fundingTime":1797868800000,"fundingRate":"0.00029054","markPrice":"0.14779000","RateType":"Regular"}]`},
		{"unknown key beside the two optional keys", `[{"symbol":"CTUSDT","fundingTime":1797868800000,"fundingRate":"0.00029054","markPrice":"0.14779000","rateType":"Regular","extra":1}]`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c, _ := spyClient(t, []byte(tc.body))

			if _, err := c.FundingRateHistory(context.Background(), FundingRateHistoryRequest{Symbol: "CTUSDT", Limit: 3}); err == nil {
				t.Fatal("expected a decode error")
			}
		})
	}
}
