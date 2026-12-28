package futures

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// asterFundingRateBTCUSDT is the live capture recorded in
// pkg/binance/futures/testdata/aster_funding_rate_btcusdt.json:
// GET /fapi/v1/fundingRate on fapi.asterdex.com with symbol=BTCUSDT, limit=3.
const asterFundingRateBTCUSDT = `[{"symbol":"BTCUSDT","fundingTime":1798387200000,"fundingRate":"-0.00002792"},{"symbol":"BTCUSDT","fundingTime":1798416000001,"fundingRate":"0.00003200"},{"symbol":"BTCUSDT","fundingTime":1798444800000,"fundingRate":"0.00002491"}]`

// asterFundingRateLimitError is the recorded HTTP-200 envelope for limit=1001.
const asterFundingRateLimitError = `{"status":"ERROR","type":"VALID","code":"000002","errorData":{"limit":"limit can not greater than 1000"}}`

// TestAsterFundingRateHistoryInheritsTheSharedPublicRead checks the Aster
// profile uses the shared client's funding-rate read unchanged: the literal
// /fapi/v1/fundingRate path, no API-wallet signature and no API key header, and
// the live capture decodes with the exact decimal strings.
func TestAsterFundingRateHistoryInheritsTheSharedPublicRead(t *testing.T) {
	var gotMethod, gotPath, gotQuery, gotAPIKey string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotMethod, gotPath, gotQuery = r.Method, r.URL.Path, r.URL.RawQuery
		gotAPIKey = r.Header.Get("X-MBX-APIKEY")
		_, _ = w.Write([]byte(asterFundingRateBTCUSDT))
	}))
	t.Cleanup(srv.Close)

	c := walletClient(t, srv.URL)
	rows, err := c.FundingRateHistory(context.Background(), FundingRateHistoryRequest{
		Symbol: "BTCUSDT", Limit: 3,
	})
	if err != nil {
		t.Fatalf("FundingRateHistory: %v", err)
	}
	if gotMethod != http.MethodGet || gotPath != "/fapi/v1/fundingRate" {
		t.Errorf("request = %s %s, want GET /fapi/v1/fundingRate (not the v3 signed prefix)", gotMethod, gotPath)
	}
	if gotQuery != "symbol=BTCUSDT&limit=3" {
		t.Errorf("query = %q, want symbol and limit only", gotQuery)
	}
	if gotAPIKey != "" {
		t.Errorf("X-MBX-APIKEY = %q, want none on a public read", gotAPIKey)
	}
	if len(rows) != 3 {
		t.Fatalf("rows = %d, want 3", len(rows))
	}
	if rows[0].FundingTime != 1798387200000 || rows[0].FundingRate != "-0.00002792" || rows[0].Symbol != "BTCUSDT" {
		t.Errorf("row 0 = %+v, want the recorded settlement", rows[0])
	}
}

// TestAsterFundingRateHistoryEnvelopeOnHTTP200 checks the recorded limit=1001
// envelope is a typed venue error on the Aster profile.
func TestAsterFundingRateHistoryEnvelopeOnHTTP200(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(asterFundingRateLimitError))
	}))
	t.Cleanup(srv.Close)
	c := walletClient(t, srv.URL)

	_, err := c.FundingRateHistory(context.Background(), FundingRateHistoryRequest{Symbol: "BTCUSDT", Limit: 3})
	if err == nil {
		t.Fatal("expected a venue error for the HTTP-200 envelope")
	}
	var apiErr *APIError
	if !errors.As(err, &apiErr) {
		t.Fatalf("error is not *APIError: %T", err)
	}
	if apiErr.HTTPStatus != http.StatusOK || apiErr.Code != 2 || !strings.Contains(apiErr.Msg, "limit can not greater than 1000") {
		t.Errorf("APIError = %+v, want HTTP 200, code 2, the envelope message", apiErr)
	}
}

// TestAsterFundingRateHistoryExportsMatchTheSharedClient pins the re-exported
// limits, the weight constant and the pagination helper on the Aster package.
func TestAsterFundingRateHistoryExportsMatchTheSharedClient(t *testing.T) {
	if FundingRateHistoryMaxLimit != 1000 {
		t.Errorf("FundingRateHistoryMaxLimit = %d, want 1000", FundingRateHistoryMaxLimit)
	}
	if FundingRateHistoryDefaultLimit != 100 {
		t.Errorf("FundingRateHistoryDefaultLimit = %d, want 100", FundingRateHistoryDefaultLimit)
	}
	if FundingRateHistoryWeight != 1 {
		t.Errorf("FundingRateHistoryWeight = %d, want 1", FundingRateHistoryWeight)
	}
	page := []FundingRate{{FundingTime: 1798387200000}, {FundingTime: 1798416000001}}
	if start, more := NextFundingRateStartMs(page, 2); !more || start != 1798416000002 {
		t.Errorf("NextFundingRateStartMs = (%d, %t), want (1798416000002, true)", start, more)
	}
}

// TestAsterFundingRateHistoryRejectsLimitAboveTheVenueMax checks the local
// validation reaches the Aster profile: limit=1001 never reaches the venue.
func TestAsterFundingRateHistoryRejectsLimitAboveTheVenueMax(t *testing.T) {
	calls := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		_, _ = w.Write([]byte(`[]`))
	}))
	t.Cleanup(srv.Close)
	c := walletClient(t, srv.URL)

	_, err := c.FundingRateHistory(context.Background(), FundingRateHistoryRequest{
		Symbol: "BTCUSDT", Limit: FundingRateHistoryMaxLimit + 1,
	})
	if !IsValidation(err) {
		t.Fatalf("err = %v, want a ValidationError", err)
	}
	if calls != 0 {
		t.Errorf("requests = %d, want 0 for limit above the venue maximum", calls)
	}
}

// TestAsterFundingRateHistoryRateLimitIsTyped checks 429 and 418 surface as the
// typed rate-limit error so an Aster caller aborts the run.
func TestAsterFundingRateHistoryRateLimitIsTyped(t *testing.T) {
	for _, status := range []int{http.StatusTooManyRequests, http.StatusTeapot} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Retry-After", "7")
			w.WriteHeader(status)
			_, _ = w.Write([]byte(`{"code":-1003,"msg":"Too many requests."}`))
		}))
		c := walletClient(t, srv.URL)

		_, err := c.FundingRateHistory(context.Background(), FundingRateHistoryRequest{Symbol: "BTCUSDT", Limit: 3})
		srv.Close()
		if !IsRateLimited(err) {
			t.Fatalf("HTTP %d: IsRateLimited = false: %v", status, err)
		}
		var apiErr *APIError
		if !errors.As(err, &apiErr) {
			t.Fatalf("HTTP %d: error is not *APIError: %T", status, err)
		}
		if apiErr.HTTPStatus != status || !strings.Contains(apiErr.Msg, "Too many requests") {
			t.Errorf("HTTP %d: APIError = %+v", status, apiErr)
		}
	}
}
