package futures

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// asterKlinesBTCUSDT is the live capture recorded in
// pkg/binance/futures/testdata/aster_klines_btcusdt.json: GET /fapi/v1/klines
// on fapi.asterdex.com with symbol=BTCUSDT, interval=1d, limit=3.
const asterKlinesBTCUSDT = `[[1798243200000,"49871.3","50123.8","48647.3","49319.0","6481.691",1798329599999,"319427663.0772",38661,"3229.048","159120194.0830","0"],[1798329600000,"49324.3","50409.2","48896.6","49245.4","7806.731",1798415999999,"387673816.8785",41807,"3941.427","195780548.1222","0"],[1798416000000,"49239.0","49421.7","47659.2","47990.0","4289.144",1798502399999,"207829841.4438",19380,"1939.753","94057524.6327","0"]]`

// TestAsterKlinesInheritsTheSharedPublicRead checks the Aster profile uses the
// shared client's klines read unchanged: the literal /fapi/v1/klines path, no
// API-wallet signature and no API key header, and the live capture decodes.
func TestAsterKlinesInheritsTheSharedPublicRead(t *testing.T) {
	var gotMethod, gotPath, gotQuery, gotAPIKey string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotMethod, gotPath, gotQuery = r.Method, r.URL.Path, r.URL.RawQuery
		gotAPIKey = r.Header.Get("X-MBX-APIKEY")
		_, _ = w.Write([]byte(asterKlinesBTCUSDT))
	}))
	t.Cleanup(srv.Close)

	c := walletClient(t, srv.URL)
	bars, err := c.Klines(context.Background(), KlinesRequest{
		Symbol: "BTCUSDT", Interval: Interval1d, Limit: 3,
	})
	if err != nil {
		t.Fatalf("Klines: %v", err)
	}
	if gotMethod != http.MethodGet || gotPath != "/fapi/v1/klines" {
		t.Errorf("request = %s %s, want GET /fapi/v1/klines (not the v3 signed prefix)", gotMethod, gotPath)
	}
	if gotQuery != "symbol=BTCUSDT&interval=1d&limit=3" {
		t.Errorf("query = %q, want symbol, interval and limit only", gotQuery)
	}
	if gotAPIKey != "" {
		t.Errorf("X-MBX-APIKEY = %q, want none on a public read", gotAPIKey)
	}
	if len(bars) != 3 {
		t.Fatalf("bars = %d, want 3", len(bars))
	}
	if bars[0].OpenTime != 1798243200000 || bars[0].Close != "49319.0" {
		t.Errorf("bar 0 = %+v, want openTime 1798243200000 and close 49319.0", bars[0])
	}
}

// TestAsterKlinesExportsMatchTheSharedClient pins the re-exported interval enum,
// the venue limit and the observed weight bands on the Aster package.
func TestAsterKlinesExportsMatchTheSharedClient(t *testing.T) {
	if Interval1d != "1d" || Interval1M != "1M" {
		t.Errorf("intervals = %q / %q, want 1d / 1M", Interval1d, Interval1M)
	}
	if KlinesMaxLimit != 1500 {
		t.Errorf("KlinesMaxLimit = %d, want 1500", KlinesMaxLimit)
	}
	if got := KlinesWeight(3); got != 1 {
		t.Errorf("KlinesWeight(3) = %d, want the observed 1", got)
	}
	if got := KlinesWeight(120); got != 2 {
		t.Errorf("KlinesWeight(120) = %d, want the observed 2", got)
	}
}

// TestAsterKlinesRejectsInvalidIntervalWithoutARequest checks the local
// validation reaches the Aster profile through the shared client.
func TestAsterKlinesRejectsInvalidIntervalWithoutARequest(t *testing.T) {
	calls := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		_, _ = w.Write([]byte(`[]`))
	}))
	t.Cleanup(srv.Close)
	c := walletClient(t, srv.URL)

	_, err := c.Klines(context.Background(), KlinesRequest{
		Symbol: "BTCUSDT", Interval: Interval("1s"), Limit: 3,
	})
	if !IsValidation(err) {
		t.Fatalf("err = %v, want a ValidationError", err)
	}
	if calls != 0 {
		t.Errorf("requests = %d, want 0 for an invalid interval", calls)
	}
}

// TestAsterKlinesRateLimitIsTyped checks 429 and 418 surface as the typed
// rate-limit error so an Aster caller aborts the run.
func TestAsterKlinesRateLimitIsTyped(t *testing.T) {
	for _, status := range []int{http.StatusTooManyRequests, http.StatusTeapot} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Retry-After", "7")
			w.WriteHeader(status)
			_, _ = w.Write([]byte(`{"code":-1003,"msg":"Too many requests."}`))
		}))
		c := walletClient(t, srv.URL)

		_, err := c.Klines(context.Background(), KlinesRequest{Symbol: "BTCUSDT", Interval: Interval1d, Limit: 3})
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
