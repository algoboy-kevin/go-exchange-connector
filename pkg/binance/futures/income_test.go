package futures

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
)

const incomePayload = `[{"symbol":"FUTUUSDT","incomeType":"REALIZED_PNL","income":"12.34567890","asset":"USDT","info":"","time":1798107647000,"tranId":"9689322392","tradeId":"2059192"},
{"symbol":"FUTUUSDT","incomeType":"COMMISSION","income":"-0.01000000","asset":"USDT","info":"COMMISSION","time":1798107647000,"tranId":"9689322393","tradeId":"2059192"}]`

type incomeHit struct {
	method string
	path   string
	query  url.Values
	apiKey string
}

func incomeServer(t *testing.T, answer func(r *http.Request) (int, string)) (*Client, func() []incomeHit) {
	t.Helper()
	var (
		mu   sync.Mutex
		hits []incomeHit
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		hits = append(hits, incomeHit{
			method: r.Method,
			path:   r.URL.Path,
			query:  r.URL.Query(),
			apiKey: r.Header.Get("X-MBX-APIKEY"),
		})
		mu.Unlock()
		status, body := answer(r)
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(srv.Close)
	return testClient(t, srv.URL), func() []incomeHit {
		mu.Lock()
		defer mu.Unlock()
		return append([]incomeHit(nil), hits...)
	}
}

func TestIncomeSignsTheV1RouteAndDecodesRowsVerbatim(t *testing.T) {
	c, hits := incomeServer(t, func(*http.Request) (int, string) { return http.StatusOK, incomePayload })

	rows, err := c.Income(context.Background(), IncomeReq{
		Symbol: "FUTUUSDT", IncomeType: "REALIZED_PNL", StartMs: 1798107000000, EndMs: 1798108000000, Limit: 50,
	})
	if err != nil {
		t.Fatalf("Income: %v", err)
	}
	got := hits()
	if len(got) != 1 {
		t.Fatalf("requests = %d, want 1", len(got))
	}
	h := got[0]
	if h.method != http.MethodGet {
		t.Errorf("method = %s, want GET", h.method)
	}
	if h.path != "/fapi/v1/income" {
		t.Errorf("path = %s, want /fapi/v1/income", h.path)
	}
	if h.apiKey != "TESTKEY" {
		t.Errorf("X-MBX-APIKEY = %q, want TESTKEY", h.apiKey)
	}
	if h.query.Get("symbol") != "FUTUUSDT" || h.query.Get("incomeType") != "REALIZED_PNL" {
		t.Errorf("filters = %v, want symbol and incomeType", h.query)
	}
	if h.query.Get("startTime") != "1798107000000" || h.query.Get("endTime") != "1798108000000" {
		t.Errorf("window = %s..%s, want the requested milliseconds", h.query.Get("startTime"), h.query.Get("endTime"))
	}
	if h.query.Get("limit") != "50" {
		t.Errorf("limit = %s, want 50", h.query.Get("limit"))
	}
	if h.query.Get("signature") == "" || h.query.Get("timestamp") == "" {
		t.Errorf("query is not signed: %v", h.query)
	}

	if len(rows) != 2 {
		t.Fatalf("rows = %d, want 2", len(rows))
	}
	want := Income{
		Symbol: "FUTUUSDT", IncomeType: "REALIZED_PNL", Income: "12.34567890",
		Asset: "USDT", Info: "", Time: 1798107647000, TradeID: "2059192",
	}
	if rows[0] != want {
		t.Errorf("row 0 = %+v, want %+v", rows[0], want)
	}
	if rows[1].IncomeType != "COMMISSION" || rows[1].Income != "-0.01000000" || rows[1].Info != "COMMISSION" || rows[1].TradeID != "2059192" {
		t.Errorf("row 1 = %+v, want the commission row verbatim", rows[1])
	}
}

func TestIncomeFollowsTheAPIPrefix(t *testing.T) {
	var path string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path = r.URL.Path
		_, _ = w.Write([]byte(`[]`))
	}))
	t.Cleanup(srv.Close)
	c, err := New(Config{BaseURL: srv.URL, APIKey: "TESTKEY", APISecret: testSecret, APIPrefix: "/fapi/v3"})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	if _, err := c.Income(context.Background(), IncomeReq{Symbol: "FUTUUSDT"}); err != nil {
		t.Fatalf("Income: %v", err)
	}
	if path != "/fapi/v3/income" {
		t.Errorf("path = %s, want /fapi/v3/income", path)
	}
}

func TestIncomeClampsThePageLimit(t *testing.T) {
	cases := []struct {
		requested int
		want      string
	}{
		{requested: 0, want: "1000"},
		{requested: 50, want: "50"},
		{requested: 1000, want: "1000"},
		{requested: 5000, want: "1000"},
	}
	for _, tc := range cases {
		c, hits := incomeServer(t, func(*http.Request) (int, string) { return http.StatusOK, `[]` })
		if _, err := c.Income(context.Background(), IncomeReq{Limit: tc.requested}); err != nil {
			t.Fatalf("Income(limit=%d): %v", tc.requested, err)
		}
		got := hits()
		if len(got) != 1 || got[0].query.Get("limit") != tc.want {
			t.Errorf("limit=%d: sent %v, want limit %s", tc.requested, got, tc.want)
		}
		if got[0].query.Has("startTime") || got[0].query.Has("endTime") {
			t.Errorf("limit=%d: an open window sent times: %v", tc.requested, got[0].query)
		}
	}
}

func TestIncomeRejectsAnInvertedWindowWithoutARequest(t *testing.T) {
	c, hits := incomeServer(t, func(*http.Request) (int, string) { return http.StatusOK, `[]` })

	_, err := c.Income(context.Background(), IncomeReq{StartMs: 2000, EndMs: 1000})
	if !IsValidation(err) {
		t.Fatalf("err = %v, want a ValidationError", err)
	}
	if got := hits(); len(got) != 0 {
		t.Errorf("requests = %v, want none for an inverted window", got)
	}
}

func TestIncomeSurfacesTheVenueRejection(t *testing.T) {
	c, _ := incomeServer(t, func(*http.Request) (int, string) {
		return http.StatusUnauthorized, `{"code":-2015,"msg":"Invalid API-key, IP, or permissions for action."}`
	})

	_, err := c.Income(context.Background(), IncomeReq{Symbol: "FUTUUSDT"})
	var apiErr *APIError
	if !errors.As(err, &apiErr) {
		t.Fatalf("error %v is not an *APIError", err)
	}
	if apiErr.Code != -2015 || apiErr.HTTPStatus != http.StatusUnauthorized {
		t.Errorf("APIError = %+v, want code -2015 on HTTP 401", apiErr)
	}
}

type fakeIncomeRow struct {
	timeMs     int64
	incomeType string
	income     string
	tradeID    string
}

func fakeIncomeVenue(rows []fakeIncomeRow) func(r *http.Request) (int, string) {
	return func(r *http.Request) (int, string) {
		q := r.URL.Query()
		limit, _ := strconv.Atoi(q.Get("limit"))
		start, _ := strconv.ParseInt(q.Get("startTime"), 10, 64)
		end, _ := strconv.ParseInt(q.Get("endTime"), 10, 64)
		if !q.Has("startTime") {
			start = 0
		}
		if !q.Has("endTime") {
			end = 1<<62 - 1
		}
		page := make([]map[string]any, 0, limit)
		for _, row := range rows {
			if row.timeMs < start || row.timeMs > end {
				continue
			}
			page = append(page, map[string]any{
				"symbol": q.Get("symbol"), "incomeType": row.incomeType, "income": row.income,
				"asset": "USDT", "info": "", "time": row.timeMs, "tranId": "1", "tradeId": row.tradeID,
			})
			if len(page) == limit {
				break
			}
		}
		body, _ := json.Marshal(page)
		return http.StatusOK, string(body)
	}
}

func TestIncomePagesTheTimeWindowWithoutLosingSharedMillisecondRows(t *testing.T) {
	rows := []fakeIncomeRow{
		{timeMs: 1000, incomeType: "REALIZED_PNL", income: "0.10", tradeID: "1"},
		{timeMs: 1000, incomeType: "COMMISSION", income: "-0.01", tradeID: "1"},
		{timeMs: 2000, incomeType: "REALIZED_PNL", income: "0.20", tradeID: "2"},
		{timeMs: 2000, incomeType: "COMMISSION", income: "-0.02", tradeID: "2"},
		{timeMs: 3000, incomeType: "FUNDING_FEE", income: "-0.005", tradeID: ""},
	}
	c, hits := incomeServer(t, fakeIncomeVenue(rows))

	got, err := c.Income(context.Background(), IncomeReq{Symbol: "FUTUUSDT", StartMs: 1000, EndMs: 3000, Limit: 2})
	if err != nil {
		t.Fatalf("Income: %v", err)
	}
	if len(got) != len(rows) {
		t.Fatalf("rows = %d, want %d: %+v", len(got), len(rows), got)
	}
	for i, row := range rows {
		if got[i].Time != row.timeMs || got[i].IncomeType != row.incomeType || got[i].Income != row.income {
			t.Errorf("row %d = %+v, want time %d type %s income %s", i, got[i], row.timeMs, row.incomeType, row.income)
		}
	}
	requests := hits()
	if len(requests) < 2 {
		t.Fatalf("requests = %d, want the window walked in pages", len(requests))
	}
	for _, h := range requests {
		if h.path != "/fapi/v1/income" {
			t.Errorf("path = %s, want /fapi/v1/income", h.path)
		}
		if h.query.Get("signature") == "" || h.query.Get("limit") != "2" {
			t.Errorf("page query = %v, want a signed limit=2 request", h.query)
		}
		start, _ := strconv.ParseInt(h.query.Get("startTime"), 10, 64)
		end, _ := strconv.ParseInt(h.query.Get("endTime"), 10, 64)
		if start < 1000 || end > 3000 || start > end {
			t.Errorf("page window %d..%d leaves the requested 1000..3000", start, end)
		}
	}
}

func TestIncomeDecodesBothWireForms(t *testing.T) {
	numeric := `{"symbol":"FUTUUSDT","incomeType":"REALIZED_PNL","income":"1.5","asset":"USDT","info":"","time":1798107647000,"tradeId":2059192}`
	quoted := `{"symbol":"FUTUUSDT","incomeType":"REALIZED_PNL","income":"1.5","asset":"USDT","info":"","time":"1798107647000","tradeId":"2059192"}`
	var fromNumber, fromString Income
	if err := json.Unmarshal([]byte(numeric), &fromNumber); err != nil {
		t.Fatalf("decode numeric form: %v", err)
	}
	if err := json.Unmarshal([]byte(quoted), &fromString); err != nil {
		t.Fatalf("decode string form: %v", err)
	}
	if fromNumber != fromString {
		t.Errorf("wire forms differ: numeric %+v, string %+v", fromNumber, fromString)
	}
	if fromNumber.Time != 1798107647000 || fromNumber.TradeID != "2059192" {
		t.Errorf("decoded = %+v, want time 1798107647000 and tradeId 2059192", fromNumber)
	}
}

func TestIncomeRejectsAMalformedRow(t *testing.T) {
	for _, body := range []string{
		`[{"symbol":"FUTUUSDT","time":"yesterday"}]`,
		`[{"symbol":"FUTUUSDT","tradeId":true}]`,
	} {
		c, _ := incomeServer(t, func(*http.Request) (int, string) { return http.StatusOK, body })
		rows, err := c.Income(context.Background(), IncomeReq{Symbol: "FUTUUSDT"})
		if err == nil {
			t.Errorf("decode %s returned %+v and no error, want a decode failure", body, rows)
		}
		if !strings.Contains(err.Error(), "transport error") {
			t.Errorf("decode %s: err = %v, want a transport error", body, err)
		}
	}
}
