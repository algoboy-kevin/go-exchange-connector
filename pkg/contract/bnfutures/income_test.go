package bnfutures

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/algoboy-kevin/go-exchange-connector/pkg/binance/futures"
	"github.com/algoboy-kevin/go-exchange-connector/pkg/contract"
)

const incomePayload = `[{"symbol":"FUTUUSDT","incomeType":"REALIZED_PNL","income":"-0.91539999","asset":"USDT","info":"","time":1798107647000,"tranId":"9689322392","tradeId":"2059192"},
{"symbol":"FUTUUSDT","incomeType":"COMMISSION","income":"-0.01000000","asset":"USDT","info":"COMMISSION","time":1798107647000,"tranId":"9689322393","tradeId":"2059192"}]`

type incomeHit struct {
	path  string
	query map[string]string
}

func incomeServer(t *testing.T, body string) (*Adapter, func() []incomeHit) {
	t.Helper()
	var hits []incomeHit
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		hit := incomeHit{path: r.URL.Path, query: map[string]string{}}
		for k := range q {
			hit.query[k] = q.Get(k)
		}
		hits = append(hits, hit)
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(srv.Close)
	c, err := futures.New(futures.Config{BaseURL: srv.URL, APIKey: "k", APISecret: "s"})
	if err != nil {
		t.Fatalf("futures.New: %v", err)
	}
	return New(c), func() []incomeHit { return append([]incomeHit(nil), hits...) }
}

func TestIncomeMapsTheVenueRows(t *testing.T) {
	a, hits := incomeServer(t, incomePayload)

	rows, err := a.Income(context.Background(), contract.IncomeRequest{
		Symbol: "FUTUUSDT", IncomeType: "REALIZED_PNL", StartMs: 1798107000000, EndMs: 1798108000000, Limit: 100,
	})
	if err != nil {
		t.Fatalf("Income: %v", err)
	}
	got := hits()
	if len(got) != 1 {
		t.Fatalf("requests = %d, want 1", len(got))
	}
	if got[0].path != "/fapi/v1/income" {
		t.Errorf("path = %s, want /fapi/v1/income", got[0].path)
	}
	if got[0].query["symbol"] != "FUTUUSDT" || got[0].query["incomeType"] != "REALIZED_PNL" ||
		got[0].query["startTime"] != "1798107000000" || got[0].query["endTime"] != "1798108000000" ||
		got[0].query["limit"] != "100" {
		t.Errorf("query = %v, want the request filters and window", got[0].query)
	}

	if len(rows) != 2 {
		t.Fatalf("rows = %d, want 2", len(rows))
	}
	want := contract.Income{
		Symbol: "FUTUUSDT", IncomeType: "REALIZED_PNL", Income: "-0.91539999",
		Asset: "USDT", TimeMs: 1798107647000, TradeID: "2059192",
	}
	if rows[0] != want {
		t.Errorf("row 0 = %+v, want %+v", rows[0], want)
	}
	if rows[1].IncomeType != "COMMISSION" || rows[1].Info != "COMMISSION" || rows[1].Income != "-0.01000000" {
		t.Errorf("row 1 = %+v, want the commission row", rows[1])
	}
}

func TestIncomeRejectsANegativeWindowWithoutARequest(t *testing.T) {
	a, hits := incomeServer(t, `[]`)

	for _, req := range []contract.IncomeRequest{
		{StartMs: -1, EndMs: 1000},
		{StartMs: 1000, EndMs: -1},
	} {
		rows, err := a.Income(context.Background(), req)
		if !errors.Is(err, contract.ErrInvalid) {
			t.Errorf("req %+v: err = %v, want ErrInvalid", req, err)
		}
		if rows != nil {
			t.Errorf("req %+v: rows = %v on error, want nil", req, rows)
		}
	}
	if got := hits(); len(got) != 0 {
		t.Errorf("requests = %v, want none for an invalid window", got)
	}
}
