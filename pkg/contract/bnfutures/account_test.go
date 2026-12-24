package bnfutures

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/algoboy-kevin/go-exchange-connector/pkg/binance/futures"
	"github.com/algoboy-kevin/go-exchange-connector/pkg/contract"
)

const v3AccountPayload = `{"totalWalletBalance":"122607.35137903","totalMarginBalance":"122622.35137903",
	"availableBalance":"23.72469206",
	"assets":[{"asset":"USDT","walletBalance":"122607.35137903","availableBalance":"23.72469206","marginBalance":"122622.35137903","unrealizedProfit":"15.00000000","marginAvailable":true,"updateTime":1617939110373}],
	"updateTime":1617939110373}`

type accountHit struct {
	path  string
	query string
}

func accountServer(t *testing.T, body string) (*Adapter, func() accountHit) {
	t.Helper()
	hits := new(accountHit)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		*hits = accountHit{path: r.URL.Path, query: r.URL.RawQuery}
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(srv.Close)
	c, err := futures.New(futures.Config{BaseURL: srv.URL, APIKey: "k", APISecret: "s"})
	if err != nil {
		t.Fatalf("futures.New: %v", err)
	}
	return New(c), func() accountHit { return *hits }
}

func TestAccountReportsTheVenueAccountTotals(t *testing.T) {
	a, hit := accountServer(t, v3AccountPayload)

	acc, err := a.Account(context.Background())
	if err != nil {
		t.Fatalf("Account: %v", err)
	}
	if got := hit().path; got != "/fapi/v3/account" {
		t.Errorf("path = %s, want /fapi/v3/account", got)
	}
	if hit().query == "" {
		t.Error("the account read sent no signed query")
	}
	if acc.Currency != "USDT" {
		t.Errorf("Currency = %q, want USDT", acc.Currency)
	}
	if acc.Equity != "122622.35137903" {
		t.Errorf("Equity = %q, want the venue's totalMarginBalance", acc.Equity)
	}
	if acc.Available != "23.72469206" {
		t.Errorf("Available = %q, want the venue's availableBalance", acc.Available)
	}
	want := time.UnixMilli(1617939110373).UTC()
	if !acc.At.Equal(want) {
		t.Errorf("At = %s, want %s", acc.At, want)
	}
}

func TestAccountWithoutATotalMarginBalanceIsAnError(t *testing.T) {
	a, _ := accountServer(t, `{"availableBalance":"23.72469206","assets":[{"asset":"USDT","walletBalance":"0.0"}]}`)

	acc, err := a.Account(context.Background())
	if err == nil {
		t.Fatalf("Account returned %+v and no error for a read without totalMarginBalance", acc)
	}
	if acc != (contract.Account{}) {
		t.Errorf("Account = %+v on error, want the zero value", acc)
	}
}

func TestAccountWithoutAVenueStampKeepsTheZeroTime(t *testing.T) {
	a, _ := accountServer(t, `{"totalMarginBalance":"10.0","availableBalance":"9.0","updateTime":0}`)

	acc, err := a.Account(context.Background())
	if err != nil {
		t.Fatalf("Account: %v", err)
	}
	if !acc.At.IsZero() {
		t.Errorf("At = %s, want the zero time when the venue sends no updateTime", acc.At)
	}
}
