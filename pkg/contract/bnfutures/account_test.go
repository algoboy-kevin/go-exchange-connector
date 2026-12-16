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

// accountServer answers the signed balance read with body and records how many
// requests reached it.
func accountServer(t *testing.T, body string) (*Adapter, *int) {
	t.Helper()
	hits := new(int)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		(*hits)++
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(srv.Close)
	c, err := futures.New(futures.Config{BaseURL: srv.URL, APIKey: "k", APISecret: "s"})
	if err != nil {
		t.Fatalf("futures.New: %v", err)
	}
	return New(c), hits
}

func TestAccountMapsTheUSDTWalletRow(t *testing.T) {
	a, hits := accountServer(t, `[{"asset":"BUSD","balance":"5.0","availableBalance":"5.0","crossWalletBalance":"5.0","crossUnPnl":"0.0","maxWithdrawAmount":"5.0","marginAvailable":false,"updateTime":0},
	                            {"asset":"USDT","balance":"122607.35137903","availableBalance":"23.72469206","crossWalletBalance":"23.72469206","crossUnPnl":"0.00000000","maxWithdrawAmount":"23.72469206","marginAvailable":true,"updateTime":1617939110373}]`)

	acc, err := a.Account(context.Background())
	if err != nil {
		t.Fatalf("Account: %v", err)
	}
	if *hits != 1 {
		t.Errorf("balance read served %d requests, want 1", *hits)
	}
	if acc.Currency != "USDT" {
		t.Errorf("Currency = %q, want USDT", acc.Currency)
	}
	if acc.Equity != "122607.35137903" {
		t.Errorf("Equity = %q, want the wallet balance decimal string", acc.Equity)
	}
	if acc.Available != "23.72469206" {
		t.Errorf("Available = %q, want the available balance decimal string", acc.Available)
	}
	want := time.UnixMilli(1617939110373).UTC()
	if !acc.At.Equal(want) {
		t.Errorf("At = %s, want %s", acc.At, want)
	}
}

func TestAccountWithoutUSDTRowIsAnError(t *testing.T) {
	a, _ := accountServer(t, `[{"asset":"BUSD","balance":"5.0","availableBalance":"5.0"}]`)

	acc, err := a.Account(context.Background())
	if err == nil {
		t.Fatalf("Account returned %+v and no error for a balance read without a USDT row", acc)
	}
	if acc != (contract.Account{}) {
		t.Errorf("Account = %+v on error, want the zero value", acc)
	}
}

func TestAccountWithoutAVenueStampKeepsTheZeroTime(t *testing.T) {
	a, _ := accountServer(t, `[{"asset":"USDT","balance":"10.0","availableBalance":"9.0","updateTime":0}]`)

	acc, err := a.Account(context.Background())
	if err != nil {
		t.Fatalf("Account: %v", err)
	}
	if !acc.At.IsZero() {
		t.Errorf("At = %s, want the zero time when the venue sends no updateTime", acc.At)
	}
}
