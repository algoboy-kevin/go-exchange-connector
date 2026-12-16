package asfutures

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/algoboy-kevin/go-exchange-connector/pkg/aster/futures"
	"github.com/algoboy-kevin/go-exchange-connector/pkg/contract"
)

// A consumer holding contract.AccountReader reads the Aster account through the
// same call it uses on Hyperliquid and Binance, and the adapter asks Aster's v3
// balance route for it.
func TestAccountOverAsterClientReadsTheV3Balance(t *testing.T) {
	var paths []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		paths = append(paths, r.URL.Path)
		_, _ = w.Write([]byte(`[{"asset":"USDT","balance":"122607.35137903","availableBalance":"23.72469206","updateTime":1617939110373}]`))
	}))
	defer srv.Close()
	c, err := futures.New(futures.Config{BaseURL: srv.URL, APIKey: "k", APISecret: "s"})
	if err != nil {
		t.Fatal(err)
	}

	var reader contract.AccountReader = New(c)
	acc, err := reader.Account(context.Background())
	if err != nil {
		t.Fatalf("Account: %v", err)
	}
	if len(paths) != 1 || paths[0] != "/fapi/v3/balance" {
		t.Errorf("paths = %v, want [/fapi/v3/balance]", paths)
	}
	want := contract.Account{
		Currency:  "USDT",
		Equity:    "122607.35137903",
		Available: "23.72469206",
		At:        time.UnixMilli(1617939110373).UTC(),
	}
	if acc != want {
		t.Errorf("Account = %+v, want %+v", acc, want)
	}
}
