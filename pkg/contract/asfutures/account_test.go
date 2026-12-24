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

// The adapter asks Aster's join-margin account route: the non-join-margin
// /fapi/v3/account reports the USDT wallet only, which is 0 on an account
// holding its collateral in USD1.
func TestAccountOverAsterClientReadsTheJoinMarginAccount(t *testing.T) {
	var paths []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		paths = append(paths, r.URL.Path)
		_, _ = w.Write([]byte(`{"totalWalletBalance":"99.84307328","totalMarginBalance":"99.84307328","availableBalance":"99.96354234","assets":[{"asset":"USDT","walletBalance":"0.00000000","availableBalance":"99.962"},{"asset":"USD1","walletBalance":"101.00000000","availableBalance":"99.000"}],"updateTime":1617939110373}`))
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
	if len(paths) != 1 || paths[0] != "/fapi/v3/accountWithJoinMargin" {
		t.Errorf("paths = %v, want [/fapi/v3/accountWithJoinMargin]", paths)
	}
	want := contract.Account{
		Currency:  "USDT",
		Equity:    "99.84307328",
		Available: "99.96354234",
		At:        time.UnixMilli(1617939110373).UTC(),
	}
	if acc != want {
		t.Errorf("Account = %+v, want %+v", acc, want)
	}
}
