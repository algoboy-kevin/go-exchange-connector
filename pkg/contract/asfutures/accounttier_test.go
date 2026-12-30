package asfutures

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/algoboy-kevin/go-exchange-connector/pkg/aster/futures"
	"github.com/algoboy-kevin/go-exchange-connector/pkg/contract"
)

func TestAccountTierReportsStandardWithNoRequest(t *testing.T) {
	var hits atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		hits.Add(1)
	}))
	defer srv.Close()
	c, err := futures.New(futures.Config{BaseURL: srv.URL, APIKey: "k", APISecret: "s"})
	if err != nil {
		t.Fatal(err)
	}
	tier, err := contract.CheckAccountTier(context.Background(), New(c))
	if err != nil {
		t.Fatalf("AccountTier: %v", err)
	}
	if tier != contract.AccountTierStandard {
		t.Errorf("tier = %q, want %q", tier, contract.AccountTierStandard)
	}
	if got := hits.Load(); got != 0 {
		t.Errorf("AccountTier issued %d HTTP requests, want 0", got)
	}
}
