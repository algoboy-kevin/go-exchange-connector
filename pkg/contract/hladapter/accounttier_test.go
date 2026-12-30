package hladapter

import (
	"context"
	"testing"

	"github.com/algoboy-kevin/go-exchange-connector/pkg/contract"
)

func TestAccountTierReportsStandardWithNoRequest(t *testing.T) {
	tier, err := contract.CheckAccountTier(context.Background(), New(nil))
	if err != nil {
		t.Fatalf("AccountTier: %v", err)
	}
	if tier != contract.AccountTierStandard {
		t.Errorf("tier = %q, want %q", tier, contract.AccountTierStandard)
	}
}
