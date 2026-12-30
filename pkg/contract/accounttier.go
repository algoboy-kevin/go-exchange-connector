package contract

import (
	"context"
	"fmt"
)

// AccountTier is the venue account level that selects rate limits, fees or latency.
type AccountTier string

const (
	AccountTierStandard AccountTier = "standard"
	AccountTierPlus     AccountTier = "plus"
	AccountTierAdvanced AccountTier = "advanced"
	AccountTierBuilder  AccountTier = "builder"
)

// AccountTierReader reports the tier of the authenticated account. Optional
// capability interface, discovered by type assertion; a venue with no tier
// concept returns AccountTierStandard.
type AccountTierReader interface {
	AccountTier(ctx context.Context) (AccountTier, error)
}

// ValidAccountTier reports whether tier is one of the four defined account tiers.
func ValidAccountTier(tier AccountTier) bool {
	switch tier {
	case AccountTierStandard, AccountTierPlus, AccountTierAdvanced, AccountTierBuilder:
		return true
	}
	return false
}

// CheckAccountTier is the shared conformance check every AccountTierReader adapter
// runs in its tests: it calls reader and fails unless the result is a valid tier.
func CheckAccountTier(ctx context.Context, reader AccountTierReader) (AccountTier, error) {
	tier, err := reader.AccountTier(ctx)
	if err != nil {
		return tier, fmt.Errorf("contract: AccountTier: %w", err)
	}
	if !ValidAccountTier(tier) {
		return tier, fmt.Errorf("contract: AccountTier %q is not a valid tier", tier)
	}
	return tier, nil
}
