package lighteradapter

import (
	"context"

	"github.com/algoboy-kevin/go-exchange-connector/pkg/contract"
	"github.com/algoboy-kevin/go-exchange-connector/pkg/lighter"
)

// AccountTier reports the account tier detected from accountLimits.user_tier;
// the first call reads the venue and caches the value on the adapter.
func (a *Adapter) AccountTier(ctx context.Context) (contract.AccountTier, error) {
	a.tierMu.Lock()
	defer a.tierMu.Unlock()
	if a.hasTier {
		return a.tier, nil
	}
	return a.readAndCacheTier(ctx)
}

// RefreshTier re-reads accountLimits.user_tier and replaces the cached tier.
func (a *Adapter) RefreshTier(ctx context.Context) (contract.AccountTier, error) {
	a.tierMu.Lock()
	defer a.tierMu.Unlock()
	return a.readAndCacheTier(ctx)
}

func (a *Adapter) readAndCacheTier(ctx context.Context) (contract.AccountTier, error) {
	limits, err := a.c.AccountLimits(ctx)
	if err != nil {
		return "", err
	}
	tier, err := neutralTier(limits)
	if err != nil {
		return "", err
	}
	a.tier, a.hasTier = tier, true
	return tier, nil
}

func neutralTier(limits lighter.AccountLimits) (contract.AccountTier, error) {
	tier, err := limits.Tier()
	if err != nil {
		return "", err
	}
	switch tier {
	case lighter.TierStandard:
		return contract.AccountTierStandard, nil
	case lighter.TierPlus:
		return contract.AccountTierPlus, nil
	case lighter.TierAdvanced:
		return contract.AccountTierAdvanced, nil
	case lighter.TierBuilder:
		return contract.AccountTierBuilder, nil
	}
	return "", &lighter.UnknownTierError{Value: string(tier)}
}
