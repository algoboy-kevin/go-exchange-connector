package exchange

import (
	"context"
	"time"

	"github.com/algoboy-kevin/go-exchange-connector/pkg/lighter"
)

// AccountLimits reads the client account's limits, including its user_tier,
// from GET /api/v1/accountLimits.
func (c *Client) AccountLimits(ctx context.Context) (lighter.AccountLimits, error) {
	authorization, err := c.accountAuthorization("")
	if err != nil {
		return lighter.AccountLimits{}, err
	}
	var out lighter.AccountLimits
	err = c.quota.Do(ctx, lighter.Action{Endpoint: "accountLimits"}, func(ctx context.Context) error {
		limits, err := c.rest.AccountLimits(ctx, lighter.AccountLimitsRequest{
			AccountIndex:  c.accountIndex,
			Authorization: authorization,
		})
		if err != nil {
			return err
		}
		out = limits
		return nil
	})
	if err != nil {
		return lighter.AccountLimits{}, err
	}
	return out, nil
}

func newQuota(ctx context.Context, cfg Config, rest *lighter.Client, signer *lighter.Signer) (*lighter.Quota, error) {
	if cfg.Quota != nil {
		return cfg.Quota, nil
	}
	quotaConfig := cfg.QuotaConfig
	if quotaConfig.Tier == "" {
		quotaConfig.Tier = detectedTier(ctx, rest, signer, cfg.AccountIndex)
	}
	return lighter.NewQuota(quotaConfig)
}

func detectedTier(ctx context.Context, rest *lighter.Client, signer *lighter.Signer, accountIndex int64) lighter.Tier {
	authorization, err := signer.AuthToken(time.Time{})
	if err != nil {
		return lighter.TierStandard
	}
	limits, err := rest.AccountLimits(ctx, lighter.AccountLimitsRequest{
		AccountIndex:  accountIndex,
		Authorization: authorization,
	})
	if err != nil {
		return lighter.TierStandard
	}
	tier, err := limits.Tier()
	if err != nil {
		return lighter.TierStandard
	}
	return tier
}
