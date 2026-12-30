package exchange

import (
	"context"
	"net/http"
	"strconv"
	"testing"

	"github.com/algoboy-kevin/go-exchange-connector/pkg/lighter"
)

func accountLimitsReply(userTier string) func(http.ResponseWriter, venueCall) {
	return func(w http.ResponseWriter, _ venueCall) {
		reply(w, http.StatusOK, `{"code":200,"user_tier":"`+userTier+`","user_tier_name":"`+userTier+`"}`)
	}
}

func TestNewBuildsTheQuotaFromTheDetectedAccountTier(t *testing.T) {
	cases := []struct {
		userTier string
		wantTier lighter.Tier
		buckets  int
	}{
		{"standard", lighter.TierStandard, 1},
		{"plus", lighter.TierPlus, 3},
		{"advanced", lighter.TierAdvanced, 3},
		{"premium", lighter.TierAdvanced, 3},
		{"builder", lighter.TierBuilder, 3},
	}
	for _, tc := range cases {
		t.Run(tc.userTier, func(t *testing.T) {
			v := startVenue(t, venueRoutes{accountLimits: accountLimitsReply(tc.userTier)})
			c := exchangeClient(t, v, nil)
			snapshots := c.Quota()
			if len(snapshots) != tc.buckets {
				t.Fatalf("Quota() returned %d buckets, want %d: %+v", len(snapshots), tc.buckets, snapshots)
			}
			if snapshots[0].Tier != tc.wantTier {
				t.Fatalf("quota tier = %q, want %q", snapshots[0].Tier, tc.wantTier)
			}
			if tc.buckets == 3 && (snapshots[1].Name != lighter.BucketSendTx || snapshots[2].Name != lighter.BucketCancel) {
				t.Fatalf("weighted-tier buckets = %+v, want general/sendTx/cancel", snapshots)
			}
			calls := v.callsTo("/api/v1/accountLimits")
			if len(calls) != 1 {
				t.Fatalf("accountLimits requested %d times at construction, want 1", len(calls))
			}
			if got := calls[0].Query.Get("account_index"); got != strconv.FormatInt(testAccountIndex, 10) {
				t.Errorf("accountLimits account_index = %q, want %d", got, testAccountIndex)
			}
			if calls[0].Header.Get("Authorization") == "" {
				t.Error("accountLimits carried no Authorization header")
			}
		})
	}
}

func TestExplicitQuotaConfigTierWinsOverDetection(t *testing.T) {
	v := startVenue(t, venueRoutes{accountLimits: accountLimitsReply("plus")})
	c := exchangeClient(t, v, func(cfg *Config) {
		cfg.QuotaConfig = lighter.QuotaConfig{Tier: lighter.TierStandard}
	})
	snapshots := c.Quota()
	if len(snapshots) != 1 || snapshots[0].Tier != lighter.TierStandard {
		t.Fatalf("Quota() = %+v, want the explicit standard general bucket", snapshots)
	}
	if calls := v.callsTo("/api/v1/accountLimits"); len(calls) != 0 {
		t.Fatalf("an explicit Tier still read accountLimits %d times", len(calls))
	}
}

func TestExplicitQuotaBudgetWinsOverDetection(t *testing.T) {
	budget, err := lighter.NewQuota(lighter.QuotaConfig{Tier: lighter.TierPlus})
	if err != nil {
		t.Fatalf("NewQuota: %v", err)
	}
	v := startVenue(t, venueRoutes{accountLimits: accountLimitsReply("standard")})
	c := exchangeClient(t, v, func(cfg *Config) { cfg.Quota = budget })
	if snapshots := c.Quota(); len(snapshots) != 3 || snapshots[0].Tier != lighter.TierPlus {
		t.Fatalf("Quota() = %+v, want the explicit plus budget", snapshots)
	}
	if calls := v.callsTo("/api/v1/accountLimits"); len(calls) != 0 {
		t.Fatalf("an explicit Quota still read accountLimits %d times", len(calls))
	}
}

func TestFailedTierDetectionFallsBackToStandard(t *testing.T) {
	cases := []struct {
		name  string
		route func(http.ResponseWriter, venueCall)
	}{
		{"venue error", func(w http.ResponseWriter, _ venueCall) {
			reply(w, http.StatusBadRequest, `{"code":20001,"message":"auth required"}`)
		}},
		{"unknown user_tier", accountLimitsReply("gold")},
		{"empty user_tier", accountLimitsReply("")},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			v := startVenue(t, venueRoutes{accountLimits: tc.route})
			c := exchangeClient(t, v, nil)
			snapshots := c.Quota()
			if len(snapshots) != 1 || snapshots[0].Tier != lighter.TierStandard || snapshots[0].Limit != 60 {
				t.Fatalf("Quota() = %+v, want the standard 60/min general bucket", snapshots)
			}
		})
	}
}

func TestAccountLimitsReadsTheAuthenticatedLimits(t *testing.T) {
	v := startVenue(t, venueRoutes{accountLimits: func(w http.ResponseWriter, call venueCall) {
		reply(w, http.StatusOK, `{"code":200,"user_tier":"advanced","user_tier_name":"advanced_3"}`)
	}})
	c := exchangeClient(t, v, func(cfg *Config) {
		cfg.QuotaConfig = lighter.QuotaConfig{Tier: lighter.TierStandard}
	})
	limits, err := c.AccountLimits(context.Background())
	if err != nil {
		t.Fatalf("AccountLimits: %v", err)
	}
	if limits.UserTier != "advanced" || limits.UserTierName != "advanced_3" {
		t.Fatalf("AccountLimits = %+v, want advanced/advanced_3", limits)
	}
	calls := v.callsTo("/api/v1/accountLimits")
	if len(calls) != 1 {
		t.Fatalf("accountLimits requested %d times, want 1", len(calls))
	}
	if got := calls[0].Query.Get("account_index"); got != strconv.FormatInt(testAccountIndex, 10) {
		t.Errorf("accountLimits account_index = %q, want %d", got, testAccountIndex)
	}
	if calls[0].Header.Get("Authorization") == "" {
		t.Error("accountLimits carried no Authorization header")
	}
}
