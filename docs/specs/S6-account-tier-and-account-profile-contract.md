---
id: S6
title: "Account tier and account profile contract"
summary: "The venue-neutral account-tier surface every adapter exposes, and how each venue detects its tier."
state: draft
requirements: ['R27']
needs: []
paths: ['pkg/contract', 'pkg/contract/hladapter', 'pkg/contract/bnfutures', 'pkg/contract/bnspot', 'pkg/contract/asfutures', 'pkg/contract/lighteradapter', 'pkg/lighter/exchange']
blocked: false
body: ""
---

## Contract

A venue account has a **tier**: the account level the venue uses to pick rate limits, fees or
latency. Every adapter reports one; a venue with no tier concept reports the neutral
`standard` type so callers read one value and never branch on whether a venue has tiers.

```go
type AccountTier string

const (
    TierStandard AccountTier = "standard"
    TierPlus     AccountTier = "plus"
    TierAdvanced AccountTier = "advanced"
    TierBuilder  AccountTier = "builder"
)

// AccountTierInfo is the detected tier plus the venue's own name for it.
type AccountTierInfo struct {
    Tier AccountTier // the neutral value
    Name string      // the venue's own name, e.g. "advanced_3"; empty when the venue has no name
}

// AccountTierReader reports the account tier, detected on the venue on
// authentication or the first call and cached on the adapter.
type AccountTierReader interface {
    AccountTier(ctx context.Context) (AccountTierInfo, error)
    RefreshAccountTier(ctx context.Context) (AccountTierInfo, error)
}
```

### Detection per venue

| Venue | Source | Tier mapping |
|---|---|---|
| Lighter | `GET /api/v1/accountLimits` `user_tier` / `user_tier_name` (authenticated) | `standard` -> standard; `plus` -> plus; `advanced` (legacy `premium`) -> advanced; `builder` -> builder; an unknown value is a typed error, never a silent standard |
| Hyperliquid | none | standard, no network call |
| Binance USD-M futures | none (fee tiers exist, no tier field on the connector's account reads) | standard, no network call |
| Binance spot | none | standard, no network call |
| Aster perps | none | standard, no network call |

### Wiring

- `pkg/lighter/exchange.Config` accepts the quota tier and the Lighter client uses the detected
  tier to build its `Quota` (`standard` -> the 60/min general bucket only; `plus`/`advanced`/
  `builder` -> the weighted sendTx/cancel buckets), so a Plus/Advanced account is not throttled at
  60/min and a Standard account is never charged volume-quota weights.
- The tier is read once per adapter instance (construction or first call) and cached;
  `RefreshAccountTier` re-reads it.
- A venue with no tier concept returns standard immediately: no HTTP call, no error.
