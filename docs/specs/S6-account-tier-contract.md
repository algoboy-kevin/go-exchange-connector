---
id: S6
title: "Account tier contract"
summary: "The venue-neutral AccountTier / AccountTierReader surface every adapter exposes, detection per venue, and the Lighter quota wiring."
state: implemented
requirements: ['R27', 'R28']
needs: []
paths: ['pkg/contract', 'pkg/contract/hladapter', 'pkg/contract/bnfutures', 'pkg/contract/bnspot', 'pkg/contract/asfutures', 'pkg/contract/lighteradapter', 'pkg/lighter/exchange']
blocked: false
body: ""
---

## Contract

A venue account has a **tier**: the account level the venue uses to pick rate limits, fees or
latency. Every contract adapter reports one through an **optional capability interface** (the same
pattern as `BatchLimiter`, `CancelAller`, `LeverageSetter`); a venue with no tier concept reports
the neutral `standard` value so callers read one value and never branch on whether a venue has
tiers. Tech-lead verdict 2026-12-30: optional interface, not a `contract.Account` field — `Account`
is a per-tick balance snapshot and stays decoupled from slow-changing tier metadata.

```go
type AccountTier string

const (
    AccountTierStandard AccountTier = "standard"
    AccountTierPlus     AccountTier = "plus"
    AccountTierAdvanced AccountTier = "advanced"
    AccountTierBuilder  AccountTier = "builder"
)

// AccountTierReader reports the account tier of the authenticated account.
// Optional capability interface, discovered by type assertion.
type AccountTierReader interface {
    AccountTier(ctx context.Context) (AccountTier, error)
}
```

### Detection per venue

| Venue | Source | Tier mapping |
|---|---|---|
| Lighter | `GET /api/v1/accountLimits` `user_tier` (authenticated), read lazily on the first `AccountTier` call or at a non-fatal init, cached | `standard` -> standard; `plus` -> plus; `advanced` (legacy `premium`) -> advanced; `builder` -> builder; an unknown value is a typed error, never a silent standard |
| Hyperliquid | none | `AccountTierStandard, nil`, no HTTP call |
| Binance USD-M futures | none (no tier field on the connector's account reads) | `AccountTierStandard, nil`, no HTTP call |
| Binance spot | none | `AccountTierStandard, nil`, no HTTP call |
| Aster perps | none | `AccountTierStandard, nil`, no HTTP call |

### Cache and refresh

- `AccountTier(ctx)` never fetches on every call: the tier changes only on an account upgrade /
  `changeAccountTier`, and polling `accountLimits` burns rate-limit budget. The value is cached on
  the adapter (mutex or atomic).
- Lighter's adapter additionally exposes `RefreshTier(ctx) (AccountTier, error)` (a Lighter-only
  extra method, not part of the shared interface) to re-read and re-cache the tier.
- A venue with no tier concept returns `AccountTierStandard, nil` immediately.

### Lighter quota wiring

- `pkg/lighter/exchange` builds the client's `QuotaConfig.Tier` from the detected tier **when the
  caller has not explicitly set one**; an explicit `QuotaConfig.Tier` wins; a failed detection
  falls back to `TierStandard` (never assumes a higher quota).
- `standard` keeps the 60/min general bucket only (weight 1 per action); `plus` / `advanced` /
  `builder` get the weighted sendTx and cancel buckets from the R25 tables.

### Out of scope for v0.20.0

Fee tiers, latency fields, `POST /changeAccountTier` (tier switching), the volume-quota balance,
and a Polymarket contract adapter.

### Guardrails

Purely additive: do not modify `contract.Account`, `AccountReader`, or any existing interface in
`pkg/contract/interfaces.go`; do not change `pkg/lighter/quota.go` bucket math, limits or the
existing `Tier` string values (wire `QuotaConfig.Tier` only); do not alter existing methods or
behaviour in `hladapter`, `bnfutures`, `bnspot` or `asfutures` beyond adding the new method and its
test.
