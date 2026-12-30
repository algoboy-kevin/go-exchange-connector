---
id: F15
title: "Account tier dimension across the venue-neutral contract"
layer: "contract"
state: planned
needs: ['F3']
optional_needs: []
specs: ['S6']
requirements: ['R27', 'R28']
paths: ['pkg/contract', 'pkg/contract/hladapter', 'pkg/contract/bnfutures', 'pkg/contract/bnspot', 'pkg/contract/asfutures', 'pkg/contract/lighteradapter', 'pkg/lighter/exchange']
blocked: false
body: ""
---

## Outcome

One venue-neutral `AccountTierReader` capability on every contract adapter: Lighter detects its
tier from `accountLimits.user_tier` and feeds the R25 quota budget from it; Hyperliquid, Binance
USD-M futures, Binance spot and Aster report the neutral `standard` with no network call. Issue #46.

## Boundary

No fee or latency tables, no `changeAccountTier` switching, no volume-quota balance; no Polymarket
contract adapter.
