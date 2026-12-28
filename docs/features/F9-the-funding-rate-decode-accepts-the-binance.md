---
id: F9
title: "the funding-rate decode accepts the Binance payload shape"
layer: "data"
state: shipped
needs: ['F8']
optional_needs: []
specs: ['S4']
requirements: ['R21']
paths: ['pkg/binance/futures/types.go', 'pkg/binance/futures/funding.go', 'pkg/binance/futures/funding_test.go', 'docs/specs/S4-futures-funding-rate-history-contract.md']
blocked: false
body: ""
---

## Outcome

The funding-rate history decode accepts Binance's optional `markPrice` and `rateType` keys while
keeping the three required keys and the unknown-key refusal.

## Boundary

No new endpoint and no change to FundingRateHistory's request or weight.
