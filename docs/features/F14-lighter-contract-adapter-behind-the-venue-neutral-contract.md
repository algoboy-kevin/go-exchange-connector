---
id: F14
title: "Lighter contract adapter behind the venue-neutral contract"
layer: "contract"
state: shipped
needs: ['F3']
optional_needs: []
specs: ['S5']
requirements: ['R26']
paths: ['pkg/contract/lighteradapter']
blocked: false
body: ""
---

## Outcome

`pkg/contract/lighteradapter` wraps `pkg/lighter/exchange.Client` behind `contract.Trader`,
`BatchLimiter`, `CancelAller`, `PositionReader`, `AccountReader` and `LeverageSetter`, in the same
shape as `pkg/contract/hladapter`, and the README Integrated table carries the Lighter row.

## Boundary

Adapter only; native packages keep their own payloads.

