---
id: F8
title: "futures funding-rate history read for the carry fact"
layer: "data"
state: shipped
needs: ['F7']
optional_needs: []
specs: ['S4']
requirements: ['R20']
paths: ['pkg/binance/futures/', 'pkg/aster/futures/']
blocked: false
body: ""
---

## Outcome

The shared futures client exposes a typed funding-rate history read (GET /fapi/v1/fundingRate) for
Binance and Aster, with strict decode, forward pagination, constant weight and a typed 429/418.

## Boundary

No consumer logic: go-market-beta R25 / F19 computes Funding7dAPR from it.
