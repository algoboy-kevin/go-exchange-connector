---
id: F13
title: "Lighter action-quota budget and rate-limit classification"
layer: "transport"
state: shipped
needs: ['F4']
optional_needs: []
specs: ['S5']
requirements: ['R25']
paths: ['pkg/lighter']
blocked: false
body: ""
---

## Outcome

`pkg/lighter` carries an exported action-quota budget modelled on Lighter's weighted rolling-minute
limits (per IP and per L1 address, tier dependent, separate sendTx/cancel buckets for
Plus/Advanced/Builder), readable through `Quota()` as a per-bucket snapshot, with 429/405 and venue
error-code classification, computed cooldown, and R14's opt-in retry semantics.

## Boundary

No reserve/boost transaction (Lighter has none), no consumer-side pacing model.

