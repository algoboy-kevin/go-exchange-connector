---
id: F16
title: "Lighter funding history read"
layer: "venue"
state: planned
needs: ['F13']
optional_needs: []
specs: ['S5']
requirements: ['R29']
paths: ['pkg/lighter/rest.go', 'pkg/lighter/rest_types.go', 'docs/specs/S5-lighter-venue-contract-endpoints-integer-scaling-signed-transactions-nonce.md']
blocked: false
body: ""
---

## Outcome

pkg/lighter exposes GET /api/v1/fundings so a consumer (gmb R30) can compute a 7-day funding carry
per Lighter market without hand-rolling the venue endpoint.

## Boundary

Public market-data read only: no authenticated request, no signed transaction, no WebSocket change.
