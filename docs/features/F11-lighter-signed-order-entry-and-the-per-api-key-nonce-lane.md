---
id: F11
title: "Lighter signed order entry and the per-API-key nonce lane"
layer: "execution"
state: in_progress
needs: ['F2']
optional_needs: []
specs: ['S5']
requirements: ['R23']
paths: ['pkg/lighter', 'pkg/lighter/exchange']
blocked: false
body: ""
---

## Outcome

`pkg/lighter/exchange` signs and submits Lighter transactions (L2CreateOrder, L2CancelOrder,
cancel-all, L2ModifyOrder, grouped orders) to `sendTx` / `sendTxBatch` with integer scaled prices and
sizes, a locally managed strictly incremental per-API-key nonce lane, and typed results. The
signing-package / Go-toolchain choice is settled and recorded in S5.

## Boundary

Native venue payloads only (`pkg/lighter/exchange` does not import `pkg/contract`); account reads
and the user stream are F12; the contract adapter is F14.

