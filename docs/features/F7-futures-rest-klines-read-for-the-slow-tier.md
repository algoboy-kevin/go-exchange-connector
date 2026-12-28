---
id: F7
title: "Futures REST klines read for the slow-tier history fetch"
layer: "market-data"
state: planned
needs: ['F1']
optional_needs: []
specs: ['S3']
requirements: ['R19']
paths: ['pkg/binance/futures', 'pkg/aster/futures']
blocked: false
body: ""
---

## Outcome

The shared Binance futures client (and the Aster profile that mirrors it) exposes a typed `Klines`
read over `GET /fapi/v1/klines` with the exact decimal close string, the endpoint weight charged to
the shared budget, a typed rate-limit error on 429/418, and the live X-MBX-USED-WEIGHT-1M semantics
recorded - so `go-market-beta`'s slow-tier history fetch can read daily bars for the Aster-only
crypto perps (gmb R14, S8).

## Boundary

No change to the WebSocket kline streams (R2), no new client, no change to the archive reader
(R17); the caller owns its pacing and the windowing loop.
