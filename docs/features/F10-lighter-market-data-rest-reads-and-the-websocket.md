---
id: F10
title: "Lighter market data: REST reads and the WebSocket order-book stream"
layer: "market-data"
state: in_progress
needs: ['F1', 'F4']
optional_needs: []
specs: ['S5']
requirements: ['R22']
paths: ['pkg/lighter']
blocked: false
body: ""
---

## Outcome

`pkg/lighter` exposes Lighter's REST market-data reads (`orderBooks`, `orderBookDetails`,
`orderBookOrders`, `recentTrades`, `candles`, `funding-rates`) and its WebSocket market-data
channels (`order_book/{id}`, `ticker/{id}`, `trade/{id}`, `market_stats/{id}`) as typed Go data,
with a locally maintained order book (snapshot + 50 ms batches, `begin_nonce` continuity,
single-flight re-seed) over the shared `pkg/websocket` transport.

## Boundary

No execution and no account reads (F11, F12); Robinhood Chain endpoints out of scope; first live
probe is testnet (chain 300).

