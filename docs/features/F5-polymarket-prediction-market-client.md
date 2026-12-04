---
id: F5
title: "Polymarket prediction-market client"
layer: "prediction-market"
state: in_progress
needs: []
optional_needs: []
specs: []
requirements: [R3, R12, R13]
paths:
  - pkg/polymarket
  - gamma.go
blocked: false
body: |
  ## Outcome

  CLOB market data (price_change, book, last_trade_price) per subscribed asset,
  the RTDS reference-price feed (Binance, Chainlink, equity, 30 s/60 s TWAP),
  Gamma series/event discovery with aligned outcome and token-id lists, and
  signed CLOB order entry.

  ## Boundary

  No Polymarket perps connector, no native CLOB batch call (the client loops
  single posts), no order heartbeat, `GetOrder` or `CancelAll`, and no CTF
  split/merge/redeem coverage in this corpus. The live `cmd/test_ws` order path
  is ungated per DOC2; order entry has no proving repository test here.
---
