---
id: F1
title: "Market-data streams for Hyperliquid and Binance"
layer: "market-data"
state: shipped
needs: []
optional_needs: []
specs: []
requirements: [R1, R2, R15]
paths:
  - pkg/hyperliquid
  - pkg/binance
blocked: false
body: |
  ## Outcome

  Typed WebSocket market data for Hyperliquid perpetuals and spot, and for
  Binance spot and USD-M futures: books, trades, BBO, asset context, mids and
  candles on Hyperliquid; bookTicker, aggTrade, kline and depth on Binance, with
  a locally maintained and sorted book. Depth-gap re-seeding is bounded by the
  shared budget so a gap flood cannot become a REST storm.

  ## Boundary

  No Hyperliquid spot execution (the same API with asset id `10000 + index`),
  no Binance `Amend` or `TWAP` placement, and no Aster spot. Venue-side
  verification is recorded in DOC2/DOC3; this feature's requirements cite only
  repository tests.
---
