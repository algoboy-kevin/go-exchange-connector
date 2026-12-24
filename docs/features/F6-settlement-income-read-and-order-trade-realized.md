---
id: F6
title: "Settlement income read and order-trade realized PnL"
layer: "contract"
state: in_progress
needs: [F3]
optional_needs: []
specs: []
requirements: [R18]
paths:
  - pkg/contract
  - pkg/binance/futures
  - pkg/aster/futures
  - pkg/contract/bnfutures
  - pkg/contract/asfutures
blocked: false
body: |
  ## Outcome

  The venue's income history (realized PnL, fees, funding, settlement) as an
  optional contract capability beside `PositionReader` and `AccountReader`, and
  the order-trade update's realized PnL (`rp`) decoded on `OrderUpdate`, so a
  settled position can be booked from the venue's own record.

  ## Boundary

  No new required `Trader` method — the capability is found by type assertion.
  No private-trade, position-history or order-history read, no streaming income
  feed, no retry policy inside the client (it still performs no retries), and no
  new route override: the read rides the signed-route prefix both venues already
  serve (`/fapi/v1/income` on Binance, `/fapi/v3/income` on Aster).
---
