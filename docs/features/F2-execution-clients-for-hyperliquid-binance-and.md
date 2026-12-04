---
id: F2
title: "Execution clients for Hyperliquid, Binance and Aster"
layer: "execution"
state: in_progress
needs: []
optional_needs: []
specs: [S1]
requirements: [R8, R9, R10, R11, R14]
paths:
  - pkg/hyperliquid/exchange
  - pkg/binance/futures
  - pkg/binance/spot
  - pkg/aster/futures
blocked: false
body: |
  ## Outcome

  Signed REST order entry per venue: Hyperliquid `/exchange` actions (place,
  cancel by oid or cloid), Binance USD-M futures (single, native batch, cancel
  batch, cancel-all, countdown cancel), Binance spot (LIMIT_MAKER, cancel by
  either id) and Aster perps as configuration over the futures client. Also the
  `/info` read client with its opt-in retry and token-bucket budget.

  ## Boundary

  No WebSocket order placement anywhere (documented for Hyperliquid and Binance
  spot, unproven and unbuilt); no Binance `Amend`, `TWAP` or trigger builders; no
  Aster spot. Native order-entry tests are httptest only — DOC2 records the L2
  venue runs, including a mainnet margin rejection and an Aster run that never
  happened.
---
