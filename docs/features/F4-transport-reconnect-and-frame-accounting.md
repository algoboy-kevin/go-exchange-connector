---
id: F4
title: "Transport, reconnect and frame accounting"
layer: "transport"
state: shipped
needs: []
optional_needs: []
specs: [S2]
requirements: [R4, R5, R6, R7]
paths:
  - pkg/websocket
  - pkg/hyperliquid
  - pkg/binance
  - pkg/polymarket
blocked: false
body: |
  ## Outcome

  The shared WebSocket base (dial, ping/pong, stale watchdog, flap-aware
  backoff), the subscription registry replayed and paced on every reconnect, the
  `FrameID`/`ConnID` stamping and exact drop/drain accounting, and the
  account-channel gap event that makes a reconnect window visible.

  ## Boundary

  The base does not parse payloads or decide routing; each venue client owns its
  decoder and queue. Account-channel semantics exist for Hyperliquid today; the
  same counters exist for Binance and Polymarket but not a gap event.
---
