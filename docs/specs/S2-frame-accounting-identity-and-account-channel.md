---
id: S2
title: "Frame-accounting identity and account-channel gap semantics"
summary: "The counters a consumer can trust: FrameID/ConnID stamping, one identity per delivered frame, and the gap event that covers an account-channel reconnect."
state: approved
requirements: [R6, R7]
needs: []
paths:
  - pkg/hyperliquid/provenance.go
  - pkg/hyperliquid/hyperliquid.go
  - pkg/websocket
blocked: false
body: |
  ## Contract

  For one connection generation `ConnID`:

      FramesRead = delivered + FramesDropped + FramesDrained

  `FrameID` is assigned on the read loop before the bounded queue, so a frame
  that is later dropped still consumed an id; within one `ConnID` the ids a
  consumer sees are exactly the frames that were not dropped. A market-only
  overflow drops and counts but does not fail the connection. An account-bearing
  overflow fails the connection and is followed, before any frame of the new
  generation, by a synthetic `HyperliquidGapEvent` (`FrameID: 0`, monotonic
  `SeqID`, `PrevConnID`, `ConnID`, `LostFrames`, `Cause`, `AccountChannels`).
  A plain drop on an account connection also emits the gap, with
  `LostFrames: 0`, because the venue may have sent fills while the socket was
  down.

  ## Verification

  `pkg/hyperliquid/provenance_test.go` checks the identity on a 200-frame flood,
  the gap ordering and the lost-frame arithmetic. Binance and Polymarket reuse
  the counters; they do not emit a gap event.
---
