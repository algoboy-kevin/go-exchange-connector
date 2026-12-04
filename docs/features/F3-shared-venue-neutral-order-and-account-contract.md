---
id: F3
title: "Shared venue-neutral order and account contract"
layer: "contract"
state: shipped
needs: []
optional_needs: []
specs: [S1]
requirements: [R16]
paths:
  - pkg/contract
blocked: false
body: |
  ## Outcome

  One `Trader` surface plus optional capability interfaces (`BatchLimiter`,
  `CancelAller`, `DeadManSwitch`, `PositionReader`, `AccountReader`,
  `LeverageSetter`, `Feed`), request validators, and a four-way error taxonomy
  (`ErrInvalid`, `ErrUnsupported`, `ErrNotImplemented`, `ErrUncertain`) that the
  venue adapters wrap.

  ## Boundary

  The contract does not define event types — market data is venue-specific — and
  it does not implement retries or throttling; those belong to each venue
  client.
---
