---
id: S1
title: "Venue-neutral order and account contract shapes"
summary: "The request, result, status, error and capability shapes every venue adapter maps onto."
state: approved
requirements: [R16]
needs: []
paths:
  - pkg/contract/interfaces.go
  - pkg/contract/types.go
  - pkg/contract/validate.go
blocked: false
body: |
  ## Contract

  `OrderRequest{Symbol, Side, Price, Qty, TIF, ClientID, ReduceOnly}` with
  `TIF` in `{GTC, IOC, PostOnly}`; `CancelRequest{Symbol, OrderID, ClientID}`;
  `OrderResult{Status, OrderID, ClientID, FilledQty, AvgPrice, Reason, SentAt,
  AckAt}`; `CancelResult{Canceled, OrderID, ClientID, Reason}`; `Status` in
  `{Resting, Filled, Rejected, Unknown}`.

  `Trader` is required. `BatchLimiter`, `CancelAller`, `DeadManSwitch`,
  `PositionReader`, `AccountReader`, `LeverageSetter` and `Feed` are optional and
  discovered by type assertion. Errors: `ErrInvalid` (nothing sent),
  `ErrUnsupported` (venue does not offer it), `ErrNotImplemented` (venue offers
  it, adapter does not), `ErrUncertain` (outcome unknown; reconcile, never
  resend).

  Per-item rejections inside a batch are results with `Status: Rejected`, not a
  call error; an `ErrUncertain` item stops the rest of the batch unsent.

  ## Verification

  `pkg/contract/contract_test.go` pins the validators, the batch limit check and
  the optional-capability assertion; each adapter's tests pin its mapping. This
  spec adds no scope of its own.
---
