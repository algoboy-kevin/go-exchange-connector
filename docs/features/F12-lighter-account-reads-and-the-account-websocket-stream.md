---
id: F12
title: "Lighter account reads and the account WebSocket stream"
layer: "execution"
state: planned
needs: ['F2']
optional_needs: []
specs: ['S5']
requirements: ['R24']
paths: ['pkg/lighter/exchange']
blocked: false
body: ""
---

## Outcome

`pkg/lighter/exchange` exposes the account snapshot, open orders, fills, PnL and position-funding
reads plus the user stream (`account_all/{id}`, `account_all_orders`, `account_all_trades`) with
typed events, and fails the connection when an account channel is lost (R7).

## Boundary

No order entry (F11) and no contract adapter (F14).

