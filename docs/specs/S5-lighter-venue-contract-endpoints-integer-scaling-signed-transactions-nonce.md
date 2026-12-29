---
id: S5
title: "Lighter venue contract: endpoints, integer scaling, signed transactions, nonce lane and action quota"
summary: "The Lighter (zkLighter) perp DEX contract for pkg/lighter and pkg/lighter/exchange: base URLs and chain IDs, REST reads and WebSocket channels, integer price/size scaling, signed transaction types and the per-API-key nonce lane, account channels, the weighted rolling-minute action-quota buckets and error codes."
state: draft
requirements: ['R22', 'R23', 'R24', 'R25', 'R26']
needs: []
paths: ['pkg/lighter/', 'pkg/lighter/exchange/', 'pkg/contract/lighteradapter/']
blocked: false
body: ""
---

## Contract

Lighter (zkLighter perp DEX, lighter.xyz) — docs index https://docs.lighter.xyz/llms.txt (append
`.md` to any page URL), OpenAPI: elliottech/lighter-python `openapi.json`.

### Endpoints

| Environment | REST base URL | WebSocket | Chain ID |
|---|---|---|---|
| Lighter mainnet | `https://mainnet.zklighter.elliot.ai` | `wss://mainnet.zklighter.elliot.ai/stream` | `304` |
| Lighter testnet | `https://api.testnet.lighter.xyz` | `wss://api.testnet.lighter.xyz/stream` | `300` |

REST paths live under `/api/v1/` (root `/` = status, `/info` = info). Robinhood Chain (466324) is
out of scope. First live probe: testnet, chain ID 300.

### REST market data (R22)

`orderBooks`, `orderBookDetails` (source of `price_decimals` and `size_decimals`), `orderBookOrders`,
`recentTrades` / `trades`, `candles`, `funding-rates`. Prices and sizes are integers scaled by the
market decimals — exposed as exact decimal strings in the Go types, never float64.

### WebSocket market data (R22)

- `order_book/{id}` — full snapshot on subscribe, then state updates batched every 50 ms. Continuity:
  `begin_nonce` of an update equals the previous update's `nonce`; `offset` is per API server and
  may jump on reconnect. Gap → one single-flight re-seed (mirror R15).
- `ticker/{id}` (BBO), `trade/{id}` / `trade/all`, `market_stats/{id}` / `market_stats/all`.
- Connection: `readonly=true` query flag for read-only access; optional `auth` token (header or
  query) selects the authenticated tier limits.
- Transport: `pkg/websocket` reconnect/backoff, subscription replay, FrameID/ConnID per R4/R5/R6.

### Signed transactions and the nonce lane (R23)

All writes are signed transactions posted to `POST /api/v1/sendTx` or `/api/v1/sendTxBatch`:
`L2CreateOrder` (limit, offset, time-in-force), `L2CancelOrder` / cancel-all, `L2ModifyOrder` /
grouped orders, `L2UpdateLeverage`, … Each tx carries a nonce that is **strictly incremental per
API key lane**; it is managed locally, and `nextNonce` (weight 6) is used only to seed or resync.
Prices and sizes are integers scaled by the market decimals (`orderBookDetails`).

Signing package / Go toolchain decision (R23.1): [to be recorded by card A — `elliottech/lighter-go`
is `go 1.26.0` while this module is `go 1.25.3`; signing is pure Go over
`elliottech/poseidon_crypto`].

### Account reads and user stream (R24)

REST: `account`, `accountActiveOrders`, `accountOrderFills`, `pnl`, `positionFunding`. WebSocket:
`account_all/{ACCOUNT_ID}`, `account_all_orders`, `account_all_trades`. A lost account channel fails
the connection (R7).

### Action quota (R25)

Source: https://docs.lighter.xyz/developers/reference/rate-limits.md. Weighted requests per rolling
minute, per IP and per L1 address; tiers: Standard 60 req/min, Advanced/Plus 24,000 req/min, Builder
240,000 req/min. Endpoint weights: `nextNonce` 6, `/stream` 90, `accountActiveOrders` /
`accountInactiveOrders` / `accountOrders` 100, `account` 300 (the table lives in the docs).

- Standard: one shared general bucket.
- Plus/Advanced/Builder: `sendTx`/`sendTxBatch` is its own bucket (6 weight per request; a batch
  counts as one); cancel-only requests have their own bucket too.
- Per-transaction-type limits: default 40/min, `L2Withdraw` 2/min, `L2UpdateLeverage` 40/min, …
- WebSocket per-IP: 50 connections, 1000 subscriptions, 200 client messages/min, 50 in flight;
  authenticated Advanced (1,000+ staked LIT) / Builder raise these.
- Exceeding: HTTP 429/405 (WS: disconnection); cooldown = `weight/(totalWeight/60)` for API-server
  limits, 60 s for the firewall; venue codes `23000`, `30009`, `30010`.
- Retry semantics reuse R14: single attempt by default; opt-in retries with exponential backoff,
  Retry-After/cooldown honoured up to a cap, over-cap hint fails immediately, retries consume tokens.
- The budget is exported (per-bucket limit, used, reset, cooldown-until, tier) — consumers pace from
  it; the connector does not hide it. No reserve/boost action exists on Lighter.

### Live testnet observations

[to be recorded by the live-probe cards R22.5 / R23.4 / R24.4]
