---
id: S5
title: "Lighter venue contract: endpoints, integer scaling, signed transactions, nonce lane and action quota"
summary: "The Lighter (zkLighter) perp DEX contract for pkg/lighter and pkg/lighter/exchange: base URLs and chain IDs, REST reads and WebSocket channels, integer price/size scaling, signed transaction types and the per-API-key nonce lane, account channels, the weighted rolling-minute action-quota buckets and error codes."
state: implemented
requirements: ['R22', 'R23', 'R24', 'R25', 'R26', 'R29']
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

Signing package / Go toolchain decision (R23.1): lift this module's `go.mod` from `go 1.25.3` to
`go 1.26.0` and sign with the official Go SDK `github.com/elliottech/lighter-go v1.0.17` (Apache-2.0,
pure Go, no cgo), which pulls `github.com/elliottech/poseidon_crypto v0.0.15`. The choice and its
evidence lines are recorded under "Verification (R23.1, R23.2)" below.

### Account reads and user stream (R24)

REST: `account`, `accountActiveOrders`, `accountOrderFills`, `pnl`, `positionFunding`. WebSocket:
`account_all/{ACCOUNT_ID}`, `account_all_orders`, `account_all_trades`. A lost account channel fails
the connection (R7).

### Action quota (R25)

Source: https://docs.lighter.xyz/developers/reference/rate-limits.md (Lighter tab). Weighted requests
per rolling minute, per IP and per L1 address.

**Tiers** (REST, excluding `sendTx`/`sendTxBatch`): Standard 60 weighted requests/min; Advanced /
Plus 24,000; Builder 240,000.

**Endpoint weights** (quoted): `nextNonce` 6; `/stream` 90; `accountActiveOrders`,
`accountInactiveOrders`, `accountOrders`, `deposit/latest` 100; `exchangeMetrics`, `executeStats` 120;
`apikeys` 150; `trades` 200; other endpoints 300 (incl. `account`); `transferFeeInfo` 500;
`recentTrades` 600; `rfq/create` 800; the ten 3,000-weight endpoints; `tokens/create` 10,000.
Standard accounts: per-endpoint cap `min(60, 24000/weight)`.

**sendTx / sendTxBatch bucket** (Plus/Advanced/Builder): 6 weight per request, a batch counts as one;
capacity Plus 4,000 req/min and Advanced 4,000 req/min rising with staked LIT (1,000 → 5,000;
3,000 → 6,000; 10,000 → 7,000; 30,000 → 8,000; 100,000 → 12,000; 300,000 → 24,000; 500,000 →
72,000 req/min) — the base 4,000 × 6 = 24,000 weight/min. Builder: the higher limits cover read-only
REST and authenticated WS only — "otherwise, standard account limits apply, including for `sendTx`
and `sendTxBatch`" — so Builder's sendTx bucket is the standard 60 req/min → 360 weight/min.
Cancel-only requests (`sendTx`/`sendTxBatch` containing only `L2CancelOrder`) use their own bucket
with the same limit.

- Standard: one shared general bucket (no separate `sendTx` bucket).
- Per-transaction-type limits: default 40/min; `L2Withdraw` 2/min (and 3 per 2 h);
  `L2UpdateLeverage` 40/min; `L2Transfer` 120/min; `L2ChangePubKey` / `L2ChangeECDSAPubKey` 300/min;
  `L2CreateSubAccount` / `L2CreatePublicPool` 2/min; `L2MintShares` / `L2UnstakeAssets` 1 per 15 s;
  fast withdrawals 10/h.
- WebSocket per-IP: 50 connections, 1,000 subscriptions per connection, 1,000 per IP, 200 unique
  accounts per IP, 200 client messages/min, 50 in flight. Authenticated Advanced (1,000+ staked LIT):
  255 / 1,000 / 5,000 / 5,000 / 1,000 / 50; Builder: 255 / 1,000 / 10,000 / 10,000 / 10,000 / 50.
- Exceeding: HTTP 429 or 405 (WS: disconnection); cooldown: firewall 405 → 60 s, otherwise
  `weight/(totalWeight/60)`; venue codes `23000`, `30009`, `30010`.
- Retry semantics reuse R14: single attempt by default; opt-in retries with exponential backoff,
  Retry-After/cooldown honoured up to a cap, over-cap hint fails immediately, retries consume tokens.
- The budget is exported (per-bucket limit, used, reset, cooldown-until, tier) — consumers pace from
  it; the connector does not hide it. No reserve/boost action exists on Lighter.

### Live testnet observations

**R22.5 — market-data probe, 2026-12-30 (WIB), `https://api.testnet.lighter.xyz` /
`wss://api.testnet.lighter.xyz/stream?readonly=true`, chain 300**

- `GET /api/v1/orderBookDetails`: active markets 4095 ETH `price_decimals=2 size_decimals=4`,
  4096 BTC `1/5`, 4097 SOL `3/3`; `GET /api/v1/orderBooks?market_id=4095` returns one book
  (ETH 4095, `size_decimals 4`, `price_decimals 2`).
- WS `subscribe {"type":"subscribe","channel":"order_book/4095"}`: `subscribed/order_book` snapshot
  `nonce=10196648 begin_nonce=0 offset=3426136 bids=72 asks=78 best_bid=1531.19@130.6172
  best_ask=1531.55@130.4763`; next 50 ms `update/order_book` `begin_nonce=10196648
  nonce=10196651 offset=3426137 bids=2 asks=2` — the update's `begin_nonce` equals the snapshot's
  `nonce`.
- Also observed: `subscribed/ticker`, `subscribed/trade` (51,654-byte snapshot frame — larger than
  the 32 KiB coder/websocket default, so the stream's default read limit is 4 MiB),
  `subscribed/market_stats` (carries an undocumented `open_interest_usd`, ignored), and the venue
  error envelope `{"error":{"code":30005,"message":"Invalid Channel:  (marketId)"}}` for an unknown
  market.

**R23.3 / R23.4 — signed-execution probe, 2026-12-30 (WIB), `https://api.testnet.lighter.xyz`, chain 300**

- Exchange `Client` construction succeeded against the live testnet: `orderBookDetails` returned 6
  markets (4095 ETH `price_decimals=2 size_decimals=4 min_base_amount=0.0050
  min_quote_amount=10.000000`), `nextNonce` returned 0 and seeded the lane.
- Request encoding confirmed by the venue's parse stage: `POST /api/v1/sendTx` with
  `application/x-www-form-urlencoded` `tx_type=<code>&tx_info=<JSON>` and `POST /api/v1/sendTxBatch`
  with `tx_types=[...]`/`tx_infos=[...]`.
- `tx_info` shape per L2 type: L2CreateOrder (14) keys `AccountIndex, ApiKeyIndex, BaseAmount,
  ClientOrderIndex, ExpiredAt, IsAsk, L2TxAttributes, MarketIndex, Nonce, OrderExpiry, Price,
  ReduceOnly, Sig, TimeInForce, TriggerPrice, Type` (integer price/size at the market decimals;
  `Sig` is Go's base64 `[]byte`); L2CancelOrder (15) `AccountIndex, ApiKeyIndex, ExpiredAt, Index,
  L2TxAttributes, MarketIndex, Nonce, Sig`; L2CancelAllOrders (16) `AccountIndex, ApiKeyIndex,
  ExpiredAt, L2TxAttributes, Nonce, Sig, Time, TimeInForce`; L2ModifyOrder (17) `AccountIndex,
  ApiKeyIndex, BaseAmount, ExpiredAt, Index, L2TxAttributes, MarketIndex, Nonce, Price, Sig,
  TriggerPrice`.
- With an unregistered throwaway key (`account_index=1 api_key_index=4`), all four `sendTx` forms and
  `sendTxBatch` return HTTP 400 `{"code":21109,"message":"api key not found"}`; `exchange.Client` maps
  it to `Result{Status: rejected, Code: 21109, Reason: "api key not found"}` with a nil Go error and
  nonces 0,1,2,3 from the lane.

**R23.4 accepted create + cancel** — 2026-12-30 (WIB), chain 300, account 674 / `api_key_index` 5
(ECDSA, `key_type: 1`), market 4095 ETH (`price_decimals=2 size_decimals=4`):

- `POST /api/v1/sendTx` `tx_type=14` `tx_info={"AccountIndex":674,"ApiKeyIndex":5,"BaseAmount":200,
  "ClientOrderIndex":270552,"ExpiredAt":1798600869552,"IsAsk":0,"L2TxAttributes":null,"MarketIndex":4095,
  "Nonce":8,"OrderExpiry":1798603870552,"Price":77326,"ReduceOnly":0,"Sig":"<base64 88 chars>",
  "TimeInForce":2,"TriggerPrice":0,"Type":0}` (post-only limit 773.26 x 0.0200) → HTTP 200
  `{"code":200,"tx_hash":"9c213bad…d3577479","predicted_execution_time_ms":1798600270997}` →
  `Result{TxType:14 Nonce:8 Status:resting OrderIndex:562949951104232 ClientOrderIndex:270552
  RemainingSize:"0.0200"}`; then `tx_type=15` `tx_info={"AccountIndex":674,"ApiKeyIndex":5,
  "ExpiredAt":1798600950547,"Index":270552,"L2TxAttributes":null,"MarketIndex":4095,"Nonce":10,
  "Sig":"<base64 88 chars>"}` → `Result{TxType:15 Nonce:10 Status:canceled
  OrderIndex:562949951104232}`.
- Also accepted: L2ModifyOrder (17) `{"BaseAmount":300,"Index":270552,"Price":69593,"Nonce":9, …}` →
  `resting`, `RemainingSize:"0.0300"`; L2CancelAllOrders (16) `{"Nonce":16,"Time":0,"TimeInForce":0, …}`
  → `canceled`; `POST /api/v1/sendTxBatch` `tx_types=[14,14]` (nonces 11, 12) → two tx hashes, both
  `resting`; `tx_types=[15,15]` (nonces 13, 14) → both `canceled`.
- Venue read-back: `GET /api/v1/tx?by=hash&value=…` → `status 2` (executed) for every hash;
  `GET /api/v1/apikeys?account_index=674&api_key_index=5` → `nonce 17` (the lane's next nonce after
  accepted nonces 8..16); `GET /api/v1/account?by=index&value=674` → `collateral 10000.000000`,
  `pending_order_count 0`, ETH position `0.0000` — unchanged by the probe.
- Note: an accepted `sendTx` carries the literal `message` `{"ratelimit": "didn't use volume quota"}`
  with `code 200` (not an error); `predicted_execution_time_ms` was ~200 ms ahead normally but ~20 s
  ahead once under testnet sequencer load, and the client waits `min(predicted, ConfirmTimeout)`
  before its first `GET /api/v1/tx` poll.

**R24.4 — account probe, 2026-12-30 (WIB), `https://api.testnet.lighter.xyz` /
`wss://api.testnet.lighter.xyz/stream`, chain 300, account 674 / api_key_index 5**

- `Account`: `code=200`, index 674, L1 `0xD8F7…C7b1`, `collateral 10000.000000`,
  `available_balance 10000.000000`, `total_asset_value 10000` (equity `10000`, currency `USDC`),
  `transaction_time 1798600516741670` (µs → 1798600516741 ms), 1 position (ETH 4095 `sign 1`,
  `position 0.0000`), 2 assets (LIT `1000000.00000000`, USDC `margin_balance 10000.000000`);
  `Positions("")` and `Positions("ETH")` returned 0 open positions (zero size filtered).
- `AccountActiveOrders` (auth token signed into the `Authorization` header:
  `<deadline>:674:5:<signature>`) returned `code=200` with 0 orders; with no auth the venue
  answered HTTP 400 `code 20001` `"invalid param : auth query param and Authorization header are
  empty"`. `AccountOrderFills` on market 4095 over 24 h returned `code=200`, `market_id 4095`,
  0 fills; `PositionFunding` (limit 5) returned 0 rows; `pnl resolution=15m` is refused with
  `code 22402 invalid resolution`.
- `Pnl` `resolution=1h` over 6 h returned `code=200` with 2 entries; the entry `timestamp` is Unix
  seconds (1798599600 → 1798599600000 ms), literals `trade_spot_pnl -28878`, `inflow 10000`,
  `spot_inflow 2213482`.
- `UserStream` (`account_all/674`, `account_all_orders/674`, `account_all_trades/674`, each
  subscribe message carrying `auth`): one account-channel message arrived as
  `AccountEvent{IsSnapshot:true, FrameID:2, ConnID:1, Account:674, Assets:2, Positions:1, Trades:0, FundingHistories:0, TransactionTime:1798600516741 ms}`
  (ETH 4095 `qty 0.0000`, LIT/USDC balances); the `account_all` frame carries `transaction_time`
  (µs) and no envelope `timestamp`. An unauthenticated `account_all_orders/674` subscribe returns
  `{"error":{"code":20001,"message":"invalid param : auth field is required: account_all_orders:674"}}`.

## Signing package / Go toolchain decision (R23.1)

**Decision: `go.mod` moves `go 1.25.3` → `go 1.26.0`, and signing uses
`github.com/elliottech/lighter-go v1.0.17`** (Apache-2.0, pure Go, no cgo).

- `elliottech/lighter-go v1.0.17` declares `go 1.26.0` in its own `go.mod`, so importing it makes the
  Go toolchain bump the main module's `go` directive to `1.26.0`; `go.mod` now carries `go 1.26.0`
  and the CI `setup-go` step reads `go-version-file: go.mod`. Local toolchain used: `go1.26.5`.
- Transitive modules: `github.com/elliottech/poseidon_crypto v0.0.15` (declares `go 1.23`, pure Go),
  `golang.org/x/crypto` 0.48.0 → 0.56.0, `golang.org/x/sys` 0.41.0 → 0.47.0,
  `golang.org/x/net` 0.50.0 → 0.57.0 and `golang.org/x/text` 0.34.0 → 0.41.0; `go-ethereum` stays
  v1.17.5 (higher than lighter-go's v1.15.6, MVS keeps it).
- Signing path: `lighter-go/client.NewTxClient(nil, apiKey, accountIndex, apiKeyIndex, chainID)` —
  the nil HTTP client is the offline guarantee: a missing nonce errors instead of calling
  `nextNonce` — plus `types.Construct*` for the L2 forms (`L2CreateOrder`, `L2CreateGroupedOrders`,
  `L2CancelOrder`, `L2CancelAllOrders`, `L2ModifyOrder`). Poseidon2 over the Goldilocks field; a
  32-byte API key signs secp256k1 ECDSA (`key_type 1`), a 40-byte key signs the deprecated ECgFp5
  Schnorr. `tx_info` is the SDK's JSON (`GetTxInfo`), including `Sig` as Go's base64 `[]byte`
  encoding, identical to the shared-library signer the Python/TypeScript SDKs bind.
- Rejected alternative (`go 1.25.3` + `poseidon_crypto` directly): it compiles at 1.25.3 (that
  module declares `go 1.23`), but it would require re-implementing the transaction field packing,
  the attribute hash aggregation and the signature encoding the circuit verifies, copied from the
  SDK. The SDK is the reference implementation; its `go` directive cost is one line plus the CI
  toolchain following it.

## Verification (R23.1, R23.2)

Unit evidence, `pkg/lighter` (go1.26.5, darwin/arm64; `go test -count=1 -race ./pkg/lighter/...`
green):

- R23.1 (`unit`) — signing fixture, ECDSA key deterministic (RFC 6979; Schnorr is randomized and
  only verified with `schnorr.Validate` in `TestSignAcceptsLegacySchnorrKey`):
  - `'"if tx.TxInfo != goldenCreateOrderInfo {" -- pkg/lighter/signer_test.go:178'` — the pinned
    `L2CreateOrder` payload and signed hash `1b698416…c8496878` for limit `3100.00` @2 → `310000`
    and `0.0100` @4 → `100`, then re-verified against the API key.
  - `'"if info.Price != 310000 || info.BaseAmount != 100 {" -- pkg/lighter/signer_test.go:182'`.
  - `'"if tx.TxType != txtypes.TxTypeL2CancelOrder {" -- pkg/lighter/signer_test.go:295'`,
    `'"if tx.TxType != txtypes.TxTypeL2CancelAllOrders {" -- pkg/lighter/signer_test.go:316'`,
    `'"if tx.TxType != txtypes.TxTypeL2ModifyOrder {" -- pkg/lighter/signer_test.go:374'`,
    `'"if tx.TxType != txtypes.TxTypeL2CreateGroupedOrders {" -- pkg/lighter/signer_test.go:393'` —
    the other L2 forms, each pinned by hash and signature-verified; `TestSignCancelAllOrdersWithMarketAttribute`
    shows the attribute changes the signed hash.
  - `'"nonce -1 error = %v, want ValidationError" -- pkg/lighter/signer_test.go:431'` — no nonce is
    ever fetched by the signer.
- R23.2 (`unit`) — per-API-key lane:
  - `'"t.Fatalf("Next = %d, want %d", got, want)" -- pkg/lighter/nonce_test.go:44'` — strictly
    incremental from the seed.
  - `'"t.Fatalf("nonce[%d] = %d, want %d: a nonce was reused or skipped", i, nonce, want)" -- pkg/lighter/nonce_test.go:179'`
    — 16 goroutines × 250 `Next()` calls on one lane, sorted sequence exactly `[seed, seed+4000)`.
  - `TestNonceLaneConcurrentBatchesStayDisjoint`, `TestNonceLaneBatchReservesConsecutiveNonces`
    (`NextN` reserves consecutive nonces for a batch), `TestNonceLaneSeedResyncMovesBothWays`,
    `TestNonceLaneExhaustsAtTheCap`, `TestNonceLaneUnseeded`, and
    `TestConsecutiveSignedTransactionsTakeStrictlyIncrementalLaneNonces` (a lane-seeded nonce
    driven through `SignCancelOrder`, bound to `TxOptions.Nonce`).
  - `'"t.Fatalf("nextNonce called %d times for one seed plus ten local nonces, want 1", hits.Load())" -- pkg/lighter/client_test.go:115'`
    — `GET /api/v1/nextNonce?account_index=3&api_key_index=4` is hit only by `SeedNonce`; a 429 leaves
    the lane untouched (`TestNextNonceFailureLeavesTheLaneUntouched`).

Note on R23.1's "offset": the Lighter `L2CreateOrder` payload has no offset field
(`data-structures-constants-and-errors.md`: order fields are `MarketIndex`, `ClientOrderIndex`,
`BaseAmount`, `Price`, `IsAsk`, `Type`, `TimeInForce`, `ReduceOnly`, `TriggerPrice`, `OrderExpiry`).
`OrderRequest` covers every venue order type (limit, market, stop-loss, take-profit, their limit
variants, TWAP), the trigger price, `OrderExpiry` and the time-in-force; `offset` belongs to the
WebSocket order-book continuity fields (R22/R24).

## Verification (R26)

`pkg/contract/lighteradapter` wraps `pkg/lighter/exchange.Client` behind `contract.Trader`,
`BatchLimiter`, `CancelAller`, `PositionReader`, `AccountReader` and `LeverageSetter` (`Adapter`,
`New(c *exchange.Client) *Adapter`). Mapping recorded here from the adapter's unit tests:

- **Symbol** — the venue's perp symbol (`ETH`) resolves to its `orderBookDetails` market id; a spot
  pair (`ETH/USDC`) or an unknown symbol is `contract.ErrInvalid` and sends nothing.
- **Side** — `BUY`/`SELL` → `IsAsk` 0/1; `Type` is always `LimitOrder`.
- **TIF** — `GTC` → `GoodTillTime` (1), `IOC` → `ImmediateOrCancel` (0), `POST_ONLY` → `PostOnly`
  (2). Lighter requires an `OrderExpiry` on every non-IOC limit order and the contract request has
  no expiry field, so the adapter sets 28 days ahead (docs: 5 minutes to 30 days; the venue SDK's
  default for a resting order). `IOC` carries `OrderExpiry` 0.
- **ClientID** — Lighter's client order index as a decimal string in `[1, 2^48-1]`; empty leaves it
  0. `OpenOrders` echoes the venue order index as `OrderID` and the client order index as
  `ClientID`.
- **Decimals** — `Price`/`Qty` stay exact decimal strings into `exchange.OrderRequest`; the native
  client scales them to integer price/size at the market's `price_decimals`/`size_decimals` and
  returns `FilledSize`/`AvgPrice` as exact decimal strings.
- **Batch limits** — `MaxPlaceBatch`/`MaxCancelBatch` are 50 (`lighter.MaxBatchSize`); an empty or
  larger batch is `contract.ErrInvalid` and sends nothing.
- **Cancel** — `OrderID` (venue order index, `[2^48+1, 2^60-1]`) wins over `ClientID` (client
  order index); both are Lighter's single `Index` field, so a batch may mix them.
- **CancelAll** — immediate cancel-all scoped to the symbol's market via the
  `CancelAllMarketIndex` attribute.
- **Leverage** — `InitialMarginFraction = round(10,000 / leverage)` (`MarginFractionTick`; leverage
  1..10,000); an empty mode keeps the account position's margin mode for that market and is cross
  when there is no position.
- **Results** — native `resting`/`filled` → `Resting`/`Filled`; a venue refusal is a `Rejected`
  result with no Go error; an unconfirmed outcome is `Unknown` and wraps `contract.ErrUncertain`.

Unit evidence, `pkg/contract/lighteradapter` (`go test -count=1 ./pkg/contract/lighteradapter/`
green; 35 top-level tests):

- R26.1 (`unit`) —
  `'"t.Error("Adapter does not implement contract.Trader")" -- pkg/contract/lighteradapter/adapter_test.go:46'`
  — `TestAdapterImplementsTheContract` asserts all six interfaces; the
  `var _ contract.Trader = (*Adapter)(nil)` block in `pkg/contract/lighteradapter/adapter.go`
  proves the same at compile time.
- R26.2 (`unit`) —
  `'"t.Errorf("tx_info %s = %d, want %d", name, got, value)" -- pkg/contract/lighteradapter/adapter_test.go:159'`
  — `TestPlaceOrderMapsContractRequestToLighterCreateOrder` decodes the signed `L2CreateOrder`
  payload: `MarketIndex 4095`, `ClientOrderIndex 1234`, `Price 153155` (1531.55 @2), `BaseAmount
  200` (0.0200 @4), `IsAsk 1`, `TimeInForce 2`, `ReduceOnly 1`, `OrderExpiry` inside the
  5-minute..30-day window. Also `TestTifMapping`, `TestToOrderMapsEveryTifAndSide`,
  `TestPlaceOrderIocCarriesNoExpiry`, `TestToOrderRejectsBadClientID`,
  `TestUnknownSymbolAndSpotPairSendNothing`, `TestPlaceOrderVenueRejectionIsARejectedResult`,
  `TestPlaceOrderFilledMapsDecimalFill`, `TestPlaceOrdersSendOneBatchInRequestOrder`,
  `TestPlaceOrdersVenueBatchRefusalIsAllRejected`, `TestPlaceOrdersOverBatchLimitSendsNothing`,
  `TestPlaceOrderUncertainIsUnknownAndWrapsErrUncertain`,
  `TestPlaceOrdersUncertainIsUnknownAndWrapsErrUncertain`,
  `TestCancelOrderMapsOrderIndexAndClientIndex`, `TestCancelOrdersBatchMapsOrderAndClientIndices`,
  `TestCancelOrderVenueRefusalIsNotCanceled`, `TestCancelOrderUncertainWrapsErrUncertain`,
  `TestCancelAllScopesTheMarketAttribute`, `TestOpenOrdersMapsTheActiveOrdersOfOneSymbol`,
  `TestPositionsMapSignedSizeAndEntryPrice`, `TestAccountReadsTheVenueSnapshot`,
  `TestSetLeverageMapsLeverageToMarginFraction`, `TestSetLeverageEmptyModeKeepsThePositionsMarginMode`.
- R26.3 (`unit`) —
  `'"t.Fatal("README Integrated table has no Lighter row")" -- pkg/contract/lighteradapter/readme_test.go:39'`
  — the row names `pkg/lighter`, `pkg/lighter/exchange`, `pkg/contract/lighteradapter`. Repo
  gates: `go test -count=1 ./pkg/contract/... ./pkg/lighter/...` all ok; `go vet ./...` and
  `gofmt -l .` empty; `david validate` 53 files 0 problems; `david check` 0 errors, 0 warnings.

### Funding history (amended 2026-12-30, R29 / gec #60)

`GET /api/v1/fundings` (public, no Authorization header) — query `market_id` (required, int),
`resolution` (`1h` | `1d`), `start_timestamp` (inclusive, Unix ms, 0..5000000000000, seconds also
accepted by the venue), `end_timestamp` (Unix ms), `count_back` (backward-window hint when
`start_timestamp` is 0). Response: `{code, message, resolution, fundings: [{timestamp (Unix
seconds), value, rate, direction: "long"|"short"}]}` — at most 750 entries per call.
Go API: `Client.Fundings(ctx, FundingsRequest) (Fundings, error)`; `FundingsRequest{MarketID int,
Resolution string, StartTimestamp, EndTimestamp, CountBack int64}`; `Fundings{Code int, Message
string, Resolution string, Fundings []Funding}`; `Funding{Timestamp int64, Value Decimal, Rate
Decimal, Direction string}`. Validation mirrors `Candles` (resolution enum, timestamp bounds,
start <= end, count_back >= 0); quota and error semantics as the other market-data reads; docs
https://docs.lighter.xyz/api/funding/fundings.md.
