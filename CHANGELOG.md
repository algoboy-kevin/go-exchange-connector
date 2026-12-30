# Changelog

All notable changes to this module. Format follows Keep a Changelog.

## [Unreleased]

Nothing yet.

## [0.21.0] — 2026-12-30

Lighter funding history: `pkg/lighter` reads `GET /api/v1/fundings` (R29, F16, S5 amended, gec #60).
Unblocks go-market-beta v0.6.0 R30 — the 7-day funding carry (`Funding7dAPR`) for Lighter listings.

### Added
- `pkg/lighter`: `FundingsRequest{MarketID, Resolution, StartTimestamp, EndTimestamp, CountBack}`,
  `Client.Fundings(ctx, FundingsRequest) (Fundings, error)` and the typed response
  `Fundings{Code, Message, Resolution, Fundings []Funding}` / `Funding{Timestamp (Unix seconds),
  Value Decimal, Rate Decimal, Direction string}` — exact decimal strings, strict exact-key decode.
- Validation mirroring `Candles`: resolution `1h`|`1d`, timestamps 0..5000000000000,
  `start_timestamp <= end_timestamp`, `count_back >= 0`, `market_id >= 0`; an invalid request is
  refused before any HTTP call.
- Public request (no `Authorization` header), charged to the action quota like the other
  market-data reads, 429 classified as rate-limited without retry.
- S5 records the endpoint and the response shape.

### Measured
- Fixture-backed tests: 3-entry history decode (long/short directions, exact decimals) and query
  assertion; empty list; 11 invalid-argument cases with 0 requests; quota charge; 429
  classification; the no-float-fields type guard covers `Fundings`/`Funding`.
- `go test -race ./pkg/lighter` green; `david validate` 59 files / 0 problems, `david check`
  0 errors / 0 warnings.

### Not verified
- The `/api/v1/fundings` response was decoded from the documented OpenAPI shape, not from a live
  Lighter mainnet/testnet call.

## [0.20.1] — 2026-12-30

Patch release: two fixes in the Lighter pieces released in 0.19.0/0.20.0 — the confirmation budget vs
the venue's `predicted_execution_time_ms` (R23.5) and the reconnect test flake (R22.6). No new
requirement phase; R22 and R23 are done (6/6 and 5/5), F10 and F11 shipped again; `david gate
--phase 0.19.0` and `--phase 0.20.0` accepted on the merged tree; `david validate` 57 files /
0 problems, `david check` 0 errors / 0 warnings.

### Fixed
- **GEC-R23 `ConfirmTimeout` vs `predicted_execution_time_ms`** — `pkg/lighter/exchange` cut the
  confirmation budget at `ConfirmTimeout` (5 s default) even when the venue predicted a longer
  execution (`predicted_execution_time_ms` ~20 s under testnet load on run 1), so an accepted
  transaction could read `StatusUnknown` + `IsUncertain` while the venue still reported pending.
  `orders.go` now computes `confirmBudget = max(ConfirmTimeout, predicted_execution_time_ms)` for
  the deadline and lets the first `GET /api/v1/tx` poll wait the venue's full predicted window;
  still-pending at that budget stays `IsUncertain`, context cancellation still aborts, and batch
  submissions pass their prediction too. No new public API or config knob; `ConfirmTimeout` stays
  the floor. Card `t_65debe70` (R23.5), commit `8c49c4d`; test
  `TestConfirmBudgetHonoursPredictedExecutionTime` (4 subtests: predicted > timeout resolves to
  `resting`; still pending at the predicted budget is uncertain; ctx cancel aborts with zero polls;
  batch prediction resolves every item).
- **GEC-R22 reconnect test flake** — `TestStreamReconnectReplaysSubscriptionsAndStampsConnID`
  (`pkg/lighter/ws_test.go`, `ConnID after reconnect = 1, want 2`) flaked under `-race` (9/50 in a
  local repro). Test synchronisation defect, not a stream defect: the test waited on the fake
  venue's server-side accept counter, which advances before the client's handshake returns and
  stamps the new generation. The test now also waits on the stream's `StatusConnected` notice;
  assertion unchanged, no sleep, `ws.go` unchanged. Card `t_9df313c7` (R22.6), commit `bed0d08`;
  R22.2/R22.3/R22.4 evidence lines rebased for the added test lines.

### Not verified in this patch
- Not exercised against the live Lighter testnet (fixture-backed tests only; the ~20 s prediction
  was observed in the R23.4 probe recorded in S5).

## [0.20.0] — 2026-12-30

The account type / tier dimension across the venue-neutral contract (gec #46, S6, R27, R28, F15):
every adapter now reports the account tier — Lighter detects it from `accountLimits.user_tier` and
builds its action-quota budget from it, while the venues with no tier concept report the neutral
`standard`. **Additive**: `pkg/contract` gains the optional `AccountTierReader` capability; no
existing interface or behaviour changes; `contract.Account`, `AccountReader` and
`pkg/lighter/quota.go` bucket math/limits/Tier strings are untouched (tech-lead guardrails).

### Added
- `pkg/contract`: `AccountTier` (`AccountTierStandard = "standard"`, `AccountTierPlus = "plus"`,
  `AccountTierAdvanced = "advanced"`, `AccountTierBuilder = "builder"`), the optional
  `AccountTierReader` interface (`AccountTier(ctx) (AccountTier, error)`), `ValidAccountTier` and the
  shared conformance check `CheckAccountTier(ctx, reader)`.
- `pkg/lighter`: `AccountLimits` (`user_tier`, `user_tier_name`), `AccountLimits.Tier()` (standard /
  plus / advanced + legacy `premium` -> advanced / builder; unknown -> `*lighter.UnknownTierError`),
  `AccountLimitsRequest{AccountIndex, Authorization}` and `Client.AccountLimits`.
- `pkg/lighter/exchange`: `Config.QuotaConfig` — the quota tier is the detected tier when the caller
  has not set one (explicit `Config.Quota` wins, then explicit `QuotaConfig.Tier`, then the detected
  tier, then `TierStandard` on a failed/unknown detection); `Client.AccountLimits(ctx)` signs the
  auth token and charges the quota.
- `pkg/contract/lighteradapter`: `Adapter.AccountTier(ctx)` (detected once, cached) and the
  Lighter-only `RefreshTier(ctx)`.
- `pkg/contract/hladapter`, `bnfutures`, `bnspot`, `asfutures`: `AccountTier(ctx)` returns
  `AccountTierStandard, nil` with **no network call** (`asfutures.Adapter` is an alias of
  `bnfutures.Adapter` and inherits the method).
- README Integrated table: `Account tier` column per venue (Lighter detected from accountLimits;
  the other venues standard; Polymarket — no contract adapter).
- `docs/specs/S6-account-tier-contract.md` (implemented), R27, R28, F15; `david gate --phase 0.20.0`
  accepted.

### Measured
- Unit evidence: `pkg/contract` conformance tests (constants, optional-capability assertion,
  `CheckAccountTier` accept/reject/error propagation); `lighteradapter` mapping table
  standard/plus/advanced/premium/builder, cache (second call does not re-read), `RefreshTier`
  re-read, unknown `user_tier` typed error + not cached, venue refusal propagated; `exchange`
  detected-tier quota buckets (standard 1 bucket, plus/advanced/premium/builder 3 buckets), explicit
  tier and explicit `Quota` precedence, failed detection -> standard 60/min; the four neutral
  adapters assert zero HTTP requests (counting `httptest` server / nil client).
- No live venue call: `accountLimits` fields are fixture-backed from docs.lighter.xyz (OpenAPI);
  the tier read at `exchange.New` is uncharged by the action budget (it precedes the budget it
  selects).

### In scope not yet landed
- Fee tiers, latency fields, `POST /changeAccountTier` switching and the volume-quota balance are
  out of scope per S6; the tier is read-only today.
- Binance/Aster/Hyperliquid tier detection if any of those venues later exposes a tier the
  connector relies on.

### Known limits at cut
- Lighter's tier detection has not been exercised against the live testnet (`accountLimits` was
  not queried live in this release; fixtures only).
- `exchange.New` now issues one authenticated `GET /api/v1/accountLimits` when no explicit quota or
  tier is configured (non-fatal: errors fall back to `TierStandard`).

## [0.19.0] — 2026-12-30

Lighter (`zkLighter`) becomes the third integrated venue: perp market data (REST + WebSocket), signed
order entry over `sendTx`/`sendTxBatch` on a per-API-key nonce lane, account reads and the
authenticated user stream, the Hyperliquid-shaped action-quota budget, and a `contract` adapter
(gec #40, GEC-R22…R26, features F10–F14, spec S5). **Additive**: new `pkg/lighter`,
`pkg/lighter/exchange`, `pkg/contract/lighteradapter`; `go.mod` moves `go 1.25.3 → 1.26.0` for
`github.com/elliottech/lighter-go v1.0.17` (MVS also raises `golang.org/x/crypto`, `x/sys`, `x/net`,
`x/text`); no existing exported symbol is removed or changed.

### Added
- `pkg/lighter` (R23.1–R23.2, R22, R25): `Client` over the REST reads (`orderBookDetails`,
  `orderBooks`, `orderBookOrders`, `recentTrades`, `trades`, `candles`, `fundingRates`) with
  string-backed `Decimal` (never float64); `Stream`/`NewStream` for `order_book/{id}`, `ticker`,
  `trade`, `market_stats` and the locally maintained book with `begin_nonce` continuity and
  single-flight gap re-seed; `Signer` (ECDSA `key_type 1`, legacy Schnorr accepted); `NonceLane`
  per `(account_index, api_key_index)` seeded from `nextNonce`; `Quota` — weighted rolling-minute
  buckets per tier (Standard 60/min general bucket; Plus/Advanced/Builder 24,000/240,000 weighted +
  sendTx/cancel bucket 6 per tx, 4,000→72,000 by staked LIT), 429/405 and venue codes
  23000/30009/30010 classification, opt-in retry with cooldown and Retry-After cap, per-tx-type
  limits, separate stream quotas.
- `pkg/lighter/exchange` (R23.3–R23.4, R24): `Client`/`Config`/`New` — `Place`, `PlaceOrders`,
  `PlaceGrouped`, `Cancel`, `CancelOrders`, `CancelAll`, `Modify`, `SetLeverage`, `UpdateMargin`,
  `Tx`; authenticated reads `Account`, `AccountActiveOrders`, `AccountOrderFills`, `Pnl`,
  `PositionFunding`, `Positions(ctx, symbol)`; `UserStream` over `account_all/{id}`,
  `account_all_orders/{id}`, `account_all_trades/{id}` with typed account/order/fill events and
  fail-on-overflow gap semantics.
- `pkg/contract/lighteradapter` (R26): `Adapter` + `New(*exchange.Client)` implementing
  `contract.Trader`, `BatchLimiter` (50 per batch), `CancelAller`, `PositionReader`,
  `AccountReader`, `LeverageSetter`; README Integrated row.
- `docs/specs/S5-lighter-venue-contract-…md` (implemented) — the full contract, quota tables and the
  live testnet observations; requirements R22–R26, features F10–F14; `david gate --phase 0.19.0`
  accepted.

### Measured (Lighter testnet, chain 300, account 674 api_key_index 5, ECDSA key_type 1, 2026-12-30)
- Market data: `orderBookDetails` 4095 ETH `price_decimals=2 size_decimals=4`, 4096 BTC `1/5`,
  4097 SOL `3/3`; WS `subscribed/order_book` snapshot `nonce=10196648 begin_nonce=0 offset=3426136`,
  next update `begin_nonce=10196648 nonce=10196651 offset=3426137`; a 51,654-byte `trade` snapshot
  (4 MiB read limit).
- Signed execution accepted: `sendTx tx_type=14` (`Price 77326 / BaseAmount 200 / Nonce 8`) →
  `Result{TxType:14 Nonce:8 Status:resting OrderIndex:562949951104232}`; `tx_type=15` `Nonce 10` →
  `canceled`; `L2ModifyOrder` (17), `L2CancelAllOrders` (16), `sendTxBatch [14,14]` → both
  `resting`, `[15,15]` → both `canceled`; every hash `status 2` (executed), `apikeys nonce 17`,
  account unchanged (`collateral 10000.000000`, `pending_order_count 0`, ETH 0.0000).
- Account reads/stream: `account` snapshot (`currency USDC`, `equity 10000`, `collateral 10000`),
  `accountActiveOrders` with a signed token (0 rows), `AccountEvent{IsSnapshot:true, FrameID:2,
  ConnID:1, Account:674, Assets:2, Positions:1, TransactionTime:1798600516741 ms}`; unauthenticated
  account subscribe refused `20001`.
- A Standard-tier `sendTx` answered `{"ratelimit": "didn't use volume quota"}` — Standard accounts
  are not on the volume-quota program and the budget charges them weight 1 against 60/min.

### In scope not yet landed
- Account-type / tier dimension (gec #46): tier is hand-set today (`QuotaConfig.Tier`,
  `exchange.New` defaults to Standard) — no auto-detection of `accountLimits.user_tier` yet.
- Volume-quota balance (earned units, 15 s free allowance, `volume_quota_remaining`) is not modelled.
- Consumer pin bumps to `v0.19.0` in the downstream repos.
- `pkg/contract/lighteradapter` is unit-tested only (no live venue call; the native paths it maps
  were proven live under R23.4/R24.4).

### Known limits at cut
- `pkg/lighter/ws_test.go:558` `TestStreamReconnectReplaysSubscriptionsAndStampsConnID` flaked once on
  PR #48's race suite (`ConnID after reconnect = 1, want 2`) and passed on rerun; carded in triage
  (`t_786a3c40`).
- `ConfirmTimeout` default 5 s vs `predicted_execution_time_ms` ~20 s on a loaded testnet — an
  accepted tx could read `StatusUnknown` at the default (inferred, carded `t_f9c11e84`).
- The `account_all_orders` / `account_all_trades` live payload shape was covered by unit fixtures
  only (testnet account 674 had no orders/fills to observe).
- Sub-account keys not exercised; `L2Withdraw`/`L2Transfer` signed forms not in scope.
- The `david acceptance gate` job is skipped on a `release/**` PR by design; `david validate`
  (53 files, 0 problems) and `david check` (0 errors, 0 warnings) are clean on `release/v0.19.0`.

## [0.18.1] — 2026-12-28

Fix: the funding-rate history decode accepts Binance's live payload (GEC-R21, F9, S4). Binance's
`GET /fapi/v1/fundingRate` rows also carry `markPrice` and `rateType`, which the strict decode
refused (`unexpected key "markPrice"`), so `FundingRateHistory` failed on the Binance venue.

### Fixed
- `pkg/binance/futures`: `FundingRate` gains optional `MarkPrice` and `RateType` (type-checked when
  present, empty when the venue omits them); the three required keys keep their exact types and any
  key beyond the five is still refused. Fixture-backed tests for the Binance row and the Aster
  three-key row; S4 §Response records the live Binance shape.

## [0.18.0] — 2026-12-28

Funding-rate history on the shared Binance USD-M client (the Aster profile inherits it): `GET
/fapi/v1/fundingRate`, so `go-market-beta` can compute the 7-day funding carry fact `Funding7dAPR`
(gec #33, GEC-R20, S4). **Additive**: one method, one request type, one row type and a pagination
helper on `pkg/binance/futures`, re-exported from `pkg/aster/futures`.

### Added
- `pkg/binance/futures`: `Client.FundingRateHistory(ctx, FundingRateHistoryRequest) ([]FundingRate, error)`
  over the public unsigned `GET /fapi/v1/fundingRate`; `FundingRate{Symbol, FundingTime, FundingRate}`
  with `FundingRate` kept as the venue's exact decimal string (never float64) and a strict
  `UnmarshalJSON` (exactly `symbol`, `fundingTime`, `fundingRate`; finite decimal string).
- `NextFundingRateStartMs(rows, limit)` — the next page's `StartMs` (`last fundingTime + 1`) when the
  page is full.
- Strict decode: an Aster HTTP-200 error envelope (`{"status":"ERROR","code":"000002",…}`, e.g.
  `limit > 1000`) and a Binance `{"code":N,"msg":…}` body are typed `*APIError`, never an empty
  result; an unknown symbol's `[]` is an empty result.
- Weight: the endpoint sends no `X-MBX-USED-WEIGHT-1M` header, so the call charges the constant
  `FundingRateHistoryWeight = 1` against the shared per-venue budget; 429/418 return the typed
  rate-limit error.


## [0.17.0] — 2026-12-28

Futures REST klines on the shared Binance USD-M client (the Aster profile inherits it): `GET
/fapi/v1/klines`, so `go-market-beta`'s slow-tier history fetch can read daily bars for the
Aster-only crypto perps (gec #27, GEC-R19). **Additive**: one method, one request type, one bar type
and one weight helper on `pkg/binance/futures`, re-exported from `pkg/aster/futures`. No exported
symbol is removed or changed.

### Added
- `pkg/binance/futures`: `Client.Klines(ctx, KlinesRequest) ([]Kline, error)` over the public
  unsigned `GET /fapi/v1/klines` on the literal `/fapi/v1` path on both venues.
  `KlinesRequest{Symbol, Interval, StartMs, EndMs, Limit}` — at least one of `Limit` or `StartMs`
  set, `Limit` bounded to `KlinesMaxLimit` (1500), a typed `Interval` enum (15 values), invalid
  values rejected before the request. `Kline` decodes the venue's 12-column array strictly; prices
  and volumes stay the venue's exact decimal **strings** (`Open`, `High`, `Low`, `Close`, `Volume`,
  `QuoteVolume`, `TakerBuyBase`, `TakerBuyQuote`), `OpenTime`/`CloseTime` millisecond stamps.
- `pkg/binance/futures`: `KlinesWeight(limit)` — the banded per-IP weight: `[1,100)` 1, `[100,500)`
  2, `[500,1000]` 5, above 1000 10 (limit 0 = the venue default 500). A 429/418 comes back as the
  client's `*APIError` classified by `IsRateLimited`.
- `pkg/aster/futures`: `KlinesRequest`, `Kline`, `KlinesMaxLimit`, `KlinesWeight` re-exports; the
  `Client.Klines` method is inherited from the shared Binance futures client.
- `docs/specs/S3-futures-rest-klines-contract.md` (S3), R19, F7 in the corpus.

### Measured
- Live `X-MBX-USED-WEIGHT-1M` on Aster, observed 2026-12-28 07:58–07:59 UTC with plain
  unauthenticated `GET https://fapi.asterdex.com/fapi/v1/klines`: the header is present on every
  klines 200; the delta each call added was `limit=3` → 1, `limit=99` → 1, `limit=100` → 2,
  `limit=120` → 2, `limit=121` → 2, `limit=499` → 2, `limit=500` → 5; the window is one minute on the
  minute boundary. `Client.Usage().UsedWeight1M` carries the header like every other futures read.
- Fixtures `pkg/binance/futures/testdata/aster_klines_btcusdt.json` and
  `aster_klines_tslausdt.json` (1d, limit 3) decode offline.

### In scope not yet landed
- `go-market-beta`'s slow-tier history fetch (gmb R14, card t_456231a3) — the consumer bump of the
  pin to `v0.17.0` is the next step; the pacing and the windowing loop stay with the caller (gmb
  S7/S8).
- No caller in this module uses `Klines` yet; the tests are `httptest` + fixtures only.

### Known limits at cut
- `Klines` is public/unsigned on both venues — no API-wallet signing path is exercised for this
  route (none is needed).
- `david gate --phase 0.17.0` was not run as a PR gate for this release (the `david acceptance
  gate` job is skipped on `release/**` PRs); `david validate` and `david check` are clean on
  `release/v0.17.0` @ e91d219.

## [0.16.0] — 2026-12-24

The venue's income (settlement) history and the realized PnL of an order-trade update. **Additive**:
one optional contract interface with two types, one signed read with two payload types on
`pkg/binance/futures`, one field on `OrderUpdate`, and the capability on both futures adapters. No
exported symbol is removed or changed and the required `Trader` interface is unchanged, so a consumer
needs no migration beyond the pin.

### Added
- `pkg/contract`: optional `IncomeReader` (`Income(ctx, IncomeRequest) ([]Income, error)`) beside
  `PositionReader` and `AccountReader`, discovered by type assertion. `IncomeRequest{Symbol,
  IncomeType, StartMs, EndMs, Limit}` and `Income{Symbol, IncomeType, Income, Asset, TimeMs, TradeID,
  Info}` — amounts stay the venue's decimal strings, `TimeMs` its millisecond stamp.
- `pkg/binance/futures`: `Client.Income(ctx, IncomeReq)` — signed `GET <prefix>/income`
  (`/fapi/v1/income` on Binance, `/fapi/v3/income` on Aster) through the same `do` path as the other
  reads, so HMAC and API-wallet signing, the usage headers and the error taxonomy are the existing
  ones. Payload types `IncomeReq` and `Income`; `Income` decodes `time` from a JSON number or numeric
  string and `tradeId` from a string or number, like `Account.updateTime`.
- `pkg/binance/futures`: `OrderUpdate.RealizedPnl` from the order object's `rp` (present only on
  `TRADE`; empty when absent).
- `pkg/aster/futures`: `Income` and `IncomeReq` re-exports.
- `pkg/contract/bnfutures` and `pkg/contract/asfutures`: `contract.IncomeReader` — the read mapped
  row for row; a negative start or end is `contract.ErrInvalid` and sends nothing.

### Notes
- Routes and fields confirmed against the venue docs on 2026-12-24: Binance `GET /fapi/v1/income`
  and Aster `GET /fapi/v3/income` carry the same parameters (`symbol`, `incomeType`, `startTime`,
  `endTime`, `limit` default 100 max 1000; weight 30) and the same row fields (`symbol`,
  `incomeType`, `income`, `asset`, `info`, `time`, `tranId`, `tradeId`). Aster also serves
  `/fapi/v3/incomePage` (cursor paging with `page`), but the v3 `income` route takes no `page`
  parameter, so the walk is by time window on both venues.
- `Limit` is the venue page size: zero or above 1000 sends `limit=1000`. A bounded `StartMs..EndMs`
  window that comes back as a full page is split in half until every page is short of the limit, so
  rows sharing a millisecond are not lost at a page seam; a window with no start or end is one
  request over the venue's default window. Rows are returned in window order.

### In scope, not landed
- No streaming income feed, no private-trade or position-history read, and no retry policy in the
  client (it still performs no retries).

### Known limits at cut
- Unit-proven only: the tests drive an `httptest` server with the venue's documented row shape. No
  live venue income read was made for this release, so a green unit lane is evidence of the code
  path, not of the venue.
- A single millisecond holding at least `Limit` rows is capped by the venue's own page size; no
  cursor exists on the shared `income` route to read past it.
- The Aster v3 income read is assumed to answer the documented JSON-number form; the tolerant
  decode for string-encoded numerics has no live Aster capture behind it.

## [0.15.1] — 2026-12-16

The account read moves to the venue's own account totals and the leverage-bracket payload decodes on
both venues. **Additive on the API surface, one behaviour change on `contract.AccountReader`** (see
*Changed*): one `Client` read and its two payload types on `pkg/binance/futures`, one `Config`
override, one absolute route on the Aster profile. No exported symbol is removed and no signature
changes.

### Added
- `pkg/binance/futures`: `Client.Account` (`GET /fapi/v3/account` — signed, parameterless) returning
  `Account` (`totalWalletBalance`, `totalMarginBalance`, `availableBalance`, `assets[]`, `updateTime`)
  and `AccountAsset` (`asset`, `walletBalance`, `availableBalance`, `marginBalance`,
  `unrealizedProfit`, `marginAvailable`). Amounts stay the venue's decimal strings; `updateTime` is
  milliseconds.
- `Config.AccountPath` (default `/fapi/v3/account`) — an absolute route that `APIPrefix` does not
  rewrite, the same seam `PositionRiskPath` and `BalancePath` use.
- `pkg/aster/futures`: `AccountPath = "/fapi/v3/accountWithJoinMargin"`, wired into `New`, and the
  `Account` / `AccountAsset` re-exports.

### Fixed
- `BracketTier` decodes Aster's `/fapi/v3/leverageBrackets` answer. Aster sends every number as a JSON
  string (`{"bracket":"1","initialLeverage":"5","notionalCap":"500000",…}`), so `LeverageBrackets` on
  the Aster profile failed every time with `json: cannot unmarshal string into Go struct field
  BracketTier.brackets.bracket of type int`. `BracketTier` now carries its own `UnmarshalJSON` that
  accepts JSON numbers (Binance) and numeric strings (Aster), keeps the typed `int`/`float64` fields so
  no caller changes, and fails on a value that is neither. An absent or `null` field still reads as
  zero, as before.
- `Account` accepts `updateTime` in either wire form for the same reason: the v3 account routes
  string-encode numerics on Aster.

### Changed
- `contract.AccountReader` on `pkg/contract/bnfutures` and `pkg/contract/asfutures` now maps
  `Equity = totalMarginBalance` and `Available = availableBalance` from the account read, instead of
  the USDT row of the balance read. **Migration line for consumers:** `Equity` was the USDT wallet
  balance and is now the venue's own account total — wallet balance after unrealised PnL on Binance
  USDⓈ-M, and on Aster the join-margin total that folds every collateral asset, so a wallet holding
  its collateral in USD1 no longer reads `Equity = 0` while `availableBalance` is non-zero. A read
  that carries no `totalMarginBalance` is an error rather than a zero-value `contract.Account`.
- `pkg/aster/futures.New` points the account read at `/fapi/v3/accountWithJoinMargin`. The
  non-join-margin `/fapi/v3/account` reports the USDT wallet alone.

### Measured
- Live signed reads on one Aster account at connector `0.15.0` (recorded on the probe card): the USDT
  balance row `0.00000000`, the USD1 row `101.00000000`, `/fapi/v3/account` `totalMarginBalance=0`,
  and `/fapi/v3/accountWithJoinMargin` `totalWalletBalance=99.84307328`
  `totalMarginBalance=99.84307328` `availableBalance=99.96354234`.

### Known limits at cut
- The two Aster account fixtures (`testdata/aster_leverage_brackets.json`,
  `testdata/aster_account_join_margin.json`) are transcribed from that recorded read, not byte
  captures: they carry the values the read reported and omit the fields it did not, as
  `testdata/SOURCES.md` states.
- Unit-proven only: the tests drive an `httptest` server and recover the Aster API wallet from the
  signed wire string. No live venue read was made for this release.
- The Aster recorded read has `totalWalletBalance == totalMarginBalance`, so on the Aster fixture the
  `Equity = totalMarginBalance` mapping cannot be told apart from `Equity = totalWalletBalance`; the
  Binance fixture, whose two totals differ, is what discriminates it.

## [0.15.0] — 2026-12-16

Signed account reads on both futures profiles. **Additive**: two methods and three payload types on
`pkg/binance/futures`, two absolute-route `Config` overrides, and `contract.AccountReader` satisfied by
`pkg/contract/bnfutures` and `pkg/contract/asfutures`. No exported symbol is removed or changed, so a
consumer needs no migration beyond the `replace` it already carries.

### Added
- `pkg/binance/futures`: `Client.Balance` (`GET /fapi/v2/balance`) and `Client.LeverageBrackets`
  (`GET /fapi/v1/leverageBracket`) — signed, parameterless, issued through the same `do` path as every
  other authenticated read, so an API-wallet signer signs them and an HMAC credential signs them
  unchanged. Payload types `Balance` (decimals as strings, `UpdateTime` in milliseconds), `Bracket` and
  `BracketTier` (bracket numbers stay numeric, as the venue sends them).
- `Config.BalancePath` (default `/fapi/v2/balance`) and `Config.LeverageBracketsPath` (default
  `/fapi/v1/leverageBracket`): absolute routes that `APIPrefix` does not rewrite, the same seam
  `PositionRiskPath` already uses. The balance read is v2 while the API prefix is v1, and Aster serves
  these two reads at `/fapi/v3/balance` (weight 5) and `/fapi/v3/leverageBrackets` (weight 1), so neither
  call could be derived from the prefix.
- `pkg/aster/futures`: `BalancePath` and `LeverageBracketsPath` constants, the `Balance`, `Bracket` and
  `BracketTier` re-exports, and both paths wired into `New`.
- `pkg/contract/bnfutures` and `pkg/contract/asfutures`: `contract.AccountReader` —
  `Account(ctx) (contract.Account, error)` reads the USDT row and reports wallet balance as `Equity`,
  available balance as `Available`, the row's `updateTime` as `At` (zero time when the venue sends none),
  and an error when the read carries no USDT row.

### Changed
- A consumer reads an account with one call on Hyperliquid, Binance USDⓈ-M futures and Aster perps:
  `contract.AccountReader` returns `contract.Account{Currency, Equity, Available, At}` on all three.

### In scope, not landed
- `LeverageBrackets` stays native-only — there is no `pkg/contract` bracket interface in this release.
  `pkg/contract/types.go:5-6` keeps native payloads reachable for venue-only features, and Hyperliquid
  has no uniform signed `{notionalCap, notionalFloor, maintMarginRatio, cum}` table to map onto: its
  `meta.marginTables` can be empty on a HIP-3 dex (e.g. `xyz`) and `meta` is unsigned market metadata,
  not a signed account bracket endpoint.

### Known limits at cut
- Both reads are unit-proven only: the tests drive an `httptest` server with the venue's recorded
  payloads and recover the Aster API wallet from the signed wire string. No live venue read was run for
  this release, so a green unit lane is evidence of the code path, not of the venue.

## [0.14.0] — 2026-12-16

Aster perps move to the venue's v3 API-wallet authentication. **Additive** for every existing
consumer: with no signer configured the Binance futures client is byte-identical, and
`pkg/contract/asfutures` keeps the same surface.

### Added
- `pkg/binance/futures`: `Config.Signer` (an `AsterSignerLike`), `Config.APIPrefix`
  (default `/fapi/v1`), `Config.HTTPTimeout` and `Config.SignListenKey`. A nil signer keeps the
  HMAC path — `recvWindow` → `timestamp` → `signature`, `X-MBX-APIKEY` — unchanged.
- `pkg/aster/futures`: `NewWalletSigner(address, privateKey)` implementing Aster's EIP-712
  request signature (domain `AsterSignTransaction` / version `1` / chainId `1666` /
  `verifyingContract` `0x0`, primary type `Message{msg:string}`, `msg` = the urlencoded parameter
  set including a microsecond `nonce` and the API-wallet `signer`), with a lock-free strictly
  increasing nonce.
- `cmd/test_aster_orders`: `SyncTime` warm-up, a 30 s HTTP timeout, a v3 credential preflight and
  the v3 route list in its dry run.

### Changed
- Aster perps authenticate as a Pro **API wallet** (`ASTER_API_KEY` = signer address,
  `ASTER_API_SECRET` = its private key) and use the `/fapi/v3` route family. The venue answered
  `404` on every `/fapi/v1` order route and refused `/fapi/v3` without a nonce, so the previous
  HMAC path could not place an order at all. The user-data stream's listenKey lifecycle is signed
  on the same key.
- `-4227` (request not processed inside its nonce window) and `-1000` naming a nonce are
  classified as definite non-execution: `IsUncertain` is false for both, so a caller re-quotes
  fresh state instead of reconciling an order that never existed.

### Verified
- R11 L2 mainnet pass (2026-12-16, `cmd/test_aster_orders -live -confirm-mainnet`): post-only
  place → `openOrders` → user-stream `NEW` (82.5 ms after the ack) → cancel → `CANCELED` event →
  gone, plus a batch of two cancelled by `clientOrderId`; final openOrders 0 and the position
  flat. Place send→ack 224.1 ms, cancel send→ack 165.1 ms from this host. Evidence record:
  `docs/supporting/DOC2-exchange-audit.md`.

### Not covered
- No fill path was exercised (every order was post-only and cancelled) and `countdownCancelAll`
  with `countdownTime` 0 is still unit-only on Aster. Aster spot is not implemented.

## [0.13.0] — 2026-12-13

Bulk public market data on Binance USDⓈ-M futures. **Additive**: no exported symbol is removed or
changed; three methods, three types, a validation error and its predicate, and one field on
`APIError` are added, and `connector.Version` is `0.13.0`. No new dependency and no signature change,
so a consumer needs no migration beyond the `replace` it already carries.

### Added

- `pkg/binance/futures`: bulk public market data — `Ticker24h`, `BookTicker` and
  `PremiumIndex` over `GET /fapi/v1/ticker/24hr`, `GET /fapi/v1/ticker/bookTicker` and
  `GET /fapi/v1/premiumIndex`. With no symbol each method asks for every listed symbol in
  **one** request (weight 40 / 5 / 10 on Binance USDⓈ-M, the numbers its own connector
  annotates) and returns a slice; with one symbol the same method sends `?symbol=` and
  returns a one-element slice (weight 1 / 2 / 1). The whole-universe forms exist so a bulk
  refresh does not spend one call per symbol against the IP weight budget.
- `pkg/binance/futures`: `Ticker24h`, `BookTicker` and `PremiumIndex` types. Decimals stay
  strings as everywhere in the package, and every numeric field is a pointer, so a field
  the venue omits (no funding rate, no estimated settle price away from settlement) stays
  `nil` instead of being read as zero.
- `pkg/binance/futures`: `APIError.RetryAfter` carries the venue's `Retry-After` header —
  delay-seconds, the form Binance sends on 429/418, or the HTTP-date form — so a rate-limited
  caller waits exactly as long as the venue asked. Parsed for every error response, not only
  the market-data routes.
- `pkg/binance/futures`: `ValidationError` and `IsValidation`, mirroring the spot client, so an
  argument the venue cannot be asked for (more than one symbol to these endpoints, an empty or
  query-breaking symbol) is refused locally and nothing is sent.

### Tests

- `pkg/binance/futures/testdata/`: payloads recorded from `fapi.binance.com` and
  `fapi.asterdex.com` for the three endpoints (single-symbol and all-symbols forms), with
  provenance and the published weights in `testdata/SOURCES.md`. The Aster capture pins the
  claim that Aster answers the same paths with the same JSON, so it needs no shim.

### Measured at cut (2026-12-13, `0395111`, 8-core host, `GOMAXPROCS=2`, `-p 2`, load average 4.4)

- `make check` (fmt-check → vet → default lane → build) 48.5 s, exit 0.
- `make test` (the default lane on its own) 14.5 s, exit 0.
- `make test-race` 75.1 s, exit 0.
- `make acceptance` 14.8 s, exit 0 — `pkg/websocket` 6.26 s (reconnect latency after a stable drop)
  and `pkg/hyperliquid` 5.56 s (pacing).
- `david validate` 31 files, 0 problems; `david check` 0 errors, 0 warnings.
- The wall clocks include compilation and were taken while other lanes were live on this laptop (the
  load average read 4.43 when `make test` was timed), so they are an order of magnitude for a warm
  build cache on this host, not a capacity claim.

### In scope, not yet landed

- `Ticker24h`'s all-symbols form is the heaviest public market-data call the venue has (weight 40,
  `pkg/binance/futures/market.go:40`). It ships, but nothing here schedules it: a bulk refresh loop is
  the caller's pacing problem, and two overlapping refreshes are not deduplicated.
- No all-symbols **stream** variant. The bulk forms are REST snapshots; `pkg/binance/futures` has no
  combined subscription (`!ticker@arr`, `!bookTicker`), so live whole-universe updates still mean one
  stream per symbol or a separate subscription outside this module.
- No bulk depth. The module's only `GET /fapi/v1/depth` call is the per-symbol snapshot that seeds an
  L2 book in `pkg/binance` (`binance.go:1297`), and the futures package has no depth method at all —
  which is why gmb (go-market-beta) keeps per-symbol depth as a fallback in its ingest-budget table
  (`S7`), taken only if a card proves the top-of-book pair is insufficient.

### Known limits at cut

- `X-MBX-USED-WEIGHT-1M` is not accurate for `bookTicker` — the venue says so, and `BookTicker`'s doc
  comment repeats it (`pkg/binance/futures/market.go:74`) — so `Usage()` under-reports after a
  `BookTicker` call. Treat the weight figure as an estimate there, not as headroom to spend.
- The venue's multi-symbol `symbols` JSON parameter is **not** sent by this client: one symbol or all,
  nothing in between, and asking for two or more is a local `ValidationError` before anything goes on
  the wire (`market.go:146`).
- Weights 40 / 5 / 10 and 1 / 2 / 1 are Binance's own published numbers, carried in the fixtures'
  `SOURCES.md` (`testdata/SOURCES.md:38`); Aster is recorded as answering the same paths with the same
  JSON, not as having been weight-checked.
- Verification is offline: the fixtures were captured from `fapi.binance.com` and
  `fapi.asterdex.com` with unauthenticated `GET`s, and every test replays them through `httptest`. No
  test dials a venue.

## [0.12.1] — 2026-12-05

No code change. The 0.12.0 squash commit carried an agent-added
`Co-authored-by: Hermes <hermes@nousresearch.com>` trailer; GitHub resolves that address to an
unrelated account, so the commit appeared to be co-authored by a stranger and that account surfaced in
the repository's contributor list. `main` and `development` were rewritten from `dce856c` onward to
drop the trailer (every tree hash is identical to its 0.12.0 counterpart), and this tag re-points the
release at the clean history.

- `v0.12.0` is unchanged on the registry and in the module proxy (a published version is immutable);
  its commit object stays reachable through the old tag. Only the default-branch history and the
  contributor list are affected.
- No source file differs from `v0.12.0` apart from `version.go` and this entry.

## [0.12.0] — 2026-12-04

Repository standard, test-lane restructure and the requirement corpus. **No exported API change**: no
exported symbol is added, removed or changed, and the only production edits are unexported fields
(clock and environment seams). `connector.Version` is `0.12.0`. The five migrated documents were
added as the same text (`DOC2` and `DOC3` have since been corrected — see Changed below).

### Added

- `.david/` product workspace (`david` v1.2.0): `docs/{requirements,features,specs,reviews,supporting}/`
  and the managed `AGENTS.md` block. `david validate` 0 problems, `david check` 0 errors,
  `david doctor` no unmanaged file, `agents_block: ok`.
- `CONTRIBUTING.md`: branch model (`main` released, `development` next, `wave/N-slug`,
  `gec/<card>-<slug>`), the docs-only allowlist, the task loop, the gates, the three test lanes, the
  live-check and secret rules, the product-model rules, Go conventions and the release procedure.
- `Makefile`: `fmt-check`, `vet`, `test` (default lane, 30 s per-binary cap), `test-race`, `soak`,
  `build` (into a scratch dir), `check`.
- `.github/workflows/gates.yml`: `pull_request` on `development`, `main` and `wave/**`; jobs
  `gofmt, vet, build`, `full test suite (linux)`, `race suite (linux)` (a required context since the
  2026-12-04 cut, see Changed below) and `david acceptance gate` (PR into `development` only, deliberately not a required
  context).
- `REV1` (review item): the decision that `AGENTS.md` is owner-frozen.
- Branch protection on `main` and `development`: required contexts `gofmt, vet, build`,
  `full test suite (linux)` and (from the 2026-12-04 cut) `race suite (linux)`, strict (the branch must be up to date), 0 approving reviews, no force
  pushes, no deletions, conversation resolution required. The `david acceptance gate` job is
  deliberately not a required context (it is skipped for PRs that do not target `development`).
- The requirement corpus for what the connector already ships (card GEC-DAVID1): 16 `R#`
  requirements (76 criteria — 73 `passed` with a resolved `"<line>" -- <path>:<line>`, 3 `not_run`
  for capabilities with no proving test), 5 `F#` features and 2 `S#` specs, every requirement in
  phase `0.12.0`. `david validate` 0 problems, `david check` 0 errors; `david gate --phase 0.12.0`
  refuses on the three `not_run` criteria, as it should.

### Changed

- Status claims reconciled with the tree (card GEC-STATE1). `DOC2` gains a claim-by-claim
  verification table (2026-12-04, `ff7e175`): Aster is `verified-offline` — a thin configuration layer
  with seven `httptest` cases, never run live; the Binance L2 rows are `not-verified` (written records
  with no artifact in the repo, not reproducible from this host); Polymarket order entry is
  `code-only` and `cmd/test_ws` still has no `-live` gate; the Hyperliquid 50-order cap is a local,
  explicitly unverified constant. It also records the two unpushed tags (`v0.7.3`, `v0.8.0`) and that
  go-collector's `// TEMP` path replace is still load-bearing because `v0.7.3` was never pushed.
  `DOC3`'s stale `EXCHANGE_AUDIT.md` references now name `DOC2-exchange-audit.md`, and its batch cells
  say the 50 cap is local. No code changed by that card.
- `AGENTS.md` rewritten to durable rules only, and frozen by owner instruction: its per-session
  "Current state" section is gone, because its newest entry described v0.8.1 while `main` was at
  v0.11.0. Status and open work now live on the `gec` board (card `STATE` comments) and in this file.
  Only the owner changes that file, and `david init` is never re-run there — it rewrites the managed
  block.
- The five documents that lived loose under `docs/` are `david` DOC items: `DOC1` the go-collector
  change request, `DOC2` the per-exchange audit, `DOC3` the feature matrix, `DOC4` the perp collector
  spec, `DOC5` the OBS3 decode-hook report. Content unchanged apart from the front matter and one
  provenance line; the README and AGENTS references now name the new paths.
- `README.md` is a library front page now: what is integrated per venue, install, one runnable Quick
  start sample, and a short docs table. The previous long-form text (package layout, per-venue wire
  notes, supervisor loss accounting, known limits, architecture) moved to
  `docs/supporting/DOC6-usage-and-operations.md`, with one stale `polymarket.New` snippet corrected;
  the three dead links in the old documentation table (`docs/authentication.md`, `docs/ctf.md`,
  `docs/migrating.md` — none of them exists) are gone with it.
- Tests are split into a default lane and an **acceptance lane** (card GEC-TESTLANE1). The two
  wall-clock proofs — `TestReconnectLatencyAfterStableDrop` with its `latencyDropServer`, and the
  pacing tests behind `assertGaps` (`TestSubscribeManyPacing`, `TestReconnectReplayPacedAndConnID`,
  `TestReplayDoesNotBlockReading`, `TestNoDoubleSendDuringReplay`) — moved intact, thresholds and
  sample counts unchanged, into `pkg/websocket/reconnect_latency_acceptance_test.go` and
  `pkg/hyperliquid/subscribe_pacing_acceptance_test.go` under `//go:build acceptance`. `make
  acceptance` runs them (`-p 1`, 300 s per binary) as a local lane, never a CI gate; the default lane
  no longer asserts a wall clock. With the timing assertions out of its way, `race suite (linux)`
  (`make test-race`) is back in `gates.yml` and, after eight green runs across PRs #2–#10, was promoted
to a **required** context on both protected branches at the 0.12.0 cut.
- The default lane is now measurable per package: `make lane-report` (via `scripts/lane-report.sh`)
  runs the same `go test -count=1 -p 2 -timeout 30s ./...` with `-json`, prints every test package's
  elapsed slowest first with a PASS/OVER marker against the 30 s per-binary cap, and exits non-zero
  if any package exceeds it or the lane fails. Recorded baseline on `development` at `475630b`, 8-core
  host, `GOMAXPROCS=2`, `-p 2`, warm build cache, host load average 8–12: 18.59 s / 15.98 s / 17.55 s
  over three consecutive clean runs, slowest package `pkg/binance` at 5.41 s (5.5× under the 30 s
  per-binary cap); `make check` 16–18 s, `make test-race` 43.9 s, `make acceptance` 16.4 s.

### Measured at bootstrap (2026-12-04, `8cc7a9b`, 8-core host, `GOMAXPROCS=2`, `-p 2`)

Superseded for the default lane by the `lane-report` baseline above (16–19 s); kept because it records
the first runner run, the audit counts and the cold-build cost.

- `go vet ./...` 11.4 s; `make test` 57.8 s, 0 failures; `go build ./...` 137.2 s cold (warm
  rebuilds are seconds). `make check` (fmt, vet, test, build) 81.2 s warm, exit 0.
- `make test-race` 125.9 s with 0 failures on its first run, then **1 failure and 2 passes on the same
  commit**: the lane is intermittently red, so it is not a CI gate (owner instruction 2026-12-04).
- 18 packages carry tests, 22 report no test files. Slowest package `pkg/hyperliquid` 7.5 s against
  the 30 s per-binary cap.
- 85 test files audited: 0 subprocess uses (no test compiles or runs a Go binary), 0 real venue
  hostnames, 115 `time.Sleep` sites that are settling windows or bounded polls.
- First CI run: PR #1, run `47335972241` (linux) — `gofmt, vet, build` 19 s, `full test suite
  (linux)` 38 s, `david acceptance gate` 19 s, all pass. The acceptance job was red in 12 s on the
  first attempt: go-david v1.2.0 requires Go >= 1.26 while this module is on 1.25.3, so the job now
  installs the pinned binary with its own Go 1.26 toolchain (`bcdd150`); the repository build still
  uses `go.mod`.

### In scope not yet landed

- Aster: a live order round trip. The client is wired into `go-mm-driver`
  (`app/venues.go:129`) but every test is `httptest` — verified offline only.
- Binance: an L2 re-proof with a transcript. No artifact for the historical live claim exists in the
  repo and this host cannot dial Binance, so `DOC2` records it `not-verified`.
- Polymarket: a `-live` gate on `cmd/test_ws` and a test for the order path (`connector.go:748` is
  `code-only`).
- Hyperliquid: evidence for the 50-order batch cap. `pkg/contract/hladapter/adapter.go:19` says it is a
  local, unverified constant and that 50 must not be treated as a venue limit.
- Consumers: go-collector still carries a `// TEMP` path replace (`go.mod:15`); go-mm-driver still pins
  `v0.9.0`. Neither is updated by this release.

### Known limits at cut

- Every PR merged for this release (#1–#10) is green on all four jobs; `race suite (linux)` has run
  green on six consecutive PRs and is now a required context, so a race failure blocks a merge.
- `david gate --phase 0.12.0` runs on `development` PRs and refuses with exactly three findings
  (`R3.4`, `R9.5`, `R11.5`) — the corpus's honest gaps, not a defect. 76 criteria: 73 `passed`, 3
  `not_run`.
- No live venue verification was performed for this release and none is claimed.
- `make soak` was added during the bootstrap and never executed; the target itself is unproven.
- `workflow_dispatch`, `make soak` on a runner and the wave-branch gate path remain unproven.
  `actionlint` runs inside `gofmt, vet, build`.
- The `0.12.0` corpus, `lane-report` baselines and the CI timings in this section were measured on an
  8-core laptop and on GitHub's 2-vCPU runners respectively; they are not a capacity statement.

## [0.11.0] — 2026-11-13

### Added

- Hyperliquid: optional `Options.OnMarketFrameDecoded` with `FrameDecodeTiming`
  and `DecodeOutcome`. Reports one observation per processed l2Book, trades, bbo,
  or activeAssetCtx frame, plus malformed-envelope failures; never per trade print.
- Original frame identity and receive time are preserved. The elapsed interval
  starts before envelope decoding and ends after payload decoding, excluding queue
  waiting and typed subscriber work. activeAssetCtx retains its intervening
  subscription lookup; an early exit reports `DecodeSkipped`, not success.
- Nil by default: no added clock samples, no queued-frame storage growth, and
  existing event delivery is unchanged. The callback runs synchronously on the
  decode path and must remain cheap, non-blocking and I/O-free.

No dependency changes. Verification is offline with fake frames and loopback
servers; this release does not claim live-venue latency or a production SLO.

## [0.10.0] — 2026-11-13

Baseline v0.9.0. `connector.Version` = `0.10.0`. Additive API: 174 new exported symbols, 0
removed. One signature change: `hyperliquid.NewInfoClient` now takes
`(baseURL string, opts ...InfoOption)` — variadic, source-compatible. No new dependency.
Verification is offline against loopback fake servers only; no live venue.

### Fixed

- websocket: `Close()` no longer hangs when the first dial failed, and no longer holds the manager
  mutex across the close handshake.
- websocket: unsynchronized `cancel`/`done` race removed.
- websocket: reconnect latency after a stable drop: median drop→next-accept 970.33ms before,
  685µs after (max 974.07ms → 11.67ms; loopback server, `ReconnectInterval` 1000ms; H1
  report §4).

### Added

**websocket** — all optional, zero value keeps v0.9.0 behavior:

- `WSOptions.DialGate func(ctx context.Context) error` — consulted before every dial attempt;
  a supervisor can veto or pace dials.
- `WSOptions.SendGate func(ctx context.Context, n int) error` — consulted once per outbound
  frame the websocket package writes (`n` = payload bytes); an error skips that frame only.
- `WSOptions.NoReconnect bool` — after a drop the status stays disconnected and the supervisor
  owns the redial.
- `WSOptions.Logger`.

**Frame provenance and loss accounting** — same shared types for every venue, so one hook serves
all of them:

- every market event carries `FrameID` and `ConnID` (JSON `frame_id`, `conn_id`). `FrameID` is a
  per-connection frame counter stamped before the decode queue and never reset across reconnects.
  It counts frames, not events: acks, pongs, unsubscribed symbols and dropped frames consume an ID
  with no event. A `FrameID` jump inside one `ConnID` is local loss or a frame that produced no event (confirm with
  the drop hook or `Stats()`); a `ConnID` change is a gap of
  unknown size. `FrameID` 0 marks an event synthesized by the connector (Binance depth book seeded
  from REST).
- shared types in the root package: `FrameStats` (`FramesRead`, `FramesDropped`, `FramesDrained`,
  `QueueLen`, `QueueCap`, `QueueHighWater`, `ConnID`, `Disconnects`), `DroppedFrame` (`FrameID`,
  `ConnID`, `At`, `Cause`) and `DropCause` with `DropQueueFull` and `DropDrainedOnDisconnect`.
- per venue: `WSHyperliquid.Stats()`, `WSHyperliquid.SetOnFrameDropped`,
  `WSHyperliquid.ConnID`; `WSBinance.Stats(mkt)` (returns `FrameStats, bool`),
  `WSBinance.SetOnFrameDropped`; `WSPolymarketMarket` and `WSPolymarketRTDS` each `Stats()` and
  `SetOnFrameDropped`.
- the drop hook runs on the goroutine that discarded the frame (read loop or disconnect path): it
  must be cheap, with no blocking and no I/O.
- identity: `FramesRead == delivered + FramesDropped + FramesDrained` (+ at most one frame in
  flight).
- queue depth knobs, same values as before but now explicit: `hyperliquid.Options.EventQueueSize`
  (default 8192), `binance.Options.EventQueueSize` (default 8192),
  `WSPolymarketMarket.SetEventQueueSize` (16384), `WSPolymarketRTDS.SetEventQueueSize` (8192);
  RTDS uses 4 dispatcher workers.

**hyperliquid** — account channels: on an account-bearing connection a full queue no longer drops
the frame. The connection fails and reconnects, and a `HyperliquidGapEvent` (fields
`AccountChannels`, `Cause`, `LostFrames`, `PrevConnID`, `ReceivedAt`, `SeqID`; causes
`HyperliquidGapQueueOverflow`, `HyperliquidGapDisconnect`) is delivered before any frame of the
new generation. Market-only connections are unchanged: drops are counted, no gap event.
Also `TimestampSynthesized`, `Trade` `BatchIndex`/`BatchLen`, `SubscribeMany` + `SubscribeReport` +
`SubscriptionAck` + `SetOnSubscriptionAck` + `Options.SubscribePaceMs`. Gates: `Options.DialGate`, `Options.SendGate`, `Options.NoReconnect` (same contract as `WSOptions`); `SendGate` sees every frame this manager writes.

**binance** — gap-triggered depth re-seeds are gated: one re-seed in flight per book,
`Options.DepthReseedMinInterval` (default 1s per symbol) and `Options.DepthReseedPerMin` (default
300 per minute, shared by all symbols and both markets of one `WSBinance`). HTTP 429/418 pauses all
gap re-seeds for `Retry-After` (default 60s). `WSBinance.DepthReseedStats()` returns
`DepthReseedStats` (`Triggers == Fetched + Coalesced + Deferred`, plus `Failed` and `Paused`).
Initial per-connect seeding is not gated.

**polymarket** — queued frames are still delivered after a disconnect (never drained); frames of an
asset that is mid-resubscribe are no longer dropped at the asset gate.
`WSPolymarketMarket.SetReconnectOnDrop(bool)`, default off: after queue-full drops it rebuilds the
book via `ReconnectMarket`, at most once per 10s per overload episode.

**logging** — `Options.Logger` (hyperliquid, binance), `WSOptions.Logger` (websocket), `SetLogger`
(Polymarket market, RTDS, user WS). Nil means `slog.Default()` resolved at call time, so messages
and behavior are unchanged; a venue logger is also given to its websocket layer.

**Also in this branch** (from the H0 merge of the info/funding branch): `InfoClient` additions
`FundingHistory`, `FundingHistoryAll`, `PredictedFundings`, `MetaAndAssetCtxsDex`, `MetaDexRaw`,
and `InfoOption` helpers `WithHTTPClient`, `WithRateLimit`, `WithRetry`, `HTTPError.RetryAfter`,
`IsRateLimited`.

### Changed

Behavior differs from v0.9.0, API-compatible. By design:

1. Every event carries `frame_id` and `conn_id` JSON keys.
2. `HyperliquidGapEvent` appears on account streams after a reconnect.
3. Account-connection queue overflow fails the connection, so a disconnect or flap is visible.
4. `hyperliquid.DefaultOptions()` returns `EventQueueSize: 8192`.
5. Binance re-seed gate: far fewer REST calls, book repair slightly later.
6. Polymarket mid-resubscribe frames are delivered.
7. RTDS delivery order is documented (order by venue `Timestamp`; `FrameID` only for loss
   detection).
8. `connector.Version` is `0.10.0`, so the outbound User-Agent changes.

### Known limits

- Polymarket market `Stop()` discards queued frames uncounted.
- `SendGate` covers the websocket package's frames and every Hyperliquid frame; the Binance and Polymarket packages write directly on `Conn()` and are not covered.
- `snapshotDepthBook` holds the book mutex across its REST GET; the dispatcher is blocked during a
  fetch.
- User streams still apply inline backpressure: no queue, no counters.
- A quiet-market stale tail and a failed re-seed are logged only.
- After about 10 consecutive drops the reconnect backoff reaches 20-30s, so a drop-heavy network
  looks disconnected for that long.
- Hyperliquid frame counters are a separate implementation from `internal/framestat` (same
  semantics, same shared types).
- The default 300/min re-seed budget is a conservative guess.
- Everything was verified offline against loopback fake servers: no live venue, soak runs of 60s
  (not days), no resource-limit tests.

### Not verified

No live venue was used: all results are from loopback fake servers in this repo.

Earlier releases: see git tags (v0.8.1, v0.9.0).
