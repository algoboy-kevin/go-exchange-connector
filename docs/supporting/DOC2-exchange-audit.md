---
id: DOC2
title: 'Exchange connector audit (per exchange)'
kind: "DOC"
summary: 'Per-exchange readiness and the verification status table: which capability was proven on which network, with measured evidence.'
state: current
links: []
body: |
  _Migrated into the david workspace from `docs/EXCHANGE_AUDIT.md` on 2026-12-04 (repo-standard bootstrap, card GEC-PM-BOOTSTRAP). Content unchanged apart from this line and the front matter; the 2026-12-04 verification table below was added later (card GEC-STATE1)._

  # Exchange connector audit (per exchange)

  ## Spot Demo validation — November 5, 2026 (L2 PASS)

  The `testnet` alias was tested against `demo-api.binance.com` using the existing demo key, with local public egress verified as the intended Elastic IP. Authentication, account reads, `/api/v3/order/test`, HMAC WS subscription, BTCUSDT LIMIT_MAKER placement, open-order read-back, cancel by client id, and matching NEW/CANCELED executionReport events all passed. Independent GetOrder confirmed order 80473354479 CANCELED with executedQty 0.00000000; final BTCUSDT open orders zero. One-sample REST place 91.5 ms and cancel 94.8 ms; WS events arrived just before REST acks. No mainnet orders were submitted in this rerun.

  The first Demo WS subscription failed -1104 because the optional server-side `filter` was not accepted. The smoke tool now subscribes without that optional filter and dispatches executionReport locally, with regression coverage. This confirms the existing demo key was valid; the historical -2015 was against the other environment. No fill, batch, reconnect or soak claim follows from this single place/cancel check.

  ## Binance spot "testnet" remap — 2026-11-05 (historical implementation checkpoint)

  - Project `testnet` for Binance spot now maps to Binance **Spot Demo Mode** (REST `https://demo-api.binance.com`, WS API `wss://demo-ws-api.binance.com/ws-api/v3`, market WS `wss://demo-stream.binance.com`). Source: official Demo Mode doc, cached llms-full line 132362; `https://developers.binance.com/en/docs/llms-full.txt`, sha256 `7fe8634d231eacc5564bef1995fe45c1bbc52ea7b7072cc50e3b0d06ad05c68e`. "testnet" here is a project alias; legacy Spot Testnet (`testnet.binance.vision`) is no longer used by this repo. Binance's own legacy testnet is not claimed removed.
  - The 2026-11-05 "Spot testnet: BLOCKED" entry below (-2015) was measured against the legacy testnet host. It does NOT establish that a Demo Mode key is invalid. No live rerun had occurred at this checkpoint; the later successful Demo run is recorded above.

  ## Initial Binance validation — November 5, 2026 (before Spot Demo remap)

  - Local Mac egress through the approved Tokyo Tailscale exit node was verified before every run. All four public dry runs passed; no credentials are recorded here.
  - **Futures testnet (L2): PASS.** One BTCUSDT post-only single place/cancel, then a batch of two place/cancel orders; NEW/CANCELED WS events matched by order id. Independent GET order queries confirmed all three CANCELED with executedQty zero, and open orders empty. Single-sample REST place 142.0 ms, cancel 206.9 ms. Cancel WS event arrived 32.2 ms before REST ack; negative ack-to-WS is arrival ordering, not negative network latency. These are one-sample observations, not percentile estimates or a soak test.
  - **Futures mainnet: BLOCKED.** Signed account reads and private WS connection passed, but place was rejected with -2019 (insufficient margin). No mainnet futures order accepted; final BTCUSDT open orders empty. No balances transferred or leverage changed.
  - **Spot testnet: BLOCKED.** First signed openOrders read returned HTTP 401/-2015 (invalid key, IP or permissions). No order sent.
  - **Spot mainnet: BLOCKED.** Signed reads passed; only 0.35720904 USDT free versus the planned approximately 7.05 USDT order. Safety gate refused before placement; final BTCUSDT open orders empty.
  - The futures checker originally used `/private/ws?listenKey=...`, which returned 404 on both networks. Probing the official documented `/private/ws/<listenKey>` route returned 101 on both; the checker now explicitly selects `KeyInPath: true`, with regression coverage. The native client's query-layout default is retained for compatibility; consumers needing the proven route must select KeyInPath.
  - A shared WebSocket INFO log printed credential-bearing URLs. Connection logging now omits URLs, with a regression test; ephemeral listen keys from the runs were verified invalidated (-1125). Saved validation logs are redacted.
  - No authenticated spot order round trip or accepted mainnet futures order is proven by this run. Prior notes below are historical evidence, not current claims.

  Audited 2026-11-05 against the `exchange-integration` skill. Evidence: code read in this repo, `go build`/`go vet` (clean), `go test -count=1 ./...` (all packages ok). That initial inspection was offline; subsequent venue runs are recorded above and in the verification table.

  Target bar: **market-making speed, lightweight**. That means the order path does not add retries or sleeps on the hot path, the feed never stalls silently, and every order has a measured latency.

  ## Summary

  | Exchange | Market WS | Orders | Order transport | Verdict for MM |
  |---|---|---|---|---|
  | Hyperliquid | ✅ | ✅ native execution + adapter | REST (`/exchange`) | Historical L2/L3 place/cancel and IOC-fill evidence below; signed WS actions and soak unproven |
  | Binance USDS-M | ✅ | ✅ native execution + adapter | REST only | L2 single + batch place/cancel and WS order events passed; mainnet execution blocked by insufficient margin (-2019). No production-soak claim |
  | Polymarket | ✅ | ✅ place/cancel (live cmd exists) | REST (CLOB) | Live test is **ungated** and places real orders. Auth must be checked against V2 |
  | Binance spot | ✅ (market WS in `pkg/binance`) | ✅ native execution + `bnspot` adapter | REST; adapter batches are sequential, not native batches | L2 Demo post-only place/cancel, account/order reads and WS events passed; mainnet placement blocked by low USDT. WS order path unbuilt |
  | Aster perps | ✅ (public streams probed live) | ✅ place/batch/cancel live (v3 API-wallet auth) | REST `/fapi/v3` (same client as Binance futures, opt-in signer seam) | `pkg/aster/futures` + `asfutures` adapter. **L2 mainnet PASS 2026-12-16**: single GTX place / read-back / cancel plus a batch of two, WS NEW and CANCELED matched by oid, final openOrders 0. Countdown-cancel is still L0. Spot unbuilt |

  ## Initial offline code inspection (historical; superseded where noted above)

  | Check | Hyperliquid | Binance USDS-M (`pkg/binance/futures`) | Polymarket (`pkg/polymarket`) |
  |---|---|---|---|
  | Market WS (subscribe / unsubscribe) | `pkg/hyperliquid/hyperliquid.go`, `channels.go`: channel registry, subscription frames | `pkg/binance/binance.go`: `writeSubscribe` (`SUBSCRIBE` method) | `market.go`: incremental `operation:subscribe/unsubscribe`; reconnect resends full set |
  | Reconnect and ping | Shared `pkg/websocket`: reconnect + backoff + flap detection. App ping 50 s, WS ping 20 s | Shared base. WS ping 5 s | Shared base. Ping 5 s. Data-stale watchdog 30 s, but disabled for market WS (quiet markets); consumer runs its own silence watchdog |
  | Read limit (per message) | 1 MiB (`defaultReadLimitBytes`) | 1 MiB | `Config.ReadLimitBytes`, default 1 MiB |
  | Connection limits (24 h lifetime, 200 streams/conn) | ❌ not found in code | ❌ not found in code | not applicable / not found |
  | Inbound message rate limit (10 msg/s on Binance) | ❌ not found | ❌ not found | ❌ not found |
  | Place single | ✅ `exchange/orders.go` `Place([]Order)` | ✅ `orders.go` `NewOrder` | ✅ `PlaceLimitOrders` via `clob.go` (verify endpoint version) |
  | Place batch | ✅ `Place` takes a slice | ✅ `BatchOrders` | ⚠️ signature takes a slice; wire batch (`POST /orders`) not confirmed |
  | Cancel by id | ✅ `CancelByOid`, `CancelByCloid` | ✅ `CancelOrder` (clientOrderID) | ✅ `CancelOrders` |
  | Cancel batch / all | ⚠️ batch via slice; no cancel-all helper | ✅ `CancelBatch`, `CancelAll`, `CountdownCancelAll` | ⚠️ no cancel-all helper found in connector |
  | Open orders | ✅ `OpenOrders` / `OpenOrdersDex` | ✅ `OpenOrders` | ⚠️ not audited in detail |
  | Fills | ✅ `userFills` user channel (commit `6f12792`) | ⚠️ user-data stream exists (`userstream.go`); REST `userTrades` not found in `orders.go` | ⚠️ user WS `/ws/user` exists in `user.go`; verify event shape |
  | Orders over WebSocket | ❌ REST only (WS `post` documented, not used) | ❌ REST only | ❌ REST only (WS order placement not documented by Polymarket) |
  | Quota / weight tracking | ⚠️ 429 handling on info reads only | ✅ records `X-MBX-USED-WEIGHT-1M`, `X-MBX-ORDER-COUNT-10S/1M`, exposed via `Usage()` | ❌ not found |
  | 429 / 418 handling | Info reads: 3 retries, 0.5–2 s backoff (adds up to 3.5 s). Exchange writes: no retry (correct) | `IsRateLimited` detected; **no backoff or throttle**, caller decides | Not audited |
  | Error classes | ✅ `StatusError`, `uncertainError`, rate-limit classifier | ✅ `APIError`, `IsUncertain`, `IsRateLimited`, `IsUnknownOrder` | ⚠️ not audited |
  | Order latency measured | ❌ none in exchange package | ❌ none | ⚠️ market-data latency tracker only (`latencyTracker`), not order ack latency |
  | Testnet / safety default | ⚠️ testnet host supported; check default | ✅ `Network` config, testnet `demo-fapi.binance.com` | ❌ no network switch; test cmd uses live CLOB |
  | Live test cmd | ❌ none (`cmd/test_hyperliquid` is market-data only) | ❌ none (`cmd/test_binance` has no order calls) | ⚠️ `cmd/test_ws` places and cancels a **real** order. **No confirm flag and no dry-run** |
  | Unit tests | ✅ 12 test files, all pass | ✅ `orders_test.go`, `client_test.go`, `userstream_test.go`, pass | ✅ `reconnect_test.go` etc., pass (race not run in this audit) |
  | Working-tree state | ⚠️ 8 modified + 9 untracked files, not committed | ✅ committed (branch `feat/mm-exec`) | ✅ committed |
  | Hot-path cost | Signing via sonirico per action; no retry on writes | Plain `net/http`, HMAC per request, no alloc audit | Not audited |

  ## Original findings, ranked (historical, not the current backlog)

  1. **Polymarket live test places real orders with no gate.** `cmd/test_ws/main.go` calls `PlaceLimitOrders` on the live CLOB with flags only for side, price, size. Add `-live` plus an env confirmation, and a dry-run default. Do this before anyone runs it again.
  2. **No order-latency metric on any exchange.** Add send→ack and ack→WS-event timestamps for every order, with p50/p95 in the live cmd. Nothing measures this today.
  3. **No WebSocket order path anywhere.** Hyperliquid (`post`) and Binance spot (`order.place`, `order.cancel`) both support it. REST-only costs a full HTTPS round trip per order.
  4. **Hyperliquid uncommitted work.** Eight modified and nine untracked files in `pkg/hyperliquid/exchange`, including `dex.go`, `unified.go`, `hip3*_test.go`. Tests pass, but nothing is tagged. Commit with explicit paths once reviewed (AGENTS.md rule).
  5. **Read retries sit on the trading path.** Hyperliquid `postInfo` retries 429s for up to about 3.5 s. A market maker that reads `openOrders` or `clearinghouseState` before quoting will stall. Make the retry budget configurable and set it to zero on the quoting path.
  6. **Binance futures has no throttle.** It records weight but never slows down. Add a token-bucket for weight and order count, sized from `exchangeInfo.rateLimits`, and back off on 429 and on 418.
  7. **Polymarket auth may be on the V1 scheme.** Docs now describe V2 (pUSD, `positionId`, session keys). Check `auth.go` and `signing.go` against `docs.polymarket.com` before any live order.
  8. **Binance user-data stream has no fill cross-check.** Confirm `ORDER_TRADE_UPDATE` fills match REST `userTrades` on testnet.
  9. **Binance spot and Aster are absent.** Not a defect, but the build list below depends on it.

  ## Original build plan (historical; several items now completed)

  1. **Shared order-latency and gated-live harness** in `internal/`: one timer type, one gate (`-live` + env var), testnet default. Used by every exchange cmd. Covers Finding 1 and 2.
  2. **Hyperliquid: commit and harden.** Review the uncommitted diff, commit by explicit path, make read retries configurable (Finding 5), add `cmd/test_hl_orders` (testnet place → read → cancel, prints latency).
  3. **Hyperliquid WS post for orders** (`method: "post"`, `request.type: "action"`). Keep REST as fallback. Compare latency in the harness.
  4. **Binance USDS-M: throttle + live test.** Token bucket on weight and order count (Finding 6), and `cmd/test_binance_orders` on `demo-fapi` with place → cancel → latency.
  5. **Polymarket: V2 auth check, then gate the test.** Verify against the current docs (Finding 7), then add the gate (Finding 1).
  6. **Binance spot connector** (`pkg/binance/spot`): REST plus WS API (`order.place`, `order.cancel`, `order.test`). This is the candidate for the lowest-latency Binance order path.
  7. **Aster connector** (`pkg/aster`): follows the Binance futures layout from `exchange-api-reference/references/aster.md`. Reuse `pkg/binance/futures` signing where the APIs match.

  ## Notes

  - The audit used my own reading of the code, not a separate model. I did not run `gpt-6-astra` (listed in `~/.hermes/config.yaml` on Codex OAuth) because the delegation tool does not let me pin a model for one task. If you want an independent second pass, run it with that model and diff the table.
  - The original audit was untracked. This document is now tracked; original working-tree and no-commit statements refer only to that initial inspection.

  ## Verification status (per feature, per network)

  Levels: **L0** unit test (no network). **L1** read-only live. **L2** live on testnet.
  **L3** live on mainnet, small size. **L4** production soak (fills and fees over time, monitored).
  "Tested" below means the level named, on the commit named. Working-tree claims are
  marked `wt` until the work is committed, then replaced with the SHA.

  Historical HL basis: `853074b` plus then-working-tree changes (`wt`), later included in `a1e63af` / v0.8.1. New Binance rows identify their own validation commits.
  Date: 2026-11-05. Evidence is the run output recorded in this section.

  | Feature | Commit | Level | Network | Evidence |
  |---|---|---|---|---|
  | HL REST place / cancel by oid / batch / cancel by cloid | wt | L3 | mainnet | `test_hl_orders -network mainnet -live -confirm-mainnet -samples 1`, all PASS, orders resting then cancelled |
  | HL REST place / cancel by oid / batch / cancel by cloid | wt | L2 | testnet | `test_hl_orders -network testnet -live -samples 3`, 1 round trip before the request quota ran out, then 1 sample after reserve |
  | HL WS orderUpdates correlation (open / canceled) | wt | L3 | mainnet | ack→ws 80 ms (open), 28 ms (canceled), matched by oid |
  | HL IOC fill round trip (entry, reduce-only exit, userFills, flat) | wt | L3 | mainnet | `test_hl_fill -network mainnet -live -confirm-mainnet`, 9/9 PASS, fee 0.009721 USDC, closedPnl -0.000140 |
  | HL IOC fill round trip | wt | L2 | testnet | `test_hl_fill -network testnet -live`, 9/9 PASS, fee 0.010092 USDC |
  | HL IOC no-fill does not rest | wt | L3 | mainnet | PASS in the fill run (resting=false, openOrders=0) |
  | HL reserveRequestWeight (12,000 weight, ~6 USDC) | wt | L2 | testnet | status ok; **not** run on mainnet (cost rejected by the user) |
  | HL account mode / spot balance reads | wt | L1 | mainnet and testnet | unifiedAccount on mainnet with 101.76 USDC spot; default on testnet |
  | HL market data WS (existing) | 853074b | L1 | mainnet | existing `pkg/hyperliquid` tests; no fresh live run this session |
  | HL HIP-3 / DEX-scoped execution | wt | L0 | none | unit tests only |
  | HL user stream (userFills, orderUpdates) | wt | L2 | testnet | fill test read userFills; the WS fill event itself was not checked |
  | Aster perps execution (REST place/batch/cancel/countdown, user stream) | d6ab3d9 | L0 | none | unit tests with httptest only (signing, routes, caps, error classes, `/ws/<key>` dial) |
  | Aster perps execution, v3 API-wallet auth (place / read-back / cancel / batch / user stream) | 0acfd6d | L2 | mainnet | 2026-12-16 `test_aster_orders -live -confirm-mainnet`, 0 failures: oid 35158629896 NEW 224.1 ms → openOrders → WS open 82.5 ms → cancel 165.1 ms → WS canceled 1.5 ms → gone; batch oids 35158630114/115 placed and cancelled by clientOrderId; final openOrders 0, position flat. Auth: EIP-712 `AsterSignTransaction`/1666 over the urlencoded params with a µs `nonce` and the API-wallet `signer` |
  | Aster perps public market WS | d6ab3d9 | L1 | mainnet | 20 s read-only probe 2026-11-05: bookTicker 272, aggTrade 6, depth 190, kline 6 events for BTCUSDT/ETHUSDT |
  | Binance futures cancel/get by order id | eee4f03 | L0 | none | httptest unit tests |
  | Binance spot REST + user stream implementation | abb6b66 | L0 | none | unit/fake WS coverage; subsequent Demo validation below |
  | Binance futures single/batch place/cancel, matching WS events, order reads | f3717c4 | L2 | futures testnet (demo-fapi) | 3 orders independently CANCELED, zero executed quantity, openOrders=0; single place/cancel 142.0/206.9 ms, N=1 |
  | Binance spot LIMIT_MAKER place/cancel, WS events, account/order reads | bfe375e | L2 | Spot Demo (`testnet` alias) | order 80473354479 independently CANCELED, executedQty=0, openOrders=0; place/cancel 91.5/94.8 ms, N=1 |
  | Binance futures mainnet signed reads + private WS | f3717c4 | L1; execution blocked | mainnet | reads/WS passed; order rejected -2019, none accepted |
  | Binance spot mainnet account/open-order reads | f3717c4 | L1; execution blocked | mainnet | signed reads passed; 0.35720904 USDT below planned ~7.05 USDT; no placement |
  | Polymarket execution | — | not run | — | out of scope for this run |

  ## Verification status (2026-12-04, ff7e175)

  Card GEC-STATE1. Re-read against the tree at `ff7e175` (`development`, `main` = `v0.11.0`). The
  L0–L4 levels above say what was observed on 2026-11-05; this table says what the current tree can
  still prove. A run against an `httptest`/loopback fake server is **not** live acceptance, and "no
  evidence found" is a result, not a gap to be filled with an assumption.

  | Claim | Status | Evidence | Note |
  |---|---|---|---|
  | `pkg/aster/futures` is a working client, not a skeleton | verified-offline | `pkg/aster/futures/futures.go:79` (`New`), `:104` (`NewUserStream`), `:123` (`MarketOptions`); 129 LOC plus 214 LOC of tests | A thin configuration layer over `pkg/binance/futures`: signing, order/batch/cancel and the user stream are the shared client's code. Seven tests, all `httptest`/loopback — signed `POST /fapi/v1/order` shape (`futures_test.go:85`), local batch caps (`:111`), `/ws/<listenKey>` dial (`:204`). None of them proves the Aster venue. |
  | Aster is wired into a shipped consumer | verified-offline | `go-mm-driver/app/venues.go:129` (`binance.AsterProfile()`), `:136` (`WithAsterAccount`); `go-mm-driver/venue/binance/profile.go:63`; in-repo caller `cmd/test_aster_orders/main.go:578` | go-mm-driver's venue switch constructs the Aster profile and account wrapper, so this is not only a probe command. The profile refuses a testnet network (`profile.go:66-68`), matching the mainnet-only tool. Nothing proves an Aster order reached the venue. |
  | BN-perp L2 place/cancel and matching WS events on `demo-fapi` | not-verified | Claim at "Latest Binance validation" above and table row `f3717c4`; no run log, transcript or artifact anywhere in the tree | The 2026-11-05 numbers (3 orders CANCELED, executedQty 0, 142.0/206.9 ms, N=1) are a written record only. Not re-run from this host: no network dial is permitted for this card, Binance is geo-blocked from here (card context), and no `BINANCE_*` key is present (zero matching environment variables). Offline coverage `pkg/binance/futures/*_test.go` (35 tests, `httptest`) proves signing, routes and payload shapes. |
  | BN-spot L2 LIMIT_MAKER place/cancel on Demo (`testnet` alias) | not-verified | Claim at table row `bfe375e`; same absence of an artifact | Same boundary: order 80473354479 and 91.5/94.8 ms are a 2026-11-05 record. Offline coverage `pkg/binance/spot/*_test.go` (29 tests, `httptest`) proves the client's signing and event decoding, not a venue round trip. |
  | Polymarket order entry | code-only | `pkg/polymarket/connector.go:748` (`PlaceLimitOrders`), `:741` doc comment | No repository test exercises it; the only caller is `cmd/test_ws`, which has no `-live` flag (`cmd/test_ws/main.go:78-84`) and places a real CLOB order once its environment is set. Finding 1 above still stands unchanged. |
  | Hyperliquid batch cap 50 | code-only | `pkg/contract/hladapter/adapter.go:19-25` (`maxBatch`), enforced at `:169` and `:226` | The source comment is explicit: "LOCAL cap, UNVERIFIED … Do not treat 50 as a venue limit." The only test (`pkg/contract/hladapter/adapter_test.go:101`) asserts that 51 local requests are refused before any send; it proves nothing about the venue. The gap entry below is correct as written. |
  | go-collector builds against this module | verified-offline | `go-collector/go.mod:15` — `replace github.com/algoboy-kevin/go-exchange-connector => ../go-exchange-connector` | It is a path replace, not a module-proxy pin at the declared `v0.7.3` (`:7`). The `// TEMP` comment at `:12-14` says "drop after pushing tag v0.7.3"; that tag is still unpushed, so the replace is still load-bearing. It resolves the sibling checkout, which is at `development@475630b` (three PRs behind `ff7e175`). |
  | go-mm-driver pins the module by tag | verified-offline | `go-mm-driver/go.mod:7` — `github.com/algoboy-kevin/go-exchange-connector v0.9.0` | A real tag, no `replace` directive, no pseudo-version. Two tags behind `v0.11.0`. |
  | `v0.11.0` is tagged and pushed | verified-offline | `git ls-remote --tags origin 'refs/tags/v0.11*'` -> `77e71fc refs/tags/v0.11.0`, peeled `bd75de1` = `origin/main` | Git evidence, not a venue run. A plain `ls-remote --tags origin` piped to `tail -5` is misleading: tag names sort lexicographically, so `v0.10.0` and `v0.11.0` sit above the `v0.6`–`v0.9` block and fall off the tail. |
  | Every local tag is pushed | not-verified (refuted) | Local tags minus remote tags: `v0.7.3` (`91a1cbc`), `v0.8.0` (`36fd3c3`) | Two unpushed tags. `v0.7.3` is the one the collector's TEMP comment waits on, which is why the replace survived. |

  ## Superseded claims (quoted)

  The status section this table replaces lived in `AGENTS.md` as "Current state (update every
  session)", last written at `v0.8.1` (2026-10-11) and removed by the `david` bootstrap (`8448dff`).
  Quoting the old wording, because two statements are false and one is only half right:

  - "branch `feat/mm-exec` (from feat/reconnect-market, local, NOT pushed)" — superseded:
    `origin/feat/mm-exec` exists today (`git branch -r`).
  - "main = ff51b8a (v0.7.2)" — superseded: `origin/main` is `bd75de1`, tagged `v0.11.0`.
  - "go-collector's TEMP replace points here, so it now builds against this branch" — superseded in
    part: the replace remains (`go-collector/go.mod:15`) but resolves the sibling working copy, now
    `development@475630b`, so it no longer builds that branch.
  - "commit 91a1cbc, local tag v0.7.3, NOT pushed" — still true: `v0.7.3` is absent from
    `git ls-remote --tags origin` today.

  Within this document, one row is also superseded: `| Polymarket execution | — | not run | — | out of
  scope for this run |` — order entry now exists (`pkg/polymarket/connector.go:748`) and is
  code-only, not absent.

  **Remaining validation gaps (per venue)**
  - Fee tiers beyond the observed fees above. Only one fill per side was observed.
  - Partial fills, cancel races with a fill, and a rejected reduce-only order.
  - Reconnect during an order, and WS-only fill events (the fill test checks REST userFills).
  - Batch size cap (50). Still unverified in the docs.
  - L4 anything: no production soak has run.

  **Historical Hyperliquid test-state notes (not current balances or Binance balances)**
  - Testnet: the account held an open BTC long (0.00047) and ETH long (0.0115) from earlier runs. Both were closed on request before the fill test, so the account is flat.
  - Mainnet: the account is flat, with 101.76 USDC in spot and 0 perp equity.
  - Mainnet request quota: each live run consumes address request weight. Reserve was not used on mainnet.

  ## Aster perps notes (d6ab3d9, 2026-11-05)

  - **Design:** `pkg/aster/futures` is configuration over `pkg/binance/futures` (Aster serves the legacy Binance futures layout), not a fork. Differences: host `fapi.asterdex.com`, positions at `/fapi/v2/positionRisk`, user stream at `wss://fstream.asterdex.com/ws/<listenKey>` with no events filter. The Binance package gained two additive options for this (`Config.PositionRiskPath`, `UserStreamConfig.KeyInPath`).
  - **Not tested live:** order place, batch, cancel, countdown, positions, user-stream events. `cmd/test_aster_orders` is written and its refusal paths and dry run ran, but it has never run with `-live`.
  - **Assumptions to confirm on the first live run:** Aster echoes `clientOrderId` in batch place/cancel responses; the `/ws/<listenKey>` ORDER_TRADE_UPDATE payload matches the Binance shape (it matches the doc, not yet seen live); `countdownTime` 0 stops the timer.
  - **Correction:** Aster has a documented testnet website. Signed API and WS behavior have not been validated here and the wallet security warning remains unresolved. The current tool is mainnet-only and requires `-live -confirm-mainnet` plus `ASTER_API_KEY` / `ASTER_API_SECRET`. Do not bypass the warning.
  - **Inherited implementation:** cancel/get by exchange order id now exist in the shared futures client, but have not been exercised against Aster. **Not built:** Aster spot (`sapi.asterdex.com`, v3 wallet signing) and WS order placement (none in the docs checked).
  - **Limits from the docs, not enforced in code beyond what the shared client does:** WS connection 24 h, 10 inbound msg/s, 200 streams per connection; 429 backs off, repeated 429 leads to a 418 IP ban.

  ## Aster perps — v3 API-wallet migration and first live order (2026-12-16, L2 mainnet)

  The venue replaced the HMAC order family: `/fapi/v1/{order,batchOrders,allOpenOrders,openOrders}` answer 404 HTML on `fapi.asterdex.com`, `/fapi/v2/{positionRisk,balance}` still answer `-2014` under a dashboard key, and `/fapi/v3/{order,openOrders,listenKey}` demand a `nonce`. Signed requests now use an Aster Pro **API wallet** (AGENT): `signer` = the wallet address, `nonce` = microseconds, and an EIP-712 signature over domain `AsterSignTransaction`/`1`/`1666`/`0x0`, type `Message{msg:string}`, where `msg` is the urlencoded parameter set including `nonce` and `signer`. `user` is not part of the signed message. Full evidence: issue #20; contract: R11.

  - **Implemented:** additive seam in `pkg/binance/futures` (`Signer`/`APIPrefix`/`HTTPTimeout`/`SignListenKey`; nil signer keeps the HMAC path byte-identical), `pkg/aster/futures` wiring to `/fapi/v3`, the signed listenKey lifecycle, and `-4227`/`-1000`+"nonce" treated as definite non-execution. `pkg/contract/asfutures` surface unchanged.
  - L2 PASS: single GTX place / read-back / cancel and a batch of two on mainnet, WS NEW and CANCELED matched by oid, final openOrders 0.
  - **Measured (one sample, from this Mac over Cloudflare WARP — network-bound, not venue-bound):** cold `GET /fapi/v1/time` warm-up 6.3 s; place send→ack 224.1 ms; ack→WS open 82.5 ms; cancel send→ack 165.1 ms; ack→WS canceled 1.5 ms.
  - **Assumptions now settled:** batch place and cancel-by-clientOrderId both worked (oids echoed per item); the `/ws/<listenKey>` `ORDER_TRADE_UPDATE` payload matches the Binance shape. **Still unproven:** `countdownCancelAll` with `countdownTime` 0 on Aster, and any fill path (no order was allowed to fill — every order was post-only and cancelled).
  - **Operational note:** the tool needs `-live -confirm-mainnet` plus both `ASTER_API_KEY` (wallet address) and `ASTER_API_SECRET` (its private key); a 30 s HTTP timeout is required from this host, where a cold call exceeds the 10 s default.
  - **Limits from the docs, not enforced in code beyond what the shared client does:** WS connection 24 h, 10 inbound msg/s, 200 streams per connection; 429 backs off, repeated 429 leads to a 418 IP ban.
---
