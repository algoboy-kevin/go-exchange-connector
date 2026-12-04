---
id: DOC5
title: 'OBS3-H1 - optional true market-frame decode timing'
kind: "DOC"
summary: 'Report for the optional Hyperliquid frame-decode timing hook, released as v0.11.0.'
state: current
links: []
body: |
  _Migrated into the david workspace from `docs/reports/OBS3-decode-hook.md` on 2026-12-04 (repo-standard bootstrap, card GEC-PM-BOOTSTRAP). Content unchanged apart from this line and the front matter._

  # OBS3-H1 — optional true market-frame decode timing (connector candidate)

  Status: implementation + tests complete, gates green, **not committed / not tagged / not pushed**.
  Parent owns review, Version/CHANGELOG, tag and publication of v0.11.0. Baseline `main` = 52518c3.

  ## What was added

  `pkg/hyperliquid/decode_timing.go` (new), a small block in `pkg/hyperliquid/hyperliquid.go`
  (one `Options` field, one private clock field + constructor assignment, `processFrame` and the
  four public-market handlers), and `pkg/hyperliquid/decode_timing_test.go` (new).

  Nothing else changed: no frame/event struct growth, no new transport or parser, no module/VERSION/
  CHANGELOG/README/AGENTS edits, no private/account channel or queue/drop/reconnect/gate behaviour.

  ### Frozen API (as specified)

  ```go
  type DecodeOutcome string

  const (
  	DecodeSucceeded DecodeOutcome = "ok"
  	DecodeFailed    DecodeOutcome = "error"
  	DecodeSkipped   DecodeOutcome = "skipped"
  )

  type FrameDecodeTiming struct {
  	FrameID     uint64
  	ConnID      uint64
  	ReceivedAt  time.Time
  	StartedAt   time.Time
  	CompletedAt time.Time
  	Channel     Channel
  	Outcome     DecodeOutcome
  }

  // Options
  OnMarketFrameDecoded func(FrameDecodeTiming) `json:"-"`
  ```

  No exported clock option. `WSHyperliquid.decodeNow` is private, set to `time.Now` in
  `NewWithOptions`, and replaced only by package tests.

  ## Boundary that is actually measured

  - `StartedAt` — one `decodeNow()` sample immediately **before** the envelope `json.Unmarshal` in
    `processFrame`. Sampled only when `OnMarketFrameDecoded != nil`; the whole entry block is skipped
    otherwise.
  - `CompletedAt` — one `decodeNow()` sample inside `observeMarketDecode`, immediately **after** the
    relevant payload unmarshal returns and **before** subsequent event conversion,
    `DispatchEvent` and the application dispatcher. For activeAssetCtx, its existing
    subscription lookup between outer and inner unmarshal is included; this is elapsed
    decoder-path time, not pure JSON CPU time. Other covered handlers finish before filtering.
  - `ReceivedAt` — the frame's original `f.rx` (read-loop receive time), not restamped.
  - Duration = `CompletedAt.Sub(StartedAt)`: envelope + payload decoding. Queue waiting and typed
    subscriber work are outside it. One observation per processed wire frame, never per event/print.

  | Situation | Observation |
  |---|---|
  | l2Book / bbo / trades payload decoded (even if the coin is then filtered out) | 1 × `ok` |
  | trades frame with N prints, empty array, or mixed subscribed batch | 1 × `ok` for the frame (not N) |
  | activeAssetCtx outer **and inner** ctx decoded | 1 × `ok`, after the inner unmarshal |
  | activeAssetCtx exits at the existing early unsubscribed check (inner ctx never decoded) | 1 × `skipped` — partial decode, **not** success |
  | activeAssetCtx outer error, or inner ctx error | 1 × `error` (channel known) |
  | malformed payload on l2Book / trades / bbo / activeAssetCtx | 1 × `error` (channel known) |
  | malformed envelope | 1 × `error`, `Channel == ""` (application maps to unknown) |
  | allMids, candle, orderUpdates, userFills, subscriptionResponse, pong, error, unknown channel | 0 |
  | synthetic gap notice (`f.gap != nil`) | 0 (returns before the entry sample) |

  The callback is synchronous on the dispatcher's decode goroutine, must be cheap/non-blocking/
  I/O-free and must not call `Stop` or re-enter; panics are not swallowed. With a nil callback there
  are **no** clock reads and decoding, payloads, event order, queue depth and drop behaviour are
  unchanged.

  One truthful detail: with the hook installed, a frame on an out-of-scope channel still takes the
  one entry sample (it must precede the envelope unmarshal, before the channel is known) and produces
  no observation. Verified by `TestDecodeHookNonPublicAndControlChannelsProduceNothing` (exactly one
  clock read per such frame, never a completion read).

  ## Test history (real RED → GREEN)

  RED was the minimal-API-only state: types + `Options` field + `decodeNow` present, no wiring.

  ```
  --- FAIL: TestDecodeHookObservesL2BookOnce (0.00s)
      decode_timing_test.go:166: observations = 0, want exactly 1 (hook not wired into the decode path?)
  FAIL	github.com/algoboy-kevin/go-exchange-connector/pkg/hyperliquid	0.332s
  ```

  Then the book path was wired → GREEN; then bbo/trades, then the ctx paths, then failures,
  non-observations, dispatch-exclusion and nil-parity, each run before moving on.

  New tests (`pkg/hyperliquid/decode_timing_test.go`): 14 top-level tests + 4 table subtests = 18
  cases, all passing. Package-wide, `go test -v ./pkg/hyperliquid` reports **184 passing cases, 0
  failures** (programmatically counted `^--- PASS` / `^--- FAIL`).

  Coverage highlights:

  - exact `StartedAt` / `CompletedAt` / `ReceivedAt` / FrameID / ConnID / Channel / Outcome and exact
    duration from a scripted clock that panics when read more times than scripted (no sleeps, no
    microsecond tolerances);
  - all four public channels; trades N prints ⇒ 1 observation; empty batch ⇒ 1; mixed subscribed batch
    ⇒ 1 observation and the filter still drops the unsubscribed print;
  - ctx `skipped` (partial) vs `error` (inner decode) vs `ok` (after inner decode);
  - malformed envelope ⇒ empty channel + `error`;
  - out-of-scope/control channels ⇒ 0 observations; synthetic gap ⇒ 0 observations and **zero** clock
    reads (panic clock);
  - `TestDecodeHookExcludesTypedSubscriberWork`: real `processFrame` run, hook installed, typed
    dispatcher blocked inside a channel handshake — the observation is already complete at its
    scripted `CompletedAt` while the subscriber still holds, the scripted clock panics on a third
    read (so a post-dispatch sample cannot pass), and the recorded order is `[hook, event]`;
  - `TestDecodeHookNilIsSemanticallyIdentical`: same frame set through a hook-less manager whose
    `decodeNow` panics on any read and a hook-installed manager; canonical JSON of every typed event
    with only `SeqID` (the per-connector counter) removed is byte-identical, same order.

  ## Gates (GOMAXPROCS=2, GOFLAGS=-mod=readonly, TMPDIR scratch, go1.26.5 darwin/arm64)

  | Gate | Command | Result |
  |---|---|---|
  | targeted hook tests | `go test -p 2 -run TestDecodeHook -count=1 ./pkg/hyperliquid` | PASS (18/18 cases) |
  | race, repeated | `go test -p 2 -race -count=3 ./pkg/hyperliquid` | PASS, exit 0 (19.9s) |
  | full suite | `go test -p 2 -count=1 ./...` | PASS, every package ok, exit 0 |
  | build | `go build -p 2 ./...` | exit 0 |
  | vet | `go vet -p 2 ./...` | exit 0 |
  | gofmt | `gofmt -l` on the three touched files | no output |
  | whitespace | `git diff --check` | exit 0 |
  | module files | `git diff --stat -- go.mod go.sum` | empty (go.mod sha256 `c709cef0…`, go.sum `3e1ddf1d…`) |
  | scope | `git status --porcelain` | only `M pkg/hyperliquid/hyperliquid.go`, `?? pkg/hyperliquid/decode_timing.go`, `?? pkg/hyperliquid/decode_timing_test.go` (+ this report) |

  Note: `-p2` (no space) is rejected by `go test`/`go vet` ("flag provided but not defined"); the
  equivalent form used here is `-p 2`. No gate was relaxed or skipped. No network/venue call was made;
  the live-Binance suite was not touched (VPN not needed by anything that ran).

  ## Local benchmark (disclosure only — not an SLO)

  `go test -bench BenchmarkDecodeHook -benchtime=200ms -count=1 ./pkg/hyperliquid`, Apple M1,
  GOMAXPROCS=2, existing in-repo l2Book fixture through `processFrame`:

  ```
  BenchmarkDecodeHookOff-2   41412   5739 ns/op
  BenchmarkDecodeHookOn-2    40372   5884 ns/op   (+~145 ns/op, single run)
  ```

  One run, single machine, no statistical claim. The honest reading: a nil hook costs nothing at
  runtime by construction (the branch is never taken, no clock read), and an installed cheap hook
  costs roughly two `time.Now` samples plus one struct copy on the decode goroutine per covered frame.

  ## Queue frame size unchanged

  `frame` (queue element) was not modified: no timing fields were added to it, to
  `connector.*Event` structs or to any other shared type - the timestamps are locals threaded through
  `processFrame` and one private helper. `git diff` over the repo shows no change to `frame`,
  `hlConn`, the queue construction or `EventQueueSize` handling.

  ## go-common ruling

  `go-common` README/package list is `market/feed`, `market/rowsink`, `market/grid`, `decimal`; a
  search for decode/duration/timing helpers found none, and its admission rule requires two existing
  consumers (no speculative helpers). So this stays a private connector helper (`observeMarketDecode`)
  + one exported struct — nothing is promoted to `go-common` in this task.

  ## Exchange docs hub metadata (no new source claim)

  Read from `/Users/kevin/Documents/Github/exchange-docs-hub/catalog.json` (no network fetch, no docs
  crawl):

  - `https://hyperliquid.gitbook.io/hyperliquid-docs/llms.txt` — kind `llms-index`, status verified,
    checked_at 2026-11-05T06:56:53Z, content_sha256 `1c712a65803e2be8cda816d62167cfd41770cd6f1ab4e1c7ded8e79f1faa3071`, 21219 bytes.
  - `https://hyperliquid.gitbook.io/hyperliquid-docs/llms-full.txt` — kind `llms-full`, status
    verified, checked_at 2026-11-05T06:56:54Z, content_sha256 `fb6cc4d6a2974c538366d7605431e6f7ec1797745513debb59d44d058527dadf`, 537347 bytes; catalog notes it is **part 1 of 2 (pages 1–100 of 149)**, i.e. a partial documented source.

  This change adds **no** exchange schema, wire-format, mapping or API feature: it observes local
  decode work on the existing channels and payloads. No documentation was re-fetched and no venue-API
  statement in this report is refreshed beyond the recorded catalog metadata above.

  ## Limitations / explicit non-goals

  - Measures local decoding only. It is not end-to-end or application latency; it excludes queueing
    and subscriber work by design (that exclusion is the point, and it is tested).
  - With the hook installed, out-of-scope frames still take one entry clock sample (documented above).
  - No batching, sampling, buffering or drop policy in the connector; the callback runs per covered
    frame on the dispatcher goroutine. A slow callback slows decoding (no queue bounds that).
  - `Channel` is the native `Channel` type; labels/bounded cardinality, Prometheus and any
    aggregation are the application's job (GMS), not the connector's.
  - Hook candidate only: this does not complete OBS3 application instrumentation, OBS4 queries or
    release work.
---
