---
id: S4
title: "futures funding-rate history contract"
summary: "GET /fapi/v1/fundingRate on the shared futures client: request bounds, response shape, the HTTP-200 error envelope, pagination, weight and the live Aster observations."
state: approved
requirements: ['R20', 'R21']
needs: []
paths: ['pkg/binance/futures/', 'pkg/aster/futures/']
blocked: false
body: ""
---

## Contract

`GET /fapi/v1/fundingRate?symbol=<SYM>&startTime=<ms>&endTime=<ms>&limit=<n>` on the shared
Binance futures client (Aster mirrors it). The route is the literal `/fapi/v1/fundingRate` on both
venues, public and unsigned: Aster's signed v3 prefix does not move it.

### Request

`FundingRateHistoryRequest{Symbol string; StartMs, EndMs int64; Limit int}` on
`pkg/binance/futures.Client.FundingRateHistory(ctx, req) ([]FundingRate, error)`, re-exported from
`pkg/aster/futures`.

| param | meaning |
|---|---|
| `symbol` | the venue symbol (e.g. `BTCUSDT`), required |
| `startTime` / `endTime` | optional, ms, inclusive |
| `limit` | optional, 1..1000 (`FundingRateHistoryMaxLimit`); above 1000 is rejected before the request; 0 leaves the venue default page of 100 (`FundingRateHistoryDefaultLimit`) |

A negative time, an inverted window (`StartMs > EndMs` with both set) and a malformed symbol are
rejected before the request with a `*ValidationError` (`IsValidation`).

### Response

An array of objects. Binance sends
`{"symbol":"CTUSDT","fundingTime":1797868800000,"fundingRate":"0.00029054","markPrice":"0.14779000","rateType":"Regular"}`
and Aster sends `{"symbol":"BTCUSDT","fundingTime":1798387200000,"fundingRate":"-0.00002792"}`.
Both decode into
`FundingRate{Symbol string; FundingTime int64; FundingRate string; MarkPrice string; RateType string}`.

- `fundingTime` is the venue's settlement time in ms.
- `fundingRate` is a JSON string — kept as the exact decimal string, never float64.
- `symbol` is a JSON string.
- `markPrice`, optional, is the settlement mark price as the exact decimal JSON string Binance
  sends; empty when the row omits it.
- `rateType`, optional, is the venue's rate-type label (`"Regular"`) as a JSON string; empty when
  the row omits it.

The decode is strict on the required keys and on unknown keys (amended 2026-12-28, R21): a row must
carry `symbol`, `fundingTime` and `fundingRate` with their exact types, and the venue's optional
keys — Binance's `markPrice` and `rateType` — are accepted; any other key or a wrong-case key fails.
`fundingTime` must be a JSON integer; `fundingRate` and, when present, `markPrice` must be a JSON
string matching a decimal literal and parsing to a finite value — `"NaN"`, `"Inf"`, an overflowing
exponent, a hex float, an empty string, `null` or a JSON number are refused; `rateType`, when
present, must be a JSON string. An unknown symbol returns `[]` (empty result, not an error); a
`null` body is refused.

### Error envelope on HTTP 200

Aster returns **HTTP 200** with `{"status":"ERROR","type":"VALID","code":"000002","errorData":{"limit":"limit can not greater than 1000"}}`
for `limit=1001`. The decoder surfaces this as a typed venue error (`*APIError` with
`HTTPStatus: 200`, `Code: 2` and the `errorData` message as `Msg`), never as an empty list. A
Binance-shaped `{"code":N,"msg":"..."}` object on HTTP 200 is likewise an `*APIError`.

### Pagination

A page returning `limit` rows is full: page forward with `startTime = last fundingTime + 1`.
Bounds are inclusive, so the `+1` neither repeats nor skips a settlement.
`NextFundingRateStartMs(rows, limit) (int64, bool)` returns that next `StartMs` and `true` for a
full page, and `0, false` for a short or empty page; `limit` 0 is read as
`FundingRateHistoryDefaultLimit`. The client does not page on its own: the caller owns the loop.

### Weight

The endpoint returns **no** `X-MBX-USED-WEIGHT-1M` header (observed 2026-12-28 on Aster while
`/fapi/v1/klines` returned `x-mbx-used-weight-1m: 1` and `/fapi/v1/premiumIndex` returned `2`). The
client therefore charges a documented constant weight of **1** per call
(`FundingRateHistoryWeight`) against the shared per-venue `Usage()` budget: when a response carries
no weight header the client adds the constant to `Usage().UsedWeight1M`; when a venue sends the
header, the header stays the budget of record and the constant is not added on top.

### Rate limit

A 429 or 418 response returns the client's typed rate-limit error (`*APIError`, `IsRateLimited`)
so the caller aborts the run. The client does not retry.

## Verification

Unit tests in `pkg/binance/futures/funding_test.go` and `pkg/aster/futures/funding_test.go`: parse
of the recorded Aster page and the recorded Binance five-key page (string rate and mark price
preserved), refusal of a malformed or wrong-type optional key, the HTTP-200 error envelope, the
empty array for an unknown symbol, `limit > 1000` rejected before the request, pagination
arithmetic (`startTime = last + 1`), the constant weight charged without a header and not double
charged with one, and 429/418 typed.

### Live observations (Aster, 2026-12-28)

Plain unauthenticated `GET` against `https://fapi.asterdex.com` (no key, no order), 12:28Z:

- `GET /fapi/v1/fundingRate?symbol=BTCUSDT&limit=3` -> HTTP 200, three rows
  `{"symbol":"BTCUSDT","fundingTime":1798387200000,"fundingRate":"-0.00002792"}`,
  `{"symbol":"BTCUSDT","fundingTime":1798416000001,"fundingRate":"0.00003200"}`,
  `{"symbol":"BTCUSDT","fundingTime":1798444800000,"fundingRate":"0.00002491"}` (fixture
  `aster_funding_rate_btcusdt.json`).
- `limit=1000` -> HTTP 200, 1000 rows, every row carrying exactly `symbol`, `fundingTime`,
  `fundingRate` (oldest `fundingTime` 1769673600001, newest 1798444800000).
- `limit=1001` -> **HTTP 200** with the error envelope above (fixture
  `aster_funding_rate_limit_error.json`).
- `symbol=NOSUCHSYMBOL` -> HTTP 200 `[]`.
- `startTime=1798387200000&endTime=1798416000001&limit=2` -> 2 rows (bounds inclusive).
- No `X-MBX-USED-WEIGHT-1M` header on any funding-rate response; `/fapi/v1/klines` on the same host
  returned `x-mbx-used-weight-1m: 1` in the same session.
- Smoke read through `pkg/aster/futures.Client.FundingRateHistory` (default host, no credentials): a 3-row page, `Usage().UsedWeight1M` 1 after the first call and 2 after the paged-forward call from `NextFundingRateStartMs` (0 rows), the inclusive window 2 rows, `NOSUCHSYMBOL` 0 rows and no error, `limit=1001` a `ValidationError` with no request, and a full 1000-row page reporting `NextFundingRateStartMs` 1798444800001, `true`, `Usage().UsedWeight1M` 5.
- `fapi.binance.com` did not resolve from the probe host, so the Binance half is covered by the
  recorded fixture decode and the unit tests, not by a live read.

### Live observation (Binance, 2026-12-28)

Probed from the `gms-mvp` box (`ap-northeast-1`), recorded on gmb card `t_33a1fd26`:
`GET https://fapi.binance.com/fapi/v1/fundingRate?symbol=CTUSDT&startTime=<now-7d>&endTime=<now>&limit=1000`
returned HTTP 200 rows carrying five keys, the quoted row above among them. The v0.18.0 decoder
refused them with `funding rate payload: unexpected key "markPrice"`; the same probe on
`https://fapi.asterdex.com` (symbol `ANSEMUSDT`) returned 42 rows of the three-key shape with no
error. The fixture `binance_funding_rate_ctusdt.json` transcribes the quoted row.
