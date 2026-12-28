---
id: S4
title: "futures funding-rate history contract"
summary: "GET /fapi/v1/fundingRate on the shared futures client: request bounds, response shape, the HTTP-200 error envelope, pagination, weight and the live Aster observations."
state: draft
requirements: ['R20']
needs: []
paths: ['pkg/binance/futures/', 'pkg/aster/futures/']
blocked: false
body: ""
---

## Contract

`GET /fapi/v1/fundingRate?symbol=<SYM>&startTime=<ms>&endTime=<ms>&limit=<n>` on the shared
Binance futures client (Aster mirrors it).

### Request

| param | meaning |
|---|---|
| `symbol` | the venue symbol (e.g. `BTCUSDT`) |
| `startTime` / `endTime` | optional, ms, inclusive |
| `limit` | optional, 1..1000; above 1000 is rejected before the request |

### Response

An array of objects: `{"symbol":"BTCUSDT","fundingTime":1798387200000,"fundingRate":"-0.00002792"}`.
`fundingTime` is ms; `fundingRate` is a JSON string — kept as the exact decimal string, never
float64. An unknown symbol returns `[]` (empty result, not an error).

### Error envelope on HTTP 200

Aster returns **HTTP 200** with `{"status":"ERROR","type":"VALID","code":"000002","errorData":{"limit":"limit can not greater than 1000"}}`
for `limit=1001`. The decoder must surface this as a typed venue error, not as an empty list.

### Pagination

A page returning `limit` rows is full: page forward with `startTime = last fundingTime + 1`.
Bounds are inclusive.

### Weight

The endpoint returns **no** `X-MBX-USED-WEIGHT-1M` header (observed 2026-12-28 on Aster while
`/fapi/v1/klines` returned `x-mbx-used-weight-1m: 1` and `/fapi/v1/premiumIndex` returned `2`). The
client therefore charges a documented constant weight of **1** per call against the shared
per-venue `Usage()` budget.

### Rate limit

A 429 or 418 response returns the client's typed rate-limit error so the caller aborts the run.

## Verification

Unit tests: parse of a sample page (string rate preserved), the HTTP-200 error envelope, the empty
array for an unknown symbol, `limit > 1000` rejected before the request, pagination arithmetic
(`startTime = last + 1`), the constant weight charged, 429/418 typed. A live smoke read on Aster
for one symbol records the row shape.
