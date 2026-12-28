---
id: S3
title: "futures REST klines contract"
summary: "GET /fapi/v1/klines on the shared Binance futures client (Aster profile inherits it): typed bars with open_time and the exact decimal close string; weight banded by limit (observed live on Aster: 1 below 100, 2 from 100 to 499, 5 from 500 to 1000, 10 above) charged to the shared per-venue budget; 429/418 -> typed rate-limit error; X-MBX-USED-WEIGHT-1M semantics recorded from a live Aster call"
state: implemented
requirements: ['R19']
needs: []
paths: ['pkg/binance/futures', 'pkg/aster/futures']
blocked: false
body: ""
---

## Contract

### Endpoint

`GET /fapi/v1/klines?symbol=<SYM>&interval=<INTERVAL>&startTime=<ms>&endTime=<ms>&limit=<n>` on the
shared Binance USD-M futures client; the Aster futures profile inherits the method unchanged (Aster
mirrors the Binance shape - verified live 2026-12-17 for BTCUSDT and TSLAUSDT, 1d, limit 3).

The route is the literal `/fapi/v1/klines` on both venues, public and unsigned: Aster's signed v3
prefix does not move it.

### Request

`KlinesRequest{Symbol string; Interval Interval; StartMs, EndMs int64; Limit int}` - at least one
of `Limit` or `StartMs` must be set; `Interval` is the typed interval enum; `Limit` is bounded to
the venue maximum (1500). Invalid values are rejected before the request.

The `Interval` enum carries the venue's interval set: `1m`, `3m`, `5m`, `15m`, `30m`, `1h`, `2h`,
`4h`, `6h`, `8h`, `12h`, `1d`, `3d`, `1w`, `1M`. Live on Aster (2026-12-28) every one of these
answered 200 on BTCUSDT and `1s` was rejected with HTTP 400 code -1120 "Invalid interval.", so the
enum carries no `1s`.

### Response

The venue's 12-column kline array, decoded into typed bars: `OpenTime` (ms), `Open`, `High`, `Low`,
`Close`, `Volume`, `CloseTime`, `QuoteVolume`, `Trades`, `TakerBuyBase`, `TakerBuyQuote`, `Ignore`.
Prices and volumes stay the venue's exact decimal **strings** - never `float64` - so a consumer
(`go-market-beta`'s history fetch) gets the same lossless close the public-data archive reader
returns. A row of any width other than 12, or a column of the wrong JSON type (a numeric close, a
quoted open time), fails the decode.

### Weight and rate limits

- Weight follows the venue's `limit` bands, observed live on Aster (see below): `[1,100)` -> 1,
  `[100,500)` -> 2, `[500,1000]` -> 5, `>1000` -> 10. `limit` 0 is the venue default of 500
  (weight 5). `KlinesWeight(limit)` carries these bands.
- The call is charged against the shared per-venue weight budget (the same budget as the other
  futures REST reads); the caller paces itself to <= 10 % of the budget. The response's
  `X-MBX-USED-WEIGHT-1M` lands in `Client.Usage().UsedWeight1M` like every other futures read.
- A `429` or `418` response returns the client's typed rate-limit error so the caller aborts the
  run; no retry storm.

### X-MBX-USED-WEIGHT-1M

The exchange-docs-hub holds no REST endpoint docs, so the live header semantics on Aster are
verified and recorded here. Observed 2026-12-28 07:58-07:59 UTC with plain unauthenticated
`GET https://fapi.asterdex.com/fapi/v1/klines` (no key, no order):

- Header name: `X-MBX-USED-WEIGHT-1M` (HTTP/2 lowercases it to `x-mbx-used-weight-1m`; Go's `http.Header.Get` is case-insensitive), present on every klines 200 response.
- Value: the running per-IP weight total for the current minute, after this call. The delta each call added: `limit=3` -> 1, `limit=99` -> 1, `limit=100` -> 2, `limit=120` -> 2, `limit=121` -> 2, `limit=499` -> 2, `limit=500` -> 5.
- Reset window: one minute, resetting on the minute boundary (at 07:58:50 UTC the header read 22; the next call at 07:59:13 UTC read 1).
- The client's weight constant (`KlinesWeight`) matches these deltas; Binance's published table is the same bands (`[1,100)` 1, `[100,500)` 2, `[500,1000]` 5, `>1000` 10).

### Tests

A fixture from the live shell (BTCUSDT and TSLAUSDT, 1d, limit 3) decodes; package tests run with
no network.
