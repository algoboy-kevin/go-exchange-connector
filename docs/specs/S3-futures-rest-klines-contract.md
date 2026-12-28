---
id: S3
title: "futures REST klines contract"
summary: "GET /fapi/v1/klines on the shared Binance futures client (Aster profile inherits it): typed bars with open_time and the exact decimal close string; weight 2 for limit <= 120 charged to the shared per-venue budget; 429/418 -> typed rate-limit error; X-MBX-USED-WEIGHT-1M semantics recorded from a live Aster call"
state: approved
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

### Request

`KlinesRequest{Symbol string; Interval Interval; StartMs, EndMs int64; Limit int}` - at least one
of `Limit` or `StartMs` must be set; `Interval` is the typed interval enum; `Limit` is bounded to
the venue maximum (1500). Invalid values are rejected before the request.

### Response

The venue's 12-column kline array, decoded into typed bars: `OpenTime` (ms), `Open`, `High`, `Low`,
`Close`, `Volume`, `CloseTime`, `QuoteVolume`, `Trades`, `TakerBuyBase`, `TakerBuyQuote`, `Ignore`.
Prices and volumes stay the venue's exact decimal **strings** - never `float64` - so a consumer
(`go-market-beta`'s history fetch) gets the same lossless close the public-data archive reader
returns.

### Weight and rate limits

- Documented Binance weight: 2 for `limit <= 120` (and per the limit band above it).
- The call is charged against the shared per-venue weight budget (the same budget as the other
  futures REST reads); the caller paces itself to <= 10 % of the budget.
- A `429` or `418` response returns the client's typed rate-limit error so the caller aborts the
  run; no retry storm.

### X-MBX-USED-WEIGHT-1M

The exchange-docs-hub holds no REST endpoint docs, so the live header semantics on Aster are
verified and recorded here (header name, presence on a klines call, the weight a `limit <= 120` call
reports, the reset window). The client's weight constant matches the observation.

### Tests

A fixture from the live shell (BTCUSDT and TSLAUSDT, 1d, limit 3) decodes; package tests run with
no network.
