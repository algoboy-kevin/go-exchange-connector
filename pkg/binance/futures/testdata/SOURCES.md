# testdata sources

JSON cannot carry comments, so the provenance is recorded here. These fixtures back
`market_test.go` (bulk market data: ticker/24hr, ticker/bookTicker, premiumIndex).

## Recorded from the venues

Captured `2026-12-13T07:27Z` with plain unauthenticated `GET` (no key, no order, no
`-live` flag): the public market-data routes need no signature.

| file | endpoint | host |
| --- | --- | --- |
| `ticker24h.json` | `GET /fapi/v1/ticker/24hr` (all symbols) | `https://fapi.binance.com` |
| `ticker24h_symbol.json` | `GET /fapi/v1/ticker/24hr?symbol=BTCUSDT` | `https://fapi.binance.com` |
| `book_ticker.json` | `GET /fapi/v1/ticker/bookTicker` (all symbols) | `https://fapi.binance.com` |
| `book_ticker_symbol.json` | `GET /fapi/v1/ticker/bookTicker?symbol=BTCUSDT` | `https://fapi.binance.com` |
| `premium_index.json` | `GET /fapi/v1/premiumIndex` (all symbols) | `https://fapi.binance.com` |
| `premium_index_symbol.json` | `GET /fapi/v1/premiumIndex?symbol=BTCUSDT` | `https://fapi.binance.com` |
| `aster_ticker24h.json` | `GET /fapi/v1/ticker/24hr` (all symbols) | `https://fapi.asterdex.com` |
| `aster_book_ticker.json` | `GET /fapi/v1/ticker/bookTicker` (all symbols) | `https://fapi.asterdex.com` |
| `aster_premium_index.json` | `GET /fapi/v1/premiumIndex` (all symbols) | `https://fapi.asterdex.com` |
| `aster_klines_btcusdt.json` | `GET /fapi/v1/klines?symbol=BTCUSDT&interval=1d&limit=3` | `https://fapi.asterdex.com` |
| `aster_klines_tslausdt.json` | `GET /fapi/v1/klines?symbol=TSLAUSDT&interval=1d&limit=3` | `https://fapi.asterdex.com` |
| `aster_funding_rate_btcusdt.json` | `GET /fapi/v1/fundingRate?symbol=BTCUSDT&limit=3` | `https://fapi.asterdex.com` |
| `aster_funding_rate_limit_error.json` | `GET /fapi/v1/fundingRate?symbol=BTCUSDT&limit=1001` | `https://fapi.asterdex.com` |

The two klines files are the complete response bodies of the 2026-12-28T07:59Z capture, three
12-column bars each, kept byte-for-byte. The `X-MBX-USED-WEIGHT-1M` observation of the same shell
is recorded in `docs/specs/S3-futures-rest-klines-contract.md`.

The two funding-rate files are the complete response bodies of the 2026-12-28T12:28Z capture, kept
byte-for-byte: three settlement rows and, for `limit=1001`, the venue's HTTP 200 error envelope
(`content-length` 230 and 105). A 1000-row page of the same capture carried the keys `symbol`,
`fundingTime` and `fundingRate` on every row; the endpoint sent no `X-MBX-USED-WEIGHT-1M` header
while `/fapi/v1/klines` on the same host did. The contract is
`docs/specs/S4-futures-funding-rate-history-contract.md`. The Binance funding-rate fixture is
transcribed rather than a byte capture; see below.

The all-symbols answers hold 826 (Binance) and 647 / 586 / 769 (Aster) entries. Each
file here keeps the `BTCUSDT`, `ETHUSDT` and `SOLUSDT` entries of that capture — the
keys and values are exactly as the venue sent them, nothing rewritten, no value
adjusted. `aster_*` keeps `BTCUSDT` and `ETHUSDT`.

The two venues answered the same three paths with the same JSON key set (checked
across every entry of both captures, not just the kept ones), which is what
`TestBulkMarketAsterShape` pins: Aster needs no separate decode path.

## Transcribed from a recorded read (not a byte capture)

The two `aster_*` account fixtures come from the live signed reads the GMD-BN53 plumbing probe
(card `t_eb764b91`, run 2 at `2026-12-16T05:59Z`) made against `https://fapi.asterdex.com` with an
API-wallet signature. The wire bytes were not kept, so these files carry the values that read
reported, verbatim, and nothing else: fields the card did not record are absent rather than
invented.

| file | endpoint | what is transcribed |
| --- | --- | --- |
| `aster_leverage_brackets.json` | `GET /fapi/v3/leverageBrackets` | the `SUSHIUSDT` tier the card quotes, every number as a JSON string (the wire form that broke `BracketTier`) |
| `aster_account_join_margin.json` | `GET /fapi/v3/accountWithJoinMargin` | the three totals the card quotes, plus the `USDT` and `USD1` rows as `GET /fapi/v3/balance` reported them in the same run |
| `binance_funding_rate_ctusdt.json` | `GET /fapi/v1/fundingRate?symbol=CTUSDT&startTime=<now-7d>&endTime=<now>&limit=1000` | the one `CTUSDT` row the live Binance probe on gmb card `t_33a1fd26` (gms-mvp box, `ap-northeast-1`, 2026-12-28) quoted, five keys including `markPrice` and `rateType`; the full page was not kept |

## Synthetic

| file | why it is not a recording |
| --- | --- |
| `premium_index_partial.json` | The Binance and Aster captures of the day carried all fields on every symbol, so the "wire omitted this field" case does not occur in them. This file is the `premium_index.json` capture with `estimatedSettlePrice` and `lastFundingRate` deleted from the `ETHUSDT` entry; every remaining value is the recorded one. It exists only to prove an absent field decodes to nil rather than to `""` or `0` (`TestPremiumIndexAbsentFieldsStayNil`). |

## Weights cited in the method docs

From Binance's own connector source, `clients/derivatives-trading-usds-futures/src/rest-api/modules/market-data-api.ts`
at commit `e185a015dc3eae6225e9525f6f928422ff794d0c` (generated from the venue's OpenAPI
document, the weight annotations the public docs print):

| endpoint | with `symbol` | without `symbol` |
| --- | --- | --- |
| `/fapi/v1/ticker/24hr` | 1 | 40 |
| `/fapi/v1/ticker/bookTicker` | 2 | 5 |
| `/fapi/v1/premiumIndex` | 1 | 10 |

`/fapi/v1/klines` is weighted by `limit`: `[1,100)` 1, `[100,500)` 2, `[500,1000]` 5, `>1000` 10
(Binance USDⓈ-M market-data docs). Aster matched the bands live on 2026-12-28 (deltas of
`X-MBX-USED-WEIGHT-1M` per call: 3 -> 1, 99 -> 1, 100 -> 2, 120 -> 2, 121 -> 2, 499 -> 2, 500 -> 5);
the observation is recorded in `docs/specs/S3-futures-rest-klines-contract.md`.
