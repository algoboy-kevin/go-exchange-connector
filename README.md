# go-exchange-connector

Go client library for crypto and prediction-market trading systems: typed WebSocket market data,
signed REST order entry, and one venue-neutral order/account contract, so a strategy can put
Hyperliquid, Binance, Aster and Polymarket behind the same interface.

Used by `go-collector` (L2 recording), `go-mm-driver` (perp market making) and `go-market-signal`.

[![gates](https://github.com/algoboy-kevin/go-exchange-connector/actions/workflows/gates.yml/badge.svg)](https://github.com/algoboy-kevin/go-exchange-connector/actions/workflows/gates.yml)

## Integrated

| Venue | Market data | REST / execution | Account tier | Package |
|---|---|---|---|---|
| **Hyperliquid** | L2 book, trades, BBO, asset context (funding/mark/OI), candles, allMids; order and fill updates | `/info` metadata and snapshots; signed orders, cancel, schedule-cancel, positions, leverage/margin | standard | `pkg/hyperliquid`, `pkg/hyperliquid/exchange` |
| **Binance USDⓈ-M futures** | bookTicker, aggTrade, depth (locally maintained book), klines; user stream | orders, batches, cancels, positions, leverage, usage | standard | `pkg/binance`, `pkg/binance/futures` |
| **Binance spot** | the same four streams; execution reports | orders, open orders, account balances, trades | standard | `pkg/binance`, `pkg/binance/spot` |
| **Aster perps** | Binance-compatible perp streams on the Aster hosts | signed futures client and user stream | standard | `pkg/aster/futures` |
| **Lighter** | order_book (locally maintained book), ticker (BBO), trade, market_stats; REST orderBooks, orderBookDetails, orderBookOrders, trades, candles, funding-rates | signed sendTx/sendTxBatch limit orders, cancel, cancel-all, modify, leverage and margin; account, active orders, fills, pnl and funding reads plus the account streams; action-quota budget | standard/plus/advanced/builder detected from accountLimits | `pkg/lighter`, `pkg/lighter/exchange`, `pkg/contract/lighteradapter` |
| **Polymarket** | CLOB book/price/trade stream, user fills and orders, RTDS reference prices (Binance, Chainlink, Pyth), Gamma series/event discovery, CTF split/merge/redeem | L2-signed CLOB orders, cancels, open orders | — (no contract adapter) | `pkg/polymarket` |
| **Shared** | reconnect with backoff, ping/pong, data-stale watchdog, frame accounting (`FrameID`/`ConnID`, drop hook), dial/send gates | venue-neutral contract (`Trader`, `AccountReader`, `PositionReader`, …) with Hyperliquid, Lighter, Binance futures/spot and Aster adapters | optional `AccountTierReader` capability; venues with no tier report standard | `pkg/websocket`, `pkg/contract/*` |

Not implemented: Aster spot and Polymarket perps.

## Install

```sh
go get github.com/algoboy-kevin/go-exchange-connector@v0.11.0
```

Go 1.25.3 or newer.

## Quick start

Hyperliquid L2 book and trades, typed events, reconnect handled for you:

```go
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"

	connector "github.com/algoboy-kevin/go-exchange-connector"
	"github.com/algoboy-kevin/go-exchange-connector/pkg/hyperliquid"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	base := connector.New(false, nil) // false = paper mode: nothing is sent to a venue
	hl := hyperliquid.New(base)

	hl.SetDispatcher(func(ev any) {
		switch e := ev.(type) {
		case *connector.HyperliquidBookEvent:
			if len(e.Bids) > 0 && len(e.Asks) > 0 {
				fmt.Printf("%s %s / %s\n", e.Coin, e.Bids[0].Price, e.Asks[0].Price)
			}
		case *connector.HyperliquidTradeEvent:
			fmt.Printf("%s trade %s @ %s\n", e.Coin, e.Size, e.Price)
		}
	})

	if err := hl.Start(ctx, 0); err != nil { // 0 = default reconnect interval
		log.Fatal(err)
	}
	defer hl.Stop()

	hl.SubscribeL2Book(ctx, []string{"BTC", "ETH"}, hyperliquid.SubParams{})
	hl.SubscribeTrades(ctx, []string{"BTC"})

	<-ctx.Done()
}
```

Subscriptions are recorded and replayed on every reconnect, so `Subscribe*` is safe to call while
the socket is down. The dispatcher runs on the connector's own goroutine — keep the handler fast and
hand slow work to your queue. Every event carries `FrameID`/`ConnID` for loss detection.

### Other venues

The same shape everywhere: a base connector, a stream manager, typed events.

```go
import (
	"github.com/algoboy-kevin/go-exchange-connector/pkg/binance"
	"github.com/algoboy-kevin/go-exchange-connector/pkg/polymarket"
)

bn := binance.New(base)                               // spot + USDⓈ-M perp streams
pm := polymarket.New(false, polymarket.Config{}, nil) // Polymarket CLOB (nil = time.Now)
```

Execution goes through the native venue client or the shared contract, e.g.
`hladapter.New(client)` satisfies `contract.Trader` / `contract.AccountReader`.

## Documentation

| File | Contents |
|---|---|
| `docs/supporting/DOC6-usage-and-operations.md` | Full reference: per-venue usage and wire notes, supervisor loss accounting, known limits, architecture, live checks |
| `docs/supporting/DOC3-feature-matrix.md` | Venue × market feature matrix |
| `docs/supporting/DOC2-exchange-audit.md` | Per-exchange readiness and verification status |
| `CONTRIBUTING.md` | Branches, gates, review and release procedure |
| `CHANGELOG.md` | Release notes |

Most venue code is unit-tested against loopback fakes. Live probes live under `cmd/test_*` and their
results are recorded in DOC2/DOC3 — treat only the cells marked `P` as venue-verified.

## License

MIT
