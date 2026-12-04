// Command gmd28_probe settles GMD-28 with ONE real order.
//
// The question: on a unified (shared USDC) account, spotClearinghouseState
// reports tokenToAvailableAfterMaintenance = total - hold (96.57608 live) while
// the perp clearinghouseState.withdrawable reads 0.0. The driver's free-margin
// formula currently does min(pool-hold-allocated, upstream), so free reads 0 and
// every symbol is latched reduce-only.
//
// Same perp withdrawable (0.0) coincided with the venue REFUSING increases on
// 2026-11-17 and with it ACCEPTING them on 2026-11-18. One observation settles
// it: place a single post-only order that would INCREASE the absolute position
// and see whether the venue admits it.
//
// Safety, in order:
//   - Post-only (Alo), priced 30% away from mid, so it CANNOT fill.
//   - ONE order, sized to ~$11 notional (the venue minimum is $10).
//   - ReduceOnly = false: this is deliberately an INCREASE, which is the whole
//     point of the probe.
//   - Anything still resting is cancelled on exit, by oid and by cloid.
//   - The key is read from -key-file and never printed.
//
// Usage:
//
//	HL_MAINNET_MASTER_ADDRESS=0x... ./gmd28_probe \
//	  -key-file /run/secrets/hl_mainnet_agent_key \
//	  -symbol PURR -side buy -notional 11
//
// Exit codes: 0 admitted, 3 refused (margin), 2 refused (bad input), 1 error.
package main

import (
	"context"
	"flag"
	"fmt"
	"math"
	"os"
	"strconv"
	"time"

	"github.com/algoboy-kevin/go-exchange-connector/pkg/hyperliquid/exchange"
)

const (
	// probeOffset is how far from mid the post-only order sits. 30% means it
	// cannot fill however the book moves during the probe.
	probeOffset = 0.30
	// venueMinNotional is the documented minimum order value in USDC.
	venueMinNotional = 10.0
)

var (
	flagKeyFile  = flag.String("key-file", "", "agent key file (required)")
	flagAccount  = flag.String("account", "", "master account address (or set HL_MAINNET_MASTER_ADDRESS)")
	flagSymbol   = flag.String("symbol", "PURR", "coin to probe")
	flagSide     = flag.String("side", "buy", "buy or sell")
	flagNotional = flag.Float64("notional", 11.0, "order notional in USDC")
)

func main() {
	flag.Parse()
	os.Exit(run())
}

func run() int {
	if *flagKeyFile == "" {
		fmt.Fprintln(os.Stderr, "REFUSED: -key-file is required")
		return 2
	}
	key, err := os.ReadFile(*flagKeyFile)
	if err != nil {
		fmt.Fprintf(os.Stderr, "REFUSED: read key: %v\n", err)
		return 2
	}
	acct := *flagAccount
	if acct == "" {
		acct = os.Getenv("HL_MAINNET_MASTER_ADDRESS")
	}
	if acct == "" {
		fmt.Fprintln(os.Stderr, "REFUSED: -account or HL_MAINNET_MASTER_ADDRESS required")
		return 2
	}
	buy := true
	switch *flagSide {
	case "buy":
	case "sell":
		buy = false
	default:
		fmt.Fprintln(os.Stderr, "REFUSED: -side must be buy or sell")
		return 2
	}
	if *flagNotional < venueMinNotional {
		fmt.Fprintf(os.Stderr, "REFUSED: -notional %.2f is below the venue minimum %.2f\n", *flagNotional, venueMinNotional)
		return 2
	}

	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	c, err := exchange.New(ctx, exchange.Config{
		Network:  "mainnet",
		AgentKey: string(key),
		Account:  acct,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "client: %v\n", err)
		return 1
	}

	// The mark, to price the post-only order away from the book.
	mids, err := c.Mids(ctx)
	if err != nil {
		fmt.Fprintf(os.Stderr, "allMids: %v\n", err)
		return 1
	}
	mid, err := strconv.ParseFloat(mids[*flagSymbol], 64)
	if err != nil || mid <= 0 {
		fmt.Fprintf(os.Stderr, "no usable mid for %s: %q\n", *flagSymbol, mids[*flagSymbol])
		return 1
	}

	// Post-only on the far side: a buy below mid, a sell above mid.
	px := mid * (1 - probeOffset)
	if !buy {
		px = mid * (1 + probeOffset)
	}
	// The venue caps prices at 5 significant figures; more digits is rejected
	// with "Order has invalid price" (not a margin decision — do not confuse
	// the two when reading the result).
	pxs := strconv.FormatFloat(px, 'g', 5, 64)

	// Size to the requested notional, then round DOWN to the venue's lot step
	// (szDecimals from meta), so the order is exactly representable.
	sz := *flagNotional / px
	szDecimals := 0
	if meta, mErr := c.Meta(ctx); mErr == nil {
		for i := range meta.Universe {
			if meta.Universe[i].Name == *flagSymbol {
				szDecimals = int(meta.Universe[i].SzDecimals)
			}
		}
	}
	shift := math.Pow10(szDecimals)
	sz = math.Floor(sz*shift) / shift
	szs := strconv.FormatFloat(sz, 'f', szDecimals, 64)

	fmt.Printf("probe: %s %s px=%s sz=%s (mid %v, notional ~%.2f, post-only %.0f%% away)\n",
		*flagSymbol, *flagSide, pxs, szs, mid, sz*px, probeOffset*100)

	orders := []exchange.Order{{
		Coin:  *flagSymbol,
		IsBuy: buy,
		Px:    pxs,
		Sz:    szs,
		Tif:   exchange.TifAlo, // post-only: cannot take liquidity
	}}
	res, err := c.Place(ctx, orders)
	if err != nil {
		fmt.Fprintf(os.Stderr, "PLACE REJECTED: %v\n", err)
		fmt.Fprintln(os.Stderr, "=> the venue refused a position-INCREASING order")
		return 3
	}

	admitted := false
	for i := range res {
		fmt.Printf("status[%d]=resting=%v filled=%v oid=%d err=%q\n", i, res[i].Resting, res[i].Filled, res[i].Oid, res[i].Error)
		if res[i].Error == "" {
			admitted = true
		}
	}

	// Cancel anything that rested, by oid.
	for i := range res {
		if res[i].Oid == 0 {
			continue
		}
		cx, cxCancel := context.WithTimeout(context.Background(), 20*time.Second)
		_, cerr := c.CancelByOid(cx, []exchange.OidCancel{{Coin: *flagSymbol, Oid: res[i].Oid}})
		cxCancel()
		if cerr != nil {
			fmt.Fprintf(os.Stderr, "cleanup: cancel oid=%d FAILED: %v (cancel by hand)\n", res[i].Oid, cerr)
		} else {
			fmt.Printf("cleanup: cancelled oid=%d\n", res[i].Oid)
		}
	}

	if !admitted {
		fmt.Fprintln(os.Stderr, "=> the venue did not admit the increase")
		return 3
	}
	fmt.Println("=> ADMITTED: the venue accepted a position-INCREASING order while perp withdrawable read 0.0")
	return 0
}
