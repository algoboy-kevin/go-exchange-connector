// Throwaway probe: reserve request weight and print the FULL response,
// including the Error string that cmd/test_hl_reserve does not surface.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/algoboy-kevin/go-exchange-connector/internal/hlnet"
	"github.com/algoboy-kevin/go-exchange-connector/pkg/hyperliquid/exchange"
)

func main() {
	live := flag.Bool("live", false, "send the action")
	weight := flag.Int("weight", 2000, "request weight (0.0005 USDC each)")
	flag.Parse()
	env, err := hlnet.Resolve("mainnet")
	if err != nil {
		fmt.Fprintln(os.Stderr, "resolve:", err)
		os.Exit(2)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	c, err := exchange.New(ctx, exchange.Config{Network: "mainnet", AgentKey: env.MasterKey, Account: env.Account})
	if err != nil {
		fmt.Fprintln(os.Stderr, "client:", err)
		os.Exit(1)
	}
	fmt.Printf("account=%s weight=%d cost=%.4f USDC live=%v\n", env.Account, *weight, float64(*weight)*0.0005, *live)
	if !*live {
		return
	}
	res, err := c.ReserveRequestWeight(ctx, *weight)
	fmt.Printf("raw: err=%v res=%+v\n", err, res)
	if res != nil {
		fmt.Printf("status=%q error=%q\n", res.Status, res.Error)
		if res.Response != nil {
			fmt.Printf("response=%+v\n", *res.Response)
		}
	}
}
