package lighteradapter

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/algoboy-kevin/go-exchange-connector/pkg/contract"
)

const accountBody = `{"code":200,"total":1,"accounts":[{
 "index":3,"account_index":3,
 "available_balance":"980.125000",
 "collateral":"1000.500000",
 "transaction_time":1798600516741670,
 "total_asset_value":"1017.521309",
 "positions":[
  {"market_id":4095,"symbol":"ETH","sign":-1,"position":"3.6956","avg_entry_price":"3024.66","margin_mode":1,"initial_margin_fraction":"5.00"},
  {"market_id":4097,"symbol":"SOL","sign":1,"position":"0.0000","avg_entry_price":"0.00","margin_mode":0}
 ]
}]}`

const ethActiveOrder = `{
 "order_index": 562949951104232,
 "client_order_index": 270552,
 "market_index": 4095,
 "market_symbol": "ETH",
 "initial_base_amount": "0.0200",
 "price": "1531.55",
 "remaining_base_amount": "0.0100",
 "is_ask": false,
 "filled_base_amount": "0.0100",
 "reduce_only": false,
 "timestamp": 1773854156,
 "transaction_time": 1773854156686065
}`

const solActiveOrder = `{
 "order_index": 562949951104233,
 "client_order_index": 270553,
 "market_index": 4097,
 "market_symbol": "SOL",
 "initial_base_amount": "1.000",
 "price": "142.500",
 "remaining_base_amount": "1.000",
 "is_ask": true,
 "filled_base_amount": "0.000",
 "reduce_only": true,
 "timestamp": 1773854200,
 "transaction_time": 1773854200000000
}`

var activeOrdersBody = `{"code":200,"orders":[` + ethActiveOrder + `,` + solActiveOrder + `]}`

var ethActiveOrdersBody = `{"code":200,"orders":[` + ethActiveOrder + `]}`

func activeOrdersByMarket(w http.ResponseWriter, call venueCall) {
	if call.Query.Get("market_id") == "4095" {
		reply(w, http.StatusOK, ethActiveOrdersBody)
		return
	}
	reply(w, http.StatusOK, activeOrdersBody)
}

func TestOpenOrdersMapsTheActiveOrdersOfOneSymbol(t *testing.T) {
	a, v := newTestAdapter(t, map[string]func(http.ResponseWriter, venueCall){
		"/api/v1/accountActiveOrders": activeOrdersByMarket,
	})
	orders, err := a.OpenOrders(context.Background(), "ETH")
	if err != nil {
		t.Fatalf("OpenOrders: %v", err)
	}
	calls := v.callsTo("/api/v1/accountActiveOrders")
	if len(calls) != 1 {
		t.Fatalf("accountActiveOrders requested %d times, want 1", len(calls))
	}
	if got := calls[0].Query.Get("market_id"); got != "4095" {
		t.Errorf("market_id = %q, want 4095", got)
	}
	if got := calls[0].Query.Get("account_index"); got != "3" {
		t.Errorf("account_index = %q, want 3", got)
	}
	if calls[0].Header.Get("Authorization") == "" {
		t.Error("accountActiveOrders carried no Authorization header")
	}
	if len(orders) != 1 {
		t.Fatalf("orders = %d, want 1", len(orders))
	}
	got := orders[0]
	want := contract.Order{
		Symbol:     "ETH",
		OrderID:    "562949951104232",
		ClientID:   "270552",
		Side:       contract.Buy,
		Price:      "1531.55",
		Qty:        "0.0200",
		FilledQty:  "0.0100",
		ReduceOnly: false,
		Timestamp:  time.Unix(1773854156, 0),
	}
	if got.Symbol != want.Symbol || got.OrderID != want.OrderID || got.ClientID != want.ClientID ||
		got.Side != want.Side || got.Price != want.Price || got.Qty != want.Qty ||
		got.FilledQty != want.FilledQty || got.ReduceOnly != want.ReduceOnly || !got.Timestamp.Equal(want.Timestamp) {
		t.Errorf("order = %+v, want %+v", got, want)
	}
}

func TestOpenOrdersEmptySymbolAsksEveryMarket(t *testing.T) {
	a, v := newTestAdapter(t, map[string]func(http.ResponseWriter, venueCall){
		"/api/v1/accountActiveOrders": activeOrdersByMarket,
	})
	orders, err := a.OpenOrders(context.Background(), "")
	if err != nil {
		t.Fatalf("OpenOrders: %v", err)
	}
	if _, ok := v.callsTo("/api/v1/accountActiveOrders")[0].Query["market_id"]; ok {
		t.Error("an empty symbol sent a market_id filter")
	}
	if len(orders) != 2 {
		t.Fatalf("orders = %d, want 2", len(orders))
	}
	if orders[1].Symbol != "SOL" || orders[1].Side != contract.Sell || !orders[1].ReduceOnly {
		t.Errorf("sell order = %+v", orders[1])
	}
}

func TestOpenOrdersUnknownSymbolSendsNothing(t *testing.T) {
	a, v := newTestAdapter(t, nil)
	if _, err := a.OpenOrders(context.Background(), "DOGE"); !errors.Is(err, contract.ErrInvalid) {
		t.Errorf("want ErrInvalid, got %v", err)
	}
	if n := len(v.callsTo("/api/v1/accountActiveOrders")); n != 0 {
		t.Errorf("accountActiveOrders requested %d times, want 0", n)
	}
}

func TestPositionsMapSignedSizeAndEntryPrice(t *testing.T) {
	a, _ := newTestAdapter(t, map[string]func(http.ResponseWriter, venueCall){
		"/api/v1/account": fixedReply(http.StatusOK, accountBody),
	})
	positions, err := a.Positions(context.Background(), "")
	if err != nil {
		t.Fatalf("Positions: %v", err)
	}
	if len(positions) != 1 {
		t.Fatalf("positions = %+v, want the one non-zero position", positions)
	}
	if positions[0].Symbol != "ETH" || positions[0].Qty != "-3.6956" || positions[0].EntryPrice != "3024.66" {
		t.Errorf("position = %+v", positions[0])
	}
	none, err := a.Positions(context.Background(), "SOL")
	if err != nil {
		t.Fatalf("Positions SOL: %v", err)
	}
	if len(none) != 0 {
		t.Errorf("SOL positions = %+v, want none (the venue reports a zero size)", none)
	}
}

func TestAccountReadsTheVenueSnapshot(t *testing.T) {
	a, _ := newTestAdapter(t, map[string]func(http.ResponseWriter, venueCall){
		"/api/v1/account": fixedReply(http.StatusOK, accountBody),
	})
	acct, err := a.Account(context.Background())
	if err != nil {
		t.Fatalf("Account: %v", err)
	}
	if acct.Currency != "USDC" || acct.Equity != "1017.521309" || acct.Available != "980.125000" {
		t.Errorf("account = %+v", acct)
	}
	if want := time.UnixMilli(1798600516741); !acct.At.Equal(want) {
		t.Errorf("At = %s, want %s", acct.At, want)
	}
}

func TestInitialMarginFraction(t *testing.T) {
	cases := map[int]uint16{1: 10000, 3: 3333, 8: 1250, 10: 1000, 100: 100, 10000: 1}
	for leverage, want := range cases {
		got, err := initialMarginFraction(leverage)
		if err != nil || got != want {
			t.Errorf("initialMarginFraction(%d) = %d, %v; want %d", leverage, got, err, want)
		}
	}
	for _, bad := range []int{0, -1, 10001} {
		if _, err := initialMarginFraction(bad); !errors.Is(err, contract.ErrInvalid) {
			t.Errorf("initialMarginFraction(%d): want ErrInvalid, got %v", bad, err)
		}
	}
}

func TestSetLeverageMapsLeverageToMarginFraction(t *testing.T) {
	cases := []struct {
		name         string
		leverage     int
		mode         contract.MarginMode
		wantFraction int64
		wantMode     int64
	}{
		{"cross ten times", 10, contract.Cross, 1000, 0},
		{"isolated eight times", 8, contract.Isolated, 1250, 1},
		{"three times rounds to the nearest tick", 3, contract.Cross, 3333, 0},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			a, v := newTestAdapter(t, map[string]func(http.ResponseWriter, venueCall){
				"/api/v1/sendTx": acceptedSendTx("hash-leverage"),
				"/api/v1/tx": executedTxs(map[string]txOutcome{
					"hash-leverage": {txType: 20, eventInfo: plainEventInfo},
				}),
			})
			if err := a.SetLeverage(context.Background(), "ETH", c.leverage, c.mode); err != nil {
				t.Fatalf("SetLeverage: %v", err)
			}
			if got := sentTxType(t, v); got != "20" {
				t.Errorf("tx_type = %q, want 20 (L2UpdateLeverage)", got)
			}
			info := sentTxInfo(t, v)
			if numberField(t, info, "MarketIndex") != testMarketETH ||
				numberField(t, info, "InitialMarginFraction") != c.wantFraction ||
				numberField(t, info, "MarginMode") != c.wantMode {
				t.Errorf("tx_info = %v, want market %d fraction %d mode %d", info, testMarketETH, c.wantFraction, c.wantMode)
			}
		})
	}
}

func TestSetLeverageEmptyModeKeepsThePositionsMarginMode(t *testing.T) {
	a, v := newTestAdapter(t, map[string]func(http.ResponseWriter, venueCall){
		"/api/v1/account": fixedReply(http.StatusOK, accountBody),
		"/api/v1/sendTx":  acceptedSendTx("hash-leverage"),
		"/api/v1/tx": executedTxs(map[string]txOutcome{
			"hash-leverage": {txType: 20, eventInfo: plainEventInfo},
		}),
	})
	if err := a.SetLeverage(context.Background(), "ETH", 10, ""); err != nil {
		t.Fatalf("SetLeverage ETH: %v", err)
	}
	if got := numberField(t, sentTxInfo(t, v), "MarginMode"); got != 1 {
		t.Errorf("ETH MarginMode = %d, want 1 (the open position is isolated)", got)
	}
	if err := a.SetLeverage(context.Background(), "SOL", 10, ""); err != nil {
		t.Fatalf("SetLeverage SOL: %v", err)
	}
	if got := numberField(t, sentTxInfo(t, v), "MarginMode"); got != 0 {
		t.Errorf("SOL MarginMode = %d, want 0 (no position: cross)", got)
	}
}

func TestSetLeverageRejectsInvalidInputBeforeSending(t *testing.T) {
	a, v := newTestAdapter(t, map[string]func(http.ResponseWriter, venueCall){
		"/api/v1/account": fixedReply(http.StatusOK, accountBody),
	})
	cases := []struct {
		symbol   string
		leverage int
		mode     contract.MarginMode
	}{
		{"ETH", 0, contract.Cross},
		{"ETH", 10001, contract.Cross},
		{"ETH", 10, "HEDGED"},
		{"DOGE", 10, contract.Cross},
	}
	for _, c := range cases {
		if err := a.SetLeverage(context.Background(), c.symbol, c.leverage, c.mode); !errors.Is(err, contract.ErrInvalid) {
			t.Errorf("SetLeverage(%s, %d, %s): want ErrInvalid, got %v", c.symbol, c.leverage, c.mode, err)
		}
	}
	if n := len(v.callsTo("/api/v1/sendTx")); n != 0 {
		t.Errorf("sendTx called %d times, want 0", n)
	}
}

func TestSetLeverageVenueRefusalIsAnError(t *testing.T) {
	a, _ := newTestAdapter(t, map[string]func(http.ResponseWriter, venueCall){
		"/api/v1/sendTx": acceptedSendTx("hash-leverage-refused"),
		"/api/v1/tx": executedTxs(map[string]txOutcome{
			"hash-leverage-refused": {txType: 20, eventInfo: `{"a":3,"ae":"leverage out of range"}`},
		}),
	})
	err := a.SetLeverage(context.Background(), "ETH", 10, contract.Cross)
	if err == nil || err.Error() != "lighter set leverage rejected: leverage out of range" {
		t.Errorf("error = %v, want the venue refusal", err)
	}
}

func TestSetLeverageUncertainWrapsErrUncertain(t *testing.T) {
	a, _ := newTestAdapter(t, map[string]func(http.ResponseWriter, venueCall){
		"/api/v1/sendTx": fixedReply(http.StatusServiceUnavailable, `{"code":50000,"message":"sequencer unavailable"}`),
	})
	if err := a.SetLeverage(context.Background(), "ETH", 10, contract.Cross); !errors.Is(err, contract.ErrUncertain) {
		t.Errorf("error = %v, want ErrUncertain", err)
	}
}
