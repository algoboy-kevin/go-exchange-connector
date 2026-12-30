package exchange

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/algoboy-kevin/go-exchange-connector/pkg/lighter"
)

type accountVenue struct {
	mu       sync.Mutex
	calls    []venueCall
	handlers map[string]func(http.ResponseWriter, venueCall)
}

func (v *accountVenue) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	call := venueCall{Method: r.Method, Path: r.URL.Path, Query: r.URL.Query(), Form: r.PostForm, Header: r.Header.Clone()}
	v.mu.Lock()
	v.calls = append(v.calls, call)
	handler := v.handlers[r.URL.Path]
	v.mu.Unlock()
	switch r.URL.Path {
	case "/api/v1/orderBookDetails":
		reply(w, http.StatusOK, testMarketsBody)
		return
	case "/api/v1/nextNonce":
		replyJSON(w, http.StatusOK, map[string]any{"code": 200, "nonce": testSeedNonce})
		return
	}
	if handler != nil {
		handler(w, call)
		return
	}
	reply(w, http.StatusNotFound, `{"code":20000,"message":"unknown path"}`)
}

func (v *accountVenue) callsTo(path string) []venueCall {
	v.mu.Lock()
	defer v.mu.Unlock()
	var out []venueCall
	for _, call := range v.calls {
		if call.Path == path {
			out = append(out, call)
		}
	}
	return out
}

func startAccountVenue(t *testing.T, handlers map[string]func(http.ResponseWriter, venueCall)) (*accountVenue, string) {
	t.Helper()
	v := &accountVenue{handlers: handlers}
	srv := httptest.NewServer(v)
	t.Cleanup(srv.Close)
	return v, srv.URL
}

func accountClient(t *testing.T, baseURL string) *Client {
	t.Helper()
	c, err := New(context.Background(), Config{
		Network:      lighter.Testnet,
		BaseURL:      baseURL,
		APIKey:       testAPIKey,
		AccountIndex: testAccountIndex,
		APIKeyIndex:  testAPIKeyIndex,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return c
}

func fixedReply(body string) func(http.ResponseWriter, venueCall) {
	return func(w http.ResponseWriter, _ venueCall) {
		reply(w, http.StatusOK, body)
	}
}

const accountFixture = `{
 "code": 200,
 "total": 1,
 "accounts": [{
  "code": 0,
  "account_type": 0,
  "account_trading_mode": 1,
  "index": 3,
  "account_index": 3,
  "l1_address": "0x00000000000000000000000000000000000000aa",
  "cancel_all_time": 1640995200,
  "total_order_count": 7,
  "total_isolated_order_count": 1,
  "pending_order_count": 2,
  "available_balance": "980.125000",
  "status": 1,
  "collateral": "1000.500000",
  "name": "",
  "description": "",
  "transaction_time": 1798600516741670,
  "positions": [{
   "market_id": 4095,
   "symbol": "ETH",
   "initial_margin_fraction": "5.00",
   "open_order_count": 1,
   "pending_order_count": 0,
   "position_tied_order_count": 1,
   "sign": -1,
   "position": "3.6956",
   "avg_entry_price": "3024.66",
   "position_value": "-3019.92",
   "unrealized_pnl": "17.521309",
   "realized_pnl": "2.000000",
   "liquidation_price": "3100.00",
   "total_funding_paid_out": "0.500000",
   "margin_mode": 1,
   "margin_set_flag": 1,
   "allocated_margin": "463.420000",
   "total_discount": "0.100000"
  }],
  "assets": [{
   "symbol": "USDC",
   "asset_id": 3,
   "balance": "0.000000",
   "locked_balance": "0.000000",
   "margin_mode": "enabled",
   "margin_balance": "1000.500000",
   "multiplier": "1.000000000000000000"
  }],
  "total_asset_value": "1017.521309",
  "cross_asset_value": "1017.521309",
  "cross_initial_margin_requirement": "5998.500000",
  "cross_maintenance_margin_requirement": "2999.250000"
 }],
 "next_cursor": ""
}`

func TestAccountReadsTheSnapshotWithExactStringsAndMilliseconds(t *testing.T) {
	v, url := startAccountVenue(t, map[string]func(http.ResponseWriter, venueCall){
		"/api/v1/account": fixedReply(accountFixture),
	})
	c := accountClient(t, url)

	account, err := c.Account(context.Background())
	if err != nil {
		t.Fatalf("Account: %v", err)
	}
	calls := v.callsTo("/api/v1/account")
	if len(calls) != 1 {
		t.Fatalf("account requested %d times, want 1", len(calls))
	}
	if calls[0].Query.Get("by") != "index" || calls[0].Query.Get("value") != "3" {
		t.Fatalf("account query = %v, want by=index value=3", calls[0].Query)
	}
	if auth := calls[0].Header.Get("Authorization"); auth != "" {
		t.Fatalf("account read sent Authorization %q; the endpoint is public", auth)
	}
	if account.AccountIndex != 3 || account.L1Address != "0x00000000000000000000000000000000000000aa" {
		t.Fatalf("account identity = %+v", account)
	}
	if account.Collateral != "1000.500000" || account.Available != "980.125000" || account.TotalAssetValue != "1017.521309" {
		t.Fatalf("account decimals = collateral %q available %q total %q", account.Collateral, account.Available, account.TotalAssetValue)
	}
	if account.Currency != "USDC" || account.Equity != "1017.521309" {
		t.Fatalf("account summary = currency %q equity %q, want USDC/1017.521309", account.Currency, account.Equity)
	}
	if got, want := account.TransactionTime.UnixMilli(), int64(1798600516741); got != want {
		t.Fatalf("TransactionTime = %d ms, want %d (venue microseconds to milliseconds)", got, want)
	}
	if got, want := account.CancelAllTime.UnixMilli(), int64(1640995200000); got != want {
		t.Fatalf("CancelAllTime = %d ms, want %d (venue seconds to milliseconds)", got, want)
	}
	if len(account.Positions) != 1 {
		t.Fatalf("positions = %d, want 1", len(account.Positions))
	}
	position := account.Positions[0]
	if position.Size != "3.6956" || position.Sign != -1 || position.Qty != "-3.6956" {
		t.Fatalf("position size/sign/qty = %q/%d/%q, want 3.6956/-1/-3.6956", position.Size, position.Sign, position.Qty)
	}
	if position.EntryPrice != "3024.66" || position.UnrealizedPnl != "17.521309" || position.AllocatedMargin != "463.420000" {
		t.Fatalf("position decimals = %+v", position)
	}
	if len(account.Assets) != 1 || account.Assets[0].MarginBalance != "1000.500000" || account.Assets[0].Multiplier != "1.000000000000000000" {
		t.Fatalf("assets = %+v", account.Assets)
	}
}

func TestAccountEquityFallsBackToCollateral(t *testing.T) {
	v, url := startAccountVenue(t, map[string]func(http.ResponseWriter, venueCall){
		"/api/v1/account": fixedReply(`{"code":200,"total":1,"accounts":[{"index":3,"collateral":"42.000000","available_balance":"40.000000"}]}`),
	})
	c := accountClient(t, url)
	account, err := c.Account(context.Background())
	if err != nil {
		t.Fatalf("Account: %v", err)
	}
	if account.Equity != "42.000000" || account.Currency != "USDC" || account.Available != "40.000000" {
		t.Fatalf("account summary = %+v, want equity=collateral 42.000000", account)
	}
	if len(v.callsTo("/api/v1/account")) != 1 {
		t.Fatal("account not requested")
	}
}

func TestAccountErrorsAreClassified(t *testing.T) {
	t.Run("missing account", func(t *testing.T) {
		_, url := startAccountVenue(t, map[string]func(http.ResponseWriter, venueCall){
			"/api/v1/account": fixedReply(`{"code":200,"total":0,"accounts":[]}`),
		})
		c := accountClient(t, url)
		if _, err := c.Account(context.Background()); err == nil {
			t.Fatal("empty accounts accepted")
		}
	})
	t.Run("venue code", func(t *testing.T) {
		_, url := startAccountVenue(t, map[string]func(http.ResponseWriter, venueCall){
			"/api/v1/account": func(w http.ResponseWriter, _ venueCall) {
				reply(w, http.StatusOK, `{"code":20001,"message":"invalid account"}`)
			},
		})
		c := accountClient(t, url)
		_, err := c.Account(context.Background())
		var apiErr *lighter.APIError
		if !errors.As(err, &apiErr) || apiErr.Code != 20001 {
			t.Fatalf("error = %v, want APIError code 20001", err)
		}
	})
	t.Run("rate limited", func(t *testing.T) {
		_, url := startAccountVenue(t, map[string]func(http.ResponseWriter, venueCall){
			"/api/v1/account": func(w http.ResponseWriter, _ venueCall) {
				reply(w, http.StatusTooManyRequests, `{"code":23000,"message":"too many requests"}`)
			},
		})
		c := accountClient(t, url)
		_, err := c.Account(context.Background())
		if !IsRateLimited(err) {
			t.Fatalf("error = %v, want IsRateLimited", err)
		}
	})
	t.Run("server failure is uncertain", func(t *testing.T) {
		_, url := startAccountVenue(t, map[string]func(http.ResponseWriter, venueCall){
			"/api/v1/account": func(w http.ResponseWriter, _ venueCall) {
				reply(w, http.StatusBadGateway, `oops`)
			},
		})
		c := accountClient(t, url)
		_, err := c.Account(context.Background())
		if !IsUncertain(err) {
			t.Fatalf("error = %v, want IsUncertain", err)
		}
	})
}

func TestPositionsReturnsSignedQtyAndFilters(t *testing.T) {
	const body = `{"code":200,"total":1,"accounts":[{"index":3,"collateral":"100.00","available_balance":"90.00","positions":[
	 {"market_id":4095,"symbol":"ETH","sign":-1,"position":"3.6956","avg_entry_price":"3024.66"},
	 {"market_id":4096,"symbol":"BTC","sign":1,"position":"0.0000","avg_entry_price":"0.00"},
	 {"market_id":4097,"symbol":"SOL","sign":1,"position":"0.5000","avg_entry_price":"150.25"}
	]}]}`
	v, url := startAccountVenue(t, map[string]func(http.ResponseWriter, venueCall){
		"/api/v1/account": fixedReply(body),
	})
	c := accountClient(t, url)

	all, err := c.Positions(context.Background(), "")
	if err != nil {
		t.Fatalf("Positions: %v", err)
	}
	if len(all) != 2 {
		t.Fatalf("Positions(\"\") = %d, want 2 (zero-size BTC excluded)", len(all))
	}
	if all[0].Symbol != "ETH" || all[0].Qty != "-3.6956" {
		t.Fatalf("ETH position = %+v, want qty -3.6956", all[0])
	}
	if all[1].Symbol != "SOL" || all[1].Qty != "0.5000" {
		t.Fatalf("SOL position = %+v, want qty 0.5000", all[1])
	}

	sol, err := c.Positions(context.Background(), "SOL")
	if err != nil {
		t.Fatalf("Positions(SOL): %v", err)
	}
	if len(sol) != 1 || sol[0].Symbol != "SOL" || sol[0].Qty != "0.5000" || sol[0].EntryPrice != "150.25" {
		t.Fatalf("Positions(SOL) = %+v", sol)
	}

	none, err := c.Positions(context.Background(), "DOGE")
	if err != nil {
		t.Fatalf("Positions(DOGE): %v", err)
	}
	if len(none) != 0 {
		t.Fatalf("Positions(DOGE) = %+v, want none", none)
	}
	if got := len(v.callsTo("/api/v1/account")); got != 3 {
		t.Fatalf("account requested %d times, want 3 (one per Positions call)", got)
	}
}

const activeOrdersFixture = `{
 "code": 200,
 "orders": [{
  "order_index": 562949951104232,
  "client_order_index": 270552,
  "order_id": "562949951104232",
  "client_order_id": "270552",
  "market_index": 4095,
  "market_symbol": "ETH",
  "market_kind": "perps",
  "owner_account_index": 3,
  "initial_base_amount": "0.0200",
  "price": "1531.55",
  "nonce": 8,
  "remaining_base_amount": "0.0100",
  "is_ask": false,
  "base_size": 200,
  "base_price": 153155,
  "filled_base_amount": "0.0100",
  "filled_quote_amount": "15.315500",
  "side": "buy",
  "type": "limit",
  "time_in_force": "good-till-time",
  "reduce_only": false,
  "trigger_price": "0.00",
  "order_expiry": 1798603870552,
  "status": "open",
  "trigger_status": "na",
  "trigger_time": 0,
  "parent_order_index": 0,
  "parent_order_id": "",
  "to_trigger_order_id_0": "",
  "to_trigger_order_id_1": "",
  "to_cancel_order_id_0": "",
  "integrator_fee_collector_index": "",
  "integrator_taker_fee": "0",
  "integrator_maker_fee": "0",
  "order_flags": 0,
  "block_height": 198321831,
  "timestamp": 1773854156,
  "transaction_time": 1773854156686065,
  "order_version": 1
 }]
}`

func TestAccountActiveOrdersSignsAuthAndDecodesTypedOrders(t *testing.T) {
	v, url := startAccountVenue(t, map[string]func(http.ResponseWriter, venueCall){
		"/api/v1/accountActiveOrders": fixedReply(activeOrdersFixture),
	})
	c := accountClient(t, url)

	orders, err := c.AccountActiveOrders(context.Background(), AccountActiveOrdersRequest{})
	if err != nil {
		t.Fatalf("AccountActiveOrders: %v", err)
	}
	calls := v.callsTo("/api/v1/accountActiveOrders")
	if len(calls) != 1 {
		t.Fatalf("accountActiveOrders requested %d times, want 1", len(calls))
	}
	if got := calls[0].Query.Get("account_index"); got != "3" {
		t.Fatalf("account_index = %q, want 3", got)
	}
	token := calls[0].Header.Get("Authorization")
	parts := strings.Split(token, ":")
	if len(parts) != 4 || parts[1] != "3" || parts[2] != "4" || parts[3] == "" {
		t.Fatalf("Authorization header = %q, want <deadline>:3:4:<signature>", token)
	}
	if len(orders) != 1 {
		t.Fatalf("orders = %d, want 1", len(orders))
	}
	order := orders[0]
	if order.OrderIndex != 562949951104232 || order.ClientOrderIndex != 270552 || order.MarketIndex != 4095 {
		t.Fatalf("order identity = %+v", order)
	}
	if order.Price != "1531.55" || order.InitialBaseAmount != "0.0200" || order.RemainingBaseAmount != "0.0100" || order.FilledQuoteAmount != "15.315500" {
		t.Fatalf("order decimals = %+v", order)
	}
	if order.MarketSymbol != "ETH" || order.Status != "open" || order.TimeInForce != "good-till-time" || order.IsAsk {
		t.Fatalf("order fields = %+v", order)
	}
	if got, want := order.Timestamp.UnixMilli(), int64(1773854156000); got != want {
		t.Fatalf("order Timestamp = %d ms, want %d (venue seconds to milliseconds)", got, want)
	}
	if got, want := order.TransactionTime.UnixMilli(), int64(1773854156686); got != want {
		t.Fatalf("order TransactionTime = %d ms, want %d (venue microseconds to milliseconds)", got, want)
	}

	marketID := int64(4095)
	if _, err := c.AccountActiveOrders(context.Background(), AccountActiveOrdersRequest{
		MarketID:      &marketID,
		MarketType:    "perp",
		Authorization: "ro:readonly-token",
	}); err != nil {
		t.Fatalf("AccountActiveOrders with filters: %v", err)
	}
	filterCall := v.callsTo("/api/v1/accountActiveOrders")[1]
	if filterCall.Query.Get("market_id") != "4095" || filterCall.Query.Get("market_type") != "perp" {
		t.Fatalf("filter query = %v, want market_id=4095 market_type=perp", filterCall.Query)
	}
	if got := filterCall.Header.Get("Authorization"); got != "ro:readonly-token" {
		t.Fatalf("read-only Authorization = %q, want ro:readonly-token", got)
	}
}

func TestAccountReadRequestsValidateBeforeSending(t *testing.T) {
	v, url := startAccountVenue(t, nil)
	c := accountClient(t, url)
	ctx := context.Background()
	start := time.Unix(1792627200, 0)
	end := time.Unix(1792713600, 0)

	if _, err := c.AccountOrderFills(ctx, AccountOrderFillsRequest{MarketID: 4095, Start: end, End: start}); !IsValidation(err) {
		t.Fatalf("reversed fills window error = %v, want IsValidation", err)
	}
	if _, err := c.AccountOrderFills(ctx, AccountOrderFillsRequest{MarketID: 4095, Start: start, End: end, Limit: 1001}); !IsValidation(err) {
		t.Fatalf("fills limit 1001 error = %v, want IsValidation", err)
	}
	if _, err := c.AccountOrderFills(ctx, AccountOrderFillsRequest{MarketID: -1, Start: start, End: end}); !IsValidation(err) {
		t.Fatalf("negative fills market id error = %v, want IsValidation", err)
	}
	if _, err := c.Pnl(ctx, PnlRequest{Resolution: "15m", Start: start, End: end}); !IsValidation(err) {
		t.Fatalf("pnl resolution 15m error = %v, want IsValidation", err)
	}
	if _, err := c.Pnl(ctx, PnlRequest{Resolution: "1h", Start: end, End: start}); !IsValidation(err) {
		t.Fatalf("pnl reversed window error = %v, want IsValidation", err)
	}
	if _, err := c.Pnl(ctx, PnlRequest{Resolution: "1h", Start: start, End: end, CountBack: -1}); !IsValidation(err) {
		t.Fatalf("pnl negative count_back error = %v, want IsValidation", err)
	}
	if _, err := c.PositionFunding(ctx, PositionFundingRequest{Side: "flat"}); !IsValidation(err) {
		t.Fatalf("positionFunding side flat error = %v, want IsValidation", err)
	}
	if _, err := c.PositionFunding(ctx, PositionFundingRequest{Limit: 101}); !IsValidation(err) {
		t.Fatalf("positionFunding limit 101 error = %v, want IsValidation", err)
	}
	if _, err := c.PositionFunding(ctx, PositionFundingRequest{MarketIDs: []int64{-1}}); !IsValidation(err) {
		t.Fatalf("positionFunding negative market id error = %v, want IsValidation", err)
	}
	marketID := int64(70000)
	if _, err := c.AccountActiveOrders(ctx, AccountActiveOrdersRequest{MarketID: &marketID}); !IsValidation(err) {
		t.Fatalf("activeOrders market id out of range error = %v, want IsValidation", err)
	}
	if _, err := c.AccountActiveOrders(ctx, AccountActiveOrdersRequest{MarketType: "futures"}); !IsValidation(err) {
		t.Fatalf("activeOrders market_type error = %v, want IsValidation", err)
	}
	if len(v.calls) != 3 {
		t.Fatalf("invalid requests sent %d calls, want only the 3 client constructor reads", len(v.calls))
	}
}

const orderFillsFixture = `{
	 "code": 200,
	 "market_id": 4095,
	 "next_cursor": "cursor-2",
	 "fills": [
	  {"market_id":4095,"timestamp":1798600516741,"is_ask":false,"base_amount":"0.0200","quote_amount":"30.631000","type":"order","order_id":"562949951104232","trade_id":"0"},
	  {"market_id":4095,"timestamp":1798600526741,"is_ask":true,"base_amount":"0.5000","quote_amount":"750.000000","type":"deleverage","order_id":"0","trade_id":"77"}
	 ]
	}`

func TestAccountOrderFillsValidatesWindowAndDecodesFills(t *testing.T) {
	v, url := startAccountVenue(t, map[string]func(http.ResponseWriter, venueCall){
		"/api/v1/accountOrderFills": fixedReply(orderFillsFixture),
	})
	c := accountClient(t, url)
	start := time.Unix(1792627200, 0)
	end := time.Unix(1792713600, 0)

	fills, err := c.AccountOrderFills(context.Background(), AccountOrderFillsRequest{
		MarketID: 4095,
		Start:    start,
		End:      end,
		Cursor:   "cursor-1",
	})
	if err != nil {
		t.Fatalf("AccountOrderFills: %v", err)
	}
	call := v.callsTo("/api/v1/accountOrderFills")[0]
	if got := call.Query.Get("between_timestamps"); got != "1792627200-1792713600" {
		t.Fatalf("between_timestamps = %q, want 1792627200-1792713600", got)
	}
	if got := call.Query.Get("limit"); got != "1000" {
		t.Fatalf("limit = %q, want the venue maximum 1000 for an unset limit", got)
	}
	if got := call.Query.Get("cursor"); got != "cursor-1" {
		t.Fatalf("cursor = %q, want cursor-1", got)
	}
	if call.Query.Get("account_index") != "3" || call.Query.Get("market_id") != "4095" {
		t.Fatalf("fills query = %v", call.Query)
	}
	if call.Header.Get("Authorization") == "" {
		t.Fatal("accountOrderFills sent no Authorization header")
	}
	if fills.MarketID != 4095 || fills.NextCursor != "cursor-2" || len(fills.Fills) != 2 {
		t.Fatalf("fills response = %+v", fills)
	}
	first := fills.Fills[0]
	if first.BaseAmount != "0.0200" || first.QuoteAmount != "30.631000" || first.Type != "order" || first.OrderID != "562949951104232" || first.TradeID != "0" || first.IsAsk {
		t.Fatalf("first fill = %+v", first)
	}
	if got, want := first.Timestamp.UnixMilli(), int64(1798600516741); got != want {
		t.Fatalf("first fill Timestamp = %d ms, want %d", got, want)
	}
	if second := fills.Fills[1]; second.Type != "deleverage" || second.TradeID != "77" || !second.IsAsk || second.QuoteAmount != "750.000000" {
		t.Fatalf("second fill = %+v", second)
	}
}

const pnlFixture = `{
	 "code": 200,
	 "resolution": "1h",
	 "pnl": [
	  {"timestamp":1798599600,"trade_pnl":0,"trade_spot_pnl":-28878,"inflow":10000.123456789012345,"outflow":0,"spot_outflow":0,"spot_inflow":2213482.123456789,"pool_pnl":0,"pool_inflow":0,"pool_outflow":0,"staking_pnl":0,"staking_inflow":0,"staking_outflow":0,"pool_total_shares":0,"volume":0}
	 ]
	}`

func TestPnlDecodesExactLiteralsAndMilliseconds(t *testing.T) {
	v, url := startAccountVenue(t, map[string]func(http.ResponseWriter, venueCall){
		"/api/v1/pnl": fixedReply(pnlFixture),
	})
	c := accountClient(t, url)
	start := time.UnixMilli(1798596000000)
	end := time.UnixMilli(1798600000000)

	pnl, err := c.Pnl(context.Background(), PnlRequest{
		Resolution:      "1h",
		Start:           start,
		End:             end,
		CountBack:       5,
		IgnoreTransfers: true,
	})
	if err != nil {
		t.Fatalf("Pnl: %v", err)
	}
	call := v.callsTo("/api/v1/pnl")[0]
	if call.Query.Get("by") != "index" || call.Query.Get("value") != "3" || call.Query.Get("resolution") != "1h" {
		t.Fatalf("pnl query = %v", call.Query)
	}
	if call.Query.Get("start_timestamp") != "1798596000000" || call.Query.Get("end_timestamp") != "1798600000000" || call.Query.Get("count_back") != "5" {
		t.Fatalf("pnl window = %v, want millisecond timestamps and count_back 5", call.Query)
	}
	if call.Query.Get("ignore_transfers") != "true" {
		t.Fatalf("pnl ignore_transfers = %q, want true", call.Query.Get("ignore_transfers"))
	}
	if pnl.Resolution != "1h" || len(pnl.Entries) != 1 {
		t.Fatalf("pnl response = %+v", pnl)
	}
	entry := pnl.Entries[0]
	if entry.Inflow != "10000.123456789012345" || entry.SpotInflow != "2213482.123456789" || entry.TradeSpotPnl != "-28878" {
		t.Fatalf("pnl literals = %+v, want the venue's exact JSON literals (no float64 rounding)", entry)
	}
	if got, want := entry.Timestamp.UnixMilli(), int64(1798599600000); got != want {
		t.Fatalf("pnl Timestamp = %d ms, want %d (venue seconds to milliseconds)", got, want)
	}
}

const fundingFixture = `{
	 "code": 200,
	 "position_fundings": [
	  {"timestamp":1773850000,"market_id":4095,"funding_id":2001,"change":"0.001","rate":"0.0001","position_size":"0.5","position_side":"long","discount":"0"},
	  {"timestamp":1773853600,"market_id":4097,"funding_id":2002,"change":"-0.000250","rate":"-0.000050","position_size":"2.0000","position_side":"short","discount":"0.000001"}
	 ],
	 "next_cursor": "funding-3"
	}`

func TestPositionFundingDecodesRowsAndValidatesFilters(t *testing.T) {
	v, url := startAccountVenue(t, map[string]func(http.ResponseWriter, venueCall){
		"/api/v1/positionFunding": fixedReply(fundingFixture),
	})
	c := accountClient(t, url)
	start := time.UnixMilli(1773840000000)
	end := time.UnixMilli(1773860000000)

	fundings, err := c.PositionFunding(context.Background(), PositionFundingRequest{
		Side:      "all",
		Start:     start,
		End:       end,
		MarketIDs: []int64{4095, 4097},
		Cursor:    "funding-2",
		Limit:     50,
	})
	if err != nil {
		t.Fatalf("PositionFunding: %v", err)
	}
	call := v.callsTo("/api/v1/positionFunding")[0]
	if call.Query.Get("account_index") != "3" || call.Query.Get("limit") != "50" || call.Query.Get("side") != "all" {
		t.Fatalf("positionFunding query = %v", call.Query)
	}
	if call.Query.Get("market_ids") != "4095,4097" || call.Query.Get("cursor") != "funding-2" {
		t.Fatalf("positionFunding filters = %v", call.Query)
	}
	if call.Query.Get("start_timestamp") != "1773840000000" || call.Query.Get("end_timestamp") != "1773860000000" {
		t.Fatalf("positionFunding window = %v, want millisecond timestamps", call.Query)
	}
	if fundings.NextCursor != "funding-3" || len(fundings.Rows) != 2 {
		t.Fatalf("positionFunding response = %+v", fundings)
	}
	row := fundings.Rows[0]
	if row.MarketID != 4095 || row.FundingID != 2001 || row.Change != "0.001" || row.Rate != "0.0001" || row.PositionSize != "0.5" || row.PositionSide != "long" || row.Discount != "0" {
		t.Fatalf("funding row = %+v", row)
	}
	if got, want := row.Timestamp.UnixMilli(), int64(1773850000000); got != want {
		t.Fatalf("funding Timestamp = %d ms, want %d (venue seconds to milliseconds)", got, want)
	}
	if second := fundings.Rows[1]; second.Change != "-0.000250" || second.PositionSide != "short" {
		t.Fatalf("second funding row = %+v", second)
	}

	if _, err := c.PositionFunding(context.Background(), PositionFundingRequest{}); err != nil {
		t.Fatalf("PositionFunding default limit: %v", err)
	}
	defaults := v.callsTo("/api/v1/positionFunding")[1]
	if got := defaults.Query.Get("limit"); got != "100" {
		t.Fatalf("unset positionFunding limit = %q, want 100", got)
	}
	if _, present := defaults.Query["side"]; present {
		t.Fatalf("empty side sent side=%q, want omitted", defaults.Query.Get("side"))
	}
}

func TestAccountReadsReturnTypedStructsWithExactStringsAndMillisecondTimes(t *testing.T) {
	_, url := startAccountVenue(t, map[string]func(http.ResponseWriter, venueCall){
		"/api/v1/account":             fixedReply(accountFixture),
		"/api/v1/accountActiveOrders": fixedReply(activeOrdersFixture),
		"/api/v1/accountOrderFills":   fixedReply(orderFillsFixture),
		"/api/v1/pnl":                 fixedReply(pnlFixture),
		"/api/v1/positionFunding":     fixedReply(fundingFixture),
	})
	c := accountClient(t, url)
	ctx := context.Background()

	account, err := c.Account(ctx)
	if err != nil {
		t.Fatalf("Account: %v", err)
	}
	orders, err := c.AccountActiveOrders(ctx, AccountActiveOrdersRequest{})
	if err != nil {
		t.Fatalf("AccountActiveOrders: %v", err)
	}
	fills, err := c.AccountOrderFills(ctx, AccountOrderFillsRequest{MarketID: 4095, Start: time.Unix(1792627200, 0), End: time.Unix(1792713600, 0)})
	if err != nil {
		t.Fatalf("AccountOrderFills: %v", err)
	}
	pnl, err := c.Pnl(ctx, PnlRequest{Resolution: "1h", Start: time.UnixMilli(1798596000000), End: time.UnixMilli(1798600000000)})
	if err != nil {
		t.Fatalf("Pnl: %v", err)
	}
	fundings, err := c.PositionFunding(ctx, PositionFundingRequest{})
	if err != nil {
		t.Fatalf("PositionFunding: %v", err)
	}

	order := orders[0]
	fill := fills.Fills[0]
	pnlEntry := pnl.Entries[0]
	funding := fundings.Rows[0]
	if account.Collateral != "1000.500000" || account.TransactionTime.UnixMilli() != 1798600516741 ||
		order.Price != "1531.55" || order.Timestamp.UnixMilli() != 1773854156000 ||
		fill.QuoteAmount != "30.631000" || fill.Timestamp.UnixMilli() != 1798600516741 ||
		pnlEntry.Inflow != "10000.123456789012345" || pnlEntry.Timestamp.UnixMilli() != 1798599600000 ||
		funding.Change != "0.001" || funding.Timestamp.UnixMilli() != 1773850000000 {
		t.Fatalf("R24.1: typed account reads lost exact strings or millisecond times: account=%+v order=%+v fill=%+v pnl=%+v funding=%+v",
			account, order, fill, pnlEntry, funding)
	}
}

func TestPositionsAndAccountReturnTheNativeSnapshot(t *testing.T) {
	_, url := startAccountVenue(t, map[string]func(http.ResponseWriter, venueCall){
		"/api/v1/account": fixedReply(accountFixture),
	})
	c := accountClient(t, url)
	ctx := context.Background()

	account, err := c.Account(ctx)
	if err != nil {
		t.Fatalf("Account: %v", err)
	}
	positions, err := c.Positions(ctx, "ETH")
	if err != nil {
		t.Fatalf("Positions: %v", err)
	}
	if account.Currency != "USDC" || account.Equity != "1017.521309" || account.Available != "980.125000" ||
		len(positions) != 1 || positions[0].Qty != "-3.6956" {
		t.Fatalf("R24.3: account snapshot = currency %q equity %q available %q, positions %+v; want USDC/1017.521309/980.125000 and ETH qty -3.6956",
			account.Currency, account.Equity, account.Available, positions)
	}
}
