package lighter

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"sync"
	"testing"
)

type restCall struct {
	path   string
	query  url.Values
	header http.Header
}

type restStub struct {
	mu      sync.Mutex
	calls   []restCall
	respond func(w http.ResponseWriter, r *http.Request)
}

func (s *restStub) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	s.calls = append(s.calls, restCall{path: r.URL.Path, query: r.URL.Query(), header: r.Header.Clone()})
	s.mu.Unlock()
	s.respond(w, r)
}

func (s *restStub) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.calls)
}

func (s *restStub) last(t *testing.T) restCall {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.calls) == 0 {
		t.Fatal("no request reached the server")
	}
	return s.calls[len(s.calls)-1]
}

func restClient(t *testing.T, body string) (*Client, *restStub) {
	t.Helper()
	stub := &restStub{respond: func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(body))
	}}
	srv := httptest.NewServer(stub)
	t.Cleanup(srv.Close)
	client, err := New(Config{BaseURL: srv.URL})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return client, stub
}

func intPtr(v int) *int       { return &v }
func int64Ptr(v int64) *int64 { return &v }
func checkValidation(t *testing.T, err error) {
	t.Helper()
	if err == nil {
		t.Fatal("invalid argument accepted")
	}
	if !IsValidation(err) {
		t.Fatalf("error = %v (%T), want *ValidationError", err, err)
	}
	var ve *ValidationError
	if !errors.As(err, &ve) {
		t.Fatalf("error = %v, want *ValidationError", err)
	}
}

const orderBooksFixture = `{
 "code": 200,
 "message": "",
 "order_books": [
  {
   "symbol": "ETH",
   "market_id": 0,
   "market_type": "perp",
   "base_asset_id": 0,
   "quote_asset_id": 3,
   "status": "active",
   "taker_fee": "0.0001",
   "maker_fee": "0.0000",
   "liquidation_fee": "0.01",
   "min_base_amount": "0.01",
   "min_quote_amount": "0.1",
   "supported_size_decimals": 4,
   "supported_price_decimals": 4,
   "supported_quote_decimals": 4,
   "order_quote_limit": "281474976.710655",
   "is_maker_fee_enabled": true,
   "is_taker_fee_enabled": true,
   "created_at": "1640995200000",
   "multiplier": "1.000000000000000000",
   "start_timestamp": 1640995200000,
   "end_timestamp": 0,
   "open_interest": "93.0",
   "outcome": 0,
   "operator_account_index": 1,
   "settlement_cap": 10000,
   "settlement_type": 0,
   "settlement_price": 10000,
   "default_price": 5000,
   "is_frozen": false,
   "market_deployer": "lighter",
   "future_field": {"ignored": true}
  }
 ]
}`

func TestOrderBooksDecodesExactDecimals(t *testing.T) {
	client, stub := restClient(t, orderBooksFixture)
	books, err := client.OrderBooks(context.Background(), OrderBooksRequest{MarketID: intPtr(0), Filter: MarketFilterPerp})
	if err != nil {
		t.Fatalf("OrderBooks: %v", err)
	}
	call := stub.last(t)
	if call.path != "/api/v1/orderBooks" {
		t.Errorf("path = %s", call.path)
	}
	if call.query.Get("market_id") != "0" || call.query.Get("filter") != "perp" {
		t.Errorf("query = %s", call.query.Encode())
	}
	if len(books.Books) != 1 {
		t.Fatalf("books = %d, want 1", len(books.Books))
	}
	book := books.Books[0]
	if book.Symbol != "ETH" || book.MarketID != 0 || book.MarketType != "perp" || book.Status != "active" {
		t.Errorf("identity = %+v", book)
	}
	decimals := map[string]string{
		"taker_fee":         string(book.TakerFee),
		"maker_fee":         string(book.MakerFee),
		"liquidation_fee":   string(book.LiquidationFee),
		"min_base_amount":   string(book.MinBaseAmount),
		"min_quote_amount":  string(book.MinQuoteAmount),
		"order_quote_limit": string(book.OrderQuoteLimit),
		"multiplier":        string(book.Multiplier),
		"open_interest":     string(book.OpenInterest),
	}
	wantDecimals := map[string]string{
		"taker_fee":         "0.0001",
		"maker_fee":         "0.0000",
		"liquidation_fee":   "0.01",
		"min_base_amount":   "0.01",
		"min_quote_amount":  "0.1",
		"order_quote_limit": "281474976.710655",
		"multiplier":        "1.000000000000000000",
		"open_interest":     "93.0",
	}
	for name, want := range wantDecimals {
		if got := decimals[name]; got != want {
			t.Errorf("%s = %q, want %q", name, got, want)
		}
	}
	if book.SupportedSizeDecimals != 4 || book.SupportedPriceDecimals != 4 || book.SupportedQuoteDecimals != 4 {
		t.Errorf("decimals = %+v", book)
	}
	if book.StartTimestamp != 1640995200000 || book.CreatedAt != "1640995200000" {
		t.Errorf("timestamps = %d %q", book.StartTimestamp, book.CreatedAt)
	}
	if book.MarketDeployer != "lighter" || !book.IsTakerFeeEnabled || book.IsFrozen {
		t.Errorf("flags = %+v", book)
	}
}

func TestOrderBooksRejectsInvalidArgumentsBeforeRequest(t *testing.T) {
	cases := map[string]OrderBooksRequest{
		"negative market":  {MarketID: intPtr(-1)},
		"market too large": {MarketID: intPtr(32768)},
		"unknown filter":   {Filter: MarketFilter("futures")},
	}
	for name, req := range cases {
		t.Run(name, func(t *testing.T) {
			client, stub := restClient(t, orderBooksFixture)
			_, err := client.OrderBooks(context.Background(), req)
			checkValidation(t, err)
			if stub.count() != 0 {
				t.Fatalf("server received %d requests, want 0", stub.count())
			}
		})
	}
	t.Run("orderBookDetails", func(t *testing.T) {
		client, stub := restClient(t, `{"code":200,"order_book_details":[],"spot_order_book_details":[]}`)
		_, err := client.OrderBookDetails(context.Background(), OrderBookDetailsRequest{MarketID: intPtr(-5)})
		checkValidation(t, err)
		if stub.count() != 0 {
			t.Fatalf("server received %d requests, want 0", stub.count())
		}
	})
}

const orderBookDetailsFixture = `{
 "code": 200,
 "message": "",
 "order_book_details": [
  {
   "symbol": "ETH",
   "market_id": 0,
   "market_type": "perp",
   "base_asset_id": 0,
   "quote_asset_id": 3,
   "status": "active",
   "taker_fee": "0.0001",
   "maker_fee": "0.0000",
   "liquidation_fee": "0.01",
   "min_base_amount": "0.01",
   "min_quote_amount": "0.1",
   "supported_size_decimals": 4,
   "supported_price_decimals": 4,
   "supported_quote_decimals": 4,
   "order_quote_limit": "281474976.710655",
   "size_decimals": 4,
   "price_decimals": 4,
   "quote_multiplier": 10000,
   "default_initial_margin_fraction": 100,
   "min_initial_margin_fraction": 100,
   "maintenance_margin_fraction": 50,
   "closeout_margin_fraction": 100,
   "last_trade_price": 3024.66,
   "daily_trades_count": 68,
   "daily_base_token_volume": 235.25,
   "daily_quote_token_volume": 93566.25,
   "daily_price_low": 3014.66,
   "daily_price_high": 3024.66,
   "daily_price_change": 3.66,
   "open_interest": 93.0,
   "daily_chart": {"1640995200": 3024.66},
   "market_config": {
    "market_margin_mode": 0,
    "insurance_fund_account_index": 4,
    "liquidation_mode": 0,
    "force_reduce_only": false,
    "funding_fee_discounts_enabled": true,
    "trading_hours": "",
    "hidden": false,
    "rfq_enabled": true
   },
   "strategy_index": 0,
   "is_maker_fee_enabled": true,
   "is_taker_fee_enabled": true,
   "funding_clamp_small": "0.005",
   "funding_clamp_big": "0.4",
   "base_interest_rate": "0.0001",
   "created_at": "1640995200000",
   "mark_price": "3024.66",
   "index_price": "3024.66",
   "multiplier": "1.000000000000000000",
   "market_flags": 0,
   "funding_premium_multiplier": 100,
   "start_timestamp": 1640995200000,
   "end_timestamp": 0,
   "outcome": 0,
   "operator_account_index": 1,
   "settlement_cap": 10000,
   "settlement_type": 0,
   "settlement_price": 10000,
   "default_price": 5000,
   "is_frozen": false,
   "market_deployer": "lighter",
   "future_field": true
  }
 ],
 "spot_order_book_details": [
  {
   "symbol": "ETH/USDC",
   "market_id": 2048,
   "market_type": "spot",
   "status": "active",
   "taker_fee": "0.0000",
   "is_maker_fee_enabled": true,
   "is_taker_fee_enabled": true,
   "size_decimals": 4,
   "price_decimals": 2,
   "last_trade_price": 2731.79,
   "open_interest": "93.0"
  }
 ]
}`

func TestOrderBookDetailsReturnsDecimals(t *testing.T) {
	client, stub := restClient(t, orderBookDetailsFixture)
	details, err := client.OrderBookDetails(context.Background(), OrderBookDetailsRequest{})
	if err != nil {
		t.Fatalf("OrderBookDetails: %v", err)
	}
	call := stub.last(t)
	if call.path != "/api/v1/orderBookDetails" {
		t.Errorf("path = %s", call.path)
	}
	if call.query.Encode() != "" {
		t.Errorf("default query = %s, want empty", call.query.Encode())
	}
	perp, ok := details.Market(0)
	if !ok {
		t.Fatal("market 0 missing from perps")
	}
	if perp.Decimals() != (Decimals{Price: 4, Size: 4}) {
		t.Errorf("perp decimals = %+v", perp.Decimals())
	}
	if perp.Symbol != "ETH" || perp.PriceDecimals != 4 || perp.SizeDecimals != 4 {
		t.Errorf("perp identity = %+v", perp)
	}
	numericDecimals := map[string]string{
		"last_trade_price":         string(perp.LastTradePrice),
		"daily_base_token_volume":  string(perp.DailyBaseTokenVolume),
		"daily_quote_token_volume": string(perp.DailyQuoteTokenVolume),
		"daily_price_low":          string(perp.DailyPriceLow),
		"daily_price_high":         string(perp.DailyPriceHigh),
		"daily_price_change":       string(perp.DailyPriceChange),
		"open_interest":            string(perp.OpenInterest),
		"mark_price":               string(perp.MarkPrice),
	}
	wantNumeric := map[string]string{
		"last_trade_price":         "3024.66",
		"daily_base_token_volume":  "235.25",
		"daily_quote_token_volume": "93566.25",
		"daily_price_low":          "3014.66",
		"daily_price_high":         "3024.66",
		"daily_price_change":       "3.66",
		"open_interest":            "93.0",
		"mark_price":               "3024.66",
	}
	for name, want := range wantNumeric {
		if got := numericDecimals[name]; got != want {
			t.Errorf("%s = %q, want %q", name, got, want)
		}
	}
	if perp.DailyTradesCount != 68 || perp.QuoteMultiplier != 10000 || perp.MaintenanceMarginFraction != 50 {
		t.Errorf("perp integers = %+v", perp)
	}
	if got := perp.DailyChart["1640995200"]; got != "3024.66" {
		t.Errorf("daily_chart[1640995200] = %q, want 3024.66", got)
	}
	if perp.MarketConfig == nil || perp.MarketConfig.InsuranceFundAccountIndex != 4 || !perp.MarketConfig.RFQEnabled || !perp.MarketConfig.FundingFeeDiscountsEnabled {
		t.Errorf("market_config = %+v", perp.MarketConfig)
	}
	spot, ok := details.Market(2048)
	if !ok {
		t.Fatal("market 2048 missing from spot")
	}
	if spot.Decimals() != (Decimals{Price: 2, Size: 4}) || spot.MarketType != "spot" {
		t.Errorf("spot = %+v decimals=%+v", spot, spot.Decimals())
	}
	if spot.OpenInterest != "93.0" || spot.LastTradePrice != "2731.79" {
		t.Errorf("spot decimals = %q %q", spot.OpenInterest, spot.LastTradePrice)
	}
	if _, ok := details.Market(9999); ok {
		t.Error("unknown market reported as present")
	}
}

const orderBookOrdersFixture = `{
 "code": 200,
 "total_asks": 2,
 "asks": [
  {"order_index": 1, "order_id": "281474976710657", "owner_account_index": 15, "initial_base_amount": "0.1000", "remaining_base_amount": "0.1000", "price": "3024.66", "order_expiry": 1767226000, "transaction_time": 1767225600123456},
  {"order_index": 2, "order_id": "281474976710658", "owner_account_index": 22, "initial_base_amount": "0.2500", "remaining_base_amount": "0.1500", "price": "3024.68", "order_expiry": 1767226000, "transaction_time": 1767225600123457}
 ],
 "total_bids": 1,
 "bids": [
  {"order_index": 3, "order_id": "281474976710659", "owner_account_index": 7, "initial_base_amount": "1.0000", "remaining_base_amount": "0.7500", "price": "3024.60", "order_expiry": 1767226000, "transaction_time": 1767225600123458}
 ],
 "group_size": "10.0",
 "ask_levels": [
  {"price": "3030.0", "size": "0.3500", "orders": 2}
 ],
 "bid_levels": [
  {"price": "3020.0", "size": "0.7500", "orders": 1}
 ]
}`

func TestOrderBookOrdersDecodesExactDecimals(t *testing.T) {
	client, stub := restClient(t, orderBookOrdersFixture)
	book, err := client.OrderBookOrders(context.Background(), OrderBookOrdersRequest{MarketID: 0, Limit: 10, SigFigs: 5, Mantissa: 2})
	if err != nil {
		t.Fatalf("OrderBookOrders: %v", err)
	}
	call := stub.last(t)
	if call.path != "/api/v1/orderBookOrders" {
		t.Errorf("path = %s", call.path)
	}
	if call.query.Get("market_id") != "0" || call.query.Get("limit") != "10" || call.query.Get("n_sig_figs") != "5" || call.query.Get("mantissa") != "2" {
		t.Errorf("query = %s", call.query.Encode())
	}
	if book.TotalAsks != 2 || book.TotalBids != 1 || len(book.Asks) != 2 || len(book.Bids) != 1 {
		t.Fatalf("counts = %+v", book)
	}
	ask := book.Asks[0]
	if ask.Price != "3024.66" || ask.InitialBaseAmount != "0.1000" || ask.RemainingBaseAmount != "0.1000" {
		t.Errorf("ask decimal strings = %+v", ask)
	}
	if ask.OrderIndex != 1 || ask.OwnerAccountIndex != 15 || ask.OrderID != "281474976710657" {
		t.Errorf("ask identity = %+v", ask)
	}
	if ask.OrderExpiry != 1767226000 || ask.TransactionTime != 1767225600123456 {
		t.Errorf("ask integers = %+v", ask)
	}
	if book.Bids[0].Price != "3024.60" || book.Bids[0].RemainingBaseAmount != "0.7500" {
		t.Errorf("bid = %+v", book.Bids[0])
	}
	if book.GroupSize != "10.0" {
		t.Errorf("group_size = %q", book.GroupSize)
	}
	if len(book.AskLevels) != 1 || book.AskLevels[0] != (OrderBookLevel{Price: "3030.0", Size: "0.3500", Orders: 2}) {
		t.Errorf("ask_levels = %+v", book.AskLevels)
	}
	if len(book.BidLevels) != 1 || book.BidLevels[0].Price != "3020.0" || book.BidLevels[0].Size != "0.7500" {
		t.Errorf("bid_levels = %+v", book.BidLevels)
	}
}

func TestOrderBookOrdersRejectsInvalidArgumentsBeforeRequest(t *testing.T) {
	cases := map[string]OrderBookOrdersRequest{
		"negative market":         {MarketID: -1, Limit: 10},
		"market too large":        {MarketID: 32768, Limit: 10},
		"zero limit":              {MarketID: 0, Limit: 0},
		"limit above max":         {MarketID: 0, Limit: 251},
		"n_sig_figs below range":  {MarketID: 0, Limit: 10, SigFigs: 1},
		"n_sig_figs above range":  {MarketID: 0, Limit: 10, SigFigs: 7},
		"bad mantissa":            {MarketID: 0, Limit: 10, SigFigs: 5, Mantissa: 3},
		"mantissa needs sig figs": {MarketID: 0, Limit: 10, SigFigs: 4, Mantissa: 1},
	}
	for name, req := range cases {
		t.Run(name, func(t *testing.T) {
			client, stub := restClient(t, orderBookOrdersFixture)
			_, err := client.OrderBookOrders(context.Background(), req)
			checkValidation(t, err)
			if stub.count() != 0 {
				t.Fatalf("server received %d requests, want 0", stub.count())
			}
		})
	}
}

const tradesFixture = `{
 "code": 200,
 "message": "",
 "next_cursor": "eyJ0IjoxNzY3NzAwNTAwMDAwfQ==",
 "trades": [
  {
   "trade_id": 145,
   "trade_id_str": "145",
   "tx_hash": "0x70997970c51812dc3a010c7d01b50e0d17dc79c8",
   "type": "trade",
   "market_id": 0,
   "market_symbol": "ETH",
   "market_kind": "perps",
   "size": "0.1000",
   "price": "3024.66",
   "usd_amount": "302.466",
   "ask_id": 245,
   "bid_id": 145,
   "ask_id_str": "245",
   "bid_id_str": "145",
   "ask_account_id": 3,
   "bid_account_id": 1,
   "ask_client_id": 145,
   "bid_client_id": 245,
   "ask_client_id_str": "145",
   "bid_client_id_str": "245",
   "is_maker_ask": true,
   "block_height": 45434,
   "timestamp": 1767700500000,
   "taker_fee": 350,
   "taker_position_size_before": "0.2500",
   "taker_entry_quote_before": "756.16",
   "taker_initial_margin_fraction_before": 100,
   "taker_position_sign_changed": false,
   "maker_fee": 100,
   "maker_position_size_before": "0",
   "maker_entry_quote_before": "0",
   "maker_initial_margin_fraction_before": 0,
   "maker_position_sign_changed": true,
   "transaction_time": 1771943742851429,
   "bid_account_pnl": "-0.022890",
   "ask_account_pnl": "1.989696",
   "integrator_maker_fee": 50,
   "integrator_maker_fee_collector_index": 156,
   "integrator_taker_fee": 50,
   "integrator_taker_fee_collector_index": 156,
   "taker_allocated_margin_usdc_before": 1100000000000000,
   "taker_allocated_margin_usdc_after": 150000000000000,
   "maker_allocated_margin_usdc_before": 210000000000000,
   "maker_allocated_margin_usdc_after": 250000000000000,
   "bid_order_version": 1,
   "ask_order_version": 2
  }
 ]
}`

func TestRecentTradesDecodesExactDecimals(t *testing.T) {
	client, stub := restClient(t, tradesFixture)
	trades, err := client.RecentTrades(context.Background(), RecentTradesRequest{MarketID: 0, Limit: 2})
	if err != nil {
		t.Fatalf("RecentTrades: %v", err)
	}
	call := stub.last(t)
	if call.path != "/api/v1/recentTrades" {
		t.Errorf("path = %s", call.path)
	}
	if call.query.Get("market_id") != "0" || call.query.Get("limit") != "2" {
		t.Errorf("query = %s", call.query.Encode())
	}
	if trades.NextCursor != "eyJ0IjoxNzY3NzAwNTAwMDAwfQ==" || len(trades.Trades) != 1 {
		t.Fatalf("envelope = %+v", trades)
	}
	trade := trades.Trades[0]
	decimals := map[string]string{
		"size":                       string(trade.Size),
		"price":                      string(trade.Price),
		"usd_amount":                 string(trade.USDAmount),
		"taker_position_size_before": string(trade.TakerPositionSizeBefore),
		"taker_entry_quote_before":   string(trade.TakerEntryQuoteBefore),
		"bid_account_pnl":            string(trade.BidAccountPnl),
		"ask_account_pnl":            string(trade.AskAccountPnl),
	}
	wantDecimals := map[string]string{
		"size":                       "0.1000",
		"price":                      "3024.66",
		"usd_amount":                 "302.466",
		"taker_position_size_before": "0.2500",
		"taker_entry_quote_before":   "756.16",
		"bid_account_pnl":            "-0.022890",
		"ask_account_pnl":            "1.989696",
	}
	for name, want := range wantDecimals {
		if got := decimals[name]; got != want {
			t.Errorf("%s = %q, want %q", name, got, want)
		}
	}
	if trade.TradeID != 145 || trade.TradeIDStr != "145" || trade.MarketID != 0 || trade.MarketSymbol != "ETH" || trade.MarketKind != "perps" {
		t.Errorf("identity = %+v", trade)
	}
	if trade.Type != "trade" || trade.TxHash != "0x70997970c51812dc3a010c7d01b50e0d17dc79c8" {
		t.Errorf("type/hash = %+v", trade)
	}
	if trade.AskID != 245 || trade.BidID != 145 || trade.AskAccountID != 3 || trade.BidAccountID != 1 {
		t.Errorf("ids = %+v", trade)
	}
	if !trade.IsMakerAsk || trade.BlockHeight != 45434 || trade.Timestamp != 1767700500000 || trade.TransactionTime != 1771943742851429 {
		t.Errorf("flags/time = %+v", trade)
	}
	if trade.TakerFee != 350 || trade.MakerFee != 100 || trade.TakerInitialMarginFractionBefore != 100 {
		t.Errorf("fees = %+v", trade)
	}
	if trade.TakerAllocatedMarginUSDCBefore != 1100000000000000 || trade.MakerAllocatedMarginUSDCAfter != 250000000000000 {
		t.Errorf("margin = %+v", trade)
	}
	if trade.BidOrderVersion != 1 || trade.AskOrderVersion != 2 {
		t.Errorf("order versions = %+v", trade)
	}
}

func TestRecentTradesRejectsInvalidArgumentsBeforeRequest(t *testing.T) {
	cases := map[string]RecentTradesRequest{
		"negative market":  {MarketID: -1, Limit: 1},
		"market too large": {MarketID: 32768, Limit: 1},
		"zero limit":       {MarketID: 0, Limit: 0},
		"limit above max":  {MarketID: 0, Limit: 101},
	}
	for name, req := range cases {
		t.Run(name, func(t *testing.T) {
			client, stub := restClient(t, tradesFixture)
			_, err := client.RecentTrades(context.Background(), req)
			checkValidation(t, err)
			if stub.count() != 0 {
				t.Fatalf("server received %d requests, want 0", stub.count())
			}
		})
	}
}

func TestTradesSendsFiltersAndAuthorization(t *testing.T) {
	client, stub := restClient(t, tradesFixture)
	req := TradesRequest{
		Authorization:          "token-abc",
		MarketID:               intPtr(1),
		MarketType:             "perp",
		AccountIndex:           int64Ptr(65),
		OrderIndex:             int64Ptr(9),
		OrderIndexStr:          "18446744073709551615",
		SortBy:                 "timestamp",
		SortDir:                "desc",
		Cursor:                 "cursor-1",
		From:                   int64Ptr(1767700500000),
		AskFilter:              intPtr(0),
		Role:                   "taker",
		Type:                   "trade",
		Limit:                  50,
		Aggregate:              true,
		SkipAskOrderID:         "111",
		SkipBidOrderID:         "222",
		IntegratorAccountIndex: int64Ptr(156),
	}
	trades, err := client.Trades(context.Background(), req)
	if err != nil {
		t.Fatalf("Trades: %v", err)
	}
	if len(trades.Trades) != 1 {
		t.Fatalf("trades = %d, want 1", len(trades.Trades))
	}
	call := stub.last(t)
	if call.path != "/api/v1/trades" {
		t.Errorf("path = %s", call.path)
	}
	want := map[string]string{
		"market_id":                "1",
		"market_type":              "perp",
		"account_index":            "65",
		"order_index":              "9",
		"order_index_str":          "18446744073709551615",
		"sort_by":                  "timestamp",
		"sort_dir":                 "desc",
		"cursor":                   "cursor-1",
		"from":                     "1767700500000",
		"ask_filter":               "0",
		"role":                     "taker",
		"type":                     "trade",
		"limit":                    "50",
		"aggregate":                "true",
		"skip_ask_order_id":        "111",
		"skip_bid_order_id":        "222",
		"integrator_account_index": "156",
	}
	for key, value := range want {
		if got := call.query.Get(key); got != value {
			t.Errorf("query %s = %q, want %q", key, got, value)
		}
	}
	if got := call.header.Get("Authorization"); got != "token-abc" {
		t.Errorf("Authorization header = %q", got)
	}
}

func TestTradesOmitsUnsetFiltersAndRejectsInvalid(t *testing.T) {
	client, stub := restClient(t, tradesFixture)
	if _, err := client.Trades(context.Background(), TradesRequest{SortBy: "trade_id", Limit: 1}); err != nil {
		t.Fatalf("minimal Trades: %v", err)
	}
	call := stub.last(t)
	if got := call.query.Encode(); got != "limit=1&sort_by=trade_id" {
		t.Errorf("minimal query = %s", got)
	}
	if got := call.header.Get("Authorization"); got != "" {
		t.Errorf("Authorization header sent without token: %q", got)
	}
	cases := map[string]TradesRequest{
		"missing sort_by":          {Limit: 10},
		"unknown sort_by":          {SortBy: "price", Limit: 10},
		"unknown sort_dir":         {SortBy: "trade_id", SortDir: "asc", Limit: 10},
		"unknown role":             {SortBy: "trade_id", Role: "both", Limit: 10},
		"unknown type":             {SortBy: "trade_id", Type: "fill", Limit: 10},
		"unknown market_type":      {SortBy: "trade_id", MarketType: "futures", Limit: 10},
		"bad ask_filter":           {SortBy: "trade_id", AskFilter: intPtr(2), Limit: 10},
		"zero limit":               {SortBy: "trade_id", Limit: 0},
		"limit above max":          {SortBy: "trade_id", Limit: 101},
		"aggregate without acct":   {SortBy: "trade_id", Limit: 10, Aggregate: true},
		"negative account_index":   {SortBy: "trade_id", Limit: 10, AccountIndex: int64Ptr(-1)},
		"negative order_index":     {SortBy: "trade_id", Limit: 10, OrderIndex: int64Ptr(-1)},
		"from below -1":            {SortBy: "trade_id", Limit: 10, From: int64Ptr(-2)},
		"integrator below -1":      {SortBy: "trade_id", Limit: 10, IntegratorAccountIndex: int64Ptr(-2)},
		"negative optional market": {SortBy: "trade_id", Limit: 10, MarketID: intPtr(-1)},
	}
	for name, req := range cases {
		t.Run(name, func(t *testing.T) {
			client, stub := restClient(t, tradesFixture)
			_, err := client.Trades(context.Background(), req)
			checkValidation(t, err)
			if stub.count() != 0 {
				t.Fatalf("server received %d requests, want 0", stub.count())
			}
		})
	}
}

const candlesFixture = `{
 "code": 200,
 "r": "1m",
 "message": "",
 "c": [
  {
   "t": 1767700500000,
   "o": 3236.86,
   "h": 3237.78,
   "l": 3235.36,
   "c": 3235.39,
   "v": 55.1632,
   "V": 178530.793575,
   "i": 779870452,
   "O": 3236.90,
   "H": 3238.10,
   "L": 3234.80,
   "C": 3235.90
  },
  {
   "t": 1767700560000,
   "o": "3235.39",
   "h": "3236.00",
   "l": "3235.00",
   "c": "3235.50",
   "v": "1.5",
   "V": "4853.25",
   "i": 779870500
  }
 ]
}`

func TestCandlesKeepsLowerAndUpperCaseFieldsDistinct(t *testing.T) {
	client, stub := restClient(t, candlesFixture)
	req := CandlesRequest{
		MarketID:          0,
		Resolution:        "1m",
		StartTimestamp:    1767700440000,
		EndTimestamp:      1767700500000,
		CountBack:         2,
		SetTimestampToEnd: true,
		MergeMarkPrice:    true,
	}
	candles, err := client.Candles(context.Background(), req)
	if err != nil {
		t.Fatalf("Candles: %v", err)
	}
	call := stub.last(t)
	if call.path != "/api/v1/candles" {
		t.Errorf("path = %s", call.path)
	}
	wantQuery := map[string]string{
		"market_id":            "0",
		"resolution":           "1m",
		"start_timestamp":      "1767700440000",
		"end_timestamp":        "1767700500000",
		"count_back":           "2",
		"set_timestamp_to_end": "true",
		"merge_mark_price":     "true",
	}
	for key, value := range wantQuery {
		if got := call.query.Get(key); got != value {
			t.Errorf("query %s = %q, want %q", key, got, value)
		}
	}
	if candles.Resolution != "1m" || len(candles.Candles) != 2 {
		t.Fatalf("envelope = %+v", candles)
	}
	first := candles.Candles[0]
	wantFirst := Candle{
		Time:        1767700500000,
		Open:        "3236.86",
		High:        "3237.78",
		Low:         "3235.36",
		Close:       "3235.39",
		Volume:      "55.1632",
		QuoteVolume: "178530.793575",
		LastTradeID: 779870452,
		RawOpen:     "3236.90",
		RawHigh:     "3238.10",
		RawLow:      "3234.80",
		RawClose:    "3235.90",
	}
	if first != wantFirst {
		t.Errorf("first candle = %+v, want %+v", first, wantFirst)
	}
	second := candles.Candles[1]
	wantSecond := Candle{
		Time:        1767700560000,
		Open:        "3235.39",
		High:        "3236.00",
		Low:         "3235.00",
		Close:       "3235.50",
		Volume:      "1.5",
		QuoteVolume: "4853.25",
		LastTradeID: 779870500,
	}
	if second != wantSecond {
		t.Errorf("second candle = %+v, want %+v", second, wantSecond)
	}
}

func TestCandleDecodeDoesNotFoldARawKeyIntoTheMissingClosingKey(t *testing.T) {
	client, _ := restClient(t, `{"code":200,"r":"1m","c":[{"t":1767700620000,"o":1,"h":1,"l":1,"v":1,"V":1,"i":1,"C":3235.90}]}`)
	candles, err := client.Candles(context.Background(), CandlesRequest{MarketID: 0, Resolution: "1m", CountBack: 1})
	if err != nil {
		t.Fatalf("Candles: %v", err)
	}
	candle := candles.Candles[0]
	if candle.Close != "" {
		t.Errorf("Close = %q, want empty: the key c was absent", candle.Close)
	}
	if candle.RawClose != "3235.90" {
		t.Errorf("RawClose = %q, want 3235.90", candle.RawClose)
	}
	if candle.Open != "1" || candle.Volume != "1" || candle.QuoteVolume != "1" {
		t.Errorf("candle decimals = %+v", candle)
	}
}

func TestCandlesRejectsInvalidArgumentsBeforeRequest(t *testing.T) {
	valid := CandlesRequest{
		MarketID:       0,
		Resolution:     "1h",
		StartTimestamp: 1767700440000,
		EndTimestamp:   1767700500000,
		CountBack:      2,
	}
	cases := map[string]func(*CandlesRequest){
		"negative market":     func(r *CandlesRequest) { r.MarketID = -1 },
		"market too large":    func(r *CandlesRequest) { r.MarketID = 32768 },
		"unknown resolution":  func(r *CandlesRequest) { r.Resolution = "2m" },
		"empty resolution":    func(r *CandlesRequest) { r.Resolution = "" },
		"negative start":      func(r *CandlesRequest) { r.StartTimestamp = -1 },
		"start above max":     func(r *CandlesRequest) { r.StartTimestamp = 5000000000001 },
		"end above max":       func(r *CandlesRequest) { r.EndTimestamp = 5000000000001 },
		"start after end":     func(r *CandlesRequest) { r.StartTimestamp = 1767700600000 },
		"negative count_back": func(r *CandlesRequest) { r.CountBack = -1 },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			client, stub := restClient(t, candlesFixture)
			req := valid
			mutate(&req)
			_, err := client.Candles(context.Background(), req)
			checkValidation(t, err)
			if stub.count() != 0 {
				t.Fatalf("server received %d requests, want 0", stub.count())
			}
		})
	}
}

const fundingRatesFixture = `{
 "code": 200,
 "message": "",
 "funding_rates": [
  {"market_id": 0, "exchange": "lighter", "symbol": "ETH", "rate": 0.0000125},
  {"market_id": 0, "exchange": "binance", "symbol": "ETHUSDT", "rate": "-0.0001"},
  {"market_id": 1, "exchange": "hyperliquid", "symbol": "ETH", "rate": 1e-05}
 ]
}`

func TestFundingRatesDecodesExactDecimals(t *testing.T) {
	client, stub := restClient(t, fundingRatesFixture)
	rates, err := client.FundingRates(context.Background())
	if err != nil {
		t.Fatalf("FundingRates: %v", err)
	}
	call := stub.last(t)
	if call.path != "/api/v1/funding-rates" {
		t.Errorf("path = %s", call.path)
	}
	if len(rates.Rates) != 3 {
		t.Fatalf("rates = %d, want 3", len(rates.Rates))
	}
	want := []FundingRate{
		{MarketID: 0, Exchange: "lighter", Symbol: "ETH", Rate: "0.0000125"},
		{MarketID: 0, Exchange: "binance", Symbol: "ETHUSDT", Rate: "-0.0001"},
		{MarketID: 1, Exchange: "hyperliquid", Symbol: "ETH", Rate: "1e-05"},
	}
	for i := range want {
		if rates.Rates[i] != want[i] {
			t.Errorf("rate[%d] = %+v, want %+v", i, rates.Rates[i], want[i])
		}
	}
}

func TestRestReadsSurfaceDecodeAndEnvelopeErrors(t *testing.T) {
	decodeFailures := map[string]struct {
		body string
		read func(*Client) error
	}{
		"boolean decimal": {
			body: `{"code":200,"order_books":[{"symbol":"ETH","taker_fee":true}]}`,
			read: func(c *Client) error {
				_, err := c.OrderBooks(context.Background(), OrderBooksRequest{})
				return err
			},
		},
		"non-numeric decimal string": {
			body: `{"code":200,"order_books":[{"symbol":"ETH","taker_fee":"abc"}]}`,
			read: func(c *Client) error {
				_, err := c.OrderBooks(context.Background(), OrderBooksRequest{})
				return err
			},
		},
		"null decimal": {
			body: `{"code":200,"funding_rates":[{"market_id":0,"exchange":"lighter","symbol":"ETH","rate":null}]}`,
			read: func(c *Client) error {
				_, err := c.FundingRates(context.Background())
				return err
			},
		},
		"candle integer as string": {
			body: `{"code":200,"r":"1m","c":[{"t":"1767700500000","o":1,"h":1,"l":1,"c":1,"v":1,"V":1,"i":1}]}`,
			read: func(c *Client) error {
				_, err := c.Candles(context.Background(), CandlesRequest{MarketID: 0, Resolution: "1m", CountBack: 1})
				return err
			},
		},
	}
	for name, tc := range decodeFailures {
		t.Run(name, func(t *testing.T) {
			client, _ := restClient(t, tc.body)
			err := tc.read(client)
			if err == nil {
				t.Fatal("malformed payload decoded without error")
			}
			var unreadable *unreadableResponseError
			if !errors.As(err, &unreadable) {
				t.Fatalf("error = %v (%T), want *unreadableResponseError", err, err)
			}
		})
	}
	t.Run("venue error code", func(t *testing.T) {
		client, _ := restClient(t, `{"code":23000,"message":"rate limited"}`)
		_, err := client.FundingRates(context.Background())
		var apiErr *APIError
		if !errors.As(err, &apiErr) {
			t.Fatalf("error = %v (%T), want *APIError", err, err)
		}
		if apiErr.Code != 23000 || apiErr.Msg != "rate limited" {
			t.Errorf("APIError = %+v", apiErr)
		}
	})
}

func TestResponseTypesCarryNoFloatFields(t *testing.T) {
	types := []reflect.Type{
		reflect.TypeOf(OrderBooks{}),
		reflect.TypeOf(OrderBook{}),
		reflect.TypeOf(OrderBookDetails{}),
		reflect.TypeOf(OrderBookDetail{}),
		reflect.TypeOf(MarketConfig{}),
		reflect.TypeOf(OrderBookOrders{}),
		reflect.TypeOf(SimpleOrder{}),
		reflect.TypeOf(OrderBookLevel{}),
		reflect.TypeOf(Trades{}),
		reflect.TypeOf(Trade{}),
		reflect.TypeOf(Candles{}),
		reflect.TypeOf(Candle{}),
		reflect.TypeOf(FundingRates{}),
		reflect.TypeOf(FundingRate{}),
		reflect.TypeOf(Fundings{}),
		reflect.TypeOf(Funding{}),
	}
	for _, typ := range types {
		assertNoFloatFields(t, typ.Name(), typ, map[reflect.Type]bool{})
	}
	if kind := reflect.TypeOf(Decimal("")).Kind(); kind != reflect.String {
		t.Errorf("Decimal kind = %s, want string", kind)
	}
}

func assertNoFloatFields(t *testing.T, path string, typ reflect.Type, seen map[reflect.Type]bool) {
	t.Helper()
	switch typ.Kind() {
	case reflect.Float32, reflect.Float64:
		t.Errorf("%s is %s: decimal venue data must stay a string, never float64", path, typ)
	case reflect.Pointer, reflect.Slice, reflect.Array:
		assertNoFloatFields(t, path+"[]", typ.Elem(), seen)
	case reflect.Map:
		assertNoFloatFields(t, path+"[key]", typ.Key(), seen)
		assertNoFloatFields(t, path+"[]", typ.Elem(), seen)
	case reflect.Struct:
		if seen[typ] {
			return
		}
		seen[typ] = true
		for i := 0; i < typ.NumField(); i++ {
			field := typ.Field(i)
			assertNoFloatFields(t, path+"."+field.Name, field.Type, seen)
		}
	}
}

const fundingsFixture = `{
 "code": 200,
 "message": "",
 "resolution": "1h",
 "fundings": [
  {"timestamp": 1767697200, "value": "12345.678901", "rate": "0.0000125", "direction": "long"},
  {"timestamp": 1767700800, "value": 12345.678902, "rate": -0.0000031, "direction": "short"},
  {"timestamp": 1767704400, "value": "12345.678903", "rate": "1e-05", "direction": "long"}
 ]
}`

func TestFundingsDecodesHistoryAndSendsTheQuery(t *testing.T) {
	client, stub := restClient(t, fundingsFixture)
	req := FundingsRequest{
		MarketID:       7,
		Resolution:     "1h",
		StartTimestamp: 1767693600000,
		EndTimestamp:   1767704400000,
		CountBack:      3,
	}
	fundings, err := client.Fundings(context.Background(), req)
	if err != nil {
		t.Fatalf("Fundings: %v", err)
	}
	call := stub.last(t)
	if call.path != "/api/v1/fundings" {
		t.Errorf("path = %s", call.path)
	}
	wantQuery := map[string]string{
		"market_id":       "7",
		"resolution":      "1h",
		"start_timestamp": "1767693600000",
		"end_timestamp":   "1767704400000",
		"count_back":      "3",
	}
	for key, value := range wantQuery {
		if got := call.query.Get(key); got != value {
			t.Errorf("query %s = %q, want %q", key, got, value)
		}
	}
	if got := call.header.Get("Authorization"); got != "" {
		t.Errorf("Authorization header sent on a public read: %q", got)
	}
	if fundings.Code != 200 || fundings.Message != "" || fundings.Resolution != "1h" {
		t.Fatalf("envelope = %+v", fundings)
	}
	want := []Funding{
		{Timestamp: 1767697200, Value: "12345.678901", Rate: "0.0000125", Direction: "long"},
		{Timestamp: 1767700800, Value: "12345.678902", Rate: "-0.0000031", Direction: "short"},
		{Timestamp: 1767704400, Value: "12345.678903", Rate: "1e-05", Direction: "long"},
	}
	if len(fundings.Fundings) != len(want) {
		t.Fatalf("fundings = %d, want %d", len(fundings.Fundings), len(want))
	}
	for i := range want {
		if fundings.Fundings[i] != want[i] {
			t.Errorf("fundings[%d] = %+v, want %+v", i, fundings.Fundings[i], want[i])
		}
	}
}

func TestFundingsEmptyListDecodes(t *testing.T) {
	client, _ := restClient(t, `{"code":200,"message":"","resolution":"1d","fundings":[]}`)
	fundings, err := client.Fundings(context.Background(), FundingsRequest{MarketID: 0, Resolution: "1d", CountBack: 0})
	if err != nil {
		t.Fatalf("Fundings: %v", err)
	}
	if fundings.Resolution != "1d" || len(fundings.Fundings) != 0 {
		t.Fatalf("envelope = %+v", fundings)
	}
}

func TestFundingsRejectsInvalidArgumentsBeforeRequest(t *testing.T) {
	valid := FundingsRequest{
		MarketID:       0,
		Resolution:     "1h",
		StartTimestamp: 1767693600000,
		EndTimestamp:   1767704400000,
		CountBack:      3,
	}
	cases := map[string]func(*FundingsRequest){
		"negative market":     func(r *FundingsRequest) { r.MarketID = -1 },
		"market too large":    func(r *FundingsRequest) { r.MarketID = 32768 },
		"empty resolution":    func(r *FundingsRequest) { r.Resolution = "" },
		"unknown resolution":  func(r *FundingsRequest) { r.Resolution = "2h" },
		"candle resolution":   func(r *FundingsRequest) { r.Resolution = "1m" },
		"negative start":      func(r *FundingsRequest) { r.StartTimestamp = -1 },
		"start above max":     func(r *FundingsRequest) { r.StartTimestamp = 5000000000001 },
		"negative end":        func(r *FundingsRequest) { r.EndTimestamp = -1 },
		"end above max":       func(r *FundingsRequest) { r.EndTimestamp = 5000000000001 },
		"start after end":     func(r *FundingsRequest) { r.StartTimestamp = 1767704400001 },
		"negative count_back": func(r *FundingsRequest) { r.CountBack = -1 },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			client, stub := restClient(t, fundingsFixture)
			req := valid
			mutate(&req)
			_, err := client.Fundings(context.Background(), req)
			checkValidation(t, err)
			if stub.count() != 0 {
				t.Fatalf("server received %d requests, want 0", stub.count())
			}
		})
	}
}

func TestFundingsRefusesUnknownKeysAndMalformedEntries(t *testing.T) {
	cases := map[string]string{
		"unknown entry key":       `{"code":200,"resolution":"1h","fundings":[{"timestamp":1767697200,"value":"1","rate":"0.0001","direction":"long","extra":1}]}`,
		"wrong-case entry key":    `{"code":200,"resolution":"1h","fundings":[{"Timestamp":1767697200,"Value":"1","Rate":"0.0001","Direction":"long"}]}`,
		"timestamp as string":     `{"code":200,"resolution":"1h","fundings":[{"timestamp":"1767697200","value":"1","rate":"0.0001","direction":"long"}]}`,
		"rate not a decimal":      `{"code":200,"resolution":"1h","fundings":[{"timestamp":1767697200,"value":"1","rate":"abc","direction":"long"}]}`,
		"null entry":              `{"code":200,"resolution":"1h","fundings":[null]}`,
		"unknown response key":    `{"code":200,"resolution":"1h","fundings":[],"extra":1}`,
		"wrong-case response key": `{"Code":200,"Resolution":"1h","Fundings":[]}`,
		"code as string":          `{"code":"200","resolution":"1h","fundings":[]}`,
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			client, _ := restClient(t, body)
			_, err := client.Fundings(context.Background(), FundingsRequest{MarketID: 0, Resolution: "1h", CountBack: 1})
			if err == nil {
				t.Fatal("malformed fundings payload decoded without error")
			}
			var unreadable *unreadableResponseError
			if !errors.As(err, &unreadable) {
				t.Fatalf("error = %v (%T), want *unreadableResponseError", err, err)
			}
		})
	}
}

func TestFundingsChargesTheActionQuota(t *testing.T) {
	stub := &restStub{respond: func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(fundingsFixture))
	}}
	srv := httptest.NewServer(stub)
	t.Cleanup(srv.Close)
	quota := mustQuota(t, QuotaConfig{Tier: TierAdvanced})
	installQuotaClock(quota)
	client, err := New(Config{BaseURL: srv.URL, Quota: quota})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	action := Action{Endpoint: "fundings"}
	if err := quota.Do(context.Background(), action, func(ctx context.Context) error {
		_, err := client.Fundings(ctx, FundingsRequest{MarketID: 7, Resolution: "1h", CountBack: 3})
		return err
	}); err != nil {
		t.Fatalf("quota.Do(Fundings): %v", err)
	}
	if got := stub.count(); got != 1 {
		t.Fatalf("server received %d requests, want 1", got)
	}
	wantWeight := EndpointWeight(action.Endpoint)
	if wantWeight != DefaultEndpointWeight {
		t.Fatalf("EndpointWeight(%q) = %d, want %d (other endpoints)", action.Endpoint, wantWeight, DefaultEndpointWeight)
	}
	snap := snapshotOf(t, quota, BucketGeneral)
	if snap.Used != wantWeight {
		t.Errorf("general bucket used = %d, want %d", snap.Used, wantWeight)
	}
	if got := client.Quota(); len(got) == 0 || got[0].Used != wantWeight {
		t.Errorf("client.Quota() = %+v, want the general bucket used = %d", got, wantWeight)
	}
}

func TestFundingsClassifies429AsRateLimitedWithoutRetry(t *testing.T) {
	stub := &restStub{respond: func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(`{"code":23000,"message":"rate limit"}`))
	}}
	srv := httptest.NewServer(stub)
	t.Cleanup(srv.Close)
	client, err := New(Config{BaseURL: srv.URL})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	_, err = client.Fundings(context.Background(), FundingsRequest{MarketID: 7, Resolution: "1h", CountBack: 3})
	if err == nil {
		t.Fatal("Fundings on 429 succeeded")
	}
	if !IsRateLimited(err) {
		t.Fatalf("IsRateLimited(%v) = false, want true", err)
	}
	var apiErr *APIError
	if !errors.As(err, &apiErr) {
		t.Fatalf("error = %v (%T), want *APIError", err, err)
	}
	if apiErr.HTTPStatus != http.StatusTooManyRequests || apiErr.Code != 23000 || apiErr.Msg != "rate limit" {
		t.Errorf("APIError = %+v", apiErr)
	}
	if got := stub.count(); got != 1 {
		t.Errorf("server received %d requests, want 1 (no retry)", got)
	}
}
