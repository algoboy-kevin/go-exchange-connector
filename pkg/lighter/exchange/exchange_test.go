package exchange

import (
	"context"
	"encoding/json"
	"math/big"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/algoboy-kevin/go-exchange-connector/pkg/lighter"
)

const (
	testAPIKey       = "0x4c0883a69102937d6231471b5dbb6204fe5129617082792ae468d01a3f362318"
	testAccountIndex = int64(3)
	testAPIKeyIndex  = uint8(4)
	testChainID      = uint32(300)
	testSeedNonce    = int64(100)

	testMarketETH = int64(4095)
	testMarketSOL = int64(4097)
	testMarketSub = int64(4098)
)

var testOrderExpiry = time.Now().Add(time.Hour).UnixMilli()

const testMarketsBody = `{"code":200,
 "order_book_details":[
   {"market_id":4095,"symbol":"ETH","market_type":"perp","price_decimals":2,"size_decimals":4,"min_base_amount":"0.0050","min_quote_amount":"10.000000"},
   {"market_id":4097,"symbol":"SOL","market_type":"perp","price_decimals":3,"size_decimals":3,"min_base_amount":"0.0050","min_quote_amount":"10.000000"}
 ],
 "spot_order_book_details":[
   {"market_id":4098,"symbol":"ETH/USDC","market_type":"spot","price_decimals":2,"size_decimals":4,"min_base_amount":"0.0050","min_quote_amount":"10.000000"}
 ]}`

type venueCall struct {
	Method string
	Path   string
	Query  url.Values
	Form   url.Values
	Header http.Header
}

type venueRoutes struct {
	markets       func(http.ResponseWriter, venueCall)
	nonce         func(http.ResponseWriter, venueCall)
	accountLimits func(http.ResponseWriter, venueCall)
	sendTx        func(http.ResponseWriter, venueCall)
	sendTxBatch   func(http.ResponseWriter, venueCall)
	tx            func(http.ResponseWriter, venueCall)
}

type fakeVenue struct {
	mu     sync.Mutex
	calls  []venueCall
	routes venueRoutes
}

func (v *fakeVenue) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	call := venueCall{Method: r.Method, Path: r.URL.Path, Query: r.URL.Query(), Form: r.PostForm, Header: r.Header.Clone()}
	v.mu.Lock()
	v.calls = append(v.calls, call)
	v.mu.Unlock()
	switch r.URL.Path {
	case "/api/v1/orderBookDetails":
		if v.routes.markets != nil {
			v.routes.markets(w, call)
			return
		}
		reply(w, http.StatusOK, testMarketsBody)
	case "/api/v1/nextNonce":
		if v.routes.nonce != nil {
			v.routes.nonce(w, call)
			return
		}
		replyJSON(w, http.StatusOK, map[string]any{"code": 200, "nonce": testSeedNonce})
	case "/api/v1/accountLimits":
		if v.routes.accountLimits != nil {
			v.routes.accountLimits(w, call)
			return
		}
		reply(w, http.StatusNotFound, `{"code":20000,"message":"unknown path"}`)
	case "/api/v1/sendTx":
		v.routes.sendTx(w, call)
	case "/api/v1/sendTxBatch":
		v.routes.sendTxBatch(w, call)
	case "/api/v1/tx":
		v.routes.tx(w, call)
	default:
		reply(w, http.StatusNotFound, `{"code":20000,"message":"unknown path"}`)
	}
}

func (v *fakeVenue) callsTo(path string) []venueCall {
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

type testVenue struct {
	*fakeVenue
	URL string
}

func startVenue(t *testing.T, routes venueRoutes) *testVenue {
	t.Helper()
	v := &fakeVenue{routes: routes}
	srv := httptest.NewServer(v)
	t.Cleanup(srv.Close)
	return &testVenue{fakeVenue: v, URL: srv.URL}
}

func exchangeClient(t *testing.T, v *testVenue, mutate func(*Config)) *Client {
	t.Helper()
	cfg := Config{
		Network:         lighter.Testnet,
		BaseURL:         v.URL,
		APIKey:          testAPIKey,
		AccountIndex:    testAccountIndex,
		APIKeyIndex:     testAPIKeyIndex,
		ConfirmTimeout:  200 * time.Millisecond,
		ConfirmInterval: 5 * time.Millisecond,
	}
	if mutate != nil {
		mutate(&cfg)
	}
	c, err := New(context.Background(), cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return c
}

func reply(w http.ResponseWriter, status int, body string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write([]byte(body))
}

func replyJSON(w http.ResponseWriter, status int, body any) {
	raw, err := json.Marshal(body)
	if err != nil {
		panic(err)
	}
	reply(w, status, string(raw))
}

func dropConnection(w http.ResponseWriter) {
	hijacker, ok := w.(http.Hijacker)
	if !ok {
		reply(w, http.StatusInternalServerError, `{"code":20000,"message":"no hijack"}`)
		return
	}
	conn, _, err := hijacker.Hijack()
	if err == nil {
		_ = conn.Close()
	}
}

func sendTxAccepted(hash string, predictedMs int64) string {
	raw, err := json.Marshal(map[string]any{
		"code":                        200,
		"tx_hash":                     hash,
		"predicted_execution_time_ms": predictedMs,
	})
	if err != nil {
		panic(err)
	}
	return string(raw)
}

func sendTxBatchAccepted(hashes []string, predictedMs int64) string {
	raw, err := json.Marshal(map[string]any{
		"code":                        200,
		"tx_hash":                     hashes,
		"predicted_execution_time_ms": predictedMs,
	})
	if err != nil {
		panic(err)
	}
	return string(raw)
}

func txResponse(hash string, txType uint8, status, nonce int64, eventInfo string) string {
	raw, err := json.Marshal(map[string]any{
		"code":       200,
		"hash":       hash,
		"type":       txType,
		"info":       "{}",
		"event_info": eventInfo,
		"status":     status,
		"nonce":      nonce,
	})
	if err != nil {
		panic(err)
	}
	return string(raw)
}

func ethBuyLimit(clientOrderIndex int64) OrderRequest {
	return OrderRequest{
		MarketIndex:      testMarketETH,
		ClientOrderIndex: clientOrderIndex,
		Side:             lighter.SideBuy,
		Type:             lighter.OrderTypeLimit,
		TimeInForce:      lighter.TimeInForceGoodTillTime,
		Price:            "1531.55",
		Size:             "0.0100",
		OrderExpiry:      testOrderExpiry,
	}
}

func ethOCOOrders() []OrderRequest {
	return []OrderRequest{
		{
			MarketIndex:      testMarketETH,
			ClientOrderIndex: 11,
			Side:             lighter.SideSell,
			Type:             lighter.OrderTypeStopLossLimit,
			TimeInForce:      lighter.TimeInForceImmediateOrCancel,
			Price:            "1500.00",
			Size:             "0.0100",
			ReduceOnly:       true,
			TriggerPrice:     "1525.00",
			OrderExpiry:      testOrderExpiry,
		},
		{
			MarketIndex:      testMarketETH,
			ClientOrderIndex: 12,
			Side:             lighter.SideSell,
			Type:             lighter.OrderTypeTakeProfitLimit,
			TimeInForce:      lighter.TimeInForceImmediateOrCancel,
			Price:            "1625.00",
			Size:             "0.0100",
			ReduceOnly:       true,
			TriggerPrice:     "1650.00",
			OrderExpiry:      testOrderExpiry,
		},
	}
}

func decodedTxInfo(t *testing.T, call venueCall) map[string]any {
	t.Helper()
	raw := call.Form.Get("tx_info")
	if raw == "" {
		t.Fatal("sendTx carried no tx_info")
	}
	var info map[string]any
	if err := json.Unmarshal([]byte(raw), &info); err != nil {
		t.Fatalf("tx_info is not JSON (%s): %v", raw, err)
	}
	return info
}

func numberField(t *testing.T, info map[string]any, name string) int64 {
	t.Helper()
	value, ok := info[name]
	if !ok {
		t.Fatalf("tx_info has no %s: %v", name, info)
	}
	number, ok := value.(float64)
	if !ok {
		t.Fatalf("tx_info %s is not a number: %T", name, value)
	}
	return int64(number)
}

func TestNewReadsMarketsAndSeedsTheNonceLane(t *testing.T) {
	v := startVenue(t, venueRoutes{})
	c := exchangeClient(t, v, nil)

	details := v.callsTo("/api/v1/orderBookDetails")
	if len(details) != 1 {
		t.Fatalf("orderBookDetails requested %d times, want 1", len(details))
	}
	seeds := v.callsTo("/api/v1/nextNonce")
	if len(seeds) != 1 {
		t.Fatalf("nextNonce requested %d times, want 1", len(seeds))
	}
	if got := seeds[0].Query.Get("account_index"); got != strconv.FormatInt(testAccountIndex, 10) {
		t.Fatalf("nextNonce account_index = %q, want %d", got, testAccountIndex)
	}
	if got := seeds[0].Query.Get("api_key_index"); got != strconv.FormatUint(uint64(testAPIKeyIndex), 10) {
		t.Fatalf("nextNonce api_key_index = %q, want %d", got, testAPIKeyIndex)
	}
	if c.ChainID() != testChainID {
		t.Fatalf("ChainID = %d, want %d", c.ChainID(), testChainID)
	}
	if c.AccountIndex() != testAccountIndex || c.APIKeyIndex() != testAPIKeyIndex {
		t.Fatalf("client signs for (%d,%d), want (%d,%d)", c.AccountIndex(), c.APIKeyIndex(), testAccountIndex, testAPIKeyIndex)
	}
	if c.BaseURL() != v.URL {
		t.Fatalf("BaseURL = %q, want %q", c.BaseURL(), v.URL)
	}
	eth, ok := c.Market(testMarketETH)
	if !ok {
		t.Fatal("ETH market not cached")
	}
	if eth.PriceDecimals != 2 || eth.SizeDecimals != 4 || eth.MarketType != "perp" || eth.Symbol != "ETH" {
		t.Fatalf("ETH market = %+v", eth)
	}
	if eth.MinBaseAmount != "0.0050" || eth.MinQuoteAmount != "10.000000" {
		t.Fatalf("ETH minimums = %q/%q", eth.MinBaseAmount, eth.MinQuoteAmount)
	}
	markets := c.Markets()
	if len(markets) != 3 {
		t.Fatalf("Markets() returned %d markets, want 3", len(markets))
	}
	if markets[0].MarketID != testMarketETH || markets[1].MarketID != testMarketSOL || markets[2].MarketID != testMarketSub {
		t.Fatalf("Markets() order = %d,%d,%d", markets[0].MarketID, markets[1].MarketID, markets[2].MarketID)
	}
	next, err := c.NonceLane().Peek()
	if err != nil {
		t.Fatalf("Peek: %v", err)
	}
	if next != testSeedNonce {
		t.Fatalf("nonce lane next = %d, want %d", next, testSeedNonce)
	}
	if snapshots := c.Quota(); len(snapshots) != 1 || snapshots[0].Name != lighter.BucketGeneral {
		t.Fatalf("standard-tier Quota() = %+v", snapshots)
	}
}

func TestNewValidatesConfigBeforeTouchingTheVenue(t *testing.T) {
	v := startVenue(t, venueRoutes{})
	cases := []struct {
		name   string
		mutate func(*Config)
	}{
		{"empty key", func(c *Config) { c.APIKey = "" }},
		{"blank key", func(c *Config) { c.APIKey = "0x" }},
		{"non-hex key", func(c *Config) { c.APIKey = strings.Repeat("z", 64) }},
		{"short key", func(c *Config) { c.APIKey = "0x1234" }},
		{"negative confirm timeout", func(c *Config) { c.ConfirmTimeout = -time.Second }},
		{"unknown network", func(c *Config) { c.Network = "moonnet" }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := Config{Network: lighter.Testnet, BaseURL: v.URL, APIKey: testAPIKey, AccountIndex: testAccountIndex, APIKeyIndex: testAPIKeyIndex}
			tc.mutate(&cfg)
			if _, err := New(context.Background(), cfg); err == nil {
				t.Fatal("invalid config accepted")
			}
		})
	}
	if len(v.calls) != 0 {
		t.Fatalf("invalid configs sent %d requests, want 0: %+v", len(v.calls), v.calls[0].Path)
	}
}

func TestNewNeverEchoesKeyMaterial(t *testing.T) {
	v := startVenue(t, venueRoutes{})
	bad := "0x" + strings.Repeat("q", 64)
	_, err := New(context.Background(), Config{Network: lighter.Testnet, BaseURL: v.URL, APIKey: bad})
	if err == nil {
		t.Fatal("non-hex key accepted")
	}
	if strings.Contains(err.Error(), bad) || strings.Contains(err.Error(), "qqqq") {
		t.Fatalf("config error quotes key material: %v", err)
	}
}

func TestNewFailsWhenMarketsOrNonceAreUnavailable(t *testing.T) {
	t.Run("no markets", func(t *testing.T) {
		v := startVenue(t, venueRoutes{markets: func(w http.ResponseWriter, _ venueCall) {
			reply(w, http.StatusOK, `{"code":200,"order_book_details":[],"spot_order_book_details":[]}`)
		}})
		cfg := Config{Network: lighter.Testnet, BaseURL: v.URL, APIKey: testAPIKey, AccountIndex: testAccountIndex, APIKeyIndex: testAPIKeyIndex}
		if _, err := New(context.Background(), cfg); err == nil {
			t.Fatal("empty orderBookDetails accepted")
		}
	})
	t.Run("nextNonce refused", func(t *testing.T) {
		v := startVenue(t, venueRoutes{nonce: func(w http.ResponseWriter, _ venueCall) {
			reply(w, http.StatusTooManyRequests, `{"code":23000,"message":"too many requests"}`)
		}})
		cfg := Config{Network: lighter.Testnet, BaseURL: v.URL, APIKey: testAPIKey, AccountIndex: testAccountIndex, APIKeyIndex: testAPIKeyIndex}
		_, err := New(context.Background(), cfg)
		if err == nil {
			t.Fatal("failed nextNonce accepted")
		}
		if !IsRateLimited(err) {
			t.Fatalf("nextNonce refusal error = %v, want IsRateLimited", err)
		}
	})
}

func TestDecimalHelpersFormatAndScaleAtMarketDecimals(t *testing.T) {
	if got := decimalString(1627, 4); got != "0.1627" {
		t.Fatalf("decimalString(1627, 4) = %q", got)
	}
	if got := decimalString(153558, 2); got != "1535.58" {
		t.Fatalf("decimalString(153558, 2) = %q", got)
	}
	if got := decimalString(5, 4); got != "0.0005" {
		t.Fatalf("decimalString(5, 4) = %q", got)
	}
	if got := decimalString(-1627, 4); got != "-0.1627" {
		t.Fatalf("decimalString(-1627, 4) = %q", got)
	}
	if got := decimalString(7, 0); got != "7" {
		t.Fatalf("decimalString(7, 0) = %q", got)
	}
	scaled, err := scaleDecimal("1531.55", 2, 1<<32-1)
	if err != nil || scaled != 153155 {
		t.Fatalf("scaleDecimal(1531.55, 2) = %d, %v", scaled, err)
	}
	if _, err := scaleDecimal("1531.555", 2, 1<<32-1); !IsValidation(err) {
		t.Fatalf("scaleDecimal over-precision error = %v, want IsValidation", err)
	}
	if _, err := scaleDecimal("1.5e3", 2, 1<<32-1); !IsValidation(err) {
		t.Fatalf("scaleDecimal exponent error = %v, want IsValidation", err)
	}
	if _, err := scaleDecimal("999999999999", 2, 1<<32-1); !IsValidation(err) {
		t.Fatalf("scaleDecimal overflow error = %v, want IsValidation", err)
	}
}

func TestRoundDivRoundsHalfUpAtThePriceTick(t *testing.T) {
	cases := []struct {
		quote   int64
		divisor int64
		want    int64
	}{
		{0, 10, 0},
		{15364320, 100, 153643},
		{15364350, 100, 153644},
		{15364349, 100, 153643},
		{100, 0, 0},
	}
	for _, tc := range cases {
		if got := roundDiv(big.NewInt(tc.quote), tc.divisor); got != tc.want {
			t.Fatalf("roundDiv(%d, %d) = %d, want %d", tc.quote, tc.divisor, got, tc.want)
		}
	}
	if got := roundDiv(nil, 100); got != 0 {
		t.Fatalf("roundDiv(nil, 100) = %d, want 0", got)
	}
}
