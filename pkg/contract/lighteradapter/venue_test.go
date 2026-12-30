package lighteradapter

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"testing"
	"time"

	"github.com/algoboy-kevin/go-exchange-connector/pkg/lighter"
	"github.com/algoboy-kevin/go-exchange-connector/pkg/lighter/exchange"
)

const (
	testAPIKey       = "0x4c0883a69102937d6231471b5dbb6204fe5129617082792ae468d01a3f362318"
	testAccountIndex = int64(3)
	testAPIKeyIndex  = uint8(4)
	testSeedNonce    = int64(100)
	testMarketETH    = int64(4095)
	testMarketSOL    = int64(4097)
)

const testMarketsBody = `{"code":200,
 "order_book_details":[
   {"market_id":4095,"symbol":"ETH","market_type":"perp","price_decimals":2,"size_decimals":4},
   {"market_id":4097,"symbol":"SOL","market_type":"perp","price_decimals":3,"size_decimals":3}
 ],
 "spot_order_book_details":[
   {"market_id":4098,"symbol":"ETH/USDC","market_type":"spot","price_decimals":2,"size_decimals":4}
 ]}`

type venueCall struct {
	Method string
	Path   string
	Query  url.Values
	Form   url.Values
	Header http.Header
}

type fakeVenue struct {
	mu     sync.Mutex
	calls  []venueCall
	routes map[string]func(http.ResponseWriter, venueCall)
}

func (v *fakeVenue) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	call := venueCall{Method: r.Method, Path: r.URL.Path, Query: r.URL.Query(), Form: r.PostForm, Header: r.Header.Clone()}
	v.mu.Lock()
	v.calls = append(v.calls, call)
	v.mu.Unlock()
	if route, ok := v.routes[r.URL.Path]; ok {
		route(w, call)
		return
	}
	switch r.URL.Path {
	case "/api/v1/orderBookDetails":
		reply(w, http.StatusOK, testMarketsBody)
	case "/api/v1/nextNonce":
		reply(w, http.StatusOK, `{"code":200,"nonce":100}`)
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

func newTestAdapter(t *testing.T, routes map[string]func(http.ResponseWriter, venueCall)) (*Adapter, *fakeVenue) {
	t.Helper()
	v := &fakeVenue{routes: routes}
	srv := httptest.NewServer(v)
	t.Cleanup(srv.Close)
	c, err := exchange.New(context.Background(), exchange.Config{
		Network:         lighter.Testnet,
		BaseURL:         srv.URL,
		APIKey:          testAPIKey,
		AccountIndex:    testAccountIndex,
		APIKeyIndex:     testAPIKeyIndex,
		ConfirmTimeout:  300 * time.Millisecond,
		ConfirmInterval: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("exchange.New: %v", err)
	}
	return New(c), v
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

func fixedReply(status int, body string) func(http.ResponseWriter, venueCall) {
	return func(w http.ResponseWriter, _ venueCall) { reply(w, status, body) }
}

func acceptedSendTx(hash string) func(http.ResponseWriter, venueCall) {
	return func(w http.ResponseWriter, _ venueCall) {
		replyJSON(w, http.StatusOK, map[string]any{"code": 200, "tx_hash": hash, "predicted_execution_time_ms": 0})
	}
}

func acceptedSendTxBatch(hashes ...string) func(http.ResponseWriter, venueCall) {
	return func(w http.ResponseWriter, _ venueCall) {
		replyJSON(w, http.StatusOK, map[string]any{"code": 200, "tx_hash": hashes, "predicted_execution_time_ms": 0})
	}
}

type txOutcome struct {
	txType    uint8
	eventInfo string
}

func executedTxs(outcomes map[string]txOutcome) func(http.ResponseWriter, venueCall) {
	return func(w http.ResponseWriter, call venueCall) {
		hash := call.Query.Get("value")
		outcome, ok := outcomes[hash]
		if !ok {
			reply(w, http.StatusNotFound, `{"code":21500,"message":"transaction not found"}`)
			return
		}
		replyJSON(w, http.StatusOK, map[string]any{
			"code":       200,
			"hash":       hash,
			"type":       outcome.txType,
			"info":       "{}",
			"event_info": outcome.eventInfo,
			"status":     exchange.TxStatusExecuted,
			"nonce":      testSeedNonce,
		})
	}
}

func lastSendTxForm(t *testing.T, v *fakeVenue, path string) url.Values {
	t.Helper()
	sends := v.callsTo(path)
	if len(sends) == 0 {
		t.Fatalf("no POST %s", path)
	}
	return sends[len(sends)-1].Form
}

func decodeTxInfo(t *testing.T, raw string) map[string]any {
	t.Helper()
	if raw == "" {
		t.Fatal("sendTx carried no tx_info")
	}
	var info map[string]any
	if err := json.Unmarshal([]byte(raw), &info); err != nil {
		t.Fatalf("tx_info is not JSON (%s): %v", raw, err)
	}
	return info
}

func sentTxInfo(t *testing.T, v *fakeVenue) map[string]any {
	t.Helper()
	return decodeTxInfo(t, lastSendTxForm(t, v, "/api/v1/sendTx").Get("tx_info"))
}

func sentBatchTxInfos(t *testing.T, v *fakeVenue) []map[string]any {
	t.Helper()
	var raw []string
	if err := json.Unmarshal([]byte(lastSendTxForm(t, v, "/api/v1/sendTxBatch").Get("tx_infos")), &raw); err != nil {
		t.Fatalf("tx_infos is not a JSON string array: %v", err)
	}
	infos := make([]map[string]any, len(raw))
	for i, item := range raw {
		infos[i] = decodeTxInfo(t, item)
	}
	return infos
}

func sentTxType(t *testing.T, v *fakeVenue) string {
	t.Helper()
	return lastSendTxForm(t, v, "/api/v1/sendTx").Get("tx_type")
}

func numberField(t *testing.T, info map[string]any, name string) int64 {
	t.Helper()
	value, ok := info[name]
	if !ok {
		t.Fatalf("tx_info has no %s: %v", name, info)
	}
	number, ok := value.(float64)
	if !ok {
		t.Fatalf("tx_info %s = %v, want a number", name, value)
	}
	return int64(number)
}
