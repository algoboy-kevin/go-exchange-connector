package lighteradapter

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/algoboy-kevin/go-exchange-connector/pkg/contract"
	"github.com/algoboy-kevin/go-exchange-connector/pkg/lighter"
	"github.com/algoboy-kevin/go-exchange-connector/pkg/lighter/exchange"
	"github.com/elliottech/lighter-go/types/txtypes"
)

const (
	restingCreateEvent       = `{"ms":0,"m":4095,"to":{"i":562949951104232,"u":1234,"a":3,"rs":100,"st":2},"ae":""}`
	secondRestingCreateEvent = `{"ms":0,"m":4095,"to":{"i":562949951103449,"u":1235,"a":3,"rs":100,"st":2},"ae":""}`
	filledCreateEvent        = `{"ms":0,"m":4095,"t":{"p":153558,"s":100},"to":{"i":562949951104232,"u":1234,"a":3,"rs":0,"st":3},"ae":""}`
	rejectedCreateEvent      = `{"ms":0,"m":4095,"ae":"post only order would have crossed the book"}`
	canceledEvent            = `{"a":3,"i":562949951104232,"u":1234,"ae":""}`
	cancelRefusedEvent       = `{"a":3,"i":562949951104232,"u":1234,"ae":"order not found"}`
	plainEventInfo           = `{"a":3,"m":4095}`
	refusedCancelAllEvent    = `{"a":3,"ae":"cancel-all refused"}`
)

var testETHMarket = exchange.Market{
	MarketID:      testMarketETH,
	Symbol:        "ETH",
	MarketType:    "perp",
	PriceDecimals: 2,
	SizeDecimals:  4,
}

func postOnlyETHOrder() contract.OrderRequest {
	return contract.OrderRequest{
		Symbol: "ETH", Side: contract.Buy, Price: "1531.55", Qty: "0.0200",
		TIF: contract.PostOnly, ClientID: "1234",
	}
}

func TestAdapterImplementsTheContract(t *testing.T) {
	a := New(nil)
	if _, ok := any(a).(contract.Trader); !ok {
		t.Error("Adapter does not implement contract.Trader")
	}
	if _, ok := any(a).(contract.BatchLimiter); !ok {
		t.Error("Adapter does not implement contract.BatchLimiter")
	}
	if _, ok := any(a).(contract.CancelAller); !ok {
		t.Error("Adapter does not implement contract.CancelAller")
	}
	if _, ok := any(a).(contract.PositionReader); !ok {
		t.Error("Adapter does not implement contract.PositionReader")
	}
	if _, ok := any(a).(contract.AccountReader); !ok {
		t.Error("Adapter does not implement contract.AccountReader")
	}
	if _, ok := any(a).(contract.LeverageSetter); !ok {
		t.Error("Adapter does not implement contract.LeverageSetter")
	}
}

func TestBatchLimitsAreLighterSendTxBatchSize(t *testing.T) {
	a := New(nil)
	if got := a.MaxPlaceBatch(); got != 50 {
		t.Errorf("MaxPlaceBatch = %d, want 50", got)
	}
	if got := a.MaxCancelBatch(); got != 50 {
		t.Errorf("MaxCancelBatch = %d, want 50", got)
	}
}

func TestTifMapping(t *testing.T) {
	cases := map[contract.TIF]lighter.TimeInForce{
		contract.GTC:      lighter.TimeInForceGoodTillTime,
		contract.IOC:      lighter.TimeInForceImmediateOrCancel,
		contract.PostOnly: lighter.TimeInForcePostOnly,
	}
	for in, want := range cases {
		got, err := tifValue(in)
		if err != nil || got != want {
			t.Errorf("tifValue(%s) = %d, %v; want %d", in, got, err, want)
		}
	}
	if _, err := tifValue("GTD"); !errors.Is(err, contract.ErrInvalid) {
		t.Errorf("unknown tif: want ErrInvalid, got %v", err)
	}
}

func TestToOrderMapsEveryTifAndSide(t *testing.T) {
	now := time.UnixMilli(1798600000000)
	cases := []struct {
		tif        contract.TIF
		wantTif    lighter.TimeInForce
		wantExpiry int64
		side       contract.Side
		wantSide   lighter.Side
	}{
		{contract.GTC, lighter.TimeInForceGoodTillTime, now.Add(defaultOrderExpiry).UnixMilli(), contract.Buy, lighter.SideBuy},
		{contract.PostOnly, lighter.TimeInForcePostOnly, now.Add(defaultOrderExpiry).UnixMilli(), contract.Sell, lighter.SideSell},
		{contract.IOC, lighter.TimeInForceImmediateOrCancel, 0, contract.Buy, lighter.SideBuy},
	}
	for _, c := range cases {
		req := contract.OrderRequest{
			Symbol: "ETH", Side: c.side, Price: "1531.55", Qty: "0.0200",
			TIF: c.tif, ReduceOnly: true, ClientID: "1234",
		}
		native, err := toOrder(req, testETHMarket, now)
		if err != nil {
			t.Fatalf("%s: %v", c.tif, err)
		}
		if native.MarketIndex != testMarketETH || native.Side != c.wantSide || native.Type != lighter.OrderTypeLimit ||
			native.TimeInForce != c.wantTif || native.OrderExpiry != c.wantExpiry || native.ClientOrderIndex != 1234 ||
			!native.ReduceOnly || native.Price != "1531.55" || native.Size != "0.0200" {
			t.Errorf("%s: native order = %+v", c.tif, native)
		}
	}
}

func TestToOrderRejectsBadClientID(t *testing.T) {
	for _, bad := range []string{"cid-1", "0", "-1", "281474976710656"} {
		req := postOnlyETHOrder()
		req.ClientID = bad
		_, err := toOrder(req, testETHMarket, time.Now())
		if !errors.Is(err, contract.ErrInvalid) {
			t.Errorf("client id %q: want ErrInvalid, got %v", bad, err)
		}
	}
}

func TestPlaceOrderMapsContractRequestToLighterCreateOrder(t *testing.T) {
	a, v := newTestAdapter(t, map[string]func(http.ResponseWriter, venueCall){
		"/api/v1/sendTx": acceptedSendTx("hash-eth"),
		"/api/v1/tx": executedTxs(map[string]txOutcome{
			"hash-eth": {txType: 14, eventInfo: restingCreateEvent},
		}),
	})
	req := postOnlyETHOrder()
	req.Side = contract.Sell
	req.ReduceOnly = true

	res, err := a.PlaceOrder(context.Background(), req)
	if err != nil {
		t.Fatalf("PlaceOrder: %v", err)
	}
	if got := sentTxType(t, v); got != "14" {
		t.Errorf("tx_type = %q, want 14 (L2CreateOrder)", got)
	}
	info := sentTxInfo(t, v)
	want := map[string]int64{
		"MarketIndex": testMarketETH, "ClientOrderIndex": 1234,
		"Price": 153155, "BaseAmount": 200,
		"IsAsk": 1, "Type": 0, "TimeInForce": 2, "ReduceOnly": 1,
	}
	for name, value := range want {
		if got := numberField(t, info, name); got != value {
			t.Errorf("tx_info %s = %d, want %d", name, got, value)
		}
	}
	now := time.Now().UnixMilli()
	expiry := numberField(t, info, "OrderExpiry")
	if expiry < now+5*60*1000 || expiry > now+30*24*3600*1000 {
		t.Errorf("OrderExpiry = %d, want between 5 minutes and 30 days ahead of %d", expiry, now)
	}
	if res.Status != contract.Resting || res.OrderID != "562949951104232" || res.ClientID != "1234" {
		t.Errorf("result = %+v", res)
	}
	if res.SentAt.IsZero() || res.AckAt.IsZero() {
		t.Errorf("result timestamps = %v / %v, want both set", res.SentAt, res.AckAt)
	}
}

func TestPlaceOrderIocCarriesNoExpiry(t *testing.T) {
	a, v := newTestAdapter(t, map[string]func(http.ResponseWriter, venueCall){
		"/api/v1/sendTx": acceptedSendTx("hash-ioc"),
		"/api/v1/tx": executedTxs(map[string]txOutcome{
			"hash-ioc": {txType: 14, eventInfo: rejectedCreateEvent},
		}),
	})
	req := postOnlyETHOrder()
	req.TIF = contract.IOC

	if _, err := a.PlaceOrder(context.Background(), req); err != nil {
		t.Fatalf("PlaceOrder: %v", err)
	}
	info := sentTxInfo(t, v)
	if numberField(t, info, "TimeInForce") != 0 || numberField(t, info, "OrderExpiry") != 0 || numberField(t, info, "IsAsk") != 0 {
		t.Errorf("tx_info = %v, want IOC buy without expiry", info)
	}
}

func TestUnknownSymbolAndSpotPairSendNothing(t *testing.T) {
	a, v := newTestAdapter(t, nil)
	for _, symbol := range []string{"DOGE", "ETH/USDC"} {
		req := postOnlyETHOrder()
		req.Symbol = symbol
		if _, err := a.PlaceOrder(context.Background(), req); !errors.Is(err, contract.ErrInvalid) {
			t.Errorf("symbol %q: want ErrInvalid, got %v", symbol, err)
		}
	}
	if n := len(v.callsTo("/api/v1/sendTx")); n != 0 {
		t.Errorf("sendTx called %d times for unresolvable symbols, want 0", n)
	}
}

func TestPlaceOrderVenueRejectionIsARejectedResult(t *testing.T) {
	a, _ := newTestAdapter(t, map[string]func(http.ResponseWriter, venueCall){
		"/api/v1/sendTx": acceptedSendTx("hash-rej"),
		"/api/v1/tx": executedTxs(map[string]txOutcome{
			"hash-rej": {txType: 14, eventInfo: rejectedCreateEvent},
		}),
	})
	res, err := a.PlaceOrder(context.Background(), postOnlyETHOrder())
	if err != nil {
		t.Fatalf("a venue rejection must not be a call error: %v", err)
	}
	if res.Status != contract.Rejected || res.Reason != "post only order would have crossed the book" {
		t.Errorf("result = %+v", res)
	}
}

func TestPlaceOrderFilledMapsDecimalFill(t *testing.T) {
	a, _ := newTestAdapter(t, map[string]func(http.ResponseWriter, venueCall){
		"/api/v1/sendTx": acceptedSendTx("hash-fill"),
		"/api/v1/tx": executedTxs(map[string]txOutcome{
			"hash-fill": {txType: 14, eventInfo: filledCreateEvent},
		}),
	})
	res, err := a.PlaceOrder(context.Background(), postOnlyETHOrder())
	if err != nil {
		t.Fatalf("PlaceOrder: %v", err)
	}
	if res.Status != contract.Filled || res.FilledQty != "0.0100" || res.AvgPrice != "1535.58" {
		t.Errorf("result = %+v, want a filled result with scaled decimals", res)
	}
}

func TestPlaceOrdersSendOneBatchInRequestOrder(t *testing.T) {
	a, v := newTestAdapter(t, map[string]func(http.ResponseWriter, venueCall){
		"/api/v1/sendTxBatch": acceptedSendTxBatch("hash-a", "hash-b"),
		"/api/v1/tx": executedTxs(map[string]txOutcome{
			"hash-a": {txType: 14, eventInfo: restingCreateEvent},
			"hash-b": {txType: 14, eventInfo: secondRestingCreateEvent},
		}),
	})
	first := postOnlyETHOrder()
	second := postOnlyETHOrder()
	second.ClientID = "1235"

	results, err := a.PlaceOrders(context.Background(), []contract.OrderRequest{first, second})
	if err != nil {
		t.Fatalf("PlaceOrders: %v", err)
	}
	if got := lastSendTxForm(t, v, "/api/v1/sendTxBatch").Get("tx_types"); got != "[14,14]" {
		t.Errorf("tx_types = %q, want [14,14]", got)
	}
	infos := sentBatchTxInfos(t, v)
	if len(infos) != 2 || numberField(t, infos[0], "ClientOrderIndex") != 1234 || numberField(t, infos[1], "ClientOrderIndex") != 1235 {
		t.Errorf("batch tx_infos = %v", infos)
	}
	if len(results) != 2 {
		t.Fatalf("results = %d, want 2", len(results))
	}
	if results[0].OrderID != "562949951104232" || results[0].ClientID != "1234" || results[0].Status != contract.Resting {
		t.Errorf("results[0] = %+v", results[0])
	}
	if results[1].OrderID != "562949951103449" || results[1].ClientID != "1235" || results[1].Status != contract.Resting {
		t.Errorf("results[1] = %+v", results[1])
	}
}

func TestPlaceOrdersVenueBatchRefusalIsAllRejected(t *testing.T) {
	a, _ := newTestAdapter(t, map[string]func(http.ResponseWriter, venueCall){
		"/api/v1/sendTxBatch": fixedReply(http.StatusOK, `{"code":21600,"message":"invalid batch"}`),
	})
	results, err := a.PlaceOrders(context.Background(), []contract.OrderRequest{postOnlyETHOrder(), postOnlyETHOrder()})
	if err != nil {
		t.Fatalf("a venue batch refusal must not be a call error: %v", err)
	}
	if len(results) != 2 {
		t.Fatalf("results = %d, want 2", len(results))
	}
	for i, res := range results {
		if res.Status != contract.Rejected || res.Reason != "invalid batch" {
			t.Errorf("results[%d] = %+v, want rejected", i, res)
		}
	}
}

func TestPlaceOrdersOverBatchLimitSendsNothing(t *testing.T) {
	a, v := newTestAdapter(t, nil)
	reqs := make([]contract.OrderRequest, 51)
	for i := range reqs {
		reqs[i] = postOnlyETHOrder()
	}
	if _, err := a.PlaceOrders(context.Background(), reqs); !errors.Is(err, contract.ErrInvalid) {
		t.Errorf("over limit: want ErrInvalid, got %v", err)
	}
	if _, err := a.PlaceOrders(context.Background(), nil); !errors.Is(err, contract.ErrInvalid) {
		t.Errorf("empty: want ErrInvalid, got %v", err)
	}
	cancels := make([]contract.CancelRequest, 51)
	for i := range cancels {
		cancels[i] = contract.CancelRequest{Symbol: "ETH", OrderID: "562949951104232"}
	}
	if _, err := a.CancelOrders(context.Background(), cancels); !errors.Is(err, contract.ErrInvalid) {
		t.Errorf("cancel over limit: want ErrInvalid, got %v", err)
	}
	if n := len(v.callsTo("/api/v1/sendTxBatch")); n != 0 {
		t.Errorf("sendTxBatch called %d times for refused batches, want 0", n)
	}
}

func TestPlaceOrderUncertainIsUnknownAndWrapsErrUncertain(t *testing.T) {
	a, _ := newTestAdapter(t, map[string]func(http.ResponseWriter, venueCall){
		"/api/v1/sendTx": fixedReply(http.StatusServiceUnavailable, `{"code":50000,"message":"sequencer unavailable"}`),
	})
	res, err := a.PlaceOrder(context.Background(), postOnlyETHOrder())
	if !errors.Is(err, contract.ErrUncertain) {
		t.Errorf("error = %v, want ErrUncertain", err)
	}
	if res.Status != contract.Unknown || res.Reason == "" || res.ClientID != "1234" {
		t.Errorf("result = %+v, want Unknown with a reason", res)
	}
}

func TestPlaceOrdersUncertainIsUnknownAndWrapsErrUncertain(t *testing.T) {
	a, _ := newTestAdapter(t, map[string]func(http.ResponseWriter, venueCall){
		"/api/v1/sendTxBatch": fixedReply(http.StatusServiceUnavailable, `{"code":50000,"message":"sequencer unavailable"}`),
	})
	results, err := a.PlaceOrders(context.Background(), []contract.OrderRequest{postOnlyETHOrder(), postOnlyETHOrder()})
	if !errors.Is(err, contract.ErrUncertain) {
		t.Errorf("error = %v, want ErrUncertain", err)
	}
	if len(results) != 2 {
		t.Fatalf("results = %d, want 2", len(results))
	}
	for i, res := range results {
		if res.Status != contract.Unknown || res.Reason == "" {
			t.Errorf("results[%d] = %+v, want Unknown with a reason", i, res)
		}
	}
}

func TestCancelOrderMapsOrderIndexAndClientIndex(t *testing.T) {
	cases := []struct {
		name    string
		req     contract.CancelRequest
		wantIdx int64
	}{
		{"venue order id", contract.CancelRequest{Symbol: "ETH", OrderID: "562949951104232"}, 562949951104232},
		{"client id", contract.CancelRequest{Symbol: "ETH", ClientID: "1234"}, 1234},
		{"order id wins over client id", contract.CancelRequest{Symbol: "ETH", OrderID: "562949951104232", ClientID: "1234"}, 562949951104232},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			a, v := newTestAdapter(t, map[string]func(http.ResponseWriter, venueCall){
				"/api/v1/sendTx": acceptedSendTx("hash-cancel"),
				"/api/v1/tx": executedTxs(map[string]txOutcome{
					"hash-cancel": {txType: 15, eventInfo: canceledEvent},
				}),
			})
			res, err := a.CancelOrder(context.Background(), c.req)
			if err != nil {
				t.Fatalf("CancelOrder: %v", err)
			}
			if got := sentTxType(t, v); got != "15" {
				t.Errorf("tx_type = %q, want 15 (L2CancelOrder)", got)
			}
			info := sentTxInfo(t, v)
			if numberField(t, info, "MarketIndex") != testMarketETH || numberField(t, info, "Index") != c.wantIdx {
				t.Errorf("tx_info = %v, want market %d index %d", info, testMarketETH, c.wantIdx)
			}
			if !res.Canceled || res.OrderID != "562949951104232" {
				t.Errorf("result = %+v", res)
			}
		})
	}
}

func TestCancelOrderRejectsIDsOutsideTheOrderIndexRange(t *testing.T) {
	a, v := newTestAdapter(t, nil)
	for _, id := range []string{"abc", "1234", "0"} {
		_, err := a.CancelOrder(context.Background(), contract.CancelRequest{Symbol: "ETH", OrderID: id})
		if !errors.Is(err, contract.ErrInvalid) {
			t.Errorf("order id %q: want ErrInvalid, got %v", id, err)
		}
	}
	_, err := a.CancelOrder(context.Background(), contract.CancelRequest{Symbol: "ETH", ClientID: "281474976710656"})
	if !errors.Is(err, contract.ErrInvalid) {
		t.Errorf("client id over the index range: want ErrInvalid, got %v", err)
	}
	if n := len(v.callsTo("/api/v1/sendTx")); n != 0 {
		t.Errorf("sendTx called %d times for invalid cancels, want 0", n)
	}
}

func TestCancelOrdersBatchMapsOrderAndClientIndices(t *testing.T) {
	a, v := newTestAdapter(t, map[string]func(http.ResponseWriter, venueCall){
		"/api/v1/sendTxBatch": acceptedSendTxBatch("hash-c1", "hash-c2"),
		"/api/v1/tx": executedTxs(map[string]txOutcome{
			"hash-c1": {txType: 15, eventInfo: canceledEvent},
			"hash-c2": {txType: 15, eventInfo: canceledEvent},
		}),
	})
	results, err := a.CancelOrders(context.Background(), []contract.CancelRequest{
		{Symbol: "ETH", OrderID: "562949951104232"},
		{Symbol: "ETH", ClientID: "1234"},
	})
	if err != nil {
		t.Fatalf("CancelOrders: %v", err)
	}
	if got := lastSendTxForm(t, v, "/api/v1/sendTxBatch").Get("tx_types"); got != "[15,15]" {
		t.Errorf("tx_types = %q, want [15,15]", got)
	}
	infos := sentBatchTxInfos(t, v)
	if len(infos) != 2 || numberField(t, infos[0], "Index") != 562949951104232 || numberField(t, infos[1], "Index") != 1234 {
		t.Errorf("batch tx_infos = %v", infos)
	}
	if len(results) != 2 || !results[0].Canceled || !results[1].Canceled {
		t.Errorf("results = %+v", results)
	}
}

func TestCancelOrderVenueRefusalIsNotCanceled(t *testing.T) {
	a, _ := newTestAdapter(t, map[string]func(http.ResponseWriter, venueCall){
		"/api/v1/sendTx": acceptedSendTx("hash-refused"),
		"/api/v1/tx": executedTxs(map[string]txOutcome{
			"hash-refused": {txType: 15, eventInfo: cancelRefusedEvent},
		}),
	})
	res, err := a.CancelOrder(context.Background(), contract.CancelRequest{Symbol: "ETH", OrderID: "562949951104232"})
	if err != nil {
		t.Fatalf("a venue refusal must not be a call error: %v", err)
	}
	if res.Canceled || res.Reason != "order not found" {
		t.Errorf("result = %+v", res)
	}
}

func TestCancelOrderUncertainWrapsErrUncertain(t *testing.T) {
	a, _ := newTestAdapter(t, map[string]func(http.ResponseWriter, venueCall){
		"/api/v1/sendTx": fixedReply(http.StatusServiceUnavailable, `{"code":50000,"message":"sequencer unavailable"}`),
	})
	res, err := a.CancelOrder(context.Background(), contract.CancelRequest{Symbol: "ETH", OrderID: "562949951104232"})
	if !errors.Is(err, contract.ErrUncertain) {
		t.Errorf("error = %v, want ErrUncertain", err)
	}
	if res.Canceled || res.Reason == "" {
		t.Errorf("result = %+v, want not canceled with a reason", res)
	}
}

func TestCancelAllScopesTheMarketAttribute(t *testing.T) {
	a, v := newTestAdapter(t, map[string]func(http.ResponseWriter, venueCall){
		"/api/v1/sendTx": acceptedSendTx("hash-cancel-all"),
		"/api/v1/tx": executedTxs(map[string]txOutcome{
			"hash-cancel-all": {txType: 16, eventInfo: plainEventInfo},
		}),
	})
	if err := a.CancelAll(context.Background(), "ETH"); err != nil {
		t.Fatalf("CancelAll: %v", err)
	}
	if got := sentTxType(t, v); got != "16" {
		t.Errorf("tx_type = %q, want 16 (L2CancelAllOrders)", got)
	}
	raw := lastSendTxForm(t, v, "/api/v1/sendTx").Get("tx_info")
	var scoped txtypes.L2CancelAllOrdersTxInfo
	if err := json.Unmarshal([]byte(raw), &scoped); err != nil {
		t.Fatalf("cancel-all tx_info decode: %v", err)
	}
	if got := scoped.L2TxAttributes.GetValueOrDefault(txtypes.AttributeTypeCancelAllMarketIndex); got != testMarketETH {
		t.Errorf("CancelAllMarketIndex = %d, want %d", got, testMarketETH)
	}
	if scoped.TimeInForce != uint8(lighter.CancelAllImmediate) || scoped.Time != 0 {
		t.Errorf("TimeInForce/Time = %d/%d, want immediate", scoped.TimeInForce, scoped.Time)
	}
}

func TestCancelAllVenueRefusalIsAnError(t *testing.T) {
	a, _ := newTestAdapter(t, map[string]func(http.ResponseWriter, venueCall){
		"/api/v1/sendTx": acceptedSendTx("hash-cancel-all-refused"),
		"/api/v1/tx": executedTxs(map[string]txOutcome{
			"hash-cancel-all-refused": {txType: 16, eventInfo: refusedCancelAllEvent},
		}),
	})
	err := a.CancelAll(context.Background(), "ETH")
	if err == nil || err.Error() != "lighter cancel-all rejected: cancel-all refused" {
		t.Errorf("error = %v, want the venue refusal", err)
	}
}

func TestCancelAllUnknownSymbolSendsNothing(t *testing.T) {
	a, v := newTestAdapter(t, nil)
	if err := a.CancelAll(context.Background(), "DOGE"); !errors.Is(err, contract.ErrInvalid) {
		t.Errorf("want ErrInvalid, got %v", err)
	}
	if n := len(v.callsTo("/api/v1/sendTx")); n != 0 {
		t.Errorf("sendTx called %d times, want 0", n)
	}
}
