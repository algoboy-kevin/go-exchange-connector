package exchange

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/algoboy-kevin/go-exchange-connector/pkg/lighter"
	sdkclient "github.com/elliottech/lighter-go/client"
	"github.com/elliottech/lighter-go/types/txtypes"
)

const (
	restingEventInfo = `{"ms":0,"m":4095,"t":null,"mo":null,"to":{"i":281474978905454,"u":1234,"a":3,"is":100,"p":153155,"rs":100,"ia":0,"ot":0,"f":1,"ro":0,"tp":0,"e":0,"st":2,"ts":0,"t0":0,"t1":0,"c0":0,"ifci":0,"itf":0,"imf":0,"of":0,"mn":0},"ae":""}`

	filledEventInfo = `{"ms":0,"m":4095,"t":{"p":153558,"s":100,"tf":0,"mf":0,"itf":0,"itfci":0,"imf":0,"imfci":0},"mo":{"i":562949951510176,"u":179852937771911,"a":28,"is":1376895,"p":153558,"rs":1376795,"ia":0,"ot":0,"f":1,"ro":0,"tp":0,"e":1801121377719,"st":2,"ts":0,"t0":0,"t1":0,"c0":0,"ifci":0,"itf":0,"imf":0,"of":3,"mn":15715216218436},"to":{"i":281474978905454,"u":1234,"a":3,"is":100,"p":153155,"rs":0,"ia":0,"ot":0,"f":1,"ro":0,"tp":0,"e":0,"st":3,"ts":0,"t0":0,"t1":0,"c0":0,"ifci":0,"itf":0,"imf":0,"of":0,"mn":0},"ae":""}`

	multiFillEventInfo = `[` +
		`{"ms":0,"m":4095,"t":{"p":153558,"s":40,"tf":0,"mf":0,"itf":0,"itfci":0,"imf":0,"imfci":0},"mo":{"i":562949951510176,"u":1,"a":28,"is":40,"p":153558,"rs":0,"ia":0,"ot":0,"f":1,"ro":0,"tp":0,"e":0,"st":3,"ts":0,"t0":0,"t1":0,"c0":0,"ifci":0,"itf":0,"imf":0,"of":0,"mn":0},"to":{"i":281474978905454,"u":1234,"a":3,"is":100,"p":153155,"rs":60,"ia":0,"ot":0,"f":1,"ro":0,"tp":0,"e":0,"st":2,"ts":0,"t0":0,"t1":0,"c0":0,"ifci":0,"itf":0,"imf":0,"of":0,"mn":0},"ae":""},` +
		`{"ms":0,"m":4095,"t":{"p":153700,"s":60,"tf":0,"mf":0,"itf":0,"itfci":0,"imf":0,"imfci":0},"mo":{"i":562949951510177,"u":2,"a":28,"is":60,"p":153700,"rs":0,"ia":0,"ot":0,"f":1,"ro":0,"tp":0,"e":0,"st":3,"ts":0,"t0":0,"t1":0,"c0":0,"ifci":0,"itf":0,"imf":0,"of":0,"mn":0},"to":{"i":281474978905454,"u":1234,"a":3,"is":100,"p":153155,"rs":0,"ia":0,"ot":0,"f":1,"ro":0,"tp":0,"e":0,"st":3,"ts":0,"t0":0,"t1":0,"c0":0,"ifci":0,"itf":0,"imf":0,"of":0,"mn":0},"ae":""}]`

	txFailedNotEnoughMarginEventInfo = `{"ae":"not enough margin"}`

	cancelAcceptedEventInfo = `{"a":3,"i":404,"u":123,"ae":""}`
	cancelRefusedEventInfo  = `{"a":3,"i":404,"u":123,"ae":"order not found"}`

	modifyAcceptedEventInfo = `{"m":4095,"oo":{"i":281474978905454,"u":1234,"a":3,"rs":100,"st":2},"no":{"i":281474978905454,"u":1234,"a":3,"rs":200,"st":2},"ae":""}`
	modifyFilledEventInfo   = `{"m":4095,"oo":{"i":281474978905454,"u":1234,"a":3,"rs":100,"st":2},"no":{"i":281474978905454,"u":1234,"a":3,"rs":0,"st":3},"ae":""}`
	modifyRefusedEventInfo  = `{"m":4095,"oo":{"i":281474978905454,"u":1234,"a":3,"rs":100,"st":2},"no":{"i":281474978905454,"u":1234,"a":3,"rs":100,"st":2},"ae":"order already filled"}`

	cancelAllEventInfo = `{"a":3,"ae":""}`
	plainEventInfo     = `{"a":3,"m":4095}`
)

func acceptedSendTx(hash string, predictedMs int64) func(http.ResponseWriter, venueCall) {
	return func(w http.ResponseWriter, _ venueCall) {
		reply(w, http.StatusOK, sendTxAccepted(hash, predictedMs))
	}
}

func confirmationTx(hash string, txType uint8, status int64, nonce int64, eventInfo string) func(http.ResponseWriter, venueCall) {
	return func(w http.ResponseWriter, call venueCall) {
		if got := call.Query.Get("value"); got != hash {
			t := call.Query.Get("by")
			reply(w, http.StatusBadRequest, `{"code":21500,"message":"unexpected tx lookup by `+t+` value `+got+`"}`)
			return
		}
		reply(w, http.StatusOK, txResponse(hash, txType, status, nonce, eventInfo))
	}
}

func TestPlaceSubmitsCreateOrderAndMapsRestingResult(t *testing.T) {
	polls := 0
	var markPolled func()
	v := startVenue(t, venueRoutes{
		sendTx: acceptedSendTx("hash-rest-1", 1),
		tx: func(w http.ResponseWriter, call venueCall) {
			polls++
			if markPolled != nil {
				markPolled()
			}
			if polls == 1 {
				reply(w, http.StatusOK, txResponse(call.Query.Get("value"), 14, TxStatusPending, 100, ""))
				return
			}
			reply(w, http.StatusOK, txResponse(call.Query.Get("value"), 14, TxStatusExecuted, 100, restingEventInfo))
		},
	})
	c := exchangeClient(t, v, nil)

	res, err := c.Place(context.Background(), ethBuyLimit(1234))
	if err != nil {
		t.Fatalf("Place: %v", err)
	}
	sends := v.callsTo("/api/v1/sendTx")
	if len(sends) != 1 {
		t.Fatalf("sendTx called %d times, want 1", len(sends))
	}
	send := sends[0]
	if send.Method != http.MethodPost {
		t.Fatalf("sendTx method = %s, want POST", send.Method)
	}
	if got := send.Header.Get("Content-Type"); got != "application/x-www-form-urlencoded" {
		t.Fatalf("sendTx content type = %q", got)
	}
	if got := send.Form.Get("tx_type"); got != "14" {
		t.Fatalf("tx_type = %q, want 14 (L2CreateOrder)", got)
	}
	info := decodedTxInfo(t, send)
	if numberField(t, info, "AccountIndex") != testAccountIndex ||
		numberField(t, info, "ApiKeyIndex") != int64(testAPIKeyIndex) ||
		numberField(t, info, "MarketIndex") != testMarketETH ||
		numberField(t, info, "ClientOrderIndex") != 1234 ||
		numberField(t, info, "BaseAmount") != 100 ||
		numberField(t, info, "Price") != 153155 ||
		numberField(t, info, "IsAsk") != 0 ||
		numberField(t, info, "Type") != 0 ||
		numberField(t, info, "TimeInForce") != 1 ||
		numberField(t, info, "OrderExpiry") != testOrderExpiry ||
		numberField(t, info, "Nonce") != testSeedNonce {
		t.Fatalf("tx_info = %v", info)
	}
	if sig, _ := info["Sig"].(string); sig == "" {
		t.Fatalf("tx_info carries no signature: %v", info)
	}
	if numberField(t, info, "ExpiredAt") < time.Now().UnixMilli()+5*60*1000 {
		t.Fatalf("tx_info ExpiredAt = %d, want the SDK default deadline", numberField(t, info, "ExpiredAt"))
	}
	if res.Status != StatusResting {
		t.Fatalf("status = %q, want %q", res.Status, StatusResting)
	}
	if res.OrderIndex != 281474978905454 || res.ClientOrderIndex != 1234 {
		t.Fatalf("order ids = %d/%d", res.OrderIndex, res.ClientOrderIndex)
	}
	if res.RemainingSize != "0.0100" || res.FilledSize != "" || res.AvgPrice != "" {
		t.Fatalf("fills = remaining %q filled %q avg %q", res.RemainingSize, res.FilledSize, res.AvgPrice)
	}
	if res.TxHash != "hash-rest-1" || res.TxType != 14 || res.Nonce != testSeedNonce {
		t.Fatalf("transaction identity = %q/type %d/nonce %d", res.TxHash, res.TxType, res.Nonce)
	}
	if res.SentAt.IsZero() || res.AckAt.IsZero() || res.Reason != "" || res.Code != 0 {
		t.Fatalf("result metadata = %+v", res)
	}
	if polls != 2 {
		t.Fatalf("tx polled %d times, want pending then executed", polls)
	}
	lookups := v.callsTo("/api/v1/tx")
	if len(lookups) != 2 || lookups[0].Query.Get("by") != "hash" || lookups[0].Query.Get("value") != "hash-rest-1" {
		t.Fatalf("tx lookups = %+v", lookups)
	}
	if next, _ := c.NonceLane().Peek(); next != testSeedNonce+1 {
		t.Fatalf("lane next = %d, want %d", next, testSeedNonce+1)
	}
}

func TestPlaceAggregatesMultipleExecutionsIntoOneResult(t *testing.T) {
	v := startVenue(t, venueRoutes{
		sendTx: acceptedSendTx("hash-fill-2", 0),
		tx:     confirmationTx("hash-fill-2", 14, TxStatusPendingFinal, 100, multiFillEventInfo),
	})
	c := exchangeClient(t, v, nil)

	res, err := c.Place(context.Background(), ethBuyLimit(1234))
	if err != nil {
		t.Fatalf("Place: %v", err)
	}
	if res.Status != StatusFilled {
		t.Fatalf("status = %q, want %q", res.Status, StatusFilled)
	}
	if res.FilledSize != "0.0100" || res.RemainingSize != "0.0000" || res.AvgPrice != "1536.43" {
		t.Fatalf("aggregated fills = filled %q remaining %q avg %q", res.FilledSize, res.RemainingSize, res.AvgPrice)
	}
	if res.OrderIndex != 281474978905454 || res.ClientOrderIndex != 1234 {
		t.Fatalf("order ids = %d/%d", res.OrderIndex, res.ClientOrderIndex)
	}
	if lookups := v.callsTo("/api/v1/tx"); len(lookups) != 1 {
		t.Fatalf("tx lookups = %d, want 1 (a packed transaction is terminal)", len(lookups))
	}
}

func TestPlacePerItemRejectionIsAResultNotAGoError(t *testing.T) {
	t.Run("sequencer rejected the order", func(t *testing.T) {
		v := startVenue(t, venueRoutes{
			sendTx: acceptedSendTx("hash-refused-3", 0),
			tx:     confirmationTx("hash-refused-3", 14, TxStatusFailed, 100, txFailedNotEnoughMarginEventInfo),
		})
		c := exchangeClient(t, v, nil)
		res, err := c.Place(context.Background(), ethBuyLimit(1234))
		if err != nil {
			t.Fatalf("Place returned Go error for a per-item rejection: %v", err)
		}
		if res.Status != StatusRejected || res.Reason != "not enough margin" {
			t.Fatalf("result = %+v, want rejected with the venue reason", res)
		}
		if res.TxHash != "hash-refused-3" {
			t.Fatalf("TxHash = %q", res.TxHash)
		}
	})
	t.Run("sendTx envelope refusal", func(t *testing.T) {
		v := startVenue(t, venueRoutes{
			sendTx: func(w http.ResponseWriter, _ venueCall) {
				reply(w, http.StatusOK, `{"code":21100,"message":"account not found"}`)
			},
		})
		c := exchangeClient(t, v, nil)
		res, err := c.Place(context.Background(), ethBuyLimit(1234))
		if err != nil {
			t.Fatalf("Place returned Go error for a venue refusal: %v", err)
		}
		if res.Status != StatusRejected || res.Code != 21100 || res.Reason != "account not found" {
			t.Fatalf("result = %+v, want rejected code 21100", res)
		}
		if len(v.callsTo("/api/v1/tx")) != 0 {
			t.Fatal("refused transaction was polled for confirmation")
		}
	})
	t.Run("HTTP 400 refusal", func(t *testing.T) {
		v := startVenue(t, venueRoutes{
			sendTx: func(w http.ResponseWriter, _ venueCall) {
				reply(w, http.StatusBadRequest, `{"code":20001,"message":"invalid param "}`)
			},
		})
		c := exchangeClient(t, v, nil)
		res, err := c.Place(context.Background(), ethBuyLimit(1234))
		if err != nil {
			t.Fatalf("Place returned Go error for an HTTP 400 refusal: %v", err)
		}
		if res.Status != StatusRejected || res.Code != 20001 || res.SentAt.IsZero() || res.AckAt.IsZero() {
			t.Fatalf("result = %+v, want rejected code 20001", res)
		}
	})
}

func TestPlaceOrdersSendsOneBatchWithConsecutiveNonces(t *testing.T) {
	v := startVenue(t, venueRoutes{
		sendTxBatch: func(w http.ResponseWriter, _ venueCall) {
			reply(w, http.StatusOK, sendTxBatchAccepted([]string{"hash-a", "hash-b", "hash-c"}, 1))
		},
		tx: func(w http.ResponseWriter, call venueCall) {
			hash := call.Query.Get("value")
			switch hash {
			case "hash-a":
				reply(w, http.StatusOK, txResponse(hash, 14, TxStatusExecuted, 100, restingEventInfo))
			case "hash-b":
				reply(w, http.StatusOK, txResponse(hash, 14, TxStatusExecuted, 101, filledEventInfo))
			case "hash-c":
				reply(w, http.StatusOK, txResponse(hash, 14, TxStatusFailed, 102, `{"ae":"duplicate client order index"}`))
			default:
				reply(w, http.StatusBadRequest, `{"code":21500,"message":"transaction not found"}`)
			}
		},
	})
	c := exchangeClient(t, v, nil)

	orders := []OrderRequest{ethBuyLimit(1), ethBuyLimit(2), ethBuyLimit(3)}
	results, err := c.PlaceOrders(context.Background(), orders)
	if err != nil {
		t.Fatalf("PlaceOrders: %v", err)
	}
	if len(v.callsTo("/api/v1/sendTx")) != 0 {
		t.Fatal("PlaceOrders used sendTx instead of sendTxBatch")
	}
	batches := v.callsTo("/api/v1/sendTxBatch")
	if len(batches) != 1 {
		t.Fatalf("sendTxBatch called %d times, want 1", len(batches))
	}
	batch := batches[0]
	if got := batch.Form.Get("tx_types"); got != "[14,14,14]" {
		t.Fatalf("tx_types = %q, want [14,14,14]", got)
	}
	var infos []string
	if err := json.Unmarshal([]byte(batch.Form.Get("tx_infos")), &infos); err != nil {
		t.Fatalf("tx_infos is not a JSON array of strings: %v", err)
	}
	if len(infos) != 3 {
		t.Fatalf("tx_infos carried %d transactions, want 3", len(infos))
	}
	for i, raw := range infos {
		var info map[string]any
		if err := json.Unmarshal([]byte(raw), &info); err != nil {
			t.Fatalf("tx_infos[%d] is not JSON: %v", i, err)
		}
		if numberField(t, info, "Nonce") != testSeedNonce+int64(i) {
			t.Fatalf("tx_infos[%d] Nonce = %d, want %d", i, numberField(t, info, "Nonce"), testSeedNonce+int64(i))
		}
		if numberField(t, info, "ClientOrderIndex") != int64(i+1) {
			t.Fatalf("tx_infos[%d] ClientOrderIndex = %d, want %d", i, numberField(t, info, "ClientOrderIndex"), i+1)
		}
	}
	if len(results) != 3 {
		t.Fatalf("results = %d, want 3", len(results))
	}
	if results[0].Status != StatusResting || results[0].TxHash != "hash-a" || results[0].Nonce != 100 {
		t.Fatalf("result[0] = %+v", results[0])
	}
	if results[1].Status != StatusFilled || results[1].FilledSize != "0.0100" || results[1].AvgPrice != "1535.58" || results[1].Nonce != 101 {
		t.Fatalf("result[1] = %+v", results[1])
	}
	if results[2].Status != StatusRejected || results[2].Reason != "duplicate client order index" || results[2].Nonce != 102 {
		t.Fatalf("result[2] = %+v", results[2])
	}
	if next, _ := c.NonceLane().Peek(); next != testSeedNonce+3 {
		t.Fatalf("lane next = %d, want %d", next, testSeedNonce+3)
	}
}

func TestPlaceOrdersBatchHashCountMismatchIsUncertain(t *testing.T) {
	v := startVenue(t, venueRoutes{
		sendTxBatch: func(w http.ResponseWriter, _ venueCall) {
			reply(w, http.StatusOK, sendTxBatchAccepted([]string{"only-one-hash"}, 1))
		},
	})
	c := exchangeClient(t, v, nil)
	results, err := c.PlaceOrders(context.Background(), []OrderRequest{ethBuyLimit(1), ethBuyLimit(2)})
	if !IsUncertain(err) {
		t.Fatalf("err = %v, want IsUncertain", err)
	}
	if len(results) != 2 || results[0].Status != StatusUnknown || results[1].Status != StatusUnknown {
		t.Fatalf("results = %+v, want two unknown items", results)
	}
	if len(v.callsTo("/api/v1/tx")) != 0 {
		t.Fatal("a batch with an unusable response was polled for confirmation")
	}
}

func TestPlaceGroupedOrdersMapsEachOrder(t *testing.T) {
	groupedEvent := `[` +
		`{"ms":0,"m":4095,"t":null,"mo":null,"to":{"i":111,"u":1,"a":3,"rs":100,"st":2},"ae":""},` +
		`{"ms":0,"m":4095,"t":{"p":153558,"s":100},"mo":null,"to":{"i":222,"u":2,"a":3,"rs":0,"st":3},"ae":""}]`
	v := startVenue(t, venueRoutes{
		sendTx: acceptedSendTx("hash-oco", 0),
		tx:     confirmationTx("hash-oco", 28, TxStatusExecuted, testSeedNonce, groupedEvent),
	})
	c := exchangeClient(t, v, nil)

	orders := ethOCOOrders()
	results, err := c.PlaceGrouped(context.Background(), lighter.GroupingOneCancelsTheOther, orders)
	if err != nil {
		t.Fatalf("PlaceGrouped: %v", err)
	}
	sends := v.callsTo("/api/v1/sendTx")
	if len(sends) != 1 {
		t.Fatalf("sendTx called %d times, want 1", len(sends))
	}
	if got := sends[0].Form.Get("tx_type"); got != "28" {
		t.Fatalf("tx_type = %q, want 28 (L2CreateGroupedOrders)", got)
	}
	info := decodedTxInfo(t, sends[0])
	if numberField(t, info, "GroupingType") != int64(lighter.GroupingOneCancelsTheOther) {
		t.Fatalf("GroupingType = %d", numberField(t, info, "GroupingType"))
	}
	grouped, ok := info["Orders"].([]any)
	if !ok || len(grouped) != 2 {
		t.Fatalf("Orders = %v, want 2 orders", info["Orders"])
	}
	firstGrouped, ok := grouped[0].(map[string]any)
	if !ok {
		t.Fatalf("Orders[0] = %v", grouped[0])
	}
	if numberField(t, firstGrouped, "ReduceOnly") != 1 || numberField(t, firstGrouped, "TriggerPrice") != 152500 ||
		numberField(t, firstGrouped, "BaseAmount") != 100 || numberField(t, firstGrouped, "Price") != 150000 {
		t.Fatalf("Orders[0] = %v", firstGrouped)
	}
	if len(results) != 2 {
		t.Fatalf("results = %d, want 2", len(results))
	}
	if results[0].OrderIndex != 111 || results[0].Status != StatusResting || results[0].RemainingSize != "0.0100" {
		t.Fatalf("result[0] = %+v", results[0])
	}
	if results[1].OrderIndex != 222 || results[1].Status != StatusFilled || results[1].FilledSize != "0.0100" || results[1].AvgPrice != "1535.58" {
		t.Fatalf("result[1] = %+v", results[1])
	}

	sendsBefore := len(v.callsTo("/api/v1/sendTx"))
	if _, err := c.PlaceGrouped(context.Background(), lighter.GroupingOneCancelsTheOther, orders[:1]); !IsValidation(err) {
		t.Fatalf("single-order group error = %v, want IsValidation", err)
	}
	if len(v.callsTo("/api/v1/sendTx")) != sendsBefore {
		t.Fatal("invalid grouped order reached the venue")
	}
}

func TestCancelMapsCancelEvent(t *testing.T) {
	v := startVenue(t, venueRoutes{
		sendTx: acceptedSendTx("hash-cancel", 0),
		tx:     confirmationTx("hash-cancel", 15, TxStatusExecuted, testSeedNonce, cancelAcceptedEventInfo),
	})
	c := exchangeClient(t, v, nil)

	res, err := c.Cancel(context.Background(), CancelRequest{MarketIndex: testMarketETH, OrderIndex: 404})
	if err != nil {
		t.Fatalf("Cancel: %v", err)
	}
	sends := v.callsTo("/api/v1/sendTx")
	if len(sends) != 1 || sends[0].Form.Get("tx_type") != "15" {
		t.Fatalf("sendTx calls = %d, tx_type = %q", len(sends), sends[0].Form.Get("tx_type"))
	}
	info := decodedTxInfo(t, sends[0])
	if numberField(t, info, "MarketIndex") != testMarketETH || numberField(t, info, "Index") != 404 || numberField(t, info, "Nonce") != testSeedNonce {
		t.Fatalf("cancel tx_info = %v", info)
	}
	if res.Status != StatusCanceled || res.OrderIndex != 404 || res.ClientOrderIndex != 123 || res.TxType != 15 {
		t.Fatalf("result = %+v, want canceled order 404", res)
	}
}

func TestCancelRejectionsAreResultsAndInvalidRequestsSendNothing(t *testing.T) {
	v := startVenue(t, venueRoutes{
		sendTx: acceptedSendTx("hash-cancel-miss", 0),
		tx:     confirmationTx("hash-cancel-miss", 15, TxStatusExecuted, testSeedNonce, cancelRefusedEventInfo),
	})
	c := exchangeClient(t, v, nil)

	res, err := c.Cancel(context.Background(), CancelRequest{MarketIndex: testMarketETH, OrderIndex: 404})
	if err != nil {
		t.Fatalf("Cancel: %v", err)
	}
	if res.Status != StatusRejected || res.Reason != "order not found" {
		t.Fatalf("result = %+v, want rejected with the venue reason", res)
	}

	before := len(v.callsTo("/api/v1/sendTx"))
	if _, err := c.Cancel(context.Background(), CancelRequest{MarketIndex: testMarketETH, OrderIndex: 0}); !IsValidation(err) {
		t.Fatalf("zero order index error = %v, want IsValidation", err)
	}
	if len(v.callsTo("/api/v1/sendTx")) != before {
		t.Fatal("invalid cancel reached the venue")
	}
}

func TestCancelOrdersSendsOneBatchWithConsecutiveNonces(t *testing.T) {
	v := startVenue(t, venueRoutes{
		sendTxBatch: func(w http.ResponseWriter, _ venueCall) {
			reply(w, http.StatusOK, sendTxBatchAccepted([]string{"hash-c1", "hash-c2"}, 1))
		},
		tx: func(w http.ResponseWriter, call venueCall) {
			reply(w, http.StatusOK, txResponse(call.Query.Get("value"), 15, TxStatusExecuted, testSeedNonce, cancelAcceptedEventInfo))
		},
	})
	c := exchangeClient(t, v, nil)

	results, err := c.CancelOrders(context.Background(), []CancelRequest{
		{MarketIndex: testMarketETH, OrderIndex: 404},
		{MarketIndex: testMarketETH, OrderIndex: 405},
	})
	if err != nil {
		t.Fatalf("CancelOrders: %v", err)
	}
	batches := v.callsTo("/api/v1/sendTxBatch")
	if len(batches) != 1 {
		t.Fatalf("sendTxBatch called %d times, want 1", len(batches))
	}
	if got := batches[0].Form.Get("tx_types"); got != "[15,15]" {
		t.Fatalf("tx_types = %q, want [15,15]", got)
	}
	var infos []string
	if err := json.Unmarshal([]byte(batches[0].Form.Get("tx_infos")), &infos); err != nil || len(infos) != 2 {
		t.Fatalf("tx_infos = %v (%v)", infos, err)
	}
	var first, second map[string]any
	if err := json.Unmarshal([]byte(infos[0]), &first); err != nil {
		t.Fatalf("tx_infos[0]: %v", err)
	}
	if err := json.Unmarshal([]byte(infos[1]), &second); err != nil {
		t.Fatalf("tx_infos[1]: %v", err)
	}
	if numberField(t, first, "Index") != 404 || numberField(t, second, "Index") != 405 {
		t.Fatalf("cancel indexes = %d/%d", numberField(t, first, "Index"), numberField(t, second, "Index"))
	}
	if numberField(t, first, "Nonce") != testSeedNonce || numberField(t, second, "Nonce") != testSeedNonce+1 {
		t.Fatalf("cancel nonces = %d/%d", numberField(t, first, "Nonce"), numberField(t, second, "Nonce"))
	}
	if len(results) != 2 || results[0].Status != StatusCanceled || results[1].Status != StatusCanceled {
		t.Fatalf("results = %+v, want two canceled", results)
	}
}

func TestCancelAllCarriesMarketAttributeAndMapsResult(t *testing.T) {
	v := startVenue(t, venueRoutes{
		sendTx: acceptedSendTx("hash-cancel-all", 0),
		tx:     confirmationTx("hash-cancel-all", 16, TxStatusExecuted, testSeedNonce, cancelAllEventInfo),
	})
	c := exchangeClient(t, v, nil)

	res, err := c.CancelAll(context.Background(), CancelAllRequest{TimeInForce: lighter.CancelAllImmediate})
	if err != nil {
		t.Fatalf("CancelAll: %v", err)
	}
	sends := v.callsTo("/api/v1/sendTx")
	if len(sends) != 1 || sends[0].Form.Get("tx_type") != "16" {
		t.Fatalf("sendTx calls = %d, tx_type = %q", len(sends), sends[0].Form.Get("tx_type"))
	}
	info := decodedTxInfo(t, sends[0])
	if numberField(t, info, "TimeInForce") != int64(lighter.CancelAllImmediate) || numberField(t, info, "Time") != 0 {
		t.Fatalf("cancel-all tx_info = %v", info)
	}
	if attrs, ok := info["L2TxAttributes"]; ok && attrs != nil {
		t.Fatalf("unscoped cancel-all carried attributes: %v", attrs)
	}
	if res.Status != StatusCanceled || res.TxType != 16 {
		t.Fatalf("result = %+v, want canceled", res)
	}

	market := testMarketETH
	if _, err := c.CancelAll(context.Background(), CancelAllRequest{
		TimeInForce: lighter.CancelAllImmediate,
		MarketIndex: &market,
	}); err != nil {
		t.Fatalf("scoped CancelAll: %v", err)
	}
	sends = v.callsTo("/api/v1/sendTx")
	scoped := decodedTxInfo(t, sends[len(sends)-1])
	var scopedTx txtypes.L2CancelAllOrdersTxInfo
	if err := json.Unmarshal([]byte(sends[len(sends)-1].Form.Get("tx_info")), &scopedTx); err != nil {
		t.Fatalf("scoped cancel-all tx_info decode: %v", err)
	}
	if got := scopedTx.L2TxAttributes.GetValueOrDefault(txtypes.AttributeTypeCancelAllMarketIndex); got != testMarketETH {
		t.Fatalf("CancelAllMarketIndex = %d, want %d", got, testMarketETH)
	}
	if scopedTx.TimeInForce != uint8(lighter.CancelAllImmediate) || scopedTx.Time != 0 {
		t.Fatalf("scoped cancel-all TimeInForce/Time = %d/%d", scopedTx.TimeInForce, scopedTx.Time)
	}
	if numberField(t, scoped, "Nonce") != testSeedNonce+1 {
		t.Fatalf("scoped cancel-all Nonce = %d, want %d", numberField(t, scoped, "Nonce"), testSeedNonce+1)
	}

	const scheduledAt = int64(1798761600000)
	if _, err := c.CancelAll(context.Background(), CancelAllRequest{
		TimeInForce: lighter.CancelAllScheduled,
		Time:        scheduledAt,
	}); err != nil {
		t.Fatalf("scheduled CancelAll: %v", err)
	}
	sends = v.callsTo("/api/v1/sendTx")
	scheduled := decodedTxInfo(t, sends[len(sends)-1])
	if numberField(t, scheduled, "TimeInForce") != int64(lighter.CancelAllScheduled) || numberField(t, scheduled, "Time") != scheduledAt {
		t.Fatalf("scheduled cancel-all tx_info = %v", scheduled)
	}
	if attrs, ok := scheduled["L2TxAttributes"]; ok && attrs != nil {
		t.Fatalf("unscoped scheduled cancel-all carried attributes: %v", attrs)
	}

	before := len(v.callsTo("/api/v1/sendTx"))
	invalid := []CancelAllRequest{
		{TimeInForce: lighter.CancelAllScheduled},
		{TimeInForce: lighter.CancelAllScheduled, Time: scheduledAt, MarketIndex: &market},
		{TimeInForce: lighter.CancelAllImmediate, Time: scheduledAt},
		{TimeInForce: lighter.CancelAllAbortScheduled, Time: scheduledAt},
	}
	for _, req := range invalid {
		if _, err := c.CancelAll(context.Background(), req); !IsValidation(err) {
			t.Fatalf("CancelAll(%+v) error = %v, want IsValidation", req, err)
		}
	}
	if len(v.callsTo("/api/v1/sendTx")) != before {
		t.Fatal("invalid cancel-all reached the venue")
	}
}

func TestModifyMapsNewOrderState(t *testing.T) {
	t.Run("resting after modify", func(t *testing.T) {
		v := startVenue(t, venueRoutes{
			sendTx: acceptedSendTx("hash-modify", 0),
			tx:     confirmationTx("hash-modify", 17, TxStatusExecuted, testSeedNonce, modifyAcceptedEventInfo),
		})
		c := exchangeClient(t, v, nil)
		res, err := c.Modify(context.Background(), ModifyRequest{MarketIndex: testMarketETH, Index: 1234, Price: "1540.00", Size: "0.0200"})
		if err != nil {
			t.Fatalf("Modify: %v", err)
		}
		sends := v.callsTo("/api/v1/sendTx")
		if len(sends) != 1 || sends[0].Form.Get("tx_type") != "17" {
			t.Fatalf("sendTx calls = %d, tx_type = %q", len(sends), sends[0].Form.Get("tx_type"))
		}
		info := decodedTxInfo(t, sends[0])
		if numberField(t, info, "MarketIndex") != testMarketETH || numberField(t, info, "Index") != 1234 ||
			numberField(t, info, "BaseAmount") != 200 || numberField(t, info, "Price") != 154000 ||
			numberField(t, info, "TriggerPrice") != 0 || numberField(t, info, "Nonce") != testSeedNonce {
			t.Fatalf("modify tx_info = %v", info)
		}
		if res.Status != StatusResting || res.RemainingSize != "0.0200" || res.OrderIndex != 281474978905454 || res.ClientOrderIndex != 1234 {
			t.Fatalf("result = %+v", res)
		}
	})
	t.Run("filled by modify", func(t *testing.T) {
		v := startVenue(t, venueRoutes{
			sendTx: acceptedSendTx("hash-modify-fill", 0),
			tx:     confirmationTx("hash-modify-fill", 17, TxStatusExecuted, testSeedNonce, modifyFilledEventInfo),
		})
		c := exchangeClient(t, v, nil)
		res, err := c.Modify(context.Background(), ModifyRequest{MarketIndex: testMarketETH, Index: 1234, Price: "1540.00", Size: "0.0200"})
		if err != nil {
			t.Fatalf("Modify: %v", err)
		}
		if res.Status != StatusFilled || res.RemainingSize != "0.0000" {
			t.Fatalf("result = %+v, want filled", res)
		}
	})
	t.Run("modify refused", func(t *testing.T) {
		v := startVenue(t, venueRoutes{
			sendTx: acceptedSendTx("hash-modify-miss", 0),
			tx:     confirmationTx("hash-modify-miss", 17, TxStatusExecuted, testSeedNonce, modifyRefusedEventInfo),
		})
		c := exchangeClient(t, v, nil)
		res, err := c.Modify(context.Background(), ModifyRequest{MarketIndex: testMarketETH, Index: 1234, Price: "1540.00", Size: "0.0200"})
		if err != nil {
			t.Fatalf("Modify returned Go error for a per-item rejection: %v", err)
		}
		if res.Status != StatusRejected || res.Reason != "order already filled" {
			t.Fatalf("result = %+v, want rejected", res)
		}
	})
}

func TestSetLeverageSignsAndSubmitsUpdateLeverage(t *testing.T) {
	v := startVenue(t, venueRoutes{
		sendTx: acceptedSendTx("hash-leverage", 0),
		tx:     confirmationTx("hash-leverage", 20, TxStatusExecuted, testSeedNonce, plainEventInfo),
	})
	c := exchangeClient(t, v, nil)

	res, err := c.SetLeverage(context.Background(), LeverageRequest{MarketIndex: testMarketETH, InitialMarginFraction: 1000, MarginMode: MarginCross})
	if err != nil {
		t.Fatalf("SetLeverage: %v", err)
	}
	sends := v.callsTo("/api/v1/sendTx")
	if len(sends) != 1 || sends[0].Form.Get("tx_type") != "20" {
		t.Fatalf("sendTx calls = %d, tx_type = %q", len(sends), sends[0].Form.Get("tx_type"))
	}
	info := decodedTxInfo(t, sends[0])
	if numberField(t, info, "MarketIndex") != testMarketETH || numberField(t, info, "InitialMarginFraction") != 1000 ||
		numberField(t, info, "MarginMode") != 0 || numberField(t, info, "Nonce") != testSeedNonce {
		t.Fatalf("leverage tx_info = %v", info)
	}
	if res.Status != StatusApplied || res.TxType != 20 {
		t.Fatalf("result = %+v, want applied", res)
	}

	before := len(v.callsTo("/api/v1/sendTx"))
	invalid := []LeverageRequest{
		{MarketIndex: testMarketSub, InitialMarginFraction: 1000, MarginMode: MarginCross},
		{MarketIndex: 9999, InitialMarginFraction: 1000, MarginMode: MarginCross},
		{MarketIndex: testMarketETH, InitialMarginFraction: 0, MarginMode: MarginCross},
		{MarketIndex: testMarketETH, InitialMarginFraction: 10001, MarginMode: MarginCross},
		{MarketIndex: testMarketETH, InitialMarginFraction: 1000, MarginMode: 7},
	}
	for _, req := range invalid {
		if _, err := c.SetLeverage(context.Background(), req); !IsValidation(err) {
			t.Fatalf("SetLeverage(%+v) error = %v, want IsValidation", req, err)
		}
	}
	if len(v.callsTo("/api/v1/sendTx")) != before {
		t.Fatal("invalid leverage requests reached the venue")
	}
}

func TestUpdateMarginScalesUSDCToSixDecimals(t *testing.T) {
	v := startVenue(t, venueRoutes{
		sendTx: acceptedSendTx("hash-margin", 0),
		tx:     confirmationTx("hash-margin", 29, TxStatusExecuted, testSeedNonce, `{"a":3,"ae":""}`),
	})
	c := exchangeClient(t, v, nil)

	res, err := c.UpdateMargin(context.Background(), MarginRequest{MarketIndex: testMarketETH, Amount: "10.5", Direction: MarginAdd})
	if err != nil {
		t.Fatalf("UpdateMargin: %v", err)
	}
	sends := v.callsTo("/api/v1/sendTx")
	if len(sends) != 1 || sends[0].Form.Get("tx_type") != "29" {
		t.Fatalf("sendTx calls = %d, tx_type = %q", len(sends), sends[0].Form.Get("tx_type"))
	}
	info := decodedTxInfo(t, sends[0])
	if numberField(t, info, "MarketIndex") != testMarketETH || numberField(t, info, "USDCAmount") != 10500000 ||
		numberField(t, info, "Direction") != 1 || numberField(t, info, "Nonce") != testSeedNonce {
		t.Fatalf("margin tx_info = %v", info)
	}
	if res.Status != StatusApplied || res.TxType != 29 {
		t.Fatalf("result = %+v, want applied", res)
	}

	before := len(v.callsTo("/api/v1/sendTx"))
	invalid := []MarginRequest{
		{MarketIndex: 9999, Amount: "10", Direction: MarginAdd},
		{MarketIndex: testMarketETH, Amount: "10", Direction: 9},
		{MarketIndex: testMarketETH, Amount: "1.1234567", Direction: MarginAdd},
		{MarketIndex: testMarketETH, Amount: "0", Direction: MarginRemove},
		{MarketIndex: testMarketETH, Amount: "9999999999999", Direction: MarginAdd},
	}
	for _, req := range invalid {
		if _, err := c.UpdateMargin(context.Background(), req); !IsValidation(err) {
			t.Fatalf("UpdateMargin(%+v) error = %v, want IsValidation", req, err)
		}
	}
	if len(v.callsTo("/api/v1/sendTx")) != before {
		t.Fatal("invalid margin requests reached the venue")
	}
}

func TestOrderRequestsValidateBeforeSigning(t *testing.T) {
	v := startVenue(t, venueRoutes{sendTx: acceptedSendTx("never", 0)})
	c := exchangeClient(t, v, nil)

	before := len(v.callsTo("/api/v1/sendTx"))
	cases := []struct {
		name string
		req  OrderRequest
	}{
		{"unknown market", func() OrderRequest { r := ethBuyLimit(1); r.MarketIndex = 9999; return r }()},
		{"bad side", func() OrderRequest { r := ethBuyLimit(1); r.Side = 7; return r }()},
		{"price over-precision", func() OrderRequest { r := ethBuyLimit(1); r.Price = "1531.555"; return r }()},
		{"size over-precision", func() OrderRequest { r := ethBuyLimit(1); r.Size = "0.01001"; return r }()},
		{"trigger over-precision", func() OrderRequest { r := ethBuyLimit(1); r.TriggerPrice = "1531.555"; return r }()},
	}
	for _, tc := range cases {
		if _, err := c.Place(context.Background(), tc.req); !IsValidation(err) {
			t.Fatalf("%s error = %v, want IsValidation", tc.name, err)
		}
	}
	if len(v.callsTo("/api/v1/sendTx")) != before {
		t.Fatal("invalid order reached the venue")
	}
	if next, _ := c.NonceLane().Peek(); next != testSeedNonce {
		t.Fatalf("invalid orders consumed nonces: lane next = %d, want %d", next, testSeedNonce)
	}
	expiredGTTPresentation := ethBuyLimit(1)
	expiredGTTPresentation.OrderExpiry = 0
	if _, err := c.Place(context.Background(), expiredGTTPresentation); !IsValidation(err) {
		t.Fatalf("GTT order without an expiry error = %v, want IsValidation", err)
	}
	if _, err := c.PlaceGrouped(context.Background(), lighter.GroupingOneCancelsTheOther, []OrderRequest{ethBuyLimit(1), ethBuyLimit(2)}); !IsValidation(err) {
		t.Fatalf("non-reduce-only OCO error = %v, want IsValidation", err)
	}
	if next, _ := c.NonceLane().Peek(); next != testSeedNonce {
		t.Fatalf("signer-rejected orders consumed nonces: lane next = %d, want %d", next, testSeedNonce)
	}
	tooMany := make([]OrderRequest, lighter.MaxBatchSize+1)
	for i := range tooMany {
		tooMany[i] = ethBuyLimit(int64(i + 1))
	}
	if _, err := c.PlaceOrders(context.Background(), tooMany); !IsValidation(err) {
		t.Fatalf("oversized batch error = %v, want IsValidation", err)
	}
	if len(v.callsTo("/api/v1/sendTxBatch")) != 0 {
		t.Fatal("oversized batch reached the venue")
	}
}

func TestBatchVenueRefusalReturnsPerItemResults(t *testing.T) {
	v := startVenue(t, venueRoutes{
		sendTxBatch: func(w http.ResponseWriter, _ venueCall) {
			reply(w, http.StatusBadRequest, `{"code":21100,"message":"account not found"}`)
		},
	})
	c := exchangeClient(t, v, nil)
	results, err := c.PlaceOrders(context.Background(), []OrderRequest{ethBuyLimit(1), ethBuyLimit(2)})
	if err != nil {
		t.Fatalf("PlaceOrders returned Go error for a venue refusal: %v", err)
	}
	if len(results) != 2 {
		t.Fatalf("results = %d, want 2", len(results))
	}
	for i, res := range results {
		if res.Status != StatusRejected || res.Code != 21100 || res.Reason != "account not found" {
			t.Fatalf("result[%d] = %+v, want rejected code 21100", i, res)
		}
		if res.Nonce != testSeedNonce+int64(i) {
			t.Fatalf("result[%d] Nonce = %d", i, res.Nonce)
		}
	}
}

func TestUncertainOutcomesReturnUnknownStatusAndIsUncertain(t *testing.T) {
	t.Run("sendTx transport failure", func(t *testing.T) {
		v := startVenue(t, venueRoutes{sendTx: func(w http.ResponseWriter, _ venueCall) { dropConnection(w) }})
		c := exchangeClient(t, v, nil)
		res, err := c.Place(context.Background(), ethBuyLimit(1234))
		if !IsUncertain(err) {
			t.Fatalf("err = %v, want IsUncertain", err)
		}
		if res.Status != StatusUnknown || res.Reason == "" {
			t.Fatalf("result = %+v, want unknown", res)
		}
	})
	t.Run("still pending past the confirm timeout", func(t *testing.T) {
		v := startVenue(t, venueRoutes{
			sendTx: acceptedSendTx("hash-pending", 0),
			tx: func(w http.ResponseWriter, call venueCall) {
				reply(w, http.StatusOK, txResponse(call.Query.Get("value"), 14, TxStatusPending, testSeedNonce, ""))
			},
		})
		c := exchangeClient(t, v, func(cfg *Config) {
			cfg.ConfirmTimeout = 30 * time.Millisecond
			cfg.ConfirmInterval = 10 * time.Millisecond
		})
		res, err := c.Place(context.Background(), ethBuyLimit(1234))
		if !IsUncertain(err) {
			t.Fatalf("err = %v, want IsUncertain", err)
		}
		if res.Status != StatusUnknown || !strings.Contains(res.Reason, "still pending") {
			t.Fatalf("result = %+v, want unknown pending", res)
		}
		if res.TxHash != "hash-pending" {
			t.Fatalf("TxHash = %q, want the accepted hash", res.TxHash)
		}
	})
	t.Run("tx lookup keeps failing", func(t *testing.T) {
		v := startVenue(t, venueRoutes{
			sendTx: acceptedSendTx("hash-unreadable", 0),
			tx: func(w http.ResponseWriter, _ venueCall) {
				reply(w, http.StatusInternalServerError, `{"code":20000,"message":"boom"}`)
			},
		})
		c := exchangeClient(t, v, func(cfg *Config) {
			cfg.ConfirmTimeout = 30 * time.Millisecond
			cfg.ConfirmInterval = 10 * time.Millisecond
		})
		res, err := c.Place(context.Background(), ethBuyLimit(1234))
		if !IsUncertain(err) {
			t.Fatalf("err = %v, want IsUncertain", err)
		}
		if res.Status != StatusUnknown || !strings.Contains(res.Reason, "could not be read") {
			t.Fatalf("result = %+v, want unknown unreadable", res)
		}
		if len(v.callsTo("/api/v1/tx")) < 2 {
			t.Fatal("tx lookup was not retried inside the confirm window")
		}
	})
	t.Run("transaction not yet indexed", func(t *testing.T) {
		v := startVenue(t, venueRoutes{
			sendTx: acceptedSendTx("hash-missing", 0),
			tx: func(w http.ResponseWriter, _ venueCall) {
				reply(w, http.StatusBadRequest, `{"code":21500,"message":"transaction not found"}`)
			},
		})
		c := exchangeClient(t, v, func(cfg *Config) {
			cfg.ConfirmTimeout = 30 * time.Millisecond
			cfg.ConfirmInterval = 10 * time.Millisecond
		})
		res, err := c.Place(context.Background(), ethBuyLimit(1234))
		if !IsUncertain(err) || res.Status != StatusUnknown {
			t.Fatalf("result = %+v, err = %v; want unknown and IsUncertain", res, err)
		}
		if len(v.callsTo("/api/v1/tx")) < 2 {
			t.Fatal("a not-yet-indexed transaction was not retried inside the confirm window")
		}
	})
	t.Run("unknown transaction type", func(t *testing.T) {
		v := startVenue(t, venueRoutes{
			sendTx: acceptedSendTx("hash-unknown-type", 0),
			tx:     confirmationTx("hash-unknown-type", 99, TxStatusExecuted, testSeedNonce, ""),
		})
		c := exchangeClient(t, v, nil)
		res, err := c.Place(context.Background(), ethBuyLimit(1234))
		if !IsUncertain(err) || res.Status != StatusUnknown {
			t.Fatalf("result = %+v, err = %v; want unknown and IsUncertain", res, err)
		}
	})
	t.Run("unknown order status", func(t *testing.T) {
		v := startVenue(t, venueRoutes{
			sendTx: acceptedSendTx("hash-unknown-status", 0),
			tx: confirmationTx("hash-unknown-status", 14, TxStatusExecuted, testSeedNonce,
				`{"m":4095,"to":{"i":1,"u":1234,"a":3,"rs":100,"st":99},"ae":""}`),
		})
		c := exchangeClient(t, v, nil)
		res, err := c.Place(context.Background(), ethBuyLimit(1234))
		if !IsUncertain(err) || res.Status != StatusUnknown {
			t.Fatalf("result = %+v, err = %v; want unknown and IsUncertain", res, err)
		}
	})
	t.Run("event without an order of this account", func(t *testing.T) {
		v := startVenue(t, venueRoutes{
			sendTx: acceptedSendTx("hash-foreign", 0),
			tx: confirmationTx("hash-foreign", 14, TxStatusExecuted, testSeedNonce,
				`{"m":4095,"to":{"i":1,"u":1234,"a":28,"rs":100,"st":2},"ae":""}`),
		})
		c := exchangeClient(t, v, nil)
		res, err := c.Place(context.Background(), ethBuyLimit(1234))
		if !IsUncertain(err) || res.Status != StatusUnknown {
			t.Fatalf("result = %+v, err = %v; want unknown and IsUncertain", res, err)
		}
	})
	t.Run("batch transport failure", func(t *testing.T) {
		v := startVenue(t, venueRoutes{sendTxBatch: func(w http.ResponseWriter, _ venueCall) { dropConnection(w) }})
		c := exchangeClient(t, v, nil)
		results, err := c.PlaceOrders(context.Background(), []OrderRequest{ethBuyLimit(1), ethBuyLimit(2)})
		if !IsUncertain(err) {
			t.Fatalf("err = %v, want IsUncertain", err)
		}
		if len(results) != 2 || results[0].Status != StatusUnknown || results[1].Status != StatusUnknown {
			t.Fatalf("results = %+v, want two unknown items", results)
		}
	})
	t.Run("accepted without a venue tx hash", func(t *testing.T) {
		v := startVenue(t, venueRoutes{
			sendTx: func(w http.ResponseWriter, _ venueCall) {
				reply(w, http.StatusOK, `{"code":200,"tx_hash":"","predicted_execution_time_ms":0}`)
			},
			tx: func(w http.ResponseWriter, call venueCall) {
				reply(w, http.StatusOK, txResponse(call.Query.Get("value"), 14, TxStatusExecuted, testSeedNonce, restingEventInfo))
			},
		})
		c := exchangeClient(t, v, nil)
		res, err := c.Place(context.Background(), ethBuyLimit(1234))
		if err != nil {
			t.Fatalf("Place: %v", err)
		}
		lookups := v.callsTo("/api/v1/tx")
		if len(lookups) != 1 {
			t.Fatalf("tx lookups = %d, want 1", len(lookups))
		}
		if got := lookups[0].Query.Get("value"); got == "" || got != res.TxHash || len(got) != 80 {
			t.Fatalf("confirmation lookup used %q, result TxHash %q; want the signed hash", got, res.TxHash)
		}
		if res.Status != StatusResting {
			t.Fatalf("result = %+v, want resting", res)
		}
	})
}

func TestRateLimitIsAnErrorNotARejection(t *testing.T) {
	t.Run("HTTP 429 on sendTx", func(t *testing.T) {
		v := startVenue(t, venueRoutes{
			sendTx: func(w http.ResponseWriter, _ venueCall) {
				w.Header().Set("Retry-After", "3")
				reply(w, http.StatusTooManyRequests, `{"code":23000,"message":"too many requests"}`)
			},
		})
		c := exchangeClient(t, v, nil)
		res, err := c.Place(context.Background(), ethBuyLimit(1234))
		if err == nil {
			t.Fatalf("Place accepted a rate-limited request: %+v", res)
		}
		if !IsRateLimited(err) {
			t.Fatalf("err = %v, want IsRateLimited", err)
		}
		if IsUncertain(err) {
			t.Fatalf("err = %v: a rate-limited sendTx is not uncertain", err)
		}
		var apiErr *lighter.APIError
		if !errors.As(err, &apiErr) || apiErr.HTTPStatus != http.StatusTooManyRequests || apiErr.RetryAfter != 3*time.Second {
			t.Fatalf("err = %v, want *lighter.APIError with status 429 and Retry-After 3s", err)
		}
		if res.Status != "" {
			t.Fatalf("result = %+v, want no result for a rate-limited request", res)
		}
	})
	t.Run("venue code 23000 in a 200 envelope", func(t *testing.T) {
		v := startVenue(t, venueRoutes{
			sendTx: func(w http.ResponseWriter, _ venueCall) {
				reply(w, http.StatusOK, `{"code":23000,"message":"rate limit exceeded"}`)
			},
		})
		c := exchangeClient(t, v, nil)
		_, err := c.Place(context.Background(), ethBuyLimit(1234))
		if !IsRateLimited(err) {
			t.Fatalf("err = %v, want IsRateLimited", err)
		}
		var apiErr *lighter.APIError
		if !errors.As(err, &apiErr) || apiErr.Code != 23000 {
			t.Fatalf("err = %v, want *lighter.APIError code 23000", err)
		}
	})
	t.Run("HTTP 429 on sendTxBatch", func(t *testing.T) {
		v := startVenue(t, venueRoutes{
			sendTxBatch: func(w http.ResponseWriter, _ venueCall) {
				reply(w, http.StatusTooManyRequests, `{"code":23000,"message":"too many requests"}`)
			},
		})
		c := exchangeClient(t, v, nil)
		results, err := c.PlaceOrders(context.Background(), []OrderRequest{ethBuyLimit(1), ethBuyLimit(2)})
		if !IsRateLimited(err) {
			t.Fatalf("err = %v, want IsRateLimited", err)
		}
		if len(results) != 0 {
			t.Fatalf("results = %+v, want none for a rate-limited batch", results)
		}
	})
}

func TestTxReadsOneTransactionAndSurfacesErrors(t *testing.T) {
	v := startVenue(t, venueRoutes{
		tx: func(w http.ResponseWriter, call venueCall) {
			hash := call.Query.Get("value")
			switch hash {
			case "hash-ok":
				reply(w, http.StatusOK, `{"code":200,"hash":"hash-ok","type":14,"info":"{}","event_info":"`+
					strings.ReplaceAll(restingEventInfo, `"`, `\"`)+`","status":2,"nonce":100,"transaction_time":1798579217230822,"api_key_index":4,"account_index":3,"block_height":46279,"executed_at":1798579217300}`)
			case "hash-http400":
				reply(w, http.StatusBadRequest, `{"code":21500,"message":"transaction not found"}`)
			case "hash-envelope":
				reply(w, http.StatusOK, `{"code":21500,"message":"transaction not found"}`)
			default:
				reply(w, http.StatusOK, `not json`)
			}
		},
	})
	c := exchangeClient(t, v, nil)

	tx, err := c.Tx(context.Background(), "hash-ok")
	if err != nil {
		t.Fatalf("Tx: %v", err)
	}
	if tx.Hash != "hash-ok" || tx.Type != 14 || tx.Status != TxStatusExecuted || tx.Nonce != 100 ||
		tx.TransactionTimeMicros != 1798579217230822 || tx.BlockHeight != 46279 || tx.EventInfo == "" {
		t.Fatalf("tx = %+v", tx)
	}
	lookups := v.callsTo("/api/v1/tx")
	if got := lookups[len(lookups)-1].Query; got.Get("by") != "hash" || got.Get("value") != "hash-ok" {
		t.Fatalf("tx query = %v", got)
	}

	_, err = c.Tx(context.Background(), "hash-http400")
	if !isAPIErrorCode(err, 21500) {
		t.Fatalf("HTTP 400 tx read error = %v, want *lighter.APIError code 21500", err)
	}
	if IsUncertain(err) {
		t.Fatalf("error %v: a venue refusal of the tx read is not uncertain", err)
	}
	if _, err := c.Tx(context.Background(), "hash-envelope"); !isAPIErrorCode(err, 21500) {
		t.Fatalf("200-envelope tx read error = %v, want *lighter.APIError code 21500", err)
	}
	if _, err := c.Tx(context.Background(), "hash-garbage"); !IsUncertain(err) {
		t.Fatalf("unreadable tx body error = %v, want IsUncertain", err)
	}
}

func isAPIErrorCode(err error, code int) bool {
	var apiErr *lighter.APIError
	return errors.As(err, &apiErr) && apiErr.Code == code
}

func TestQuotaChargesSendTxAndTxReadsToTheConfiguredBudget(t *testing.T) {
	budget, err := lighter.NewQuota(lighter.QuotaConfig{Tier: lighter.TierPlus})
	if err != nil {
		t.Fatalf("NewQuota: %v", err)
	}
	v := startVenue(t, venueRoutes{
		sendTx: acceptedSendTx("hash-quota", 0),
		tx:     confirmationTx("hash-quota", 14, TxStatusExecuted, testSeedNonce, restingEventInfo),
	})
	c := exchangeClient(t, v, func(cfg *Config) { cfg.Quota = budget })

	if _, err := c.Place(context.Background(), ethBuyLimit(1234)); err != nil {
		t.Fatalf("Place: %v", err)
	}
	buckets := map[lighter.Bucket]lighter.BucketSnapshot{}
	for _, snapshot := range c.Quota() {
		buckets[snapshot.Name] = snapshot
	}
	if got := buckets[lighter.BucketSendTx].Used; got != lighter.SendTxWeight {
		t.Fatalf("sendTx bucket used = %d, want %d", got, lighter.SendTxWeight)
	}
	wantGeneral := lighter.EndpointWeight("orderBookDetails") + lighter.EndpointWeight("nextNonce") + lighter.EndpointWeight("tx")
	if got := buckets[lighter.BucketGeneral].Used; got != wantGeneral {
		t.Fatalf("general bucket used = %d, want %d", got, wantGeneral)
	}
	if got := buckets[lighter.BucketCancel].Used; got != 0 {
		t.Fatalf("cancel bucket used = %d, want 0", got)
	}
	if tiers := c.Quota(); tiers[0].Tier != lighter.TierPlus {
		t.Fatalf("quota tier = %q, want %q", tiers[0].Tier, lighter.TierPlus)
	}
}

func TestPlaceWithoutASeededLaneSendsNothing(t *testing.T) {
	v := startVenue(t, venueRoutes{sendTx: acceptedSendTx("never", 0)})
	rest, err := lighter.New(lighter.Config{Network: lighter.Testnet, BaseURL: v.URL})
	if err != nil {
		t.Fatalf("lighter.New: %v", err)
	}
	signer, err := lighter.NewSigner(lighter.SignerConfig{
		APIKey:       testAPIKey,
		AccountIndex: testAccountIndex,
		APIKeyIndex:  testAPIKeyIndex,
		ChainID:      testChainID,
	})
	if err != nil {
		t.Fatalf("NewSigner: %v", err)
	}
	account, err := sdkclient.NewTxClient(nil, testAPIKey, testAccountIndex, testAPIKeyIndex, testChainID)
	if err != nil {
		t.Fatalf("NewTxClient: %v", err)
	}
	budget, err := lighter.NewQuota(lighter.QuotaConfig{Tier: lighter.TierStandard})
	if err != nil {
		t.Fatalf("NewQuota: %v", err)
	}
	c := &Client{
		rest:            rest,
		signer:          signer,
		account:         account,
		baseURL:         v.URL,
		http:            http.DefaultClient,
		quota:           budget,
		accountIndex:    testAccountIndex,
		apiKeyIndex:     testAPIKeyIndex,
		chainID:         testChainID,
		markets:         map[int64]Market{testMarketETH: {MarketID: testMarketETH, Symbol: "ETH", MarketType: "perp", PriceDecimals: 2, SizeDecimals: 4}},
		confirmTimeout:  time.Second,
		confirmInterval: time.Millisecond,
	}
	_, err = c.Place(context.Background(), ethBuyLimit(1234))
	if !errors.Is(err, lighter.ErrNonceUnseeded) {
		t.Fatalf("Place error = %v, want ErrNonceUnseeded", err)
	}
	if len(v.calls) != 0 {
		t.Fatalf("unseeded Place sent %d requests: %s", len(v.calls), v.calls[0].Path)
	}
}

func TestSeedNonceReseedsTheLane(t *testing.T) {
	next := testSeedNonce
	v := startVenue(t, venueRoutes{nonce: func(w http.ResponseWriter, _ venueCall) {
		reply(w, http.StatusOK, `{"code":200,"nonce":`+strconv.FormatInt(next, 10)+`}`)
	}})
	c := exchangeClient(t, v, nil)
	next = 500
	if err := c.SeedNonce(context.Background()); err != nil {
		t.Fatalf("SeedNonce: %v", err)
	}
	if got, _ := c.NonceLane().Peek(); got != 500 {
		t.Fatalf("lane next = %d, want 500 after resync", got)
	}
	if got := len(v.callsTo("/api/v1/nextNonce")); got != 2 {
		t.Fatalf("nextNonce called %d times, want 2 (seed at New plus resync)", got)
	}
}

func TestLocalQuotaRefusalHandsOutNoNonce(t *testing.T) {
	budget, err := lighter.NewQuota(lighter.QuotaConfig{Tier: lighter.TierPlus, SendTxPerMinute: 1})
	if err != nil {
		t.Fatalf("NewQuota: %v", err)
	}
	v := startVenue(t, venueRoutes{
		sendTx: acceptedSendTx("hash-quota-wall", 0),
		tx:     confirmationTx("hash-quota-wall", 14, TxStatusExecuted, testSeedNonce, restingEventInfo),
	})
	c := exchangeClient(t, v, func(cfg *Config) { cfg.Quota = budget })

	if _, err := c.Place(context.Background(), ethBuyLimit(1234)); err != nil {
		t.Fatalf("first Place: %v", err)
	}
	if next, _ := c.NonceLane().Peek(); next != testSeedNonce+1 {
		t.Fatalf("lane next = %d after one Place, want %d", next, testSeedNonce+1)
	}
	res, err := c.Place(context.Background(), ethBuyLimit(1235))
	if !IsQuotaExceeded(err) {
		t.Fatalf("second Place error = %v, want IsQuotaExceeded", err)
	}
	if res.Status != "" {
		t.Fatalf("result = %+v, want none for a quota refusal", res)
	}
	if got := len(v.callsTo("/api/v1/sendTx")); got != 1 {
		t.Fatalf("sendTx called %d times, want 1", got)
	}
	if next, _ := c.NonceLane().Peek(); next != testSeedNonce+1 {
		t.Fatalf("a local quota refusal consumed a nonce: lane next = %d, want %d", next, testSeedNonce+1)
	}
}

func TestRateLimitRetryResendsTheSameSignedTransaction(t *testing.T) {
	budget, err := lighter.NewQuota(lighter.QuotaConfig{Tier: lighter.TierPlus})
	if err != nil {
		t.Fatalf("NewQuota: %v", err)
	}
	budget.WithRetry(1, time.Millisecond, time.Millisecond)
	attempts := 0
	v := startVenue(t, venueRoutes{
		sendTx: func(w http.ResponseWriter, _ venueCall) {
			attempts++
			if attempts == 1 {
				reply(w, http.StatusTooManyRequests, `{"code":23000,"message":"too many requests"}`)
				return
			}
			reply(w, http.StatusOK, sendTxAccepted("hash-retry", 0))
		},
		tx: confirmationTx("hash-retry", 14, TxStatusExecuted, testSeedNonce, restingEventInfo),
	})
	c := exchangeClient(t, v, func(cfg *Config) { cfg.Quota = budget })

	res, err := c.Place(context.Background(), ethBuyLimit(1234))
	if err != nil {
		t.Fatalf("Place: %v", err)
	}
	if res.Status != StatusResting || res.TxHash != "hash-retry" {
		t.Fatalf("result = %+v, want resting on hash-retry", res)
	}
	sends := v.callsTo("/api/v1/sendTx")
	if len(sends) != 2 {
		t.Fatalf("sendTx called %d times, want 2 (one rate-limited, one retried)", len(sends))
	}
	if sends[0].Form.Get("tx_info") != sends[1].Form.Get("tx_info") || sends[0].Form.Get("tx_type") != sends[1].Form.Get("tx_type") {
		t.Fatal("the retried request carried a different signed transaction")
	}
	if next, _ := c.NonceLane().Peek(); next != testSeedNonce+1 {
		t.Fatalf("lane next = %d after a retried send, want %d", next, testSeedNonce+1)
	}
}

func TestRateLimitedConfirmationReadIsUncertainAndNotRetried(t *testing.T) {
	v := startVenue(t, venueRoutes{
		sendTx: acceptedSendTx("hash-rl-confirm", 0),
		tx: func(w http.ResponseWriter, _ venueCall) {
			reply(w, http.StatusTooManyRequests, `{"code":23000,"message":"too many requests"}`)
		},
	})
	c := exchangeClient(t, v, func(cfg *Config) {
		cfg.ConfirmTimeout = 2 * time.Second
		cfg.ConfirmInterval = 10 * time.Millisecond
	})
	res, err := c.Place(context.Background(), ethBuyLimit(1234))
	if !IsUncertain(err) {
		t.Fatalf("err = %v, want IsUncertain", err)
	}
	if res.Status != StatusUnknown || !strings.Contains(res.Reason, "rate limited") {
		t.Fatalf("result = %+v, want unknown with a rate-limit reason", res)
	}
	if got := len(v.callsTo("/api/v1/tx")); got != 1 {
		t.Fatalf("tx lookups = %d, want 1: a rate-limited read is not polled again", got)
	}
}

func TestConcurrentPlacesTakeDistinctLaneNonces(t *testing.T) {
	v := startVenue(t, venueRoutes{
		sendTx: func(w http.ResponseWriter, call venueCall) {
			var info struct {
				Nonce int64 `json:"Nonce"`
			}
			if err := json.Unmarshal([]byte(call.Form.Get("tx_info")), &info); err != nil {
				reply(w, http.StatusBadRequest, `{"code":20001,"message":"bad tx_info"}`)
				return
			}
			reply(w, http.StatusOK, sendTxAccepted("hash-"+strconv.FormatInt(info.Nonce, 10), 0))
		},
		tx: func(w http.ResponseWriter, call venueCall) {
			reply(w, http.StatusOK, txResponse(call.Query.Get("value"), 14, TxStatusExecuted, 0, restingEventInfo))
		},
	})
	c := exchangeClient(t, v, nil)

	const places = 8
	var wg sync.WaitGroup
	errs := make(chan error, places)
	for i := 0; i < places; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			if _, err := c.Place(context.Background(), ethBuyLimit(int64(i+1))); err != nil {
				errs <- err
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("Place: %v", err)
	}
	sends := v.callsTo("/api/v1/sendTx")
	if len(sends) != places {
		t.Fatalf("sendTx called %d times, want %d", len(sends), places)
	}
	nonces := make([]int64, 0, places)
	for _, call := range sends {
		var info struct {
			Nonce int64 `json:"Nonce"`
		}
		if err := json.Unmarshal([]byte(call.Form.Get("tx_info")), &info); err != nil {
			t.Fatalf("tx_info is not JSON: %v", err)
		}
		nonces = append(nonces, info.Nonce)
	}
	sort.Slice(nonces, func(i, j int) bool { return nonces[i] < nonces[j] })
	for i, nonce := range nonces {
		if nonce != testSeedNonce+int64(i) {
			t.Fatalf("nonce[%d] = %d, want %d: a nonce was reused or skipped", i, nonce, testSeedNonce+int64(i))
		}
	}
	if next, _ := c.NonceLane().Peek(); next != testSeedNonce+places {
		t.Fatalf("lane next = %d, want %d", next, testSeedNonce+places)
	}
}

func TestConfirmBudgetHonoursPredictedExecutionTime(t *testing.T) {
	t.Run("prediction longer than ConfirmTimeout resolves the accepted transaction", func(t *testing.T) {
		var sentAt time.Time
		var mu sync.Mutex
		v := startVenue(t, venueRoutes{
			sendTx: func(w http.ResponseWriter, _ venueCall) {
				mu.Lock()
				sentAt = time.Now()
				mu.Unlock()
				reply(w, http.StatusOK, sendTxAccepted("hash-predicted", 400))
			},
			tx: func(w http.ResponseWriter, call venueCall) {
				mu.Lock()
				elapsed := time.Since(sentAt)
				mu.Unlock()
				status, info := int64(TxStatusPending), ""
				if elapsed >= 150*time.Millisecond {
					status, info = TxStatusExecuted, restingEventInfo
				}
				reply(w, http.StatusOK, txResponse(call.Query.Get("value"), 14, status, testSeedNonce, info))
			},
		})
		c := exchangeClient(t, v, func(cfg *Config) {
			cfg.ConfirmTimeout = 40 * time.Millisecond
			cfg.ConfirmInterval = 10 * time.Millisecond
		})
		res, err := c.Place(context.Background(), ethBuyLimit(1234))
		if err != nil {
			t.Fatalf("Place returned %v; the venue accepted the transaction and predicted 400ms", err)
		}
		if res.Status != StatusResting {
			t.Fatalf("result = %+v, want resting: the confirmation budget must honour the 400ms prediction", res)
		}
	})
	t.Run("still pending at the predicted budget is uncertain", func(t *testing.T) {
		v := startVenue(t, venueRoutes{
			sendTx: acceptedSendTx("hash-predicted-pending", 250),
			tx: func(w http.ResponseWriter, call venueCall) {
				reply(w, http.StatusOK, txResponse(call.Query.Get("value"), 14, TxStatusPending, testSeedNonce, ""))
			},
		})
		c := exchangeClient(t, v, func(cfg *Config) {
			cfg.ConfirmTimeout = 40 * time.Millisecond
			cfg.ConfirmInterval = 10 * time.Millisecond
		})
		start := time.Now()
		res, err := c.Place(context.Background(), ethBuyLimit(1234))
		elapsed := time.Since(start)
		if !IsUncertain(err) || res.Status != StatusUnknown {
			t.Fatalf("result = %+v, err = %v; want unknown and IsUncertain", res, err)
		}
		if !strings.Contains(res.Reason, "still pending after 250ms") {
			t.Fatalf("reason = %q, want the 250ms predicted budget named", res.Reason)
		}
		if elapsed < 200*time.Millisecond {
			t.Fatalf("confirmation gave up after %v, want the 250ms predicted budget", elapsed)
		}
	})
	t.Run("context cancellation aborts the predicted wait", func(t *testing.T) {
		v := startVenue(t, venueRoutes{
			sendTx: acceptedSendTx("hash-predicted-cancel", 3000),
			tx: func(w http.ResponseWriter, call venueCall) {
				reply(w, http.StatusOK, txResponse(call.Query.Get("value"), 14, TxStatusPending, testSeedNonce, ""))
			},
		})
		c := exchangeClient(t, v, func(cfg *Config) {
			cfg.ConfirmTimeout = 40 * time.Millisecond
			cfg.ConfirmInterval = 10 * time.Millisecond
		})
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
		defer cancel()
		start := time.Now()
		res, err := c.Place(ctx, ethBuyLimit(1234))
		elapsed := time.Since(start)
		if !IsUncertain(err) || res.Status != StatusUnknown || !strings.Contains(res.Reason, "confirmation interrupted") {
			t.Fatalf("result = %+v, err = %v; want unknown and IsUncertain interrupted", res, err)
		}
		if elapsed >= time.Second {
			t.Fatalf("cancelled confirmation ran %v, want an abort inside the 30ms context", elapsed)
		}
		if got := len(v.callsTo("/api/v1/tx")); got != 0 {
			t.Fatalf("tx lookups = %d, want 0: the cancellation arrives before the predicted poll", got)
		}
	})
	t.Run("batch prediction longer than ConfirmTimeout resolves every item", func(t *testing.T) {
		var sentAt time.Time
		var mu sync.Mutex
		v := startVenue(t, venueRoutes{
			sendTxBatch: func(w http.ResponseWriter, _ venueCall) {
				mu.Lock()
				sentAt = time.Now()
				mu.Unlock()
				reply(w, http.StatusOK, sendTxBatchAccepted([]string{"hash-batch-predicted-1", "hash-batch-predicted-2"}, 400))
			},
			tx: func(w http.ResponseWriter, call venueCall) {
				mu.Lock()
				elapsed := time.Since(sentAt)
				mu.Unlock()
				status, info := int64(TxStatusPending), ""
				if elapsed >= 150*time.Millisecond {
					status, info = TxStatusExecuted, restingEventInfo
				}
				reply(w, http.StatusOK, txResponse(call.Query.Get("value"), 14, status, testSeedNonce, info))
			},
		})
		c := exchangeClient(t, v, func(cfg *Config) {
			cfg.ConfirmTimeout = 40 * time.Millisecond
			cfg.ConfirmInterval = 10 * time.Millisecond
		})
		results, err := c.PlaceOrders(context.Background(), []OrderRequest{ethBuyLimit(1), ethBuyLimit(2)})
		if err != nil {
			t.Fatalf("PlaceOrders returned %v; the venue accepted both transactions and predicted 400ms", err)
		}
		for i, res := range results {
			if res.Status != StatusResting {
				t.Fatalf("result[%d] = %+v, want resting: the batch confirmation budget must honour the 400ms prediction", i, res)
			}
		}
	})
}
