package lighter

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/elliottech/lighter-go/signer"
	"github.com/elliottech/lighter-go/types/txtypes"
	schnorr "github.com/elliottech/poseidon_crypto/signature/schnorr"
	"github.com/ethereum/go-ethereum/accounts"
	"github.com/ethereum/go-ethereum/crypto"
)

var (
	goldenCreateOrderHash   = "1b698416e8c3bce4e0acfbe9eb2a076945c02df02abd05451b66d21924bfc176d819f265c8496878"
	goldenCreateOrderInfo   = `{"AccountIndex":3,"ApiKeyIndex":4,"MarketIndex":0,"ClientOrderIndex":1234,"BaseAmount":100,"Price":310000,"IsAsk":0,"Type":0,"TimeInForce":1,"ReduceOnly":0,"TriggerPrice":0,"OrderExpiry":1798761600000,"ExpiredAt":1798564800000,"Nonce":42,"Sig":"AgcUhO9tosrSukAwPExsTTJbng4An6vfH8eCbrU+ixAimUcWR88WEsu+bemjcw2pnJCVRQt8bsllW6bmva1Mcg==","L2TxAttributes":null}`
	goldenCancelOrderHash   = "b71887210a475b4f4b474b20d8cd0fc7e89635e747b22ed607d6d947ab89fdb9a4d4c5645cf35bdf"
	goldenCancelAllHash     = "9e05b1456c1a62c354fe0eafe18e7863a42fd8a023d7f0c6cc0bc1aa58e6cb9086e41090b241fc93"
	goldenModifyOrderHash   = "56ba63be4a6ea70c371f61f999c7263fe680f1378e64792a74a31b23407349a3d5c00a1090bcf0a7"
	goldenGroupedOrdersHash = "76bf64dc442b01dbbb65fdaf6b5e1e18a6694cf0d6c082573c85c1247244ee9f77cff988e02ed89f"
	goldenGroupedOrdersInfo = `{"AccountIndex":3,"ApiKeyIndex":4,"GroupingType":2,"Orders":[{"MarketIndex":0,"ClientOrderIndex":1234,"BaseAmount":100,"Price":300000,"IsAsk":1,"Type":3,"TimeInForce":0,"ReduceOnly":1,"TriggerPrice":305000,"OrderExpiry":1798761600000},{"MarketIndex":0,"ClientOrderIndex":1235,"BaseAmount":100,"Price":325000,"IsAsk":1,"Type":5,"TimeInForce":0,"ReduceOnly":1,"TriggerPrice":330000,"OrderExpiry":1798761600000}],"ExpiredAt":1798564800000,"Nonce":42,"Sig":"FlFsFtohzTkC4TmPYdgpsqqtSFEjfO7avr97FkpNNZ4GTI4hZtBwdKCEa4iz3Ga1LTHot2WQx1+GiLumqhF6gg==","L2TxAttributes":null}`
)

func asConfigError(err error, target **ConfigError) bool { return errors.As(err, target) }

func validateSchnorr(pub, msgHash, sig []byte) error { return schnorr.Validate(pub, msgHash, sig) }

const (
	testAPIKey       = "0x4c0883a69102937d6231471b5dbb6204fe5129617082792ae468d01a3f362318"
	testSchnorrKey   = "01010101010101010101010101010101010101010101010101010101010101010101010101010101"
	testAccountIndex = int64(3)
	testAPIKeyIndex  = uint8(4)
	testChainID      = uint32(300)
	testNonce        = int64(42)
	testExpiredAt    = int64(1798564800000)
	testOrderExpiry  = int64(1798761600000)
)

var testDecimals = Decimals{Price: 2, Size: 4}

func testSigner(t *testing.T) *Signer {
	t.Helper()
	s, err := NewSigner(SignerConfig{
		APIKey:       testAPIKey,
		AccountIndex: testAccountIndex,
		APIKeyIndex:  testAPIKeyIndex,
		ChainID:      testChainID,
	})
	if err != nil {
		t.Fatalf("NewSigner: %v", err)
	}
	return s
}

func testBuyLimit() OrderRequest {
	return OrderRequest{
		MarketIndex:      0,
		ClientOrderIndex: 1234,
		Side:             SideBuy,
		Type:             OrderTypeLimit,
		TimeInForce:      TimeInForceGoodTillTime,
		Price:            "3100.00",
		Size:             "0.0100",
		OrderExpiry:      testOrderExpiry,
		Decimals:         testDecimals,
	}
}

func testTxOptions() TxOptions {
	return TxOptions{Nonce: testNonce, ExpiredAt: testExpiredAt}
}

func validOCOOrders() []OrderRequest {
	return []OrderRequest{
		{
			MarketIndex:      0,
			ClientOrderIndex: 1234,
			Side:             SideSell,
			Type:             OrderTypeStopLossLimit,
			TimeInForce:      TimeInForceImmediateOrCancel,
			Price:            "3000.00",
			Size:             "0.0100",
			ReduceOnly:       true,
			TriggerPrice:     "3050.00",
			OrderExpiry:      testOrderExpiry,
			Decimals:         testDecimals,
		},
		{
			MarketIndex:      0,
			ClientOrderIndex: 1235,
			Side:             SideSell,
			Type:             OrderTypeTakeProfitLimit,
			TimeInForce:      TimeInForceImmediateOrCancel,
			Price:            "3250.00",
			Size:             "0.0100",
			ReduceOnly:       true,
			TriggerPrice:     "3300.00",
			OrderExpiry:      testOrderExpiry,
			Decimals:         testDecimals,
		},
	}
}

func decodeTxInfo(t *testing.T, txType uint8, raw string) txtypes.TxInfo {
	t.Helper()
	var info txtypes.TxInfo
	switch txType {
	case txtypes.TxTypeL2CreateOrder:
		info = &txtypes.L2CreateOrderTxInfo{}
	case txtypes.TxTypeL2CancelOrder:
		info = &txtypes.L2CancelOrderTxInfo{}
	case txtypes.TxTypeL2CancelAllOrders:
		info = &txtypes.L2CancelAllOrdersTxInfo{}
	case txtypes.TxTypeL2ModifyOrder:
		info = &txtypes.L2ModifyOrderTxInfo{}
	case txtypes.TxTypeL2CreateGroupedOrders:
		info = &txtypes.L2CreateGroupedOrdersTxInfo{}
	default:
		t.Fatalf("unexpected tx type %d", txType)
	}
	if err := json.Unmarshal([]byte(raw), info); err != nil {
		t.Fatalf("decode tx info: %v (raw %s)", err, raw)
	}
	return info
}

func signatureBytes(t *testing.T, raw string) []byte {
	t.Helper()
	var payload struct {
		Sig []byte
	}
	if err := json.Unmarshal([]byte(raw), &payload); err != nil {
		t.Fatalf("decode signature: %v", err)
	}
	return payload.Sig
}

func verifyECDSATx(t *testing.T, privHex string, chainID uint32, tx *SignedTx) {
	t.Helper()
	key, err := crypto.HexToECDSA(strings.TrimPrefix(privHex, "0x"))
	if err != nil {
		t.Fatalf("HexToECDSA: %v", err)
	}
	info := decodeTxInfo(t, tx.TxType, tx.TxInfo)
	msgHash, err := info.Hash(chainID)
	if err != nil {
		t.Fatalf("Hash: %v", err)
	}
	if got := hex.EncodeToString(msgHash); got != tx.TxHash {
		t.Fatalf("TxHash %s is not the hash that was signed (%s)", tx.TxHash, got)
	}
	sig := signatureBytes(t, tx.TxInfo)
	if len(sig) != signer.ECDSASignatureLength {
		t.Fatalf("signature length %d, want %d", len(sig), signer.ECDSASignatureLength)
	}
	if !crypto.VerifySignature(crypto.CompressPubkey(&key.PublicKey), accounts.TextHash(msgHash), sig) {
		t.Fatalf("signature does not verify against the API key over %s", tx.TxHash)
	}
}

func TestSignCreateOrderFixture(t *testing.T) {
	s := testSigner(t)
	tx, err := s.SignCreateOrder(testBuyLimit(), testTxOptions())
	if err != nil {
		t.Fatalf("SignCreateOrder: %v", err)
	}
	if tx.TxType != txtypes.TxTypeL2CreateOrder || tx.Nonce != testNonce {
		t.Fatalf("tx type %d nonce %d, want %d/%d", tx.TxType, tx.Nonce, txtypes.TxTypeL2CreateOrder, testNonce)
	}
	if tx.TxHash != goldenCreateOrderHash {
		t.Errorf("TxHash = %s, want %s", tx.TxHash, goldenCreateOrderHash)
	}
	if tx.TxInfo != goldenCreateOrderInfo {
		t.Errorf("TxInfo = %s, want %s", tx.TxInfo, goldenCreateOrderInfo)
	}
	info := decodeTxInfo(t, tx.TxType, tx.TxInfo).(*txtypes.L2CreateOrderTxInfo)
	if info.Price != 310000 || info.BaseAmount != 100 {
		t.Errorf("scaled price/base = %d/%d, want 310000/100", info.Price, info.BaseAmount)
	}
	if info.AccountIndex != testAccountIndex || info.ApiKeyIndex != testAPIKeyIndex {
		t.Errorf("lane = %d/%d, want %d/%d", info.AccountIndex, info.ApiKeyIndex, testAccountIndex, testAPIKeyIndex)
	}
	if info.MarketIndex != 0 || info.ClientOrderIndex != 1234 || info.IsAsk != 0 ||
		info.Type != txtypes.LimitOrder || info.TimeInForce != txtypes.GoodTillTime ||
		info.ReduceOnly != 0 || info.TriggerPrice != 0 || info.OrderExpiry != testOrderExpiry ||
		info.ExpiredAt != testExpiredAt || info.Nonce != testNonce {
		t.Errorf("order fields drifted: %+v", info)
	}
	if info.L2TxAttributes != nil {
		t.Errorf("attributes = %v, want none", info.L2TxAttributes)
	}
	verifyECDSATx(t, testAPIKey, testChainID, tx)
}

func TestSignCreateOrderFieldsAffectTheSignature(t *testing.T) {
	s := testSigner(t)
	base, err := s.SignCreateOrder(testBuyLimit(), testTxOptions())
	if err != nil {
		t.Fatalf("SignCreateOrder: %v", err)
	}
	cases := []struct {
		name   string
		mutate func(*OrderRequest)
		opts   func(*TxOptions)
	}{
		{"side", func(r *OrderRequest) { r.Side = SideSell }, nil},
		{"time-in-force", func(r *OrderRequest) { r.TimeInForce = TimeInForcePostOnly }, nil},
		{"type", func(r *OrderRequest) {
			r.Type = OrderTypeMarket
			r.TimeInForce = TimeInForceImmediateOrCancel
			r.OrderExpiry = 0
		}, nil},
		{"price", func(r *OrderRequest) { r.Price = "3100.01" }, nil},
		{"size", func(r *OrderRequest) { r.Size = "0.0101" }, nil},
		{"reduce-only", func(r *OrderRequest) { r.ReduceOnly = true }, nil},
		{"trigger", func(r *OrderRequest) {
			r.Type = OrderTypeStopLossLimit
			r.TimeInForce = TimeInForceImmediateOrCancel
			r.TriggerPrice = "3050.00"
		}, nil},
		{"nonce", nil, func(o *TxOptions) { o.Nonce = testNonce + 1 }},
		{"expired-at", nil, func(o *TxOptions) { o.ExpiredAt = testExpiredAt + 1 }},
		{"skip-nonce-attribute", nil, func(o *TxOptions) {
			skip := uint8(1)
			o.Attributes = &TxAttributes{SkipNonce: &skip}
		}},
	}
	for _, tc := range cases {
		req := testBuyLimit()
		opts := testTxOptions()
		if tc.mutate != nil {
			tc.mutate(&req)
		}
		if tc.opts != nil {
			tc.opts(&opts)
		}
		tx, err := s.SignCreateOrder(req, opts)
		if err != nil {
			t.Fatalf("%s: SignCreateOrder: %v", tc.name, err)
		}
		if tx.TxHash == base.TxHash {
			t.Errorf("%s: TxHash unchanged (%s)", tc.name, tx.TxHash)
		}
		if tx.TxInfo == base.TxInfo {
			t.Errorf("%s: TxInfo unchanged", tc.name)
		}
		verifyECDSATx(t, testAPIKey, testChainID, tx)
	}
}

func TestSignCreateOrderMarketAndPostOnly(t *testing.T) {
	s := testSigner(t)
	market := testBuyLimit()
	market.Type = OrderTypeMarket
	market.TimeInForce = TimeInForceImmediateOrCancel
	market.OrderExpiry = 0
	market.ReduceOnly = true
	market.Price = "3000"
	tx, err := s.SignCreateOrder(market, testTxOptions())
	if err != nil {
		t.Fatalf("SignCreateOrder market: %v", err)
	}
	info := decodeTxInfo(t, tx.TxType, tx.TxInfo).(*txtypes.L2CreateOrderTxInfo)
	if info.Type != txtypes.MarketOrder || info.TimeInForce != txtypes.ImmediateOrCancel ||
		info.ReduceOnly != 1 || info.OrderExpiry != 0 || info.Price != 300000 {
		t.Errorf("market order fields: %+v", info)
	}
	verifyECDSATx(t, testAPIKey, testChainID, tx)

	postOnly := testBuyLimit()
	postOnly.TimeInForce = TimeInForcePostOnly
	postOnly.Side = SideSell
	tx, err = s.SignCreateOrder(postOnly, testTxOptions())
	if err != nil {
		t.Fatalf("SignCreateOrder post-only: %v", err)
	}
	info = decodeTxInfo(t, tx.TxType, tx.TxInfo).(*txtypes.L2CreateOrderTxInfo)
	if info.TimeInForce != txtypes.PostOnly || info.IsAsk != 1 {
		t.Errorf("post-only fields: %+v", info)
	}
	verifyECDSATx(t, testAPIKey, testChainID, tx)
}

func TestSignCancelOrderFixture(t *testing.T) {
	s := testSigner(t)
	tx, err := s.SignCancelOrder(CancelOrderRequest{MarketIndex: 0, OrderIndex: 1234}, testTxOptions())
	if err != nil {
		t.Fatalf("SignCancelOrder: %v", err)
	}
	if tx.TxType != txtypes.TxTypeL2CancelOrder {
		t.Fatalf("tx type %d, want %d", tx.TxType, txtypes.TxTypeL2CancelOrder)
	}
	if tx.TxHash != goldenCancelOrderHash {
		t.Errorf("TxHash = %s, want %s", tx.TxHash, goldenCancelOrderHash)
	}
	info := decodeTxInfo(t, tx.TxType, tx.TxInfo).(*txtypes.L2CancelOrderTxInfo)
	if info.MarketIndex != 0 || info.Index != 1234 || info.Nonce != testNonce ||
		info.ExpiredAt != testExpiredAt || info.AccountIndex != testAccountIndex ||
		info.ApiKeyIndex != testAPIKeyIndex {
		t.Errorf("cancel order fields: %+v", info)
	}
	verifyECDSATx(t, testAPIKey, testChainID, tx)
}

func TestSignCancelAllOrdersFixture(t *testing.T) {
	s := testSigner(t)
	tx, err := s.SignCancelAllOrders(CancelAllRequest{TimeInForce: CancelAllImmediate}, testTxOptions())
	if err != nil {
		t.Fatalf("SignCancelAllOrders: %v", err)
	}
	if tx.TxType != txtypes.TxTypeL2CancelAllOrders {
		t.Fatalf("tx type %d, want %d", tx.TxType, txtypes.TxTypeL2CancelAllOrders)
	}
	if tx.TxHash != goldenCancelAllHash {
		t.Errorf("TxHash = %s, want %s", tx.TxHash, goldenCancelAllHash)
	}
	info := decodeTxInfo(t, tx.TxType, tx.TxInfo).(*txtypes.L2CancelAllOrdersTxInfo)
	if info.TimeInForce != txtypes.ImmediateCancelAll || info.Time != 0 || info.Nonce != testNonce {
		t.Errorf("cancel-all fields: %+v", info)
	}
	verifyECDSATx(t, testAPIKey, testChainID, tx)
}

func TestSignCancelAllOrdersWithMarketAttribute(t *testing.T) {
	s := testSigner(t)
	plain, err := s.SignCancelAllOrders(CancelAllRequest{TimeInForce: CancelAllImmediate}, testTxOptions())
	if err != nil {
		t.Fatalf("SignCancelAllOrders: %v", err)
	}
	market := int64(0)
	opts := testTxOptions()
	opts.Attributes = &TxAttributes{CancelAllMarketIndex: &market}
	scoped, err := s.SignCancelAllOrders(CancelAllRequest{TimeInForce: CancelAllImmediate}, opts)
	if err != nil {
		t.Fatalf("SignCancelAllOrders scoped: %v", err)
	}
	if scoped.TxHash == plain.TxHash {
		t.Error("market-scoped cancel-all signed the same hash as a plain cancel-all")
	}
	info := decodeTxInfo(t, scoped.TxType, scoped.TxInfo).(*txtypes.L2CancelAllOrdersTxInfo)
	if got := info.L2TxAttributes[txtypes.AttributeTypeCancelAllMarketIndex]; got != 0 {
		t.Errorf("CancelAllMarketIndex attribute = %d, present %v", got, info.L2TxAttributes != nil)
	}
	verifyECDSATx(t, testAPIKey, testChainID, scoped)

	scheduled, err := s.SignCancelAllOrders(CancelAllRequest{TimeInForce: CancelAllScheduled, Time: testOrderExpiry}, testTxOptions())
	if err != nil {
		t.Fatalf("SignCancelAllOrders scheduled: %v", err)
	}
	scheduledInfo := decodeTxInfo(t, scheduled.TxType, scheduled.TxInfo).(*txtypes.L2CancelAllOrdersTxInfo)
	if scheduledInfo.TimeInForce != txtypes.ScheduledCancelAll || scheduledInfo.Time != testOrderExpiry {
		t.Errorf("scheduled cancel-all fields: %+v", scheduledInfo)
	}
	verifyECDSATx(t, testAPIKey, testChainID, scheduled)
}

func TestSignModifyOrderFixture(t *testing.T) {
	s := testSigner(t)
	tx, err := s.SignModifyOrder(ModifyOrderRequest{
		MarketIndex: 0,
		Index:       1234,
		Price:       "3110.50",
		Size:        "0.0200",
		Decimals:    testDecimals,
	}, testTxOptions())
	if err != nil {
		t.Fatalf("SignModifyOrder: %v", err)
	}
	if tx.TxType != txtypes.TxTypeL2ModifyOrder {
		t.Fatalf("tx type %d, want %d", tx.TxType, txtypes.TxTypeL2ModifyOrder)
	}
	if tx.TxHash != goldenModifyOrderHash {
		t.Errorf("TxHash = %s, want %s", tx.TxHash, goldenModifyOrderHash)
	}
	info := decodeTxInfo(t, tx.TxType, tx.TxInfo).(*txtypes.L2ModifyOrderTxInfo)
	if info.Price != 311050 || info.BaseAmount != 200 || info.Index != 1234 || info.TriggerPrice != 0 {
		t.Errorf("modify order fields: %+v", info)
	}
	verifyECDSATx(t, testAPIKey, testChainID, tx)
}

func TestSignCreateGroupedOrdersFixture(t *testing.T) {
	s := testSigner(t)
	tx, err := s.SignCreateGroupedOrders(GroupingOneCancelsTheOther, validOCOOrders(), testTxOptions())
	if err != nil {
		t.Fatalf("SignCreateGroupedOrders: %v", err)
	}
	if tx.TxType != txtypes.TxTypeL2CreateGroupedOrders {
		t.Fatalf("tx type %d, want %d", tx.TxType, txtypes.TxTypeL2CreateGroupedOrders)
	}
	if tx.TxHash != goldenGroupedOrdersHash {
		t.Errorf("TxHash = %s, want %s", tx.TxHash, goldenGroupedOrdersHash)
	}
	if tx.TxInfo != goldenGroupedOrdersInfo {
		t.Errorf("TxInfo = %s, want %s", tx.TxInfo, goldenGroupedOrdersInfo)
	}
	info := decodeTxInfo(t, tx.TxType, tx.TxInfo).(*txtypes.L2CreateGroupedOrdersTxInfo)
	if info.GroupingType != txtypes.GroupingType_OneCancelsTheOther || len(info.Orders) != 2 {
		t.Fatalf("grouping %d orders %d", info.GroupingType, len(info.Orders))
	}
	if info.Orders[0].Price != 300000 || info.Orders[0].TriggerPrice != 305000 ||
		info.Orders[1].Price != 325000 || info.Orders[1].TriggerPrice != 330000 ||
		info.Orders[1].BaseAmount != 100 || info.Orders[1].ReduceOnly != 1 || info.Orders[1].IsAsk != 1 {
		t.Errorf("grouped order fields: %+v / %+v", info.Orders[0], info.Orders[1])
	}
	verifyECDSATx(t, testAPIKey, testChainID, tx)
}

func TestSignGroupedOrdersCountRejected(t *testing.T) {
	s := testSigner(t)
	one := testBuyLimit()
	if _, err := s.SignCreateGroupedOrders(GroupingOneTriggersTheOther, []OrderRequest{one}, testTxOptions()); !IsValidation(err) {
		t.Errorf("1-order group error = %v, want ValidationError", err)
	}
	four := []OrderRequest{one, one, one, one}
	if _, err := s.SignCreateGroupedOrders(GroupingOneTriggersTheOther, four, testTxOptions()); !IsValidation(err) {
		t.Errorf("4-order group error = %v, want ValidationError", err)
	}
}

func TestSignRequiresExplicitNonce(t *testing.T) {
	s := testSigner(t)
	opts := testTxOptions()
	opts.Nonce = -1
	if _, err := s.SignCreateOrder(testBuyLimit(), opts); !IsValidation(err) {
		t.Errorf("nonce -1 error = %v, want ValidationError", err)
	}
	if _, err := s.SignCancelOrder(CancelOrderRequest{MarketIndex: 0, OrderIndex: 1}, opts); !IsValidation(err) {
		t.Errorf("nonce -1 cancel error = %v, want ValidationError", err)
	}
}

func TestSignAcceptsLegacySchnorrKey(t *testing.T) {
	s, err := NewSigner(SignerConfig{
		APIKey:       testSchnorrKey,
		AccountIndex: testAccountIndex,
		APIKeyIndex:  testAPIKeyIndex,
		ChainID:      testChainID,
	})
	if err != nil {
		t.Fatalf("NewSigner schnorr: %v", err)
	}
	tx, err := s.SignCreateOrder(testBuyLimit(), testTxOptions())
	if err != nil {
		t.Fatalf("SignCreateOrder schnorr: %v", err)
	}
	info := decodeTxInfo(t, tx.TxType, tx.TxInfo).(*txtypes.L2CreateOrderTxInfo)
	msgHash, err := info.Hash(testChainID)
	if err != nil {
		t.Fatalf("Hash: %v", err)
	}
	raw, err := hex.DecodeString(testSchnorrKey)
	if err != nil {
		t.Fatalf("DecodeString: %v", err)
	}
	km, err := signer.NewKeyManager(raw)
	if err != nil {
		t.Fatalf("NewKeyManager: %v", err)
	}
	if len(tx.TxHash) != 80 || tx.TxHash != hex.EncodeToString(msgHash) {
		t.Errorf("TxHash = %s, want %s", tx.TxHash, hex.EncodeToString(msgHash))
	}
	if err := validateSchnorr(km.PubKeyBytes(), msgHash, signatureBytes(t, tx.TxInfo)); err != nil {
		t.Errorf("schnorr signature does not verify: %v", err)
	}
}

func TestSignRejectsInvalidOrderFields(t *testing.T) {
	s := testSigner(t)
	cases := []struct {
		name string
		req  OrderRequest
	}{
		{"side", func() OrderRequest { r := testBuyLimit(); r.Side = 2; return r }()},
		{"price-empty", func() OrderRequest { r := testBuyLimit(); r.Price = ""; return r }()},
		{"price-negative", func() OrderRequest { r := testBuyLimit(); r.Price = "-3100.00"; return r }()},
		{"price-precision", func() OrderRequest { r := testBuyLimit(); r.Price = "3100.001"; return r }()},
		{"price-zero", func() OrderRequest { r := testBuyLimit(); r.Price = "0"; return r }()},
		{"size-empty", func() OrderRequest { r := testBuyLimit(); r.Size = ""; return r }()},
		{"size-zero", func() OrderRequest { r := testBuyLimit(); r.Size = "0.0000"; return r }()},
		{"expiry-missing", func() OrderRequest { r := testBuyLimit(); r.OrderExpiry = 0; return r }()},
		{"time-in-force", func() OrderRequest { r := testBuyLimit(); r.TimeInForce = 9; return r }()},
		{"order-type", func() OrderRequest { r := testBuyLimit(); r.Type = 9; return r }()},
		{"trigger-on-limit", func() OrderRequest { r := testBuyLimit(); r.TriggerPrice = "3000.00"; return r }()},
	}
	for _, tc := range cases {
		_, err := s.SignCreateOrder(tc.req, testTxOptions())
		if err == nil {
			t.Errorf("%s: SignCreateOrder accepted the request", tc.name)
			continue
		}
		if !IsValidation(err) {
			t.Errorf("%s: error %v is not a ValidationError", tc.name, err)
		}
	}
}

func TestScalePriceAndSize(t *testing.T) {
	prices := []struct {
		in       string
		decimals uint8
		want     uint32
	}{
		{"3100.00", 2, 310000},
		{"3100", 2, 310000},
		{"3100.5", 2, 310050},
		{"0.01", 6, 10000},
		{"1", 0, 1},
		{"4294967295", 0, 4294967295},
		{"4294.967295", 6, 4294967295},
		{"000123.4500", 4, 1234500},
	}
	for _, tc := range prices {
		got, err := ScalePrice(tc.in, tc.decimals)
		if err != nil {
			t.Errorf("ScalePrice(%q, %d): %v", tc.in, tc.decimals, err)
			continue
		}
		if got != tc.want {
			t.Errorf("ScalePrice(%q, %d) = %d, want %d", tc.in, tc.decimals, got, tc.want)
		}
	}
	sizes := []struct {
		in       string
		decimals uint8
		want     int64
	}{
		{"0.0100", 4, 100},
		{"0.01", 4, 100},
		{"1", 0, 1},
		{"281.474976710655", 12, 281474976710655},
	}
	for _, tc := range sizes {
		got, err := ScaleSize(tc.in, tc.decimals)
		if err != nil {
			t.Errorf("ScaleSize(%q, %d): %v", tc.in, tc.decimals, err)
			continue
		}
		if got != tc.want {
			t.Errorf("ScaleSize(%q, %d) = %d, want %d", tc.in, tc.decimals, got, tc.want)
		}
	}
	badPrices := []struct {
		in       string
		decimals uint8
	}{
		{"", 2}, {".", 2}, {"3100.", 2}, {".50", 2}, {"-1", 2}, {"+1", 2},
		{"1e3", 2}, {"0x10", 2}, {"3 100", 2}, {"3100.001", 2},
		{"4294967296", 0}, {"999999999999999999999999", 0},
	}
	for _, tc := range badPrices {
		if _, err := ScalePrice(tc.in, tc.decimals); !IsValidation(err) {
			t.Errorf("ScalePrice(%q, %d) error = %v, want ValidationError", tc.in, tc.decimals, err)
		}
	}
	badSizes := []string{"-0.01", "0.00001", "281474976710656", "1.0000e2", "abc", "0.1 "}
	for _, in := range badSizes {
		if _, err := ScaleSize(in, 4); !IsValidation(err) {
			t.Errorf("ScaleSize(%q, 4) error = %v, want ValidationError", in, err)
		}
	}
}

func TestSignerConfigErrors(t *testing.T) {
	cases := []struct {
		name string
		cfg  SignerConfig
	}{
		{"no-chain-id", SignerConfig{APIKey: testAPIKey, AccountIndex: 1, ChainID: 0}},
		{"account-negative", SignerConfig{APIKey: testAPIKey, AccountIndex: -1, ChainID: 300}},
		{"api-key-index", SignerConfig{APIKey: testAPIKey, AccountIndex: 1, APIKeyIndex: 255, ChainID: 300}},
		{"empty-key", SignerConfig{APIKey: "", AccountIndex: 1, ChainID: 300}},
		{"short-key", SignerConfig{APIKey: "0xabcd", AccountIndex: 1, ChainID: 300}},
		{"not-hex", SignerConfig{APIKey: strings.Repeat("zz", 32), AccountIndex: 1, ChainID: 300}},
	}
	for _, tc := range cases {
		_, err := NewSigner(tc.cfg)
		if err == nil {
			t.Errorf("%s: NewSigner accepted the config", tc.name)
			continue
		}
		var cfgErr *ConfigError
		if !asConfigError(err, &cfgErr) {
			t.Errorf("%s: error %v is not a ConfigError", tc.name, err)
		}
	}
}

func TestAuthTokenSignsTheLaneMessage(t *testing.T) {
	s := testSigner(t)
	deadline := time.Unix(1798564800, 0)
	token, err := s.AuthToken(deadline)
	if err != nil {
		t.Fatalf("AuthToken: %v", err)
	}
	parts := strings.Split(token, ":")
	if len(parts) != 4 {
		t.Fatalf("token %q does not have 4 parts", token)
	}
	wantMessage := fmt.Sprintf("1798564800:%d:%d", testAccountIndex, testAPIKeyIndex)
	if got := parts[0] + ":" + parts[1] + ":" + parts[2]; got != wantMessage {
		t.Errorf("token message = %s, want %s", got, wantMessage)
	}
	sig, err := hex.DecodeString(parts[3])
	if err != nil {
		t.Fatalf("token signature is not hex: %v", err)
	}
	key, err := crypto.HexToECDSA(strings.TrimPrefix(testAPIKey, "0x"))
	if err != nil {
		t.Fatalf("HexToECDSA: %v", err)
	}
	if !crypto.VerifySignature(crypto.CompressPubkey(&key.PublicKey), accounts.TextHash([]byte(wantMessage)), sig[:64]) {
		t.Errorf("auth token signature does not verify over %q", wantMessage)
	}
}

func TestAuthTokenDefaultDeadlineIsSevenHours(t *testing.T) {
	s := testSigner(t)
	before := time.Now()
	token, err := s.AuthToken(time.Time{})
	if err != nil {
		t.Fatalf("AuthToken: %v", err)
	}
	parts := strings.Split(token, ":")
	if len(parts) != 4 {
		t.Fatalf("token %q does not have 4 parts", token)
	}
	var unix int64
	if _, err := fmt.Sscanf(parts[0], "%d", &unix); err != nil {
		t.Fatalf("deadline %q: %v", parts[0], err)
	}
	ttl := time.Unix(unix, 0).Sub(before)
	if ttl < 7*time.Hour-time.Minute || ttl > 7*time.Hour+time.Minute {
		t.Errorf("default token lifetime %v, want ~7h", ttl)
	}
}

func TestSignDefaultsExpiryWhenUnset(t *testing.T) {
	s := testSigner(t)
	before := time.Now()
	tx, err := s.SignCreateOrder(testBuyLimit(), TxOptions{Nonce: testNonce})
	if err != nil {
		t.Fatalf("SignCreateOrder: %v", err)
	}
	info := decodeTxInfo(t, tx.TxType, tx.TxInfo).(*txtypes.L2CreateOrderTxInfo)
	expiredAt := time.UnixMilli(info.ExpiredAt)
	if expiredAt.Before(before.Add(9*time.Minute)) || expiredAt.After(before.Add(11*time.Minute)) {
		t.Errorf("default ExpiredAt = %v, want ~10 minutes from now", expiredAt)
	}
	verifyECDSATx(t, testAPIKey, testChainID, tx)
}

func TestConsecutiveSignedTransactionsTakeStrictlyIncrementalLaneNonces(t *testing.T) {
	s := testSigner(t)
	lane := newNonceLane(LaneKey{AccountIndex: testAccountIndex, APIKeyIndex: testAPIKeyIndex})
	if err := lane.Seed(70); err != nil {
		t.Fatalf("Seed: %v", err)
	}
	hashes := make(map[string]int64, 5)
	for want := int64(70); want < 75; want++ {
		nonce, err := lane.Next()
		if err != nil {
			t.Fatalf("Next: %v", err)
		}
		tx, err := s.SignCancelOrder(CancelOrderRequest{MarketIndex: 0, OrderIndex: 1234}, TxOptions{
			Nonce:     nonce,
			ExpiredAt: testExpiredAt,
		})
		if err != nil {
			t.Fatalf("SignCancelOrder: %v", err)
		}
		if tx.Nonce != want {
			t.Fatalf("signed nonce %d, want %d", tx.Nonce, want)
		}
		if prev, dup := hashes[tx.TxHash]; dup {
			t.Fatalf("nonce %d reused the signed hash of nonce %d", want, prev)
		}
		hashes[tx.TxHash] = want
		verifyECDSATx(t, testAPIKey, testChainID, tx)
	}
}
