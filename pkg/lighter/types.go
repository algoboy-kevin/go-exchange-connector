package lighter

import (
	"math"
	"strconv"
	"strings"

	"github.com/elliottech/lighter-go/types/txtypes"
)

// Chain IDs of the two environments in scope.
const (
	MainnetChainID uint32 = 304
	TestnetChainID uint32 = 300
)

// Side is the order book side of an order.
type Side uint8

const (
	SideBuy  Side = 0
	SideSell Side = 1
)

// OrderType is the venue's order type.
type OrderType uint8

const (
	OrderTypeLimit           OrderType = txtypes.LimitOrder
	OrderTypeMarket          OrderType = txtypes.MarketOrder
	OrderTypeStopLoss        OrderType = txtypes.StopLossOrder
	OrderTypeStopLossLimit   OrderType = txtypes.StopLossLimitOrder
	OrderTypeTakeProfit      OrderType = txtypes.TakeProfitOrder
	OrderTypeTakeProfitLimit OrderType = txtypes.TakeProfitLimitOrder
	OrderTypeTWAP            OrderType = txtypes.TWAPOrder
)

// TimeInForce is the venue's order time-in-force.
type TimeInForce uint8

const (
	TimeInForceImmediateOrCancel TimeInForce = txtypes.ImmediateOrCancel
	TimeInForceGoodTillTime      TimeInForce = txtypes.GoodTillTime
	TimeInForcePostOnly          TimeInForce = txtypes.PostOnly
)

// GroupingType links the orders of one grouped-orders transaction.
type GroupingType uint8

const (
	GroupingOneTriggersTheOther           GroupingType = txtypes.GroupingType_OneTriggersTheOther
	GroupingOneCancelsTheOther            GroupingType = txtypes.GroupingType_OneCancelsTheOther
	GroupingOneTriggersOneCancelsTheOther GroupingType = txtypes.GroupingType_OneTriggersAOneCancelsTheOther
)

// CancelAllTimeInForce selects when a cancel-all executes.
type CancelAllTimeInForce uint8

const (
	CancelAllImmediate      CancelAllTimeInForce = txtypes.ImmediateCancelAll
	CancelAllScheduled      CancelAllTimeInForce = txtypes.ScheduledCancelAll
	CancelAllAbortScheduled CancelAllTimeInForce = txtypes.AbortScheduledCancelAll
)

// Decimals are a market's published price and size decimals (orderBookDetails).
type Decimals struct {
	Price uint8
	Size  uint8
}

// SignedTx is a signed L2 transaction: TxType is sent as tx_type, TxInfo as
// tx_info, and TxHash is the hash that was signed.
type SignedTx struct {
	TxType uint8
	TxInfo string
	TxHash string
	Nonce  int64
}

// ScalePrice scales an exact decimal price string to the venue's integer price
// at the market's price decimals.
func ScalePrice(price string, decimals uint8) (uint32, error) {
	v, err := scaleDecimal(price, decimals, math.MaxUint32)
	if err != nil {
		return 0, err
	}
	return uint32(v), nil
}

// ScaleSize scales an exact decimal base amount to the venue's integer base
// amount at the market's size decimals.
func ScaleSize(size string, decimals uint8) (int64, error) {
	v, err := scaleDecimal(size, decimals, uint64(txtypes.MaxOrderBaseAmount))
	if err != nil {
		return 0, err
	}
	return int64(v), nil
}

func scaleDecimal(s string, decimals uint8, max uint64) (uint64, error) {
	whole, frac, hasDot := strings.Cut(s, ".")
	if whole == "" || (hasDot && frac == "") {
		return 0, invalidf("decimal %q is empty or has an empty part", s)
	}
	if !isDigits(whole) || !isDigits(frac) {
		return 0, invalidf("decimal %q is not a plain unsigned decimal", s)
	}
	if len(frac) > int(decimals) {
		return 0, invalidf("decimal %q has %d fractional digits, more than %d decimals", s, len(frac), decimals)
	}
	digits := whole + frac + strings.Repeat("0", int(decimals)-len(frac))
	v, err := strconv.ParseUint(digits, 10, 64)
	if err != nil || v > max {
		return 0, invalidf("decimal %q is out of range at %d decimals", s, decimals)
	}
	return v, nil
}

func isDigits(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

func scaleOptionalPrice(s string, decimals uint8) (uint32, error) {
	if strings.TrimSpace(s) == "" {
		return 0, nil
	}
	return ScalePrice(s, decimals)
}

func reduceOnlyFlag(v bool) uint8 {
	if v {
		return 1
	}
	return 0
}
