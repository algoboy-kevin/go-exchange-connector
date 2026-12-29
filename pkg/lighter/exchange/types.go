package exchange

import (
	"encoding/json"
	"strconv"
	"strings"
	"time"

	"github.com/algoboy-kevin/go-exchange-connector/pkg/lighter"
)

// Market is one Lighter market's orderBookDetails entry; its decimals scale
// every integer price and size of that market.
type Market struct {
	MarketID       int64
	Symbol         string
	MarketType     string
	PriceDecimals  uint8
	SizeDecimals   uint8
	MinBaseAmount  string
	MinQuoteAmount string
}

// Status is the venue's outcome of one signed transaction item.
type Status string

const (
	StatusResting  Status = "resting"  // the order is on the book (or waiting for its trigger)
	StatusFilled   Status = "filled"   // the order was filled
	StatusCanceled Status = "canceled" // the cancel or cancel-all executed
	StatusApplied  Status = "applied"  // the leverage or margin update executed
	StatusRejected Status = "rejected" // the venue refused this item; Reason says why
	StatusUnknown  Status = "unknown"  // the outcome could not be confirmed; reconcile by TxHash
)

// Result is the venue's outcome of one signed transaction item. An order that
// filled across several executions is one Result: FilledSize is the summed
// filled base amount, AvgPrice the size-weighted average fill price rounded to
// the market's price tick, RemainingSize the last order state's remainder. A
// per-item rejection is a Result, never a Go error; an outcome that could not
// be confirmed is StatusUnknown with an error wrapping IsUncertain.
type Result struct {
	TxHash           string
	TxType           uint8
	Nonce            int64
	Status           Status
	OrderIndex       int64
	ClientOrderIndex int64
	FilledSize       string
	RemainingSize    string
	AvgPrice         string
	Reason           string
	Code             int
	SentAt           time.Time
	AckAt            time.Time
}

// OrderRequest is one order to place; Price, Size and TriggerPrice are exact
// decimal strings at the decimals of the market.
type OrderRequest struct {
	MarketIndex      int64
	ClientOrderIndex int64
	Side             lighter.Side
	Type             lighter.OrderType
	TimeInForce      lighter.TimeInForce
	Price            string
	Size             string
	ReduceOnly       bool
	TriggerPrice     string
	OrderExpiry      int64
}

// CancelRequest cancels one order by its venue order index or client order index.
type CancelRequest struct {
	MarketIndex int64
	OrderIndex  int64
}

// CancelAllRequest selects what a cancel-all cancels: immediate, scheduled at
// Time (ms since epoch), or an abort of a scheduled cancel-all. A non-nil
// MarketIndex limits the cancel-all to that market.
type CancelAllRequest struct {
	TimeInForce lighter.CancelAllTimeInForce
	Time        int64
	MarketIndex *int64
}

// ModifyRequest replaces the price and size of one resting order.
type ModifyRequest struct {
	MarketIndex  int64
	Index        int64
	Price        string
	Size         string
	TriggerPrice string
}

// MarginMode is the margin mode of a leverage update.
type MarginMode uint8

const (
	MarginCross    MarginMode = 0
	MarginIsolated MarginMode = 1
)

// LeverageRequest sets the initial margin fraction (basis points of 10,000:
// 1000 is 10x) and the margin mode of one perp market.
type LeverageRequest struct {
	MarketIndex           int64
	InitialMarginFraction uint16
	MarginMode            MarginMode
}

// MarginDirection adds to or removes a market's isolated margin.
type MarginDirection uint8

const (
	MarginRemove MarginDirection = 0
	MarginAdd    MarginDirection = 1
)

// MarginRequest adds or removes isolated margin of Amount USDC on one market.
type MarginRequest struct {
	MarketIndex int64
	Amount      string
	Direction   MarginDirection
}

// Transaction status values of GET /api/v1/tx.
const (
	TxStatusFailed       int64 = 0
	TxStatusPending      int64 = 1
	TxStatusExecuted     int64 = 2
	TxStatusPendingFinal int64 = 3
)

// Tx is one transaction as GET /api/v1/tx reports it; TransactionTimeMicros is
// the venue's execution time in Unix microseconds.
type Tx struct {
	Code                  int    `json:"code"`
	Message               string `json:"message"`
	Hash                  string `json:"hash"`
	Type                  uint8  `json:"type"`
	Info                  string `json:"info"`
	EventInfo             string `json:"event_info"`
	Status                int64  `json:"status"`
	TransactionIndex      int64  `json:"transaction_index"`
	L1Address             string `json:"l1_address"`
	AccountIndex          int64  `json:"account_index"`
	Nonce                 int64  `json:"nonce"`
	ExpireAt              int64  `json:"expire_at"`
	BlockHeight           int64  `json:"block_height"`
	QueuedAt              int64  `json:"queued_at"`
	ExecutedAt            int64  `json:"executed_at"`
	SequenceIndex         int64  `json:"sequence_index"`
	ParentHash            string `json:"parent_hash"`
	APIKeyIndex           uint8  `json:"api_key_index"`
	TransactionTimeMicros int64  `json:"transaction_time"`
	CommittedAt           int64  `json:"committed_at"`
	VerifiedAt            int64  `json:"verified_at"`
}

const (
	orderStatusInProgress = 0
	orderStatusPending    = 1
	orderStatusActive     = 2
	orderStatusFilled     = 3
)

// Order status names as the venue's order channel spells them.
var canceledOrderNames = map[uint8]string{
	4:  "canceled",
	5:  "canceled-post-only",
	6:  "canceled-reduce-only",
	7:  "canceled-position-not-allowed",
	8:  "canceled-margin-not-allowed",
	9:  "canceled-too-much-slippage",
	10: "canceled-not-enough-liquidity",
	11: "canceled-self-trade",
	12: "canceled-expired",
	13: "canceled-oco",
	14: "canceled-child",
	15: "canceled-liquidation",
	16: "canceled-invalid-balance",
}

func orderStatusOf(status uint8) (Status, string, bool) {
	switch {
	case status <= orderStatusActive:
		return StatusResting, "", true
	case status == orderStatusFilled:
		return StatusFilled, "", true
	}
	name, ok := canceledOrderNames[status]
	if !ok {
		return "", "", false
	}
	return StatusRejected, name, true
}

type orderEvent struct {
	OrderIndex          int64  `json:"i"`
	ClientOrderIndex    int64  `json:"u"`
	OwnerAccountIndex   int64  `json:"a"`
	RemainingBaseAmount *int64 `json:"rs"`
	Status              uint8  `json:"st"`
}

type tradeEvent struct {
	Price uint32 `json:"p"`
	Size  int64  `json:"s"`
}

type orderExecutionEvent struct {
	MarketID   int64       `json:"m"`
	Trade      *tradeEvent `json:"t"`
	MakerOrder *orderEvent `json:"mo"`
	TakerOrder *orderEvent `json:"to"`
	AppError   string      `json:"ae"`
}

type cancelOrderEvent struct {
	OwnerAccountIndex int64  `json:"a"`
	OrderIndex        int64  `json:"i"`
	ClientOrderIndex  int64  `json:"u"`
	AppError          string `json:"ae"`
}

type modifyOrderEvent struct {
	MarketID int64       `json:"m"`
	OldOrder *orderEvent `json:"oo"`
	NewOrder *orderEvent `json:"no"`
	AppError string      `json:"ae"`
}

func decodeOrderExecutions(eventInfo string) ([]orderExecutionEvent, bool) {
	trimmed := strings.TrimSpace(eventInfo)
	if trimmed == "" {
		return nil, false
	}
	if trimmed[0] == '[' {
		var list []orderExecutionEvent
		if json.Unmarshal([]byte(trimmed), &list) != nil {
			return nil, false
		}
		return list, true
	}
	var one orderExecutionEvent
	if json.Unmarshal([]byte(trimmed), &one) != nil {
		return nil, false
	}
	return []orderExecutionEvent{one}, true
}

// eventAppError reads the venue's application error ("ae") from an event_info
// object or array, empty when the event carries none.
func eventAppError(eventInfo string) string {
	trimmed := strings.TrimSpace(eventInfo)
	if trimmed == "" {
		return ""
	}
	var single struct {
		AppError string `json:"ae"`
	}
	if json.Unmarshal([]byte(trimmed), &single) == nil {
		return single.AppError
	}
	var list []struct {
		AppError string `json:"ae"`
	}
	if json.Unmarshal([]byte(trimmed), &list) == nil {
		for _, item := range list {
			if item.AppError != "" {
				return item.AppError
			}
		}
	}
	return ""
}

func (c *Client) pickOrder(exec orderExecutionEvent) *orderEvent {
	candidates := []*orderEvent{exec.TakerOrder, exec.MakerOrder}
	for _, candidate := range candidates {
		if candidate != nil && candidate.OwnerAccountIndex == c.accountIndex {
			return candidate
		}
	}
	for _, candidate := range candidates {
		if candidate != nil && candidate.OwnerAccountIndex == 0 {
			return candidate
		}
	}
	return nil
}

func orderDecoded(order *orderEvent) bool {
	return order != nil && (order.OrderIndex != 0 || order.ClientOrderIndex != 0)
}

func (c *Client) decimalSize(marketIndex, value int64) string {
	market, ok := c.markets[marketIndex]
	if !ok {
		return ""
	}
	return decimalString(value, market.SizeDecimals)
}

func (c *Client) decimalPrice(marketIndex, value int64) string {
	market, ok := c.markets[marketIndex]
	if !ok {
		return ""
	}
	return decimalString(value, market.PriceDecimals)
}

func decimalString(value int64, decimals uint8) string {
	if decimals == 0 {
		return strconv.FormatInt(value, 10)
	}
	sign := ""
	if value < 0 {
		sign = "-"
		value = -value
	}
	digits := strconv.FormatInt(value, 10)
	if len(digits) <= int(decimals) {
		digits = strings.Repeat("0", int(decimals)-len(digits)+1) + digits
	}
	cut := len(digits) - int(decimals)
	return sign + digits[:cut] + "." + digits[cut:]
}

func scaleDecimal(s string, decimals uint8, max int64) (int64, error) {
	whole, fraction, hasDot := strings.Cut(s, ".")
	if whole == "" || (hasDot && fraction == "") || len(fraction) > int(decimals) || !digitsOnly(whole) || !digitsOnly(fraction) {
		return 0, &lighter.ValidationError{Reason: "decimal " + strconv.Quote(s) + " does not fit " + strconv.Itoa(int(decimals)) + " decimals"}
	}
	padded := whole + fraction + strings.Repeat("0", int(decimals)-len(fraction))
	value, err := strconv.ParseInt(padded, 10, 64)
	if err != nil || value > max {
		return 0, &lighter.ValidationError{Reason: "decimal " + strconv.Quote(s) + " is out of range at " + strconv.Itoa(int(decimals)) + " decimals"}
	}
	return value, nil
}

func digitsOnly(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}
