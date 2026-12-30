// Package lighteradapter adapts the Lighter perpetual execution client to the
// shared contract. The native client keeps the venue's signed transactions,
// market indices and integer scaling; this file only maps names, enums and
// errors.
package lighteradapter

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/algoboy-kevin/go-exchange-connector/pkg/contract"
	"github.com/algoboy-kevin/go-exchange-connector/pkg/lighter"
	"github.com/algoboy-kevin/go-exchange-connector/pkg/lighter/exchange"
	"github.com/elliottech/lighter-go/types/txtypes"
)

const perpMarketType = "perp"

// S5: a Lighter order expiry sits 5 minutes to 30 days ahead; the venue SDK's
// default for a resting order is 28 days.
const defaultOrderExpiry = 28 * 24 * time.Hour

// Adapter implements contract.Trader, BatchLimiter, CancelAller,
// PositionReader, AccountReader, LeverageSetter and AccountTierReader for
// Lighter perps.
type Adapter struct {
	c *exchange.Client

	tierMu  sync.Mutex
	tier    contract.AccountTier
	hasTier bool
}

// New wraps a configured Lighter execution client.
func New(c *exchange.Client) *Adapter { return &Adapter{c: c} }

var (
	_ contract.Trader            = (*Adapter)(nil)
	_ contract.BatchLimiter      = (*Adapter)(nil)
	_ contract.CancelAller       = (*Adapter)(nil)
	_ contract.PositionReader    = (*Adapter)(nil)
	_ contract.AccountReader     = (*Adapter)(nil)
	_ contract.LeverageSetter    = (*Adapter)(nil)
	_ contract.AccountTierReader = (*Adapter)(nil)
)

// MaxPlaceBatch is Lighter's sendTxBatch limit of 50 transactions.
func (*Adapter) MaxPlaceBatch() int { return lighter.MaxBatchSize }

// MaxCancelBatch is Lighter's sendTxBatch limit of 50 transactions.
func (*Adapter) MaxCancelBatch() int { return lighter.MaxBatchSize }

// market resolves a contract symbol to its Lighter perp market. Lighter symbols
// are the venue's own names ("ETH"); spot pairs ("ETH/USDC") are not perp
// markets.
func (a *Adapter) market(symbol string) (exchange.Market, error) {
	if symbol == "" {
		return exchange.Market{}, fmt.Errorf("%w: symbol is empty", contract.ErrInvalid)
	}
	for _, m := range a.c.Markets() {
		if m.Symbol == symbol && m.MarketType == perpMarketType {
			return m, nil
		}
	}
	return exchange.Market{}, fmt.Errorf("%w: unknown Lighter perp market %q", contract.ErrInvalid, symbol)
}

// tifValue maps the contract TIF to Lighter. Post-only is PostOnly; GTC is
// GoodTillTime, Lighter's only resting limit form.
func tifValue(t contract.TIF) (lighter.TimeInForce, error) {
	switch t {
	case contract.GTC:
		return lighter.TimeInForceGoodTillTime, nil
	case contract.IOC:
		return lighter.TimeInForceImmediateOrCancel, nil
	case contract.PostOnly:
		return lighter.TimeInForcePostOnly, nil
	}
	return 0, fmt.Errorf("%w: tif %q", contract.ErrInvalid, t)
}

// clientOrderIndex maps a contract ClientID to Lighter's client order index.
func clientOrderIndex(clientID string) (int64, error) {
	if clientID == "" {
		return 0, nil
	}
	index, err := strconv.ParseInt(clientID, 10, 64)
	if err != nil || index < txtypes.MinClientOrderIndex || index > txtypes.MaxClientOrderIndex {
		return 0, fmt.Errorf("%w: client id %q must be a Lighter client order index in %d..%d",
			contract.ErrInvalid, clientID, txtypes.MinClientOrderIndex, txtypes.MaxClientOrderIndex)
	}
	return index, nil
}

// orderIndex maps a contract OrderID to Lighter's venue order index.
func orderIndex(orderID string) (int64, error) {
	index, err := strconv.ParseInt(orderID, 10, 64)
	if err != nil || index < txtypes.MinOrderIndex || index > txtypes.MaxOrderIndex {
		return 0, fmt.Errorf("%w: order id %q must be a Lighter order index in %d..%d",
			contract.ErrInvalid, orderID, txtypes.MinOrderIndex, txtypes.MaxOrderIndex)
	}
	return index, nil
}

// toOrder builds the native limit order. GTC and post-only rest until an expiry
// the contract has no field for, so the adapter sets S5's 28-day default; IOC
// carries no expiry.
func toOrder(r contract.OrderRequest, m exchange.Market, now time.Time) (exchange.OrderRequest, error) {
	if err := r.Validate(); err != nil {
		return exchange.OrderRequest{}, err
	}
	tif, err := tifValue(r.TIF)
	if err != nil {
		return exchange.OrderRequest{}, err
	}
	clientIndex, err := clientOrderIndex(r.ClientID)
	if err != nil {
		return exchange.OrderRequest{}, err
	}
	side := lighter.SideSell
	if r.Side == contract.Buy {
		side = lighter.SideBuy
	}
	var expiry int64
	if tif != lighter.TimeInForceImmediateOrCancel {
		expiry = now.Add(defaultOrderExpiry).UnixMilli()
	}
	return exchange.OrderRequest{
		MarketIndex:      m.MarketID,
		ClientOrderIndex: clientIndex,
		Side:             side,
		Type:             lighter.OrderTypeLimit,
		TimeInForce:      tif,
		Price:            r.Price,
		Size:             r.Qty,
		ReduceOnly:       r.ReduceOnly,
		OrderExpiry:      expiry,
	}, nil
}

// orderResultFrom maps one native result to a contract order result. A venue
// rejection stays a result; an outcome the native client could not confirm is
// Unknown.
func orderResultFrom(r exchange.Result, req contract.OrderRequest, sent, ack time.Time) contract.OrderResult {
	res := contract.OrderResult{
		ClientID:  req.ClientID,
		FilledQty: r.FilledSize,
		AvgPrice:  r.AvgPrice,
		SentAt:    sent,
		AckAt:     ack,
	}
	if r.OrderIndex != 0 {
		res.OrderID = strconv.FormatInt(r.OrderIndex, 10)
	}
	switch r.Status {
	case exchange.StatusResting:
		res.Status = contract.Resting
	case exchange.StatusFilled:
		res.Status = contract.Filled
	case exchange.StatusRejected:
		res.Status = contract.Rejected
		res.Reason = r.Reason
	default:
		res.Status = contract.Unknown
		res.Reason = r.Reason
		if res.Reason == "" {
			res.Reason = "lighter returned status " + string(r.Status)
		}
	}
	return res
}

// placeResultsFrom maps a batch whose native call failed to confirm: per-item
// native results when the client returned them, otherwise every request is
// Unknown.
func placeResultsFrom(results []exchange.Result, reqs []contract.OrderRequest, err error, sent, ack time.Time) []contract.OrderResult {
	out := make([]contract.OrderResult, len(reqs))
	if len(results) == len(reqs) {
		for i, r := range results {
			out[i] = orderResultFrom(r, reqs[i], sent, ack)
		}
		return out
	}
	for i, r := range reqs {
		out[i] = contract.OrderResult{ClientID: r.ClientID, Status: contract.Unknown, Reason: err.Error(), SentAt: sent, AckAt: ack}
	}
	return out
}

// PlaceOrder places one limit order through sendTx.
func (a *Adapter) PlaceOrder(ctx context.Context, req contract.OrderRequest) (contract.OrderResult, error) {
	market, err := a.market(req.Symbol)
	if err != nil {
		return contract.OrderResult{}, err
	}
	sent := time.Now()
	native, err := toOrder(req, market, sent)
	if err != nil {
		return contract.OrderResult{}, err
	}
	res, err := a.c.Place(ctx, native)
	ack := time.Now()
	if err != nil {
		return placeCallError(err, req, sent, ack)
	}
	return orderResultFrom(res, req, sent, ack), nil
}

// placeCallError maps a failed native place: an unknown outcome is an Unknown
// result wrapping ErrUncertain, a malformed request is ErrInvalid, and anything
// else is a call error.
func placeCallError(err error, req contract.OrderRequest, sent, ack time.Time) (contract.OrderResult, error) {
	if exchange.IsUncertain(err) {
		return contract.OrderResult{ClientID: req.ClientID, Status: contract.Unknown, Reason: err.Error(), SentAt: sent, AckAt: ack},
			fmt.Errorf("%w: %v", contract.ErrUncertain, err)
	}
	if exchange.IsValidation(err) {
		return contract.OrderResult{}, fmt.Errorf("%w: %v", contract.ErrInvalid, err)
	}
	return contract.OrderResult{}, err
}

// PlaceOrders places up to 50 limit orders in one sendTxBatch. Results are in
// request order; a per-item rejection is a Rejected result, not a call error.
func (a *Adapter) PlaceOrders(ctx context.Context, reqs []contract.OrderRequest) ([]contract.OrderResult, error) {
	if err := contract.CheckBatch(len(reqs), lighter.MaxBatchSize); err != nil {
		return nil, err
	}
	sent := time.Now()
	natives := make([]exchange.OrderRequest, len(reqs))
	for i, r := range reqs {
		market, err := a.market(r.Symbol)
		if err != nil {
			return nil, fmt.Errorf("order %d: %w", i, err)
		}
		native, err := toOrder(r, market, sent)
		if err != nil {
			return nil, fmt.Errorf("order %d: %w", i, err)
		}
		natives[i] = native
	}
	results, err := a.c.PlaceOrders(ctx, natives)
	ack := time.Now()
	if err != nil {
		if exchange.IsValidation(err) {
			return nil, fmt.Errorf("%w: %v", contract.ErrInvalid, err)
		}
		if exchange.IsUncertain(err) {
			return placeResultsFrom(results, reqs, err, sent, ack), fmt.Errorf("%w: %v", contract.ErrUncertain, err)
		}
		return nil, err
	}
	if len(results) != len(reqs) {
		return nil, fmt.Errorf("lighter: place returned %d results for %d orders", len(results), len(reqs))
	}
	out := make([]contract.OrderResult, len(reqs))
	for i, r := range results {
		out[i] = orderResultFrom(r, reqs[i], sent, ack)
	}
	return out, nil
}

// cancelIndex maps a contract cancel to Lighter's one index field: OrderID when
// set, otherwise the client order index of ClientID.
func cancelIndex(r contract.CancelRequest) (int64, error) {
	if r.OrderID != "" {
		return orderIndex(r.OrderID)
	}
	return clientOrderIndex(r.ClientID)
}

// cancelResultFrom maps one native cancel result. A venue refusal is a
// not-canceled result with its reason, not a call error.
func cancelResultFrom(r exchange.Result, req contract.CancelRequest) contract.CancelResult {
	res := contract.CancelResult{OrderID: req.OrderID, ClientID: req.ClientID}
	switch r.Status {
	case exchange.StatusCanceled:
		res.Canceled = true
	default:
		res.Reason = r.Reason
		if res.Reason == "" {
			res.Reason = "lighter returned status " + string(r.Status)
		}
	}
	if res.OrderID == "" && r.OrderIndex != 0 {
		res.OrderID = strconv.FormatInt(r.OrderIndex, 10)
	}
	return res
}

// cancelCallError maps a failed native cancel the same way placeCallError maps
// a failed place.
func cancelCallError(err error, req contract.CancelRequest) (contract.CancelResult, error) {
	if exchange.IsUncertain(err) {
		return contract.CancelResult{OrderID: req.OrderID, ClientID: req.ClientID, Reason: err.Error()},
			fmt.Errorf("%w: %v", contract.ErrUncertain, err)
	}
	if exchange.IsValidation(err) {
		return contract.CancelResult{}, fmt.Errorf("%w: %v", contract.ErrInvalid, err)
	}
	return contract.CancelResult{}, err
}

// cancelResultsFrom maps a batch whose native call failed to confirm: per-item
// native results when the client returned them, otherwise every request is
// uncanceled with the call error.
func cancelResultsFrom(results []exchange.Result, reqs []contract.CancelRequest, err error) []contract.CancelResult {
	out := make([]contract.CancelResult, len(reqs))
	if len(results) == len(reqs) {
		for i, r := range results {
			out[i] = cancelResultFrom(r, reqs[i])
		}
		return out
	}
	for i, r := range reqs {
		out[i] = contract.CancelResult{OrderID: r.OrderID, ClientID: r.ClientID, Reason: err.Error()}
	}
	return out
}

// CancelOrder cancels by venue order index (OrderID), or by client order index
// when OrderID is empty.
func (a *Adapter) CancelOrder(ctx context.Context, req contract.CancelRequest) (contract.CancelResult, error) {
	if err := req.Validate(); err != nil {
		return contract.CancelResult{}, err
	}
	market, err := a.market(req.Symbol)
	if err != nil {
		return contract.CancelResult{}, err
	}
	index, err := cancelIndex(req)
	if err != nil {
		return contract.CancelResult{}, err
	}
	res, err := a.c.Cancel(ctx, exchange.CancelRequest{MarketIndex: market.MarketID, OrderIndex: index})
	if err != nil {
		return cancelCallError(err, req)
	}
	return cancelResultFrom(res, req), nil
}

// CancelOrders cancels up to 50 orders in one sendTxBatch. OrderID wins over
// ClientID; Lighter resolves each item's index by its range.
func (a *Adapter) CancelOrders(ctx context.Context, reqs []contract.CancelRequest) ([]contract.CancelResult, error) {
	if err := contract.CheckBatch(len(reqs), lighter.MaxBatchSize); err != nil {
		return nil, err
	}
	natives := make([]exchange.CancelRequest, len(reqs))
	for i, r := range reqs {
		if err := r.Validate(); err != nil {
			return nil, fmt.Errorf("cancel %d: %w", i, err)
		}
		market, err := a.market(r.Symbol)
		if err != nil {
			return nil, fmt.Errorf("cancel %d: %w", i, err)
		}
		index, err := cancelIndex(r)
		if err != nil {
			return nil, fmt.Errorf("cancel %d: %w", i, err)
		}
		natives[i] = exchange.CancelRequest{MarketIndex: market.MarketID, OrderIndex: index}
	}
	results, err := a.c.CancelOrders(ctx, natives)
	if err != nil {
		if exchange.IsValidation(err) {
			return nil, fmt.Errorf("%w: %v", contract.ErrInvalid, err)
		}
		if exchange.IsUncertain(err) {
			return cancelResultsFrom(results, reqs, err), fmt.Errorf("%w: %v", contract.ErrUncertain, err)
		}
		return nil, err
	}
	if len(results) != len(reqs) {
		return nil, fmt.Errorf("lighter: cancel returned %d results for %d orders", len(results), len(reqs))
	}
	out := make([]contract.CancelResult, len(reqs))
	for i, r := range results {
		out[i] = cancelResultFrom(r, reqs[i])
	}
	return out, nil
}

// CancelAll cancels every open order of one perp market through Lighter's
// immediate market-scoped cancel-all.
func (a *Adapter) CancelAll(ctx context.Context, symbol string) error {
	market, err := a.market(symbol)
	if err != nil {
		return err
	}
	res, err := a.c.CancelAll(ctx, exchange.CancelAllRequest{
		TimeInForce: lighter.CancelAllImmediate,
		MarketIndex: &market.MarketID,
	})
	if err != nil {
		return singleCallError("cancel-all", err)
	}
	return resultError("cancel-all", res)
}

// singleCallError maps a failed error-only native call: an unknown outcome
// wraps ErrUncertain, a malformed request wraps ErrInvalid.
func singleCallError(action string, err error) error {
	if exchange.IsUncertain(err) {
		return fmt.Errorf("%w: lighter %s: %v", contract.ErrUncertain, action, err)
	}
	if exchange.IsValidation(err) {
		return fmt.Errorf("%w: lighter %s: %v", contract.ErrInvalid, action, err)
	}
	return err
}

// resultError maps one signed transaction's outcome to an error-only contract
// call: a venue rejection is an error naming its reason, an unconfirmed outcome
// wraps ErrUncertain.
func resultError(action string, r exchange.Result) error {
	switch r.Status {
	case exchange.StatusCanceled, exchange.StatusApplied:
		return nil
	case exchange.StatusRejected:
		return fmt.Errorf("lighter %s rejected: %s", action, r.Reason)
	case exchange.StatusUnknown:
		return fmt.Errorf("%w: lighter %s outcome unknown: %s", contract.ErrUncertain, action, r.Reason)
	}
	return fmt.Errorf("%w: lighter %s returned status %q", contract.ErrUncertain, action, r.Status)
}

// OpenOrders lists the account's resting orders; an empty symbol returns every
// market.
func (a *Adapter) OpenOrders(ctx context.Context, symbol string) ([]contract.Order, error) {
	var marketID *int64
	if symbol != "" {
		market, err := a.market(symbol)
		if err != nil {
			return nil, err
		}
		marketID = &market.MarketID
	}
	rows, err := a.c.AccountActiveOrders(ctx, exchange.AccountActiveOrdersRequest{MarketID: marketID})
	if err != nil {
		return nil, err
	}
	out := make([]contract.Order, 0, len(rows))
	for _, o := range rows {
		out = append(out, a.contractOrder(o))
	}
	return out, nil
}

func (a *Adapter) contractOrder(o exchange.Order) contract.Order {
	symbol := o.MarketSymbol
	if symbol == "" {
		if market, ok := a.c.Market(o.MarketIndex); ok {
			symbol = market.Symbol
		}
	}
	side := contract.Buy
	if o.IsAsk {
		side = contract.Sell
	}
	return contract.Order{
		Symbol:     symbol,
		OrderID:    indexString(o.OrderIndex),
		ClientID:   indexString(o.ClientOrderIndex),
		Side:       side,
		Price:      o.Price,
		Qty:        o.InitialBaseAmount,
		FilledQty:  o.FilledBaseAmount,
		ReduceOnly: o.ReduceOnly,
		Timestamp:  o.Timestamp,
	}
}

func indexString(index int64) string {
	if index == 0 {
		return ""
	}
	return strconv.FormatInt(index, 10)
}

// Positions lists open positions; an empty symbol returns every market. Qty is
// the signed base amount.
func (a *Adapter) Positions(ctx context.Context, symbol string) ([]contract.Position, error) {
	rows, err := a.c.Positions(ctx, symbol)
	if err != nil {
		return nil, err
	}
	out := make([]contract.Position, 0, len(rows))
	for _, p := range rows {
		out = append(out, contract.Position{Symbol: p.Symbol, Qty: p.Qty, EntryPrice: p.EntryPrice})
	}
	return out, nil
}

// Account reads the account snapshot; Equity is the venue's total asset value
// and Available its available balance, both in USDC.
func (a *Adapter) Account(ctx context.Context) (contract.Account, error) {
	acct, err := a.c.Account(ctx)
	if err != nil {
		return contract.Account{}, err
	}
	return contract.Account{
		Currency:  acct.Currency,
		Equity:    acct.Equity,
		Available: acct.Available,
		At:        acct.TransactionTime,
	}, nil
}

// SetLeverage sets one perp market's leverage. Lighter takes the initial margin
// fraction in basis points of 10,000 (1000 is 10x); an empty mode keeps the
// position's current margin mode, or cross when there is no position.
func (a *Adapter) SetLeverage(ctx context.Context, symbol string, leverage int, mode contract.MarginMode) error {
	market, err := a.market(symbol)
	if err != nil {
		return err
	}
	fraction, err := initialMarginFraction(leverage)
	if err != nil {
		return err
	}
	marginMode, err := a.marginMode(ctx, market.MarketID, mode)
	if err != nil {
		return err
	}
	res, err := a.c.SetLeverage(ctx, exchange.LeverageRequest{
		MarketIndex:           market.MarketID,
		InitialMarginFraction: fraction,
		MarginMode:            marginMode,
	})
	if err != nil {
		return singleCallError("set leverage", err)
	}
	return resultError("set leverage", res)
}

// initialMarginFraction converts a leverage multiple to Lighter's basis-point
// fraction of 10,000, rounded to the nearest tick. The fraction is at least 1,
// so the venue's tick caps leverage at 10,000x.
func initialMarginFraction(leverage int) (uint16, error) {
	tick := int(txtypes.MarginFractionTick)
	if leverage < 1 || leverage > tick {
		return 0, fmt.Errorf("%w: leverage %d is outside 1..%d", contract.ErrInvalid, leverage, tick)
	}
	return uint16((tick + leverage/2) / leverage), nil
}

func (a *Adapter) marginMode(ctx context.Context, marketID int64, mode contract.MarginMode) (exchange.MarginMode, error) {
	switch mode {
	case contract.Cross:
		return exchange.MarginCross, nil
	case contract.Isolated:
		return exchange.MarginIsolated, nil
	case "":
	default:
		return 0, fmt.Errorf("%w: margin mode %q", contract.ErrInvalid, mode)
	}
	acct, err := a.c.Account(ctx)
	if err != nil {
		return 0, err
	}
	for _, p := range acct.Positions {
		if p.MarketID == marketID && p.MarginMode == int32(exchange.MarginIsolated) {
			return exchange.MarginIsolated, nil
		}
	}
	return exchange.MarginCross, nil
}
