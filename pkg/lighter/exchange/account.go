package exchange

import (
	"context"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/algoboy-kevin/go-exchange-connector/pkg/lighter"
)

const (
	accountCurrency         = "USDC"
	accountFillsMaxLimit    = 1000
	positionFundingMaxLimit = 100
	maxAccountMarketID      = math.MaxInt16
)

func timeFromMillis(v int64) time.Time {
	if v <= 0 {
		return time.Time{}
	}
	return time.UnixMilli(v)
}

func timeFromSeconds(v int64) time.Time {
	if v <= 0 {
		return time.Time{}
	}
	return time.UnixMilli(v * 1000)
}

func timeFromMicros(v int64) time.Time {
	if v <= 0 {
		return time.Time{}
	}
	return time.UnixMilli(v / 1000)
}

// Position is one market's position as the account read and the account_all
// channel report it: Size is the venue's unsigned decimal string, Sign is -1 or
// 1, and Qty is the signed decimal string (negative for a short). The other
// decimals are the venue's exact strings.
type Position struct {
	MarketID               int64
	Symbol                 string
	Sign                   int32
	Size                   string
	Qty                    string
	EntryPrice             string
	PositionValue          string
	UnrealizedPnl          string
	RealizedPnl            string
	LiquidationPrice       string
	TotalFundingPaidOut    string
	InitialMarginFraction  string
	MarginMode             int32
	MarginSetFlag          int32
	AllocatedMargin        string
	TotalDiscount          string
	OpenOrderCount         int64
	PendingOrderCount      int64
	PositionTiedOrderCount int64
}

// AccountAsset is one spot asset balance of the account; the decimals are the
// venue's exact strings.
type AccountAsset struct {
	Symbol        string
	AssetID       int64
	Balance       string
	LockedBalance string
	MarginBalance string
	MarginMode    string
	Multiplier    string
}

// Account is the GET /api/v1/account snapshot of the client's account. Every
// decimal is the venue's exact string and every timestamp has millisecond
// resolution. Currency, Equity and Available are the snapshot summary: Currency
// is USDC, Equity is total_asset_value (collateral when the venue omits it) and
// Available is available_balance.
type Account struct {
	AccountIndex                      int64
	L1Address                         string
	AccountType                       uint8
	AccountTradingMode                uint8
	Status                            uint8
	Name                              string
	Description                       string
	Collateral                        string
	TotalAssetValue                   string
	CrossAssetValue                   string
	CrossInitialMarginRequirement     string
	CrossMaintenanceMarginRequirement string
	TotalOrderCount                   int64
	TotalIsolatedOrderCount           int64
	PendingOrderCount                 int64
	CancelAllTime                     time.Time
	TransactionTime                   time.Time
	Positions                         []Position
	Assets                            []AccountAsset
	Currency                          string
	Equity                            string
	Available                         string
}

// Order is one Lighter order as accountActiveOrders and the account_all_orders
// channel report it. Decimals are exact strings; Timestamp is the venue's block
// time in milliseconds and TransactionTime its execution time in milliseconds.
type Order struct {
	OrderIndex                  int64
	ClientOrderIndex            int64
	OrderID                     string
	ClientOrderID               string
	MarketIndex                 int64
	MarketSymbol                string
	MarketKind                  string
	OwnerAccountIndex           int64
	InitialBaseAmount           string
	Price                       string
	Nonce                       int64
	RemainingBaseAmount         string
	FilledBaseAmount            string
	FilledQuoteAmount           string
	BaseSize                    int64
	BasePrice                   int64
	IsAsk                       bool
	Side                        string
	Type                        string
	TimeInForce                 string
	ReduceOnly                  bool
	TriggerPrice                string
	OrderExpiry                 int64
	Status                      string
	TriggerStatus               string
	TriggerTime                 int64
	ParentOrderIndex            int64
	ParentOrderID               string
	ToTriggerOrderID0           string
	ToTriggerOrderID1           string
	ToCancelOrderID0            string
	IntegratorFeeCollectorIndex string
	IntegratorTakerFee          string
	IntegratorMakerFee          string
	OrderFlags                  int64
	BlockHeight                 int64
	OrderVersion                int64
	Timestamp                   time.Time
	TransactionTime             time.Time
}

// OrderFill is one fill from GET /api/v1/accountOrderFills: a filled order, a
// deleverage or a market-settlement. Amounts are exact decimal strings and
// Timestamp is the venue's millisecond timestamp.
type OrderFill struct {
	MarketID    int64
	Timestamp   time.Time
	IsAsk       bool
	BaseAmount  string
	QuoteAmount string
	Type        string
	OrderID     string
	TradeID     string
}

// OrderFills is one page of GET /api/v1/accountOrderFills.
type OrderFills struct {
	MarketID   int64
	Fills      []OrderFill
	NextCursor string
}

// PnlEntry is one point of GET /api/v1/pnl. The venue sends numeric literals,
// kept here as exact decimal strings; Timestamp is the venue's Unix-second
// stamp at millisecond resolution.
type PnlEntry struct {
	Timestamp       time.Time
	TradePnl        string
	TradeSpotPnl    string
	Inflow          string
	Outflow         string
	SpotInflow      string
	SpotOutflow     string
	PoolPnl         string
	PoolInflow      string
	PoolOutflow     string
	PoolTotalShares string
	StakingPnl      string
	StakingInflow   string
	StakingOutflow  string
	StakedLit       string
	Volume          string
}

// AccountPnl is the response of GET /api/v1/pnl.
type AccountPnl struct {
	Resolution string
	Entries    []PnlEntry
}

// PositionFunding is one funding payment from GET /api/v1/positionFunding and
// the account channels. Decimals are exact strings and Timestamp is the venue's
// Unix-second stamp at millisecond resolution.
type PositionFunding struct {
	Timestamp    time.Time
	MarketID     int64
	FundingID    int64
	Change       string
	Rate         string
	PositionSize string
	PositionSide string
	Discount     string
}

// PositionFundings is one page of GET /api/v1/positionFunding.
type PositionFundings struct {
	Rows       []PositionFunding
	NextCursor string
}

// AccountActiveOrdersRequest selects active orders from
// GET /api/v1/accountActiveOrders. A nil MarketID returns every market;
// MarketType accepts the venue's "all", "spot", "perp" and "bo" values.
// Authorization overrides the auth token signed from the API key (a read-only
// token works).
type AccountActiveOrdersRequest struct {
	MarketID      *int64
	MarketType    string
	Authorization string
}

// AccountOrderFillsRequest selects fills from GET /api/v1/accountOrderFills.
// Start and End are the venue's seconds-resolution window and Start must be
// before End; Limit is 1..1000 and zero selects 1000. Authorization overrides
// the auth token signed from the API key (a read-only token works).
type AccountOrderFillsRequest struct {
	MarketID      int64
	Start         time.Time
	End           time.Time
	Cursor        string
	Limit         int
	Authorization string
}

// PnlRequest selects the PnL chart from GET /api/v1/pnl. Resolution is "1h" or
// "1d"; Start and End are sent as Unix milliseconds; CountBack is the venue's
// backward-window hint. Authorization, when set, is sent as the Authorization
// header.
type PnlRequest struct {
	Resolution      string
	Start           time.Time
	End             time.Time
	CountBack       int64
	IgnoreTransfers bool
	Authorization   string
}

// PositionFundingRequest selects funding payments from GET /api/v1/positionFunding.
// Side is "all", "long" or "short" (empty leaves the venue default); Start and
// End are sent as Unix milliseconds when set; Limit is 1..100 and zero selects
// 100. Authorization, when set, is sent as the Authorization header.
type PositionFundingRequest struct {
	Side          string
	Start         time.Time
	End           time.Time
	MarketIDs     []int64
	Cursor        string
	Limit         int
	Authorization string
}

type wireAccount struct {
	Code                              int                `json:"code"`
	AccountType                       uint8              `json:"account_type"`
	AccountTradingMode                uint8              `json:"account_trading_mode"`
	Index                             int64              `json:"index"`
	AccountIndex                      int64              `json:"account_index"`
	L1Address                         string             `json:"l1_address"`
	CancelAllTime                     int64              `json:"cancel_all_time"`
	TotalOrderCount                   int64              `json:"total_order_count"`
	TotalIsolatedOrderCount           int64              `json:"total_isolated_order_count"`
	PendingOrderCount                 int64              `json:"pending_order_count"`
	AvailableBalance                  lighter.Decimal    `json:"available_balance"`
	Status                            uint8              `json:"status"`
	Collateral                        lighter.Decimal    `json:"collateral"`
	Name                              string             `json:"name"`
	Description                       string             `json:"description"`
	Positions                         []wirePosition     `json:"positions"`
	Assets                            []wireAccountAsset `json:"assets"`
	TotalAssetValue                   lighter.Decimal    `json:"total_asset_value"`
	CrossAssetValue                   lighter.Decimal    `json:"cross_asset_value"`
	CrossInitialMarginRequirement     lighter.Decimal    `json:"cross_initial_margin_requirement"`
	CrossMaintenanceMarginRequirement lighter.Decimal    `json:"cross_maintenance_margin_requirement"`
	TransactionTime                   int64              `json:"transaction_time"`
}

type wireDetailedAccounts struct {
	Code       int           `json:"code"`
	Message    string        `json:"message"`
	Total      int64         `json:"total"`
	Accounts   []wireAccount `json:"accounts"`
	NextCursor string        `json:"next_cursor"`
}

func (w wireDetailedAccounts) account(index int64) (wireAccount, bool) {
	for _, account := range w.Accounts {
		if account.Index == index || (account.Index == 0 && account.AccountIndex == index) {
			return account, true
		}
	}
	return wireAccount{}, false
}

type wirePosition struct {
	MarketID               int64           `json:"market_id"`
	Symbol                 string          `json:"symbol"`
	InitialMarginFraction  lighter.Decimal `json:"initial_margin_fraction"`
	OpenOrderCount         int64           `json:"open_order_count"`
	PendingOrderCount      int64           `json:"pending_order_count"`
	PositionTiedOrderCount int64           `json:"position_tied_order_count"`
	Sign                   int32           `json:"sign"`
	Position               lighter.Decimal `json:"position"`
	AvgEntryPrice          lighter.Decimal `json:"avg_entry_price"`
	PositionValue          lighter.Decimal `json:"position_value"`
	UnrealizedPnl          lighter.Decimal `json:"unrealized_pnl"`
	RealizedPnl            lighter.Decimal `json:"realized_pnl"`
	LiquidationPrice       lighter.Decimal `json:"liquidation_price"`
	TotalFundingPaidOut    lighter.Decimal `json:"total_funding_paid_out"`
	MarginMode             int32           `json:"margin_mode"`
	MarginSetFlag          int32           `json:"margin_set_flag"`
	AllocatedMargin        lighter.Decimal `json:"allocated_margin"`
	TotalDiscount          lighter.Decimal `json:"total_discount"`
}

func (w wirePosition) typed() Position {
	size := string(w.Position)
	return Position{
		MarketID:               w.MarketID,
		Symbol:                 w.Symbol,
		Sign:                   w.Sign,
		Size:                   size,
		Qty:                    signedQty(size, w.Sign),
		EntryPrice:             string(w.AvgEntryPrice),
		PositionValue:          string(w.PositionValue),
		UnrealizedPnl:          string(w.UnrealizedPnl),
		RealizedPnl:            string(w.RealizedPnl),
		LiquidationPrice:       string(w.LiquidationPrice),
		TotalFundingPaidOut:    string(w.TotalFundingPaidOut),
		InitialMarginFraction:  string(w.InitialMarginFraction),
		MarginMode:             w.MarginMode,
		MarginSetFlag:          w.MarginSetFlag,
		AllocatedMargin:        string(w.AllocatedMargin),
		TotalDiscount:          string(w.TotalDiscount),
		OpenOrderCount:         w.OpenOrderCount,
		PendingOrderCount:      w.PendingOrderCount,
		PositionTiedOrderCount: w.PositionTiedOrderCount,
	}
}

type wireAccountAsset struct {
	Symbol        string          `json:"symbol"`
	AssetID       int64           `json:"asset_id"`
	Balance       lighter.Decimal `json:"balance"`
	LockedBalance lighter.Decimal `json:"locked_balance"`
	MarginBalance lighter.Decimal `json:"margin_balance"`
	MarginMode    string          `json:"margin_mode"`
	Multiplier    lighter.Decimal `json:"multiplier"`
}

func (w wireAccountAsset) typed() AccountAsset {
	return AccountAsset{
		Symbol:        w.Symbol,
		AssetID:       w.AssetID,
		Balance:       string(w.Balance),
		LockedBalance: string(w.LockedBalance),
		MarginBalance: string(w.MarginBalance),
		MarginMode:    w.MarginMode,
		Multiplier:    string(w.Multiplier),
	}
}

func (w wireAccount) typed() Account {
	totalAssetValue := string(w.TotalAssetValue)
	equity := totalAssetValue
	if equity == "" {
		equity = string(w.Collateral)
	}
	account := Account{
		AccountIndex:                      w.Index,
		L1Address:                         w.L1Address,
		AccountType:                       w.AccountType,
		AccountTradingMode:                w.AccountTradingMode,
		Status:                            w.Status,
		Name:                              w.Name,
		Description:                       w.Description,
		Collateral:                        string(w.Collateral),
		TotalAssetValue:                   totalAssetValue,
		CrossAssetValue:                   string(w.CrossAssetValue),
		CrossInitialMarginRequirement:     string(w.CrossInitialMarginRequirement),
		CrossMaintenanceMarginRequirement: string(w.CrossMaintenanceMarginRequirement),
		TotalOrderCount:                   w.TotalOrderCount,
		TotalIsolatedOrderCount:           w.TotalIsolatedOrderCount,
		PendingOrderCount:                 w.PendingOrderCount,
		CancelAllTime:                     timeFromSeconds(w.CancelAllTime),
		TransactionTime:                   timeFromMicros(w.TransactionTime),
		Currency:                          accountCurrency,
		Equity:                            equity,
		Available:                         string(w.AvailableBalance),
	}
	if account.AccountIndex == 0 {
		account.AccountIndex = w.AccountIndex
	}
	for _, position := range w.Positions {
		account.Positions = append(account.Positions, position.typed())
	}
	for _, asset := range w.Assets {
		account.Assets = append(account.Assets, asset.typed())
	}
	return account
}

type wireOrder struct {
	OrderIndex                  int64           `json:"order_index"`
	ClientOrderIndex            int64           `json:"client_order_index"`
	OrderID                     string          `json:"order_id"`
	ClientOrderID               string          `json:"client_order_id"`
	MarketIndex                 int64           `json:"market_index"`
	MarketSymbol                string          `json:"market_symbol"`
	MarketKind                  string          `json:"market_kind"`
	OwnerAccountIndex           int64           `json:"owner_account_index"`
	InitialBaseAmount           lighter.Decimal `json:"initial_base_amount"`
	Price                       lighter.Decimal `json:"price"`
	Nonce                       int64           `json:"nonce"`
	RemainingBaseAmount         lighter.Decimal `json:"remaining_base_amount"`
	IsAsk                       bool            `json:"is_ask"`
	BaseSize                    int64           `json:"base_size"`
	BasePrice                   int64           `json:"base_price"`
	FilledBaseAmount            lighter.Decimal `json:"filled_base_amount"`
	FilledQuoteAmount           lighter.Decimal `json:"filled_quote_amount"`
	Side                        string          `json:"side"`
	Type                        string          `json:"type"`
	TimeInForce                 string          `json:"time_in_force"`
	ReduceOnly                  bool            `json:"reduce_only"`
	TriggerPrice                lighter.Decimal `json:"trigger_price"`
	OrderExpiry                 int64           `json:"order_expiry"`
	Status                      string          `json:"status"`
	TriggerStatus               string          `json:"trigger_status"`
	TriggerTime                 int64           `json:"trigger_time"`
	ParentOrderIndex            int64           `json:"parent_order_index"`
	ParentOrderID               string          `json:"parent_order_id"`
	ToTriggerOrderID0           string          `json:"to_trigger_order_id_0"`
	ToTriggerOrderID1           string          `json:"to_trigger_order_id_1"`
	ToCancelOrderID0            string          `json:"to_cancel_order_id_0"`
	IntegratorFeeCollectorIndex string          `json:"integrator_fee_collector_index"`
	IntegratorTakerFee          lighter.Decimal `json:"integrator_taker_fee"`
	IntegratorMakerFee          lighter.Decimal `json:"integrator_maker_fee"`
	OrderFlags                  int64           `json:"order_flags"`
	BlockHeight                 int64           `json:"block_height"`
	Timestamp                   int64           `json:"timestamp"`
	TransactionTime             int64           `json:"transaction_time"`
	OrderVersion                int64           `json:"order_version"`
}

func (w wireOrder) typed() Order {
	return Order{
		OrderIndex:                  w.OrderIndex,
		ClientOrderIndex:            w.ClientOrderIndex,
		OrderID:                     w.OrderID,
		ClientOrderID:               w.ClientOrderID,
		MarketIndex:                 w.MarketIndex,
		MarketSymbol:                w.MarketSymbol,
		MarketKind:                  w.MarketKind,
		OwnerAccountIndex:           w.OwnerAccountIndex,
		InitialBaseAmount:           string(w.InitialBaseAmount),
		Price:                       string(w.Price),
		Nonce:                       w.Nonce,
		RemainingBaseAmount:         string(w.RemainingBaseAmount),
		FilledBaseAmount:            string(w.FilledBaseAmount),
		FilledQuoteAmount:           string(w.FilledQuoteAmount),
		BaseSize:                    w.BaseSize,
		BasePrice:                   w.BasePrice,
		IsAsk:                       w.IsAsk,
		Side:                        w.Side,
		Type:                        w.Type,
		TimeInForce:                 w.TimeInForce,
		ReduceOnly:                  w.ReduceOnly,
		TriggerPrice:                string(w.TriggerPrice),
		OrderExpiry:                 w.OrderExpiry,
		Status:                      w.Status,
		TriggerStatus:               w.TriggerStatus,
		TriggerTime:                 w.TriggerTime,
		ParentOrderIndex:            w.ParentOrderIndex,
		ParentOrderID:               w.ParentOrderID,
		ToTriggerOrderID0:           w.ToTriggerOrderID0,
		ToTriggerOrderID1:           w.ToTriggerOrderID1,
		ToCancelOrderID0:            w.ToCancelOrderID0,
		IntegratorFeeCollectorIndex: w.IntegratorFeeCollectorIndex,
		IntegratorTakerFee:          string(w.IntegratorTakerFee),
		IntegratorMakerFee:          string(w.IntegratorMakerFee),
		OrderFlags:                  w.OrderFlags,
		BlockHeight:                 w.BlockHeight,
		OrderVersion:                w.OrderVersion,
		Timestamp:                   timeFromSeconds(w.Timestamp),
		TransactionTime:             timeFromMicros(w.TransactionTime),
	}
}

type wireOrdersResponse struct {
	Code       int         `json:"code"`
	Message    string      `json:"message"`
	Orders     []wireOrder `json:"orders"`
	NextCursor string      `json:"next_cursor"`
}

type wireOrderFill struct {
	MarketID    int64           `json:"market_id"`
	Timestamp   int64           `json:"timestamp"`
	IsAsk       bool            `json:"is_ask"`
	BaseAmount  lighter.Decimal `json:"base_amount"`
	QuoteAmount lighter.Decimal `json:"quote_amount"`
	Type        string          `json:"type"`
	OrderID     string          `json:"order_id"`
	TradeID     string          `json:"trade_id"`
}

func (w wireOrderFill) typed() OrderFill {
	return OrderFill{
		MarketID:    w.MarketID,
		Timestamp:   timeFromMillis(w.Timestamp),
		IsAsk:       w.IsAsk,
		BaseAmount:  string(w.BaseAmount),
		QuoteAmount: string(w.QuoteAmount),
		Type:        w.Type,
		OrderID:     w.OrderID,
		TradeID:     w.TradeID,
	}
}

type wireOrderFillsResponse struct {
	Code       int             `json:"code"`
	Message    string          `json:"message"`
	NextCursor string          `json:"next_cursor"`
	MarketID   int64           `json:"market_id"`
	Fills      []wireOrderFill `json:"fills"`
}

type wirePnlEntry struct {
	Timestamp       int64           `json:"timestamp"`
	TradePnl        lighter.Decimal `json:"trade_pnl"`
	TradeSpotPnl    lighter.Decimal `json:"trade_spot_pnl"`
	Inflow          lighter.Decimal `json:"inflow"`
	Outflow         lighter.Decimal `json:"outflow"`
	SpotInflow      lighter.Decimal `json:"spot_inflow"`
	SpotOutflow     lighter.Decimal `json:"spot_outflow"`
	PoolPnl         lighter.Decimal `json:"pool_pnl"`
	PoolInflow      lighter.Decimal `json:"pool_inflow"`
	PoolOutflow     lighter.Decimal `json:"pool_outflow"`
	PoolTotalShares lighter.Decimal `json:"pool_total_shares"`
	StakingPnl      lighter.Decimal `json:"staking_pnl"`
	StakingInflow   lighter.Decimal `json:"staking_inflow"`
	StakingOutflow  lighter.Decimal `json:"staking_outflow"`
	StakedLit       lighter.Decimal `json:"staked_lit"`
	Volume          lighter.Decimal `json:"volume"`
}

func (w wirePnlEntry) typed() PnlEntry {
	return PnlEntry{
		Timestamp:       timeFromSeconds(w.Timestamp),
		TradePnl:        string(w.TradePnl),
		TradeSpotPnl:    string(w.TradeSpotPnl),
		Inflow:          string(w.Inflow),
		Outflow:         string(w.Outflow),
		SpotInflow:      string(w.SpotInflow),
		SpotOutflow:     string(w.SpotOutflow),
		PoolPnl:         string(w.PoolPnl),
		PoolInflow:      string(w.PoolInflow),
		PoolOutflow:     string(w.PoolOutflow),
		PoolTotalShares: string(w.PoolTotalShares),
		StakingPnl:      string(w.StakingPnl),
		StakingInflow:   string(w.StakingInflow),
		StakingOutflow:  string(w.StakingOutflow),
		StakedLit:       string(w.StakedLit),
		Volume:          string(w.Volume),
	}
}

type wireAccountPnl struct {
	Code       int            `json:"code"`
	Message    string         `json:"message"`
	Resolution string         `json:"resolution"`
	Pnl        []wirePnlEntry `json:"pnl"`
}

type wirePositionFunding struct {
	Timestamp    int64           `json:"timestamp"`
	MarketID     int64           `json:"market_id"`
	FundingID    int64           `json:"funding_id"`
	Change       lighter.Decimal `json:"change"`
	Discount     lighter.Decimal `json:"discount"`
	Rate         lighter.Decimal `json:"rate"`
	PositionSize lighter.Decimal `json:"position_size"`
	PositionSide string          `json:"position_side"`
}

func (w wirePositionFunding) typed() PositionFunding {
	return PositionFunding{
		Timestamp:    timeFromSeconds(w.Timestamp),
		MarketID:     w.MarketID,
		FundingID:    w.FundingID,
		Change:       string(w.Change),
		Rate:         string(w.Rate),
		PositionSize: string(w.PositionSize),
		PositionSide: w.PositionSide,
		Discount:     string(w.Discount),
	}
}

type wirePositionFundingsResponse struct {
	Code             int                   `json:"code"`
	Message          string                `json:"message"`
	PositionFundings []wirePositionFunding `json:"position_fundings"`
	NextCursor       string                `json:"next_cursor"`
}

// Account reads the client account's snapshot from GET /api/v1/account.
func (c *Client) Account(ctx context.Context) (Account, error) {
	query := url.Values{}
	query.Set("by", "index")
	query.Set("value", strconv.FormatInt(c.accountIndex, 10))
	var out wireDetailedAccounts
	err := c.quota.Do(ctx, lighter.Action{Endpoint: "account"}, func(ctx context.Context) error {
		var attempt wireDetailedAccounts
		if err := c.getAccountRead(ctx, "/account", query, "", &attempt); err != nil {
			return err
		}
		out = attempt
		return nil
	})
	if err != nil {
		return Account{}, err
	}
	if out.Code != venueOK {
		return Account{}, &lighter.APIError{HTTPStatus: http.StatusOK, Code: out.Code, Msg: out.Message}
	}
	account, ok := out.account(c.accountIndex)
	if !ok {
		return Account{}, fmt.Errorf("lighter: account %d missing from the account response", c.accountIndex)
	}
	return account.typed(), nil
}

// Positions returns the client account's open positions with a non-zero size;
// symbol filters to one market when non-empty.
func (c *Client) Positions(ctx context.Context, symbol string) ([]Position, error) {
	account, err := c.Account(ctx)
	if err != nil {
		return nil, err
	}
	positions := make([]Position, 0, len(account.Positions))
	for _, position := range account.Positions {
		if isZeroDecimal(position.Size) {
			continue
		}
		if symbol != "" && position.Symbol != symbol {
			continue
		}
		positions = append(positions, position)
	}
	return positions, nil
}

// AccountActiveOrders reads the client account's resting orders from
// GET /api/v1/accountActiveOrders.
func (c *Client) AccountActiveOrders(ctx context.Context, req AccountActiveOrdersRequest) ([]Order, error) {
	query, err := req.query(c.accountIndex)
	if err != nil {
		return nil, err
	}
	authorization, err := c.accountAuthorization(req.Authorization)
	if err != nil {
		return nil, err
	}
	var out wireOrdersResponse
	err = c.quota.Do(ctx, lighter.Action{Endpoint: "accountActiveOrders"}, func(ctx context.Context) error {
		var attempt wireOrdersResponse
		if err := c.getAccountRead(ctx, "/accountActiveOrders", query, authorization, &attempt); err != nil {
			return err
		}
		out = attempt
		return nil
	})
	if err != nil {
		return nil, err
	}
	if out.Code != venueOK {
		return nil, &lighter.APIError{HTTPStatus: http.StatusOK, Code: out.Code, Msg: out.Message}
	}
	orders := make([]Order, 0, len(out.Orders))
	for _, order := range out.Orders {
		orders = append(orders, order.typed())
	}
	return orders, nil
}

func (r AccountActiveOrdersRequest) query(accountIndex int64) (url.Values, error) {
	query := url.Values{}
	query.Set("account_index", strconv.FormatInt(accountIndex, 10))
	if r.MarketID != nil {
		if err := validateAccountMarketID(*r.MarketID); err != nil {
			return nil, err
		}
		query.Set("market_id", strconv.FormatInt(*r.MarketID, 10))
	}
	if err := validateMarketTypes(r.MarketType); err != nil {
		return nil, err
	}
	if r.MarketType != "" {
		query.Set("market_type", r.MarketType)
	}
	return query, nil
}

// AccountOrderFills reads the client account's fills of one market from
// GET /api/v1/accountOrderFills, newest first.
func (c *Client) AccountOrderFills(ctx context.Context, req AccountOrderFillsRequest) (OrderFills, error) {
	query, err := req.query(c.accountIndex)
	if err != nil {
		return OrderFills{}, err
	}
	authorization, err := c.accountAuthorization(req.Authorization)
	if err != nil {
		return OrderFills{}, err
	}
	var out wireOrderFillsResponse
	err = c.quota.Do(ctx, lighter.Action{Endpoint: "accountOrderFills"}, func(ctx context.Context) error {
		var attempt wireOrderFillsResponse
		if err := c.getAccountRead(ctx, "/accountOrderFills", query, authorization, &attempt); err != nil {
			return err
		}
		out = attempt
		return nil
	})
	if err != nil {
		return OrderFills{}, err
	}
	if out.Code != venueOK {
		return OrderFills{}, &lighter.APIError{HTTPStatus: http.StatusOK, Code: out.Code, Msg: out.Message}
	}
	fills := make([]OrderFill, 0, len(out.Fills))
	for _, fill := range out.Fills {
		fills = append(fills, fill.typed())
	}
	return OrderFills{MarketID: out.MarketID, Fills: fills, NextCursor: out.NextCursor}, nil
}

func (r AccountOrderFillsRequest) query(accountIndex int64) (url.Values, error) {
	if err := validateAccountMarketID(r.MarketID); err != nil {
		return nil, err
	}
	if r.Start.IsZero() || r.End.IsZero() {
		return nil, invalidf("accountOrderFills needs a start and an end time")
	}
	start, end := r.Start.Unix(), r.End.Unix()
	if start >= end {
		return nil, invalidf("accountOrderFills start %d is not before end %d", start, end)
	}
	limit := r.Limit
	if limit == 0 {
		limit = accountFillsMaxLimit
	}
	if limit < 1 || limit > accountFillsMaxLimit {
		return nil, invalidf("accountOrderFills limit %d is outside 1..%d", r.Limit, accountFillsMaxLimit)
	}
	query := url.Values{}
	query.Set("account_index", strconv.FormatInt(accountIndex, 10))
	query.Set("market_id", strconv.FormatInt(r.MarketID, 10))
	query.Set("between_timestamps", strconv.FormatInt(start, 10)+"-"+strconv.FormatInt(end, 10))
	query.Set("limit", strconv.Itoa(limit))
	if r.Cursor != "" {
		query.Set("cursor", r.Cursor)
	}
	return query, nil
}

// Pnl reads the client account's PnL chart from GET /api/v1/pnl.
func (c *Client) Pnl(ctx context.Context, req PnlRequest) (AccountPnl, error) {
	query, err := req.query(c.accountIndex)
	if err != nil {
		return AccountPnl{}, err
	}
	var out wireAccountPnl
	err = c.quota.Do(ctx, lighter.Action{Endpoint: "pnl"}, func(ctx context.Context) error {
		var attempt wireAccountPnl
		if err := c.getAccountRead(ctx, "/pnl", query, strings.TrimSpace(req.Authorization), &attempt); err != nil {
			return err
		}
		out = attempt
		return nil
	})
	if err != nil {
		return AccountPnl{}, err
	}
	if out.Code != venueOK {
		return AccountPnl{}, &lighter.APIError{HTTPStatus: http.StatusOK, Code: out.Code, Msg: out.Message}
	}
	entries := make([]PnlEntry, 0, len(out.Pnl))
	for _, entry := range out.Pnl {
		entries = append(entries, entry.typed())
	}
	return AccountPnl{Resolution: out.Resolution, Entries: entries}, nil
}

func (r PnlRequest) query(accountIndex int64) (url.Values, error) {
	if err := validateOptionValue("resolution", r.Resolution, []string{"1h", "1d"}); err != nil {
		return nil, err
	}
	if r.Start.IsZero() || r.End.IsZero() {
		return nil, invalidf("pnl needs a start and an end time")
	}
	if r.Start.After(r.End) {
		return nil, invalidf("pnl start %s is after end %s", r.Start.Format(time.RFC3339), r.End.Format(time.RFC3339))
	}
	if r.CountBack < 0 {
		return nil, invalidf("pnl count_back %d is negative", r.CountBack)
	}
	query := url.Values{}
	query.Set("by", "index")
	query.Set("value", strconv.FormatInt(accountIndex, 10))
	query.Set("resolution", r.Resolution)
	query.Set("start_timestamp", strconv.FormatInt(r.Start.UnixMilli(), 10))
	query.Set("end_timestamp", strconv.FormatInt(r.End.UnixMilli(), 10))
	query.Set("count_back", strconv.FormatInt(r.CountBack, 10))
	if r.IgnoreTransfers {
		query.Set("ignore_transfers", "true")
	}
	return query, nil
}

// PositionFunding reads the client account's funding payments from
// GET /api/v1/positionFunding.
func (c *Client) PositionFunding(ctx context.Context, req PositionFundingRequest) (PositionFundings, error) {
	query, err := req.query(c.accountIndex)
	if err != nil {
		return PositionFundings{}, err
	}
	var out wirePositionFundingsResponse
	err = c.quota.Do(ctx, lighter.Action{Endpoint: "positionFunding"}, func(ctx context.Context) error {
		var attempt wirePositionFundingsResponse
		if err := c.getAccountRead(ctx, "/positionFunding", query, strings.TrimSpace(req.Authorization), &attempt); err != nil {
			return err
		}
		out = attempt
		return nil
	})
	if err != nil {
		return PositionFundings{}, err
	}
	if out.Code != venueOK {
		return PositionFundings{}, &lighter.APIError{HTTPStatus: http.StatusOK, Code: out.Code, Msg: out.Message}
	}
	rows := make([]PositionFunding, 0, len(out.PositionFundings))
	for _, row := range out.PositionFundings {
		rows = append(rows, row.typed())
	}
	return PositionFundings{Rows: rows, NextCursor: out.NextCursor}, nil
}

func (r PositionFundingRequest) query(accountIndex int64) (url.Values, error) {
	if r.Side != "" {
		if err := validateOptionValue("side", r.Side, []string{"all", "long", "short"}); err != nil {
			return nil, err
		}
	}
	if !r.Start.IsZero() && !r.End.IsZero() && r.Start.After(r.End) {
		return nil, invalidf("positionFunding start is after end")
	}
	limit := r.Limit
	if limit == 0 {
		limit = positionFundingMaxLimit
	}
	if limit < 1 || limit > positionFundingMaxLimit {
		return nil, invalidf("positionFunding limit %d is outside 1..%d", r.Limit, positionFundingMaxLimit)
	}
	query := url.Values{}
	query.Set("account_index", strconv.FormatInt(accountIndex, 10))
	query.Set("limit", strconv.Itoa(limit))
	if r.Side != "" {
		query.Set("side", r.Side)
	}
	if !r.Start.IsZero() {
		query.Set("start_timestamp", strconv.FormatInt(r.Start.UnixMilli(), 10))
	}
	if !r.End.IsZero() {
		query.Set("end_timestamp", strconv.FormatInt(r.End.UnixMilli(), 10))
	}
	if len(r.MarketIDs) > 0 {
		ids := make([]string, len(r.MarketIDs))
		for i, id := range r.MarketIDs {
			if err := validateAccountMarketID(id); err != nil {
				return nil, err
			}
			ids[i] = strconv.FormatInt(id, 10)
		}
		query.Set("market_ids", strings.Join(ids, ","))
	}
	if r.Cursor != "" {
		query.Set("cursor", r.Cursor)
	}
	return query, nil
}

func (c *Client) accountAuthorization(override string) (string, error) {
	if token := strings.TrimSpace(override); token != "" {
		return token, nil
	}
	return c.signer.AuthToken(time.Time{})
}

func (c *Client) getAccountRead(ctx context.Context, path string, query url.Values, authorization string, out any) error {
	endpoint := c.baseURL + apiPrefix + path
	if len(query) > 0 {
		endpoint += "?" + query.Encode()
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return &lighter.ConfigError{Reason: "build request: " + err.Error()}
	}
	if authorization != "" {
		req.Header.Set("Authorization", authorization)
	}
	return c.do(req, out)
}

func validateAccountMarketID(marketID int64) error {
	if marketID < 0 || marketID > maxAccountMarketID {
		return invalidf("unknown market_id %d: outside 0..%d", marketID, maxAccountMarketID)
	}
	return nil
}

func validateMarketTypes(marketType string) error {
	if marketType == "" {
		return nil
	}
	for _, token := range strings.Split(marketType, ",") {
		if err := validateOptionValue("market_type", token, []string{"all", "spot", "perp", "bo"}); err != nil {
			return err
		}
	}
	return nil
}

func validateOptionValue(name, value string, allowed []string) error {
	for _, candidate := range allowed {
		if value == candidate {
			return nil
		}
	}
	return invalidf("%s %q is not one of %s", name, value, strings.Join(allowed, ", "))
}

func signedQty(size string, sign int32) string {
	if sign < 0 && !isZeroDecimal(size) {
		return "-" + size
	}
	return size
}

func isZeroDecimal(s string) bool {
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '0', '.', '-', '+':
		default:
			return false
		}
	}
	return true
}
