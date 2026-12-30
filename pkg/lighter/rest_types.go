package lighter

import (
	"encoding/json"
	"fmt"
	"regexp"
	"strconv"
)

// Decimal is a venue decimal kept as the exact JSON literal the venue sent —
// a number or a string — and never decoded through float64.
type Decimal string

func (d *Decimal) UnmarshalJSON(raw []byte) error {
	text, err := decimalLiteral(raw)
	if err != nil {
		return err
	}
	*d = Decimal(text)
	return nil
}

func (d Decimal) MarshalJSON() ([]byte, error) {
	return json.Marshal(string(d))
}

var decimalLiteralPattern = regexp.MustCompile(`^-?[0-9]+(\.[0-9]+)?([eE][+-]?[0-9]+)?$`)

func decimalLiteral(raw []byte) (string, error) {
	if len(raw) == 0 {
		return "", fmt.Errorf("decimal: empty value")
	}
	var text string
	if raw[0] == '"' {
		if err := json.Unmarshal(raw, &text); err != nil {
			return "", fmt.Errorf("decimal: %s is not a JSON string", raw)
		}
	} else if raw[0] == '-' || (raw[0] >= '0' && raw[0] <= '9') {
		text = string(raw)
	} else {
		return "", fmt.Errorf("decimal: %s is neither a JSON number nor a string", raw)
	}
	if text == "" {
		return "", nil
	}
	if !decimalLiteralPattern.MatchString(text) {
		return "", fmt.Errorf("decimal: %q is not a decimal literal", text)
	}
	return text, nil
}

// OrderBooks is the response of GET /api/v1/orderBooks.
type OrderBooks struct {
	Books []OrderBook `json:"order_books"`
}

// OrderBook is one market's metadata. Decimal fields carry the venue's exact
// decimal strings; fields the venue may omit stay zero.
type OrderBook struct {
	Symbol                 string  `json:"symbol"`
	MarketID               int64   `json:"market_id"`
	MarketType             string  `json:"market_type"`
	BaseAssetID            int64   `json:"base_asset_id"`
	QuoteAssetID           int64   `json:"quote_asset_id"`
	Status                 string  `json:"status"`
	TakerFee               Decimal `json:"taker_fee"`
	MakerFee               Decimal `json:"maker_fee"`
	LiquidationFee         Decimal `json:"liquidation_fee"`
	MinBaseAmount          Decimal `json:"min_base_amount"`
	MinQuoteAmount         Decimal `json:"min_quote_amount"`
	SupportedSizeDecimals  uint8   `json:"supported_size_decimals"`
	SupportedPriceDecimals uint8   `json:"supported_price_decimals"`
	SupportedQuoteDecimals uint8   `json:"supported_quote_decimals"`
	OrderQuoteLimit        Decimal `json:"order_quote_limit"`
	IsMakerFeeEnabled      bool    `json:"is_maker_fee_enabled"`
	IsTakerFeeEnabled      bool    `json:"is_taker_fee_enabled"`
	CreatedAt              string  `json:"created_at"`
	Multiplier             Decimal `json:"multiplier"`
	StartTimestamp         int64   `json:"start_timestamp"`
	EndTimestamp           int64   `json:"end_timestamp"`
	OpenInterest           Decimal `json:"open_interest"`
	OpenInterestLimit      Decimal `json:"open_interest_limit"`
	OpenInterestUSD        Decimal `json:"open_interest_usd"`
	Outcome                int32   `json:"outcome"`
	OperatorAccountIndex   int64   `json:"operator_account_index"`
	SettlementCap          int32   `json:"settlement_cap"`
	SettlementType         int32   `json:"settlement_type"`
	SettlementPrice        int32   `json:"settlement_price"`
	DefaultPrice           int32   `json:"default_price"`
	IsFrozen               bool    `json:"is_frozen"`
	MarketDeployer         string  `json:"market_deployer"`
}

// OrderBookDetails is the response of GET /api/v1/orderBookDetails; the venue
// splits perp markets from spot markets into two lists.
type OrderBookDetails struct {
	Perps []OrderBookDetail `json:"order_book_details"`
	Spot  []OrderBookDetail `json:"spot_order_book_details"`
}

// Market returns the first market carrying marketID across the perp and spot
// lists.
func (d OrderBookDetails) Market(marketID int64) (OrderBookDetail, bool) {
	for _, list := range [][]OrderBookDetail{d.Perps, d.Spot} {
		for _, book := range list {
			if book.MarketID == marketID {
				return book, true
			}
		}
	}
	return OrderBookDetail{}, false
}

// OrderBookDetail is one market's full metadata. PriceDecimals and
// SizeDecimals are the scale of the venue's integer prices and sizes.
type OrderBookDetail struct {
	OrderBook
	SizeDecimals                 uint8              `json:"size_decimals"`
	PriceDecimals                uint8              `json:"price_decimals"`
	QuoteMultiplier              int64              `json:"quote_multiplier"`
	DefaultInitialMarginFraction uint16             `json:"default_initial_margin_fraction"`
	MinInitialMarginFraction     uint16             `json:"min_initial_margin_fraction"`
	MaintenanceMarginFraction    uint16             `json:"maintenance_margin_fraction"`
	CloseoutMarginFraction       uint16             `json:"closeout_margin_fraction"`
	LastTradePrice               Decimal            `json:"last_trade_price"`
	DailyTradesCount             int64              `json:"daily_trades_count"`
	DailyBaseTokenVolume         Decimal            `json:"daily_base_token_volume"`
	DailyQuoteTokenVolume        Decimal            `json:"daily_quote_token_volume"`
	DailyPriceLow                Decimal            `json:"daily_price_low"`
	DailyPriceHigh               Decimal            `json:"daily_price_high"`
	DailyPriceChange             Decimal            `json:"daily_price_change"`
	DailyChart                   map[string]Decimal `json:"daily_chart"`
	MarketConfig                 *MarketConfig      `json:"market_config"`
	StrategyIndex                uint8              `json:"strategy_index"`
	FundingClampSmall            Decimal            `json:"funding_clamp_small"`
	FundingClampBig              Decimal            `json:"funding_clamp_big"`
	BaseInterestRate             Decimal            `json:"base_interest_rate"`
	MarkPrice                    Decimal            `json:"mark_price"`
	IndexPrice                   Decimal            `json:"index_price"`
	MarketFlags                  int64              `json:"market_flags"`
	FundingPremiumMultiplier     uint16             `json:"funding_premium_multiplier"`
}

// Decimals returns the market's price and size decimals.
func (d OrderBookDetail) Decimals() Decimals {
	return Decimals{Price: d.PriceDecimals, Size: d.SizeDecimals}
}

// MarketConfig is a market's trading configuration.
type MarketConfig struct {
	MarketMarginMode           int32  `json:"market_margin_mode"`
	InsuranceFundAccountIndex  int64  `json:"insurance_fund_account_index"`
	LiquidationMode            int32  `json:"liquidation_mode"`
	ForceReduceOnly            bool   `json:"force_reduce_only"`
	FundingFeeDiscountsEnabled bool   `json:"funding_fee_discounts_enabled"`
	TradingHours               string `json:"trading_hours"`
	Hidden                     bool   `json:"hidden"`
	RFQEnabled                 bool   `json:"rfq_enabled"`
}

// OrderBookOrders is the response of GET /api/v1/orderBookOrders.
type OrderBookOrders struct {
	TotalAsks int64            `json:"total_asks"`
	Asks      []SimpleOrder    `json:"asks"`
	TotalBids int64            `json:"total_bids"`
	Bids      []SimpleOrder    `json:"bids"`
	GroupSize Decimal          `json:"group_size"`
	AskLevels []OrderBookLevel `json:"ask_levels"`
	BidLevels []OrderBookLevel `json:"bid_levels"`
}

// SimpleOrder is one resting order of an order book.
type SimpleOrder struct {
	OrderIndex          int64   `json:"order_index"`
	OrderID             string  `json:"order_id"`
	OwnerAccountIndex   int64   `json:"owner_account_index"`
	InitialBaseAmount   Decimal `json:"initial_base_amount"`
	RemainingBaseAmount Decimal `json:"remaining_base_amount"`
	Price               Decimal `json:"price"`
	OrderExpiry         int64   `json:"order_expiry"`
	TransactionTime     int64   `json:"transaction_time"`
}

// OrderBookLevel is one aggregated price level, present when n_sig_figs is set.
type OrderBookLevel struct {
	Price  Decimal `json:"price"`
	Size   Decimal `json:"size"`
	Orders int64   `json:"orders"`
}

// Trades is the response of GET /api/v1/recentTrades and /api/v1/trades.
type Trades struct {
	NextCursor string  `json:"next_cursor"`
	Trades     []Trade `json:"trades"`
}

// Trade is one fill. Decimal fields carry the venue's exact decimal strings.
type Trade struct {
	TradeID                          int64   `json:"trade_id"`
	TradeIDStr                       string  `json:"trade_id_str"`
	TxHash                           string  `json:"tx_hash"`
	Type                             string  `json:"type"`
	MarketID                         int64   `json:"market_id"`
	MarketSymbol                     string  `json:"market_symbol"`
	MarketKind                       string  `json:"market_kind"`
	Size                             Decimal `json:"size"`
	Price                            Decimal `json:"price"`
	USDAmount                        Decimal `json:"usd_amount"`
	AskID                            int64   `json:"ask_id"`
	BidID                            int64   `json:"bid_id"`
	AskIDStr                         string  `json:"ask_id_str"`
	BidIDStr                         string  `json:"bid_id_str"`
	AskAccountID                     int64   `json:"ask_account_id"`
	BidAccountID                     int64   `json:"bid_account_id"`
	AskClientID                      int64   `json:"ask_client_id"`
	BidClientID                      int64   `json:"bid_client_id"`
	AskClientIDStr                   string  `json:"ask_client_id_str"`
	BidClientIDStr                   string  `json:"bid_client_id_str"`
	IsMakerAsk                       bool    `json:"is_maker_ask"`
	BlockHeight                      int64   `json:"block_height"`
	Timestamp                        int64   `json:"timestamp"`
	TakerFee                         int32   `json:"taker_fee"`
	TakerPositionSizeBefore          Decimal `json:"taker_position_size_before"`
	TakerEntryQuoteBefore            Decimal `json:"taker_entry_quote_before"`
	TakerInitialMarginFractionBefore uint16  `json:"taker_initial_margin_fraction_before"`
	TakerPositionSignChanged         bool    `json:"taker_position_sign_changed"`
	MakerFee                         int32   `json:"maker_fee"`
	MakerPositionSizeBefore          Decimal `json:"maker_position_size_before"`
	MakerEntryQuoteBefore            Decimal `json:"maker_entry_quote_before"`
	MakerInitialMarginFractionBefore uint16  `json:"maker_initial_margin_fraction_before"`
	MakerPositionSignChanged         bool    `json:"maker_position_sign_changed"`
	TransactionTime                  int64   `json:"transaction_time"`
	BidAccountPnl                    Decimal `json:"bid_account_pnl"`
	AskAccountPnl                    Decimal `json:"ask_account_pnl"`
	IntegratorMakerFee               int32   `json:"integrator_maker_fee"`
	IntegratorMakerFeeCollectorIndex int64   `json:"integrator_maker_fee_collector_index"`
	IntegratorTakerFee               int32   `json:"integrator_taker_fee"`
	IntegratorTakerFeeCollectorIndex int64   `json:"integrator_taker_fee_collector_index"`
	TakerAllocatedMarginUSDCBefore   int64   `json:"taker_allocated_margin_usdc_before"`
	TakerAllocatedMarginUSDCAfter    int64   `json:"taker_allocated_margin_usdc_after"`
	MakerAllocatedMarginUSDCBefore   int64   `json:"maker_allocated_margin_usdc_before"`
	MakerAllocatedMarginUSDCAfter    int64   `json:"maker_allocated_margin_usdc_after"`
	BidOrderVersion                  int64   `json:"bid_order_version"`
	AskOrderVersion                  int64   `json:"ask_order_version"`
}

// Candles is the response of GET /api/v1/candles.
type Candles struct {
	Resolution string   `json:"r"`
	Candles    []Candle `json:"c"`
}

// Candle is one abbreviated candle; omitted zero values stay zero.
type Candle struct {
	Time        int64   `json:"t"`
	Open        Decimal `json:"o"`
	High        Decimal `json:"h"`
	Low         Decimal `json:"l"`
	Close       Decimal `json:"c"`
	Volume      Decimal `json:"v"`
	QuoteVolume Decimal `json:"V"`
	LastTradeID int64   `json:"i"`
	RawClose    Decimal `json:"C"`
	RawHigh     Decimal `json:"H"`
	RawLow      Decimal `json:"L"`
	RawOpen     Decimal `json:"O"`
}

// UnmarshalJSON decodes by exact key: encoding/json folds keys
// case-insensitively, so a payload carrying only C, O, H, L or V would fill the
// lowercase c, o, h, l or v field.
func (c *Candle) UnmarshalJSON(body []byte) error {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(body, &fields); err != nil {
		return err
	}
	var next Candle
	for key, raw := range fields {
		dest, ok := candleDecimalField(&next, key)
		if ok {
			var value Decimal
			if err := value.UnmarshalJSON(raw); err != nil {
				return fmt.Errorf("candle %s: %w", key, err)
			}
			*dest = value
			continue
		}
		var intErr error
		switch key {
		case "t":
			next.Time, intErr = jsonInteger("candle", key, raw)
		case "i":
			next.LastTradeID, intErr = jsonInteger("candle", key, raw)
		}
		if intErr != nil {
			return intErr
		}
	}
	*c = next
	return nil
}

func candleDecimalField(c *Candle, key string) (*Decimal, bool) {
	switch key {
	case "o":
		return &c.Open, true
	case "h":
		return &c.High, true
	case "l":
		return &c.Low, true
	case "c":
		return &c.Close, true
	case "v":
		return &c.Volume, true
	case "V":
		return &c.QuoteVolume, true
	case "O":
		return &c.RawOpen, true
	case "H":
		return &c.RawHigh, true
	case "L":
		return &c.RawLow, true
	case "C":
		return &c.RawClose, true
	}
	return nil, false
}

func jsonInteger(kind, key string, raw json.RawMessage) (int64, error) {
	value, err := strconv.ParseInt(string(raw), 10, 64)
	if err != nil {
		return 0, fmt.Errorf("%s %s = %s is not a JSON integer", kind, key, raw)
	}
	return value, nil
}

// FundingRates is the response of GET /api/v1/funding-rates.
type FundingRates struct {
	Rates []FundingRate `json:"funding_rates"`
}

// FundingRate is one venue's funding rate for a market.
type FundingRate struct {
	MarketID int64   `json:"market_id"`
	Exchange string  `json:"exchange"`
	Symbol   string  `json:"symbol"`
	Rate     Decimal `json:"rate"`
}

// Fundings is the response of GET /api/v1/fundings.
type Fundings struct {
	Code       int       `json:"code"`
	Message    string    `json:"message"`
	Resolution string    `json:"resolution"`
	Fundings   []Funding `json:"fundings"`
}

// UnmarshalJSON decodes by exact key and refuses an unknown key: encoding/json
// folds keys case-insensitively and ignores the ones it does not know, so a
// renamed or new field would decode as zero.
func (f *Fundings) UnmarshalJSON(body []byte) error {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(body, &fields); err != nil {
		return err
	}
	if fields == nil {
		return fmt.Errorf("fundings: null response")
	}
	var next Fundings
	for key, raw := range fields {
		var err error
		switch key {
		case "code":
			next.Code, err = intFromJSON("fundings", key, raw)
		case "message":
			err = json.Unmarshal(raw, &next.Message)
		case "resolution":
			err = json.Unmarshal(raw, &next.Resolution)
		case "fundings":
			err = json.Unmarshal(raw, &next.Fundings)
		default:
			return fmt.Errorf("fundings: unknown key %q", key)
		}
		if err != nil {
			return fmt.Errorf("fundings %s: %w", key, err)
		}
	}
	*f = next
	return nil
}

// Funding is one funding settlement: Timestamp is Unix seconds, Value and Rate
// are the venue's exact decimal strings, Direction is long or short.
type Funding struct {
	Timestamp int64   `json:"timestamp"`
	Value     Decimal `json:"value"`
	Rate      Decimal `json:"rate"`
	Direction string  `json:"direction"`
}

// UnmarshalJSON decodes by exact key and refuses an unknown key (see
// Fundings.UnmarshalJSON).
func (f *Funding) UnmarshalJSON(body []byte) error {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(body, &fields); err != nil {
		return err
	}
	if fields == nil {
		return fmt.Errorf("funding: null entry")
	}
	var next Funding
	for key, raw := range fields {
		var err error
		switch key {
		case "timestamp":
			next.Timestamp, err = jsonInteger("funding", key, raw)
		case "value":
			err = next.Value.UnmarshalJSON(raw)
		case "rate":
			err = next.Rate.UnmarshalJSON(raw)
		case "direction":
			err = json.Unmarshal(raw, &next.Direction)
		default:
			return fmt.Errorf("funding: unknown key %q", key)
		}
		if err != nil {
			return fmt.Errorf("funding %s: %w", key, err)
		}
	}
	*f = next
	return nil
}

func intFromJSON(kind, key string, raw json.RawMessage) (int, error) {
	value, err := jsonInteger(kind, key, raw)
	return int(value), err
}

// AccountLimits is the GET /api/v1/accountLimits response: the account's rate
// and volume limits plus its user_tier, the tier family without the numeric
// suffix (user_tier_name carries the full name).
type AccountLimits struct {
	UserTier     string `json:"user_tier"`
	UserTierName string `json:"user_tier_name"`
}

// UnknownTierError reports an accountLimits user_tier value that names no
// documented tier.
type UnknownTierError struct{ Value string }

func (e *UnknownTierError) Error() string {
	return "lighter: unknown account tier " + strconv.Quote(e.Value)
}

// Tier maps user_tier to its quota tier: legacy "premium" accounts are
// advanced, and an unknown value is an UnknownTierError, never a silent
// standard.
func (l AccountLimits) Tier() (Tier, error) {
	switch l.UserTier {
	case "standard":
		return TierStandard, nil
	case "plus":
		return TierPlus, nil
	case "advanced", "premium":
		return TierAdvanced, nil
	case "builder":
		return TierBuilder, nil
	}
	return "", &UnknownTierError{Value: l.UserTier}
}
