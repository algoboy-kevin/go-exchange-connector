package futures

import (
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"
)

// OrderReq describes a single order to place. Decimals (Quantity, Price) are
// strings. Side is "BUY"/"SELL"; Type is e.g. "LIMIT"; TimeInForce is
// "GTC"/"IOC"/"GTX" (post-only). NewOrderRespType defaults to "ACK" when empty
// (fills arrive on the user-data stream; ACK keeps responses small).
type OrderReq struct {
	Symbol           string
	Side             string
	Type             string
	TimeInForce      string
	Quantity         string
	Price            string
	ReduceOnly       bool
	NewClientOrderID string
	NewOrderRespType string
}

// Order is a Binance order as returned by the REST API. Decimals are strings;
// OrderID and UpdateTime are integers.
type Order struct {
	OrderID       int64  `json:"orderId"`
	ClientOrderID string `json:"clientOrderId"`
	Symbol        string `json:"symbol"`
	Side          string `json:"side"`
	Status        string `json:"status"`
	Price         string `json:"price"`
	OrigQty       string `json:"origQty"`
	ExecutedQty   string `json:"executedQty"`
	AvgPrice      string `json:"avgPrice"`
	TimeInForce   string `json:"timeInForce"`
	ReduceOnly    bool   `json:"reduceOnly"`
	UpdateTime    int64  `json:"updateTime"`
}

// BatchItem is one element of a batchOrders / cancel-batch response. Exactly
// one of Order / Err is set. A per-item error is NOT a Go error of the
// enclosing call — the HTTP status is 200.
type BatchItem struct {
	Order *Order
	Err   *APIError
}

// ─────────────────────────────────────────────────────────────
// exchangeInfo
// ─────────────────────────────────────────────────────────────

// ExchangeInfo is the typed subset of GET /fapi/v1/exchangeInfo.
type ExchangeInfo struct {
	Timezone   string      `json:"timezone"`
	ServerTime int64       `json:"serverTime"`
	RateLimits []RateLimit `json:"rateLimits"`
	Symbols    []Symbol    `json:"symbols"`
}

// RateLimit is one entry of exchangeInfo.rateLimits.
type RateLimit struct {
	RateLimitType string `json:"rateLimitType"`
	Interval      string `json:"interval"`
	IntervalNum   int    `json:"intervalNum"`
	Limit         int    `json:"limit"`
}

// Symbol is one symbol entry of exchangeInfo.symbols.
type Symbol struct {
	Symbol            string   `json:"symbol"`
	Status            string   `json:"status"`
	ContractType      string   `json:"contractType"`
	PricePrecision    int      `json:"pricePrecision"`
	QuantityPrecision int      `json:"quantityPrecision"`
	Filters           []Filter `json:"filters"`
}

// Filter is a symbol filter. Only the fields relevant to price/quantity
// rounding and minimums are typed; unavailable fields stay empty.
type Filter struct {
	FilterType string `json:"filterType"`
	TickSize   string `json:"tickSize"`
	MinPrice   string `json:"minPrice"`
	MaxPrice   string `json:"maxPrice"`
	StepSize   string `json:"stepSize"`
	MinQty     string `json:"minQty"`
	MaxQty     string `json:"maxQty"`
	Notional   string `json:"notional"`
}

// ─────────────────────────────────────────────────────────────
// Bulk market data: ticker/24hr, ticker/bookTicker, premiumIndex
// ─────────────────────────────────────────────────────────────

// Ticker24h is one symbol's 24-hour rolling statistics, as returned by
// GET /fapi/v1/ticker/24hr — either the single-symbol object or one element of
// the all-symbols array. Decimals are strings exactly as the venue sends them.
//
// Every numeric field is a pointer: the venue omits fields for some symbols
// (settlement and pre-listing states carry no 24-hour window), and an absent
// field must stay nil rather than be read as zero. `omitempty` on the struct
// would not do — it is a marshalling tag and says nothing about decoding.
type Ticker24h struct {
	Symbol             string  `json:"symbol"`
	PriceChange        *string `json:"priceChange"`
	PriceChangePercent *string `json:"priceChangePercent"`
	WeightedAvgPrice   *string `json:"weightedAvgPrice"`
	LastPrice          *string `json:"lastPrice"`
	LastQty            *string `json:"lastQty"`
	OpenPrice          *string `json:"openPrice"`
	HighPrice          *string `json:"highPrice"`
	LowPrice           *string `json:"lowPrice"`
	Volume             *string `json:"volume"`
	QuoteVolume        *string `json:"quoteVolume"`
	OpenTime           *int64  `json:"openTime"`
	CloseTime          *int64  `json:"closeTime"`
	FirstID            *int64  `json:"firstId"`
	LastID             *int64  `json:"lastId"`
	Count              *int64  `json:"count"`
}

// BookTicker is one symbol's best bid/ask, as returned by
// GET /fapi/v1/ticker/bookTicker — the single-symbol object or one element of
// the all-symbols array. Decimals are strings; numeric fields are pointers so
// an absent one stays nil instead of reading as zero. LastUpdateID is the book
// update id the quote belongs to, Time the venue's transaction time in ms.
type BookTicker struct {
	Symbol       string  `json:"symbol"`
	BidPrice     *string `json:"bidPrice"`
	BidQty       *string `json:"bidQty"`
	AskPrice     *string `json:"askPrice"`
	AskQty       *string `json:"askQty"`
	Time         *int64  `json:"time"`
	LastUpdateID *int64  `json:"lastUpdateId"`
}

// PremiumIndex is one symbol's mark/index price and funding state, as returned
// by GET /fapi/v1/premiumIndex — the single-symbol object or one element of the
// all-symbols array. Decimals are strings; numeric fields are pointers so an
// absent one stays nil: a symbol with no funding schedule carries no
// LastFundingRate, and EstimatedSettlePrice only exists near settlement, so
// either can be missing and neither means zero.
type PremiumIndex struct {
	Symbol               string  `json:"symbol"`
	MarkPrice            *string `json:"markPrice"`
	IndexPrice           *string `json:"indexPrice"`
	EstimatedSettlePrice *string `json:"estimatedSettlePrice"`
	LastFundingRate      *string `json:"lastFundingRate"`
	InterestRate         *string `json:"interestRate"`
	NextFundingTime      *int64  `json:"nextFundingTime"`
	Time                 *int64  `json:"time"`
}

// ─────────────────────────────────────────────────────────────
// positionRisk
// ─────────────────────────────────────────────────────────────

// PositionRisk is one entry of GET /fapi/v3/positionRisk. Decimals are
// strings. Leverage is present in the v3 payload.
type PositionRisk struct {
	Symbol           string `json:"symbol"`
	PositionSide     string `json:"positionSide"`
	PositionAmt      string `json:"positionAmt"`
	EntryPrice       string `json:"entryPrice"`
	MarkPrice        string `json:"markPrice"`
	UnRealizedProfit string `json:"unRealizedProfit"`
	Leverage         string `json:"leverage"`
}

// Balance is one asset row of GET /fapi/v2/balance (Binance) and
// GET /fapi/v3/balance (Aster). Decimals are strings. UpdateTime is the
// venue's millisecond stamp for the row, 0 when the venue sends none.
type Balance struct {
	Asset              string `json:"asset"`
	Balance            string `json:"balance"`
	AvailableBalance   string `json:"availableBalance"`
	CrossWalletBalance string `json:"crossWalletBalance"`
	CrossUnPnl         string `json:"crossUnPnl"`
	MaxWithdrawAmount  string `json:"maxWithdrawAmount"`
	MarginAvailable    bool   `json:"marginAvailable"`
	UpdateTime         int64  `json:"updateTime"`
}

// Account is the account summary of GET /fapi/v3/account (Binance) and
// GET /fapi/v3/accountWithJoinMargin (Aster). Every amount is the decimal
// string the venue sends; TotalMarginBalance is the wallet total after
// unrealised PnL, which on Aster's join-margin read folds every collateral
// asset.
type Account struct {
	TotalWalletBalance string         `json:"totalWalletBalance"`
	TotalMarginBalance string         `json:"totalMarginBalance"`
	AvailableBalance   string         `json:"availableBalance"`
	Assets             []AccountAsset `json:"assets"`
	UpdateTime         int64          `json:"updateTime"`
}

// AccountAsset is one collateral asset row of Account. MarginAvailable says
// whether the asset can back a position.
type AccountAsset struct {
	Asset            string `json:"asset"`
	WalletBalance    string `json:"walletBalance"`
	AvailableBalance string `json:"availableBalance"`
	MarginBalance    string `json:"marginBalance"`
	UnrealizedProfit string `json:"unrealizedProfit"`
	MarginAvailable  bool   `json:"marginAvailable"`
}

// UnmarshalJSON takes updateTime in either wire form, like BracketTier.
func (a *Account) UnmarshalJSON(body []byte) error {
	type accountAlias Account
	var wire struct {
		*accountAlias
		UpdateTime json.RawMessage `json:"updateTime"`
	}
	wire.accountAlias = (*accountAlias)(a)
	if err := json.Unmarshal(body, &wire); err != nil {
		return err
	}
	ms, err := numberField{name: "updateTime", raw: wire.UpdateTime}.int64()
	if err != nil {
		return err
	}
	a.UpdateTime = ms
	return nil
}

// Bracket is one symbol's notional-and-leverage ladder, as returned by
// GET /fapi/v1/leverageBracket (Binance) and GET /fapi/v3/leverageBrackets
// (Aster). Binance answers one object per symbol in an array.
type Bracket struct {
	Symbol   string        `json:"symbol"`
	Brackets []BracketTier `json:"brackets"`
}

// BracketTier is one step of a symbol's ladder. InitialLeverage is the cap
// inside [NotionalFloor, NotionalCap), MaintMarginRatio a fraction (0.0065 is
// 0.65%) and Cum the venue's running maintenance-margin sum. UnmarshalJSON
// keeps these typed because the venues differ only in encoding: Binance sends
// JSON numbers, Aster numeric strings.
type BracketTier struct {
	Bracket          int     `json:"bracket"`
	InitialLeverage  float64 `json:"initialLeverage"`
	NotionalCap      float64 `json:"notionalCap"`
	NotionalFloor    float64 `json:"notionalFloor"`
	MaintMarginRatio float64 `json:"maintMarginRatio"`
	Cum              float64 `json:"cum"`
}

// UnmarshalJSON decodes a tier from JSON numbers or numeric strings and fails
// on a value that is neither.
func (t *BracketTier) UnmarshalJSON(body []byte) error {
	var wire struct {
		Bracket          json.RawMessage `json:"bracket"`
		InitialLeverage  json.RawMessage `json:"initialLeverage"`
		NotionalCap      json.RawMessage `json:"notionalCap"`
		NotionalFloor    json.RawMessage `json:"notionalFloor"`
		MaintMarginRatio json.RawMessage `json:"maintMarginRatio"`
		Cum              json.RawMessage `json:"cum"`
	}
	if err := json.Unmarshal(body, &wire); err != nil {
		return err
	}
	bracket, err := (numberField{name: "bracket", raw: wire.Bracket}).int()
	if err != nil {
		return err
	}
	t.Bracket = bracket
	for _, f := range []struct {
		name string
		raw  json.RawMessage
		dest *float64
	}{
		{name: "initialLeverage", raw: wire.InitialLeverage, dest: &t.InitialLeverage},
		{name: "notionalCap", raw: wire.NotionalCap, dest: &t.NotionalCap},
		{name: "notionalFloor", raw: wire.NotionalFloor, dest: &t.NotionalFloor},
		{name: "maintMarginRatio", raw: wire.MaintMarginRatio, dest: &t.MaintMarginRatio},
		{name: "cum", raw: wire.Cum, dest: &t.Cum},
	} {
		v, err := (numberField{name: f.name, raw: f.raw}).float()
		if err != nil {
			return err
		}
		*f.dest = v
	}
	return nil
}

// numberField is one JSON value that may arrive as a number or as a numeric
// string. An absent or null value reads as zero, as it did before the two wire
// forms were accepted.
type numberField struct {
	name string
	raw  json.RawMessage
}

func (f numberField) int() (int, error) {
	v, err := f.int64()
	if err != nil {
		return 0, err
	}
	if int64(int(v)) != v {
		return 0, f.notANumber(strconv.FormatInt(v, 10))
	}
	return int(v), nil
}

func (f numberField) int64() (int64, error) {
	literal, err := f.literal()
	if err != nil {
		return 0, err
	}
	v, perr := strconv.ParseInt(literal, 10, 64)
	if perr != nil {
		return 0, f.notANumber(literal)
	}
	return v, nil
}

func (f numberField) float() (float64, error) {
	literal, err := f.literal()
	if err != nil {
		return 0, err
	}
	v, perr := strconv.ParseFloat(literal, 64)
	if perr != nil {
		return 0, f.notANumber(literal)
	}
	return v, nil
}

func (f numberField) literal() (string, error) {
	text := strings.TrimSpace(string(f.raw))
	if text == "" || text == "null" {
		return "0", nil
	}
	if text[0] != '"' {
		return text, nil
	}
	var quoted string
	if err := json.Unmarshal(f.raw, &quoted); err != nil {
		return "", f.notANumber(text)
	}
	if quoted = strings.TrimSpace(quoted); quoted == "" {
		return "", f.notANumber(text)
	}
	return quoted, nil
}

func (f numberField) notANumber(literal string) error {
	return fmt.Errorf("futures account payload: %s = %q is not a number", f.name, literal)
}

func (f numberField) stringValue() (string, error) {
	text := strings.TrimSpace(string(f.raw))
	if text == "" || text == "null" {
		return "", nil
	}
	if text[0] == '"' {
		var quoted string
		if err := json.Unmarshal(f.raw, &quoted); err != nil {
			return "", f.notANumber(text)
		}
		return quoted, nil
	}
	if _, err := strconv.ParseInt(text, 10, 64); err != nil {
		return "", f.notANumber(text)
	}
	return text, nil
}

// Interval is a kline interval the venues accept on GET /fapi/v1/klines. The
// values are case-sensitive: 1M is a month, 1m a minute.
type Interval string

const (
	Interval1m  Interval = "1m"
	Interval3m  Interval = "3m"
	Interval5m  Interval = "5m"
	Interval15m Interval = "15m"
	Interval30m Interval = "30m"
	Interval1h  Interval = "1h"
	Interval2h  Interval = "2h"
	Interval4h  Interval = "4h"
	Interval6h  Interval = "6h"
	Interval8h  Interval = "8h"
	Interval12h Interval = "12h"
	Interval1d  Interval = "1d"
	Interval3d  Interval = "3d"
	Interval1w  Interval = "1w"
	Interval1M  Interval = "1M"
)

// KlinesRequest selects bars from GET /fapi/v1/klines. At least one of Limit or
// StartMs must be set; Limit is bounded to KlinesMaxLimit; zero StartMs or
// EndMs leaves that bound of the window open.
type KlinesRequest struct {
	Symbol   string
	Interval Interval
	StartMs  int64
	EndMs    int64
	Limit    int
}

// Kline is one bar of GET /fapi/v1/klines: the venue's 12-column array decoded
// in column order. OpenTime and CloseTime are the venue's milliseconds; Open,
// High, Low, Close, Volume, QuoteVolume, TakerBuyBase, TakerBuyQuote and Ignore
// are the exact decimal strings the venue sent, never float64.
type Kline struct {
	OpenTime      int64
	Open          string
	High          string
	Low           string
	Close         string
	Volume        string
	CloseTime     int64
	QuoteVolume   string
	Trades        int64
	TakerBuyBase  string
	TakerBuyQuote string
	Ignore        string
}

const klineColumns = 12

// UnmarshalJSON decodes the venue's 12-column kline array and fails on a row of
// any other length or a column of the wrong JSON type, so a numeric close never
// decodes as a string or a number silently.
func (k *Kline) UnmarshalJSON(body []byte) error {
	var cols []json.RawMessage
	if err := json.Unmarshal(body, &cols); err != nil {
		return err
	}
	if len(cols) != klineColumns {
		return fmt.Errorf("kline payload: %d columns, want %d", len(cols), klineColumns)
	}
	openTime, err := klineInteger("openTime", cols[0])
	if err != nil {
		return err
	}
	closeTime, err := klineInteger("closeTime", cols[6])
	if err != nil {
		return err
	}
	trades, err := klineInteger("trades", cols[8])
	if err != nil {
		return err
	}
	for _, col := range []struct {
		name string
		raw  json.RawMessage
		dest *string
	}{
		{name: "open", raw: cols[1], dest: &k.Open},
		{name: "high", raw: cols[2], dest: &k.High},
		{name: "low", raw: cols[3], dest: &k.Low},
		{name: "close", raw: cols[4], dest: &k.Close},
		{name: "volume", raw: cols[5], dest: &k.Volume},
		{name: "quoteVolume", raw: cols[7], dest: &k.QuoteVolume},
		{name: "takerBuyBase", raw: cols[9], dest: &k.TakerBuyBase},
		{name: "takerBuyQuote", raw: cols[10], dest: &k.TakerBuyQuote},
		{name: "ignore", raw: cols[11], dest: &k.Ignore},
	} {
		v, err := klineDecimalString(col.name, col.raw)
		if err != nil {
			return err
		}
		*col.dest = v
	}
	k.OpenTime = openTime
	k.CloseTime = closeTime
	k.Trades = trades
	return nil
}

func klineInteger(name string, raw json.RawMessage) (int64, error) {
	v, err := strconv.ParseInt(strings.TrimSpace(string(raw)), 10, 64)
	if err != nil {
		return 0, fmt.Errorf("kline payload: %s = %s is not an integer", name, raw)
	}
	return v, nil
}

func klineDecimalString(name string, raw json.RawMessage) (string, error) {
	if len(raw) == 0 || raw[0] != '"' {
		return "", fmt.Errorf("kline payload: %s = %s is not a JSON string", name, raw)
	}
	var s string
	if err := json.Unmarshal(raw, &s); err != nil {
		return "", fmt.Errorf("kline payload: %s = %s is not a JSON string", name, raw)
	}
	return s, nil
}

// IncomeReq selects income-history rows from the signed income route. Zero
// Symbol, IncomeType or times leave that filter open; Limit is the venue page
// size, and zero or above the venue maximum uses the maximum.
type IncomeReq struct {
	Symbol     string
	IncomeType string
	StartMs    int64
	EndMs      int64
	Limit      int
}

// Income is one row of the venue's income history. Amounts stay the decimal
// strings the venue sent; Time is the venue's millisecond stamp and TradeID its
// trade id, both empty or zero when the row carries none.
type Income struct {
	Symbol     string `json:"symbol"`
	IncomeType string `json:"incomeType"`
	Income     string `json:"income"`
	Asset      string `json:"asset"`
	Info       string `json:"info"`
	Time       int64  `json:"time"`
	TradeID    string `json:"tradeId"`
}

// UnmarshalJSON takes time as a JSON number or numeric string and tradeId as a
// string or number, like Account.updateTime: Aster string-encodes numerics on
// its v3 routes.
func (r *Income) UnmarshalJSON(body []byte) error {
	type incomeAlias Income
	var wire struct {
		*incomeAlias
		Time    json.RawMessage `json:"time"`
		TradeID json.RawMessage `json:"tradeId"`
	}
	wire.incomeAlias = (*incomeAlias)(r)
	if err := json.Unmarshal(body, &wire); err != nil {
		return err
	}
	ms, err := numberField{name: "time", raw: wire.Time}.int64()
	if err != nil {
		return err
	}
	tradeID, err := numberField{name: "tradeId", raw: wire.TradeID}.stringValue()
	if err != nil {
		return err
	}
	r.Time = ms
	r.TradeID = tradeID
	return nil
}

// FundingRateHistoryRequest selects funding-rate rows from
// GET /fapi/v1/fundingRate. Symbol is required; zero StartMs or EndMs leaves
// that bound of the window open (both bounds are inclusive); Limit is bounded
// to FundingRateHistoryMaxLimit and 0 asks for the venue's default page.
type FundingRateHistoryRequest struct {
	Symbol  string
	StartMs int64
	EndMs   int64
	Limit   int
}

// FundingRate is one settlement of GET /fapi/v1/fundingRate. FundingTime is the
// venue's millisecond settlement stamp; FundingRate is the exact decimal string
// the venue sent, never float64. Binance also sends the settlement mark price
// and rate type, which Aster may omit: MarkPrice and RateType stay empty when
// the row does not carry them.
type FundingRate struct {
	Symbol      string
	FundingTime int64
	FundingRate string
	MarkPrice   string
	RateType    string
}

// UnmarshalJSON decodes a row strictly: the required keys symbol, fundingTime
// and fundingRate, the optional keys markPrice and rateType, fundingTime a JSON
// integer and the decimal fields finite decimal JSON strings. Anything else
// fails rather than reading as zero or an empty string.
func (r *FundingRate) UnmarshalJSON(body []byte) error {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(body, &fields); err != nil {
		return fmt.Errorf("funding rate payload: %w", err)
	}
	for key := range fields {
		switch key {
		case "symbol", "fundingTime", "fundingRate", "markPrice", "rateType":
		default:
			return fmt.Errorf("funding rate payload: unexpected key %q", key)
		}
	}
	symbol, err := fundingRateSymbol(fields)
	if err != nil {
		return err
	}
	fundingTime, err := fundingRateTime(fields)
	if err != nil {
		return err
	}
	fundingRate, err := fundingRateDecimalString(fields, "fundingRate")
	if err != nil {
		return err
	}
	markPrice, err := fundingRateOptionalDecimalString(fields, "markPrice")
	if err != nil {
		return err
	}
	rateType, err := fundingRateOptionalText(fields, "rateType")
	if err != nil {
		return err
	}
	r.Symbol, r.FundingTime, r.FundingRate = symbol, fundingTime, fundingRate
	r.MarkPrice, r.RateType = markPrice, rateType
	return nil
}

func fundingRateSymbol(fields map[string]json.RawMessage) (string, error) {
	raw, ok := fields["symbol"]
	if !ok {
		return "", fmt.Errorf("funding rate payload: symbol is missing")
	}
	var symbol string
	if len(raw) == 0 || raw[0] != '"' || json.Unmarshal(raw, &symbol) != nil {
		return "", fmt.Errorf("funding rate payload: symbol = %s is not a JSON string", raw)
	}
	return symbol, nil
}

func fundingRateTime(fields map[string]json.RawMessage) (int64, error) {
	raw, ok := fields["fundingTime"]
	if !ok {
		return 0, fmt.Errorf("funding rate payload: fundingTime is missing")
	}
	ms, err := strconv.ParseInt(strings.TrimSpace(string(raw)), 10, 64)
	if err != nil {
		return 0, fmt.Errorf("funding rate payload: fundingTime = %s is not an integer", raw)
	}
	return ms, nil
}

func fundingRateDecimalString(fields map[string]json.RawMessage, name string) (string, error) {
	raw, ok := fields[name]
	if !ok {
		return "", fmt.Errorf("funding rate payload: %s is missing", name)
	}
	return fundingRateDecimalValue(name, raw)
}

func fundingRateOptionalDecimalString(fields map[string]json.RawMessage, name string) (string, error) {
	raw, ok := fields[name]
	if !ok {
		return "", nil
	}
	return fundingRateDecimalValue(name, raw)
}

func fundingRateDecimalValue(name string, raw json.RawMessage) (string, error) {
	var text string
	if len(raw) == 0 || raw[0] != '"' || json.Unmarshal(raw, &text) != nil {
		return "", fmt.Errorf("funding rate payload: %s = %s is not a JSON string", name, raw)
	}
	if !fundingRateDecimal.MatchString(text) {
		return "", fmt.Errorf("funding rate payload: %s = %q is not a decimal", name, text)
	}
	value, err := strconv.ParseFloat(text, 64)
	if err != nil || math.IsNaN(value) || math.IsInf(value, 0) {
		return "", fmt.Errorf("funding rate payload: %s = %q is not finite", name, text)
	}
	return text, nil
}

func fundingRateOptionalText(fields map[string]json.RawMessage, name string) (string, error) {
	raw, ok := fields[name]
	if !ok {
		return "", nil
	}
	var text string
	if len(raw) == 0 || raw[0] != '"' || json.Unmarshal(raw, &text) != nil {
		return "", fmt.Errorf("funding rate payload: %s = %s is not a JSON string", name, raw)
	}
	return text, nil
}
