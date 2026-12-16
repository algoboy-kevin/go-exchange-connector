package futures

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

// Bracket is one symbol's notional-and-leverage ladder, as returned by
// GET /fapi/v1/leverageBracket (Binance) and GET /fapi/v3/leverageBrackets
// (Aster). Binance answers one object per symbol in an array.
type Bracket struct {
	Symbol   string        `json:"symbol"`
	Brackets []BracketTier `json:"brackets"`
}

// BracketTier is one step of a symbol's ladder. InitialLeverage is the cap
// inside [NotionalFloor, NotionalCap), MaintMarginRatio a fraction (0.0065 is
// 0.65%) and Cum the venue's running maintenance-margin sum. The venue sends
// these as JSON numbers, so they stay float64.
type BracketTier struct {
	Bracket          int     `json:"bracket"`
	InitialLeverage  float64 `json:"initialLeverage"`
	NotionalCap      float64 `json:"notionalCap"`
	NotionalFloor    float64 `json:"notionalFloor"`
	MaintMarginRatio float64 `json:"maintMarginRatio"`
	Cum              float64 `json:"cum"`
}
