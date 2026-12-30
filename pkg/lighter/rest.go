package lighter

import (
	"context"
	"encoding/json"
	"math"
	"net/url"
	"strconv"
	"strings"
)

const (
	maxMarketID          = math.MaxInt16
	orderBooksMaxLimit   = 250
	recentTradesMaxLimit = 100
	tradesMaxLimit       = 100
	maxTimestampMs       = int64(5_000_000_000_000)
	minSigFigs           = 2
	maxSigFigs           = 6
)

// MarketFilter narrows orderBooks and orderBookDetails by market type.
type MarketFilter string

const (
	MarketFilterAll  MarketFilter = "all"
	MarketFilterSpot MarketFilter = "spot"
	MarketFilterPerp MarketFilter = "perp"
)

// OrderBooksRequest selects markets from GET /api/v1/orderBooks; a nil
// MarketID and an empty Filter leave the venue defaults.
type OrderBooksRequest struct {
	MarketID *int
	Filter   MarketFilter
}

// OrderBooks reads the venue's market metadata.
func (c *Client) OrderBooks(ctx context.Context, req OrderBooksRequest) (OrderBooks, error) {
	query, err := req.query()
	if err != nil {
		return OrderBooks{}, err
	}
	return fetch[OrderBooks](ctx, c, "/orderBooks", query, nil)
}

func (r OrderBooksRequest) query() (url.Values, error) {
	q := url.Values{}
	if err := setMarketID(q, r.MarketID); err != nil {
		return nil, err
	}
	if err := setMarketFilter(q, r.Filter); err != nil {
		return nil, err
	}
	return q, nil
}

// OrderBookDetailsRequest selects markets from GET /api/v1/orderBookDetails; a
// nil MarketID and an empty Filter leave the venue defaults.
type OrderBookDetailsRequest struct {
	MarketID *int
	Filter   MarketFilter
}

// OrderBookDetails reads each market's metadata, including its price and size
// decimals.
func (c *Client) OrderBookDetails(ctx context.Context, req OrderBookDetailsRequest) (OrderBookDetails, error) {
	query, err := req.query()
	if err != nil {
		return OrderBookDetails{}, err
	}
	return fetch[OrderBookDetails](ctx, c, "/orderBookDetails", query, nil)
}

func (r OrderBookDetailsRequest) query() (url.Values, error) {
	q := url.Values{}
	if err := setMarketID(q, r.MarketID); err != nil {
		return nil, err
	}
	if err := setMarketFilter(q, r.Filter); err != nil {
		return nil, err
	}
	return q, nil
}

// OrderBookOrdersRequest selects resting orders from GET
// /api/v1/orderBookOrders. Limit is required (1..250); SigFigs (2..6) and
// Mantissa (1, 2 or 5, only with SigFigs 5 or 6) group the book into levels.
type OrderBookOrdersRequest struct {
	MarketID int
	Limit    int
	SigFigs  int
	Mantissa int
}

// OrderBookOrders reads the best resting orders of a market's order book.
func (c *Client) OrderBookOrders(ctx context.Context, req OrderBookOrdersRequest) (OrderBookOrders, error) {
	query, err := req.query()
	if err != nil {
		return OrderBookOrders{}, err
	}
	return fetch[OrderBookOrders](ctx, c, "/orderBookOrders", query, nil)
}

func (r OrderBookOrdersRequest) query() (url.Values, error) {
	if err := validateMarketID(r.MarketID); err != nil {
		return nil, err
	}
	if r.Limit < 1 || r.Limit > orderBooksMaxLimit {
		return nil, invalidf("orderBookOrders limit %d is outside 1..%d", r.Limit, orderBooksMaxLimit)
	}
	if r.SigFigs != 0 && (r.SigFigs < minSigFigs || r.SigFigs > maxSigFigs) {
		return nil, invalidf("n_sig_figs %d is outside %d..%d", r.SigFigs, minSigFigs, maxSigFigs)
	}
	if r.Mantissa != 0 {
		if r.Mantissa != 1 && r.Mantissa != 2 && r.Mantissa != 5 {
			return nil, invalidf("mantissa %d is not 1, 2 or 5", r.Mantissa)
		}
		if r.SigFigs != 5 && r.SigFigs != 6 {
			return nil, invalidf("mantissa requires n_sig_figs 5 or 6, got %d", r.SigFigs)
		}
	}
	q := url.Values{}
	q.Set("market_id", strconv.Itoa(r.MarketID))
	q.Set("limit", strconv.Itoa(r.Limit))
	if r.SigFigs != 0 {
		q.Set("n_sig_figs", strconv.Itoa(r.SigFigs))
	}
	if r.Mantissa != 0 {
		q.Set("mantissa", strconv.Itoa(r.Mantissa))
	}
	return q, nil
}

// RecentTradesRequest selects recent trades from GET /api/v1/recentTrades.
// Limit is required and bounded to 1..100.
type RecentTradesRequest struct {
	MarketID int
	Limit    int
}

// RecentTrades reads the most recent trades of a market.
func (c *Client) RecentTrades(ctx context.Context, req RecentTradesRequest) (Trades, error) {
	query, err := req.query()
	if err != nil {
		return Trades{}, err
	}
	return fetch[Trades](ctx, c, "/recentTrades", query, nil)
}

func (r RecentTradesRequest) query() (url.Values, error) {
	if err := validateMarketID(r.MarketID); err != nil {
		return nil, err
	}
	if r.Limit < 1 || r.Limit > recentTradesMaxLimit {
		return nil, invalidf("recentTrades limit %d is outside 1..%d", r.Limit, recentTradesMaxLimit)
	}
	q := url.Values{}
	q.Set("market_id", strconv.Itoa(r.MarketID))
	q.Set("limit", strconv.Itoa(r.Limit))
	return q, nil
}

// TradesRequest selects fills from GET /api/v1/trades. SortBy is required;
// Limit is required and bounded to 1..100; empty optional fields are omitted
// and Authorization, when set, is sent as the Authorization header.
type TradesRequest struct {
	Authorization          string
	MarketID               *int
	MarketType             string
	AccountIndex           *int64
	OrderIndex             *int64
	OrderIndexStr          string
	SortBy                 string
	SortDir                string
	Cursor                 string
	From                   *int64
	AskFilter              *int
	Role                   string
	Type                   string
	Limit                  int
	Aggregate              bool
	SkipAskOrderID         string
	SkipBidOrderID         string
	IntegratorAccountIndex *int64
}

// Trades reads fills of a market or account.
func (c *Client) Trades(ctx context.Context, req TradesRequest) (Trades, error) {
	query, header, err := req.query()
	if err != nil {
		return Trades{}, err
	}
	return fetch[Trades](ctx, c, "/trades", query, header)
}

func (r TradesRequest) query() (url.Values, map[string]string, error) {
	q := url.Values{}
	if err := setMarketID(q, r.MarketID); err != nil {
		return nil, nil, err
	}
	if r.MarketType != "" {
		if err := validateOption("market_type", r.MarketType, []string{"all", "spot", "perp", "bo"}); err != nil {
			return nil, nil, err
		}
		q.Set("market_type", r.MarketType)
	}
	if r.SortBy == "" {
		return nil, nil, invalidf("sort_by is required")
	}
	if err := validateOption("sort_by", r.SortBy, []string{"block_height", "timestamp", "trade_id"}); err != nil {
		return nil, nil, err
	}
	if r.SortDir != "" {
		if err := validateOption("sort_dir", r.SortDir, []string{"desc"}); err != nil {
			return nil, nil, err
		}
		q.Set("sort_dir", r.SortDir)
	}
	if r.Role != "" {
		if err := validateOption("role", r.Role, []string{"all", "maker", "taker"}); err != nil {
			return nil, nil, err
		}
		q.Set("role", r.Role)
	}
	if r.Type != "" {
		if err := validateOption("type", r.Type, []string{"all", "trade", "liquidation", "deleverage", "market-settlement"}); err != nil {
			return nil, nil, err
		}
		q.Set("type", r.Type)
	}
	if r.Limit < 1 || r.Limit > tradesMaxLimit {
		return nil, nil, invalidf("trades limit %d is outside 1..%d", r.Limit, tradesMaxLimit)
	}
	if r.AccountIndex != nil {
		if *r.AccountIndex < 0 {
			return nil, nil, invalidf("account_index %d is negative", *r.AccountIndex)
		}
		q.Set("account_index", strconv.FormatInt(*r.AccountIndex, 10))
	}
	if r.Aggregate && r.AccountIndex == nil {
		return nil, nil, invalidf("aggregate requires account_index")
	}
	if r.OrderIndex != nil {
		if *r.OrderIndex < 0 {
			return nil, nil, invalidf("order_index %d is negative", *r.OrderIndex)
		}
		q.Set("order_index", strconv.FormatInt(*r.OrderIndex, 10))
	}
	if r.OrderIndexStr != "" {
		q.Set("order_index_str", r.OrderIndexStr)
	}
	if r.Cursor != "" {
		q.Set("cursor", r.Cursor)
	}
	if r.From != nil {
		if *r.From < -1 {
			return nil, nil, invalidf("from %d is below -1", *r.From)
		}
		q.Set("from", strconv.FormatInt(*r.From, 10))
	}
	if r.AskFilter != nil {
		if *r.AskFilter != -1 && *r.AskFilter != 0 && *r.AskFilter != 1 {
			return nil, nil, invalidf("ask_filter %d is not -1, 0 or 1", *r.AskFilter)
		}
		q.Set("ask_filter", strconv.Itoa(*r.AskFilter))
	}
	if r.IntegratorAccountIndex != nil {
		if *r.IntegratorAccountIndex < -1 {
			return nil, nil, invalidf("integrator_account_index %d is below -1", *r.IntegratorAccountIndex)
		}
		q.Set("integrator_account_index", strconv.FormatInt(*r.IntegratorAccountIndex, 10))
	}
	if r.SkipAskOrderID != "" {
		q.Set("skip_ask_order_id", r.SkipAskOrderID)
	}
	if r.SkipBidOrderID != "" {
		q.Set("skip_bid_order_id", r.SkipBidOrderID)
	}
	q.Set("sort_by", r.SortBy)
	q.Set("limit", strconv.Itoa(r.Limit))
	if r.Aggregate {
		q.Set("aggregate", "true")
	}
	var header map[string]string
	if r.Authorization != "" {
		header = map[string]string{"Authorization": r.Authorization}
	}
	return q, header, nil
}

// CandlesRequest selects candles from GET /api/v1/candles. MarketID,
// Resolution, StartTimestamp, EndTimestamp and CountBack are required;
// Resolution is one of 1m, 5m, 15m, 30m, 1h, 4h, 12h, 1d and the timestamps are
// Unix milliseconds within 0..5000000000000.
type CandlesRequest struct {
	MarketID          int
	Resolution        string
	StartTimestamp    int64
	EndTimestamp      int64
	CountBack         int64
	SetTimestampToEnd bool
	MergeMarkPrice    bool
}

// Candles reads up to 500 candles of a market.
func (c *Client) Candles(ctx context.Context, req CandlesRequest) (Candles, error) {
	query, err := req.query()
	if err != nil {
		return Candles{}, err
	}
	return fetch[Candles](ctx, c, "/candles", query, nil)
}

var candleResolutions = []string{"1m", "5m", "15m", "30m", "1h", "4h", "12h", "1d"}

func (r CandlesRequest) query() (url.Values, error) {
	if err := validateMarketID(r.MarketID); err != nil {
		return nil, err
	}
	if err := validateOption("resolution", r.Resolution, candleResolutions); err != nil {
		return nil, err
	}
	if err := validateTimestamp("start_timestamp", r.StartTimestamp); err != nil {
		return nil, err
	}
	if err := validateTimestamp("end_timestamp", r.EndTimestamp); err != nil {
		return nil, err
	}
	if r.StartTimestamp > 0 && r.EndTimestamp > 0 && r.StartTimestamp > r.EndTimestamp {
		return nil, invalidf("start_timestamp %d is after end_timestamp %d", r.StartTimestamp, r.EndTimestamp)
	}
	if r.CountBack < 0 {
		return nil, invalidf("count_back %d is negative", r.CountBack)
	}
	q := url.Values{}
	q.Set("market_id", strconv.Itoa(r.MarketID))
	q.Set("resolution", r.Resolution)
	q.Set("start_timestamp", strconv.FormatInt(r.StartTimestamp, 10))
	q.Set("end_timestamp", strconv.FormatInt(r.EndTimestamp, 10))
	q.Set("count_back", strconv.FormatInt(r.CountBack, 10))
	if r.SetTimestampToEnd {
		q.Set("set_timestamp_to_end", "true")
	}
	if r.MergeMarkPrice {
		q.Set("merge_mark_price", "true")
	}
	return q, nil
}

func validateTimestamp(name string, value int64) error {
	if value < 0 || value > maxTimestampMs {
		return invalidf("%s %d is outside 0..%d", name, value, maxTimestampMs)
	}
	return nil
}

// FundingsRequest selects a market's funding history from GET /api/v1/fundings.
// MarketID and Resolution (1h or 1d) are required; the timestamps are Unix
// milliseconds within 0..5000000000000 and CountBack is the backward-window
// hint when StartTimestamp is 0.
type FundingsRequest struct {
	MarketID       int
	Resolution     string
	StartTimestamp int64
	EndTimestamp   int64
	CountBack      int64
}

// Fundings reads up to 750 funding entries of a market's history.
func (c *Client) Fundings(ctx context.Context, req FundingsRequest) (Fundings, error) {
	query, err := req.query()
	if err != nil {
		return Fundings{}, err
	}
	return fetch[Fundings](ctx, c, "/fundings", query, nil)
}

var fundingResolutions = []string{"1h", "1d"}

func (r FundingsRequest) query() (url.Values, error) {
	if err := validateMarketID(r.MarketID); err != nil {
		return nil, err
	}
	if err := validateOption("resolution", r.Resolution, fundingResolutions); err != nil {
		return nil, err
	}
	if err := validateTimestamp("start_timestamp", r.StartTimestamp); err != nil {
		return nil, err
	}
	if err := validateTimestamp("end_timestamp", r.EndTimestamp); err != nil {
		return nil, err
	}
	if r.StartTimestamp > 0 && r.EndTimestamp > 0 && r.StartTimestamp > r.EndTimestamp {
		return nil, invalidf("start_timestamp %d is after end_timestamp %d", r.StartTimestamp, r.EndTimestamp)
	}
	if r.CountBack < 0 {
		return nil, invalidf("count_back %d is negative", r.CountBack)
	}
	q := url.Values{}
	q.Set("market_id", strconv.Itoa(r.MarketID))
	q.Set("resolution", r.Resolution)
	q.Set("start_timestamp", strconv.FormatInt(r.StartTimestamp, 10))
	q.Set("end_timestamp", strconv.FormatInt(r.EndTimestamp, 10))
	q.Set("count_back", strconv.FormatInt(r.CountBack, 10))
	return q, nil
}

// FundingRates reads funding rates across venues.
func (c *Client) FundingRates(ctx context.Context) (FundingRates, error) {
	return fetch[FundingRates](ctx, c, "/funding-rates", nil, nil)
}

// AccountLimitsRequest selects the limits of one account from
// GET /api/v1/accountLimits; Authorization is the account's signed auth token,
// which the venue requires.
type AccountLimitsRequest struct {
	AccountIndex  int64
	Authorization string
}

// AccountLimits reads one account's limits, including its user_tier.
func (c *Client) AccountLimits(ctx context.Context, req AccountLimitsRequest) (AccountLimits, error) {
	if req.AccountIndex < 0 {
		return AccountLimits{}, invalidf("account_index %d is negative", req.AccountIndex)
	}
	token := strings.TrimSpace(req.Authorization)
	if token == "" {
		return AccountLimits{}, invalidf("accountLimits requires an authorization token")
	}
	query := url.Values{}
	query.Set("account_index", strconv.FormatInt(req.AccountIndex, 10))
	header := map[string]string{"Authorization": token}
	return fetch[AccountLimits](ctx, c, "/accountLimits", query, header)
}

func fetch[T any](ctx context.Context, c *Client, path string, query url.Values, header map[string]string) (T, error) {
	var out T
	body, err := c.getRawWithHeader(ctx, path, query, header)
	if err != nil {
		return out, err
	}
	if err := json.Unmarshal(body, &out); err != nil {
		return out, &unreadableResponseError{err: err}
	}
	return out, nil
}

func setMarketID(q url.Values, marketID *int) error {
	if marketID == nil {
		return nil
	}
	if err := validateMarketID(*marketID); err != nil {
		return err
	}
	q.Set("market_id", strconv.Itoa(*marketID))
	return nil
}

func setMarketFilter(q url.Values, filter MarketFilter) error {
	if filter == "" {
		return nil
	}
	allowed := []string{string(MarketFilterAll), string(MarketFilterSpot), string(MarketFilterPerp)}
	if err := validateOption("filter", string(filter), allowed); err != nil {
		return err
	}
	q.Set("filter", string(filter))
	return nil
}

func validateMarketID(marketID int) error {
	if marketID < 0 || marketID > maxMarketID {
		return invalidf("unknown market_id %d: outside 0..%d", marketID, maxMarketID)
	}
	return nil
}

func validateOption(name, value string, allowed []string) error {
	for _, candidate := range allowed {
		if value == candidate {
			return nil
		}
	}
	return invalidf("%s %q is not one of %s", name, value, strings.Join(allowed, ", "))
}
