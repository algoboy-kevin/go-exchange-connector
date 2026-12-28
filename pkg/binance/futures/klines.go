package futures

import (
	"context"
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
)

const (
	// KlinesMaxLimit is the venue maximum `limit` of GET /fapi/v1/klines.
	KlinesMaxLimit     = 1500
	klinesDefaultLimit = 500
	klinesPath         = "/fapi/v1/klines"
)

var klineIntervals = []Interval{
	Interval1m, Interval3m, Interval5m, Interval15m, Interval30m,
	Interval1h, Interval2h, Interval4h, Interval6h, Interval8h, Interval12h,
	Interval1d, Interval3d, Interval1w, Interval1M,
}

// Klines reads candlestick bars from GET /fapi/v1/klines (public, unsigned; the
// literal /fapi/v1 path on both Binance and Aster). At least one of Limit or
// StartMs must be set; invalid values are rejected before the request.
//
// The call is charged KlinesWeight(Limit) against the venue's per-IP weight
// budget, and Usage carries the X-MBX-USED-WEIGHT-1M the response reports; a
// 429 or 418 comes back as an *APIError that IsRateLimited classifies.
func (c *Client) Klines(ctx context.Context, req KlinesRequest) ([]Kline, error) {
	p, err := klinesQuery(req)
	if err != nil {
		return nil, err
	}
	body, err := c.do(ctx, http.MethodGet, klinesPath, p, false)
	if err != nil {
		return nil, err
	}
	var out []Kline
	if err := json.Unmarshal(body, &out); err != nil {
		return nil, &transportError{err: err}
	}
	return out, nil
}

// KlinesWeight returns the venue's per-IP request weight for one klines call
// with limit: [1,100) is 1, [100,500) 2, [500,1000] 5, above 1000 is 10. Limit
// 0 is the venue default of 500; an out-of-range limit returns 0.
func KlinesWeight(limit int) int {
	if limit == 0 {
		limit = klinesDefaultLimit
	}
	switch {
	case limit < 1 || limit > KlinesMaxLimit:
		return 0
	case limit < 100:
		return 1
	case limit < 500:
		return 2
	case limit <= 1000:
		return 5
	default:
		return 10
	}
}

func klinesQuery(req KlinesRequest) (*params, error) {
	if !validMarketSymbol(req.Symbol) {
		return nil, invalidf("symbol %q", req.Symbol)
	}
	if !validKlineInterval(req.Interval) {
		return nil, invalidf("interval %q: want one of %s", req.Interval, klineIntervalList())
	}
	if req.Limit < 0 || req.Limit > KlinesMaxLimit {
		return nil, invalidf("limit %d: want 0..%d", req.Limit, KlinesMaxLimit)
	}
	if req.StartMs < 0 || req.EndMs < 0 {
		return nil, invalidf("window start %d end %d: times cannot be negative", req.StartMs, req.EndMs)
	}
	if req.StartMs > 0 && req.EndMs > 0 && req.StartMs > req.EndMs {
		return nil, invalidf("window start %d is after end %d", req.StartMs, req.EndMs)
	}
	if req.Limit == 0 && req.StartMs == 0 {
		return nil, invalidf("klines needs a limit or a start time")
	}
	p := newParams()
	p.add("symbol", req.Symbol)
	p.add("interval", string(req.Interval))
	if req.StartMs > 0 {
		p.add("startTime", strconv.FormatInt(req.StartMs, 10))
	}
	if req.EndMs > 0 {
		p.add("endTime", strconv.FormatInt(req.EndMs, 10))
	}
	if req.Limit > 0 {
		p.add("limit", strconv.Itoa(req.Limit))
	}
	return p, nil
}

func validKlineInterval(interval Interval) bool {
	for _, v := range klineIntervals {
		if interval == v {
			return true
		}
	}
	return false
}

func klineIntervalList() string {
	names := make([]string, len(klineIntervals))
	for i, v := range klineIntervals {
		names[i] = string(v)
	}
	return strings.Join(names, ", ")
}
