package futures

import (
	"context"
	"encoding/json"
	"net/http"
	"strconv"
)

const (
	incomeMaxLimit = 1000
)

// Income reads the venue's income history (GET <prefix>/income, signed;
// /fapi/v1/income on Binance, /fapi/v3/income on Aster). A bounded StartMs..EndMs
// window is walked by narrowing it until every page is complete, so no row is
// lost when rows share a millisecond; a window with no start or end is one
// request over the venue's default window.
func (c *Client) Income(ctx context.Context, req IncomeReq) ([]Income, error) {
	if req.StartMs > 0 && req.EndMs > 0 && req.StartMs > req.EndMs {
		return nil, invalidf("income window start %d is after end %d", req.StartMs, req.EndMs)
	}
	limit := incomePageLimit(req.Limit)
	if req.StartMs <= 0 || req.EndMs <= 0 {
		return c.incomePage(ctx, req, 0, 0, limit)
	}
	return c.incomeWindow(ctx, req, req.StartMs, req.EndMs, limit)
}

func incomePageLimit(requested int) int {
	if requested <= 0 || requested > incomeMaxLimit {
		return incomeMaxLimit
	}
	return requested
}

func (c *Client) incomeWindow(ctx context.Context, req IncomeReq, startMs, endMs int64, limit int) ([]Income, error) {
	rows, err := c.incomePage(ctx, req, startMs, endMs, limit)
	if err != nil {
		return nil, err
	}
	if len(rows) < limit || startMs >= endMs {
		return rows, nil
	}
	mid := startMs + (endMs-startMs)/2
	left, err := c.incomeWindow(ctx, req, startMs, mid, limit)
	if err != nil {
		return nil, err
	}
	right, err := c.incomeWindow(ctx, req, mid+1, endMs, limit)
	if err != nil {
		return nil, err
	}
	return append(left, right...), nil
}

func (c *Client) incomePage(ctx context.Context, req IncomeReq, startMs, endMs int64, limit int) ([]Income, error) {
	p := newParams()
	if req.Symbol != "" {
		p.add("symbol", req.Symbol)
	}
	if req.IncomeType != "" {
		p.add("incomeType", req.IncomeType)
	}
	if startMs > 0 && endMs > 0 {
		p.add("startTime", strconv.FormatInt(startMs, 10))
		p.add("endTime", strconv.FormatInt(endMs, 10))
	}
	p.add("limit", strconv.Itoa(limit))
	body, err := c.do(ctx, http.MethodGet, c.signedPath("/income"), p, true)
	if err != nil {
		return nil, err
	}
	var out []Income
	if err := json.Unmarshal(body, &out); err != nil {
		return nil, &transportError{err: err}
	}
	return out, nil
}
