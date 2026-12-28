package futures

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

const (
	// FundingRateHistoryMaxLimit is the venue maximum `limit` of GET /fapi/v1/fundingRate.
	FundingRateHistoryMaxLimit = 1000
	// FundingRateHistoryDefaultLimit is the page the venue answers when Limit is 0.
	FundingRateHistoryDefaultLimit = 100
	// FundingRateHistoryWeight is the weight one call charges: the endpoint sends
	// no X-MBX-USED-WEIGHT-1M header, so the client charges this constant itself (S4).
	FundingRateHistoryWeight = 1
	fundingRateHistoryPath   = "/fapi/v1/fundingRate"
)

var fundingRateDecimal = regexp.MustCompile(`^[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?$`)

// FundingRateHistory reads settlement funding rates from GET /fapi/v1/fundingRate
// (public, unsigned; the literal /fapi/v1 path on both Binance and Aster). A
// Limit above FundingRateHistoryMaxLimit is rejected before the request; an
// unknown symbol's empty array is an empty result. A page that returns the
// requested number of rows is full: NextFundingRateStartMs gives the next StartMs.
//
// The call charges FundingRateHistoryWeight against the shared per-venue weight
// budget; when the response carries no X-MBX-USED-WEIGHT-1M header the client
// adds the constant to Usage. A 429 or 418 comes back as an *APIError that
// IsRateLimited classifies.
func (c *Client) FundingRateHistory(ctx context.Context, req FundingRateHistoryRequest) ([]FundingRate, error) {
	p, err := fundingRateHistoryQuery(req)
	if err != nil {
		return nil, err
	}
	body, sawWeightHeader, err := c.doObservingWeightHeader(ctx, http.MethodGet, fundingRateHistoryPath, p, false)
	if err != nil {
		return nil, err
	}
	if !sawWeightHeader {
		c.usedWeight.Add(FundingRateHistoryWeight)
	}
	var rows []FundingRate
	if err := json.Unmarshal(body, &rows); err != nil {
		if venueErr, ok := fundingRateVenueError(body); ok {
			return nil, venueErr
		}
		return nil, &transportError{err: err}
	}
	if rows == nil {
		return nil, &transportError{err: fmt.Errorf("funding rate payload: %s is not an array", body)}
	}
	return rows, nil
}

// NextFundingRateStartMs returns the StartMs of the page after rows: the last
// row's fundingTime plus 1 when the page is full (len(rows) reaches limit, with
// Limit 0 meaning FundingRateHistoryDefaultLimit), and 0, false when it is not.
func NextFundingRateStartMs(rows []FundingRate, limit int) (int64, bool) {
	if limit <= 0 {
		limit = FundingRateHistoryDefaultLimit
	}
	if len(rows) == 0 || len(rows) < limit {
		return 0, false
	}
	return rows[len(rows)-1].FundingTime + 1, true
}

func fundingRateHistoryQuery(req FundingRateHistoryRequest) (*params, error) {
	if !validMarketSymbol(req.Symbol) {
		return nil, invalidf("symbol %q", req.Symbol)
	}
	if req.Limit < 0 || req.Limit > FundingRateHistoryMaxLimit {
		return nil, invalidf("limit %d: want 0..%d", req.Limit, FundingRateHistoryMaxLimit)
	}
	if req.StartMs < 0 || req.EndMs < 0 {
		return nil, invalidf("window start %d end %d: times cannot be negative", req.StartMs, req.EndMs)
	}
	if req.StartMs > 0 && req.EndMs > 0 && req.StartMs > req.EndMs {
		return nil, invalidf("window start %d is after end %d", req.StartMs, req.EndMs)
	}
	p := newParams()
	p.add("symbol", req.Symbol)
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

// fundingRateVenueError recognises an error body a venue returned with HTTP 200:
// Aster's {"status":"ERROR",...,"errorData":{...}} envelope and the Binance
// {"code":N,"msg":"..."} object. S4: such a body is a typed venue error, never an
// empty result.
func fundingRateVenueError(body []byte) (*APIError, bool) {
	var aster struct {
		Status    string                     `json:"status"`
		Type      string                     `json:"type"`
		Code      json.RawMessage            `json:"code"`
		ErrorData map[string]json.RawMessage `json:"errorData"`
	}
	if err := json.Unmarshal(body, &aster); err == nil && strings.EqualFold(aster.Status, "ERROR") {
		return &APIError{
			HTTPStatus: http.StatusOK,
			Code:       envelopeCode(aster.Code),
			Msg:        envelopeMessage(aster.Type, aster.ErrorData),
		}, true
	}
	var binance struct {
		Code int    `json:"code"`
		Msg  string `json:"msg"`
	}
	if err := json.Unmarshal(body, &binance); err == nil && (binance.Code != 0 || binance.Msg != "") {
		return &APIError{HTTPStatus: http.StatusOK, Code: binance.Code, Msg: binance.Msg}, true
	}
	return nil, false
}

func envelopeCode(raw json.RawMessage) int {
	text := strings.Trim(strings.TrimSpace(string(raw)), `"`)
	code, err := strconv.Atoi(text)
	if err != nil {
		return 0
	}
	return code
}

func envelopeMessage(kind string, errorData map[string]json.RawMessage) string {
	keys := make([]string, 0, len(errorData))
	for key := range errorData {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	messages := make([]string, 0, len(keys))
	for _, key := range keys {
		var text string
		if err := json.Unmarshal(errorData[key], &text); err != nil {
			text = strings.Trim(strings.TrimSpace(string(errorData[key])), `"`)
		}
		if text != "" {
			messages = append(messages, text)
		}
	}
	if len(messages) > 0 {
		return strings.Join(messages, "; ")
	}
	if kind != "" {
		return "venue rejected the request: " + kind
	}
	return "venue rejected the request"
}
