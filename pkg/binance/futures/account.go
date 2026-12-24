package futures

import (
	"context"
	"encoding/json"
	"net/http"
	"strconv"
)

// PositionRisk lists current position risk (GET the position-risk route, signed,
// no symbol filter; default /fapi/v3/positionRisk).
func (c *Client) PositionRisk(ctx context.Context) ([]PositionRisk, error) {
	body, err := c.do(ctx, http.MethodGet, c.positionRiskPath, nil, true)
	if err != nil {
		return nil, err
	}
	var out []PositionRisk
	if err := json.Unmarshal(body, &out); err != nil {
		return nil, &transportError{err: err}
	}
	return out, nil
}

// Balance reads every asset's wallet balance (GET the balance route, signed,
// parameterless; default /fapi/v2/balance).
func (c *Client) Balance(ctx context.Context) ([]Balance, error) {
	body, err := c.do(ctx, http.MethodGet, c.balancePath, nil, true)
	if err != nil {
		return nil, err
	}
	var out []Balance
	if err := json.Unmarshal(body, &out); err != nil {
		return nil, &transportError{err: err}
	}
	return out, nil
}

// Account reads the account summary (GET the account route, signed,
// parameterless; default /fapi/v3/account).
func (c *Client) Account(ctx context.Context) (Account, error) {
	body, err := c.do(ctx, http.MethodGet, c.accountPath, nil, true)
	if err != nil {
		return Account{}, err
	}
	var out Account
	if err := json.Unmarshal(body, &out); err != nil {
		return Account{}, &transportError{err: err}
	}
	return out, nil
}

// LeverageBrackets reads the notional-and-leverage ladder of every symbol (GET
// the leverage-bracket route, signed, parameterless; default
// /fapi/v1/leverageBracket). A symbol parameter would switch the venue to its
// single-object answer, so this read never sends one.
func (c *Client) LeverageBrackets(ctx context.Context) ([]Bracket, error) {
	body, err := c.do(ctx, http.MethodGet, c.leverageBracketsPath, nil, true)
	if err != nil {
		return nil, err
	}
	var out []Bracket
	if err := json.Unmarshal(body, &out); err != nil {
		return nil, &transportError{err: err}
	}
	return out, nil
}

// SetLeverage sets the leverage for a symbol (POST <prefix>/leverage, signed).
func (c *Client) SetLeverage(ctx context.Context, symbol string, leverage int) error {
	p := newParams()
	p.add("symbol", symbol)
	p.add("leverage", strconv.Itoa(leverage))
	_, err := c.do(ctx, http.MethodPost, c.signedPath("/leverage"), p, true)
	return err
}

// SetMarginType sets the margin type for a symbol (POST <prefix>/marginType,
// signed). marginType is "ISOLATED" or "CROSSED". Binance code −4046
// ("No need to change margin type") is treated as success.
func (c *Client) SetMarginType(ctx context.Context, symbol, marginType string) error {
	p := newParams()
	p.add("symbol", symbol)
	p.add("marginType", marginType)
	_, err := c.do(ctx, http.MethodPost, c.signedPath("/marginType"), p, true)
	if isBinanceCode(err, -4046) {
		return nil
	}
	return err
}

// PositionMode reports whether hedge mode (dual-side positions) is enabled
// (GET <prefix>/positionSide/dual, signed).
func (c *Client) PositionMode(ctx context.Context) (bool, error) {
	body, err := c.do(ctx, http.MethodGet, c.signedPath("/positionSide/dual"), nil, true)
	if err != nil {
		return false, err
	}
	var out struct {
		DualSidePosition bool `json:"dualSidePosition"`
	}
	if err := json.Unmarshal(body, &out); err != nil {
		return false, &transportError{err: err}
	}
	return out.DualSidePosition, nil
}

// SetPositionMode switches between one-way and hedge mode
// (POST <prefix>/positionSide/dual, signed). Binance code −4059
// ("No need to change position side") is treated as success.
func (c *Client) SetPositionMode(ctx context.Context, dual bool) error {
	p := newParams()
	p.add("dualSidePosition", strconv.FormatBool(dual))
	_, err := c.do(ctx, http.MethodPost, c.signedPath("/positionSide/dual"), p, true)
	if isBinanceCode(err, -4059) {
		return nil
	}
	return err
}

// isBinanceCode reports whether err is an *APIError carrying code.
func isBinanceCode(err error, code int) bool {
	if err == nil {
		return false
	}
	return codeOf(err) == code
}
