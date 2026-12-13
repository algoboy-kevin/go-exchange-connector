package futures

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
)

// ExchangeInfo fetches GET /fapi/v1/exchangeInfo (public, unsigned) and
// returns the typed symbol/filter/rate-limit set. The caller uses the filters
// to round prices/quantities to the symbol's tick and step.
func (c *Client) ExchangeInfo(ctx context.Context) (*ExchangeInfo, error) {
	body, err := c.do(ctx, http.MethodGet, "/fapi/v1/exchangeInfo", nil, false)
	if err != nil {
		return nil, err
	}
	var out ExchangeInfo
	if err := json.Unmarshal(body, &out); err != nil {
		return nil, &transportError{err: err}
	}
	return &out, nil
}

// ─────────────────────────────────────────────────────────────
// Bulk market data (public, unsigned)
//
// The three methods below share one shape: no symbol asks the venue for every
// listed symbol in a SINGLE request (the whole-universe snapshot a bulk refresh
// needs), one symbol sends ?symbol= and narrows the answer to that symbol, and
// more than one symbol is a local validation error because these paths have no
// positional multi-symbol form (the venue's is a JSON `symbols` parameter,
// which this client does not send).
// ─────────────────────────────────────────────────────────────

// Ticker24h returns 24-hour rolling price-change statistics (GET
// /fapi/v1/ticker/24hr, public, unsigned, decimals as strings).
//
// No symbol: every listed symbol in ONE request — the whole-universe form,
// weight 40 on Binance USDⓈ-M and the heaviest public market-data call there.
// Cache it and refresh on a timer measured in tens of seconds; do not poll it
// per loop. One symbol: ?symbol= narrows the answer to that symbol for weight 1,
// and the venue then sends a single object, returned here as a one-element
// slice so both forms decode into the same type.
func (c *Client) Ticker24h(ctx context.Context, symbol ...string) ([]Ticker24h, error) {
	p, single, err := marketQuery(symbol)
	if err != nil {
		return nil, err
	}
	body, err := c.do(ctx, http.MethodGet, "/fapi/v1/ticker/24hr", p, false)
	if err != nil {
		return nil, err
	}
	if single {
		var one Ticker24h
		if err := json.Unmarshal(body, &one); err != nil {
			return nil, &transportError{err: err}
		}
		return []Ticker24h{one}, nil
	}
	var all []Ticker24h
	if err := json.Unmarshal(body, &all); err != nil {
		return nil, &transportError{err: err}
	}
	return all, nil
}

// BookTicker returns best bid/ask and their sizes (GET
// /fapi/v1/ticker/bookTicker, public, unsigned, decimals as strings).
//
// No symbol: every listed symbol's top of book in ONE request — weight 5 on
// Binance USDⓈ-M, the cheapest way to see the whole universe's spreads. One
// symbol: ?symbol= narrows it to that symbol for weight 2, returned as a
// one-element slice. The venue warns that the X-MBX-USED-WEIGHT-1M header is
// not accurate for this endpoint, so Usage() under-reports after a call here.
func (c *Client) BookTicker(ctx context.Context, symbol ...string) ([]BookTicker, error) {
	p, single, err := marketQuery(symbol)
	if err != nil {
		return nil, err
	}
	body, err := c.do(ctx, http.MethodGet, "/fapi/v1/ticker/bookTicker", p, false)
	if err != nil {
		return nil, err
	}
	if single {
		var one BookTicker
		if err := json.Unmarshal(body, &one); err != nil {
			return nil, &transportError{err: err}
		}
		return []BookTicker{one}, nil
	}
	var all []BookTicker
	if err := json.Unmarshal(body, &all); err != nil {
		return nil, &transportError{err: err}
	}
	return all, nil
}

// PremiumIndex returns mark price, index price, funding rate and next funding
// time (GET /fapi/v1/premiumIndex, public, unsigned, decimals as strings).
//
// No symbol: every listed symbol in ONE request — weight 10 on Binance USDⓈ-M.
// One symbol: ?symbol= narrows it to that symbol for weight 1, returned as a
// one-element slice. Fields the venue omits for a symbol (LastFundingRate for a
// contract without funding, EstimatedSettlePrice away from settlement) stay nil.
func (c *Client) PremiumIndex(ctx context.Context, symbol ...string) ([]PremiumIndex, error) {
	p, single, err := marketQuery(symbol)
	if err != nil {
		return nil, err
	}
	body, err := c.do(ctx, http.MethodGet, "/fapi/v1/premiumIndex", p, false)
	if err != nil {
		return nil, err
	}
	if single {
		var one PremiumIndex
		if err := json.Unmarshal(body, &one); err != nil {
			return nil, &transportError{err: err}
		}
		return []PremiumIndex{one}, nil
	}
	var all []PremiumIndex
	if err := json.Unmarshal(body, &all); err != nil {
		return nil, &transportError{err: err}
	}
	return all, nil
}

// marketQuery turns the optional symbol argument of a bulk market-data method
// into a query and reports whether a single symbol was asked for. No symbol
// means the all-symbols form: no parameter, so the venue answers the whole
// universe in one request. The symbol is checked locally with the same rule the
// spot client applies, so a malformed one never reaches the venue.
func marketQuery(symbol []string) (*params, bool, error) {
	switch len(symbol) {
	case 0:
		return nil, false, nil
	case 1:
		if !validMarketSymbol(symbol[0]) {
			return nil, false, invalidf("symbol %q", symbol[0])
		}
		p := newParams()
		p.add("symbol", symbol[0])
		return p, true, nil
	default:
		return nil, false, invalidf("%d symbols: these endpoints take no symbol or one; the venue's multi-symbol form is a `symbols` parameter this client does not send", len(symbol))
	}
}

// validMarketSymbol mirrors the spot client's rule: non-empty and free of
// whitespace and of characters that would break query encoding. It
// deliberately does not encode the venue's symbol grammar, which changes with
// each listing.
func validMarketSymbol(s string) bool {
	return s != "" && !strings.ContainsAny(s, " \t\r\n&=?#%\"'")
}
