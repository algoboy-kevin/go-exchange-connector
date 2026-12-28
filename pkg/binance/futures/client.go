// Package futures implements a Binance USDⓈ-M (FUTURES) signed REST client
// for execution (Task 11A of S11).
//
// Decimals are carried as strings exactly as Binance sends and expects them —
// never float64 — so a caller's integer price/quantity formatting
// round-trips through the API without loss. Integer ids and timestamps are
// int64.
//
// Signing: every USER_DATA / TRADE method puts all parameters in the query
// string (GET, POST and DELETE alike), appends recvWindow then timestamp
// (local ms + the server offset learned by SyncTime), and appends
// signature = hex(HMAC_SHA256(APISecret, queryString)) last. The query is
// built in insertion order, so the string that is signed is byte-for-byte the
// string that is sent. X-MBX-APIKEY carries the key. The listenKey endpoints
// are signed with the API key header only (no timestamp, no signature) unless
// Config.SignListenKey puts them on the signer.
//
// A Config with a Signer switches the signed routes to the API-wallet
// contract Aster serves under /fapi/v3: the parameters are appended with
// nonce, signer and the Signer's EIP-712 signature instead of
// recvWindow/timestamp/HMAC, the request carries no X-MBX-APIKEY header, and
// every signed route moves to Config.APIPrefix. Public market data keeps its
// literal /fapi/v1 paths and stays unsigned.
package futures

import (
	"cmp"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

// Network selects the Binance environment used when Config.BaseURL is empty.
type Network string

const (
	// Mainnet is production USDⓈ-M futures (https://fapi.binance.com).
	Mainnet Network = "mainnet"
	// Testnet is the Binance futures testnet (https://demo-fapi.binance.com).
	Testnet Network = "testnet"
)

const (
	mainnetBaseURL = "https://fapi.binance.com"
	testnetBaseURL = "https://demo-fapi.binance.com"

	defaultAPIPrefix            = "/fapi/v1"
	defaultPositionRiskPath     = "/fapi/v3/positionRisk"
	defaultAccountPath          = "/fapi/v3/account"
	defaultBalancePath          = "/fapi/v2/balance"
	defaultLeverageBracketsPath = "/fapi/v1/leverageBracket"
	defaultRecvWindow           = 5 * time.Second
	defaultHTTPTimeout          = 10 * time.Second
)

// AsterSignerLike is the API-wallet request signer an Aster-style venue needs.
// It mirrors pkg/aster/futures.Signer method for method, so this package never
// imports that one and an Aster wallet signer satisfies both interfaces.
type AsterSignerLike interface {
	// Signer is the wallet address sent as the `signer` parameter.
	Signer() string
	// Sign returns the microsecond nonce and the signature over the encoded
	// parameter string. The request sends that string, then nonce, signer and
	// signature in that order.
	Sign(param string) (nonce int64, signature string, err error)
}

// Config configures a Client. Network picks a default host; BaseURL overrides
// it (tests point it at an httptest server). RecvWindow defaults to 5s, HTTP to
// a 10s timeout, APIPrefix to /fapi/v1, PositionRiskPath to
// /fapi/v3/positionRisk and AccountPath to /fapi/v3/account. A nil Signer keeps
// the HMAC path.
type Config struct {
	Network    Network
	BaseURL    string
	APIKey     string
	APISecret  string
	RecvWindow time.Duration
	HTTP       *http.Client
	// PositionRiskPath overrides the positionRisk route. It is an absolute
	// route and APIPrefix does not rewrite it. Default /fapi/v3/positionRisk
	// (Binance); Aster serves /fapi/v3/positionRisk too.
	PositionRiskPath string
	// AccountPath overrides the account route. It is an absolute route and
	// APIPrefix does not rewrite it. Default /fapi/v3/account (Binance);
	// Aster folds every collateral asset into
	// /fapi/v3/accountWithJoinMargin.
	AccountPath string
	// BalancePath overrides the balance route. It is an absolute route and
	// APIPrefix does not rewrite it. Default /fapi/v2/balance (Binance);
	// Aster serves the same read at /fapi/v3/balance.
	BalancePath string
	// LeverageBracketsPath overrides the leverage-bracket route. It is an
	// absolute route and APIPrefix does not rewrite it. Default
	// /fapi/v1/leverageBracket (Binance); Aster serves the plural
	// /fapi/v3/leverageBrackets.
	LeverageBracketsPath string
	// Signer replaces the HMAC credential on every signed route. nil is the
	// Binance path, unchanged.
	Signer AsterSignerLike
	// APIPrefix is the prefix of every signed route; public market-data
	// routes keep their literal /fapi/v1 paths. Empty means /fapi/v1.
	APIPrefix string
	// HTTPTimeout is the timeout of the client built when HTTP is nil. Empty
	// or zero means 10s.
	HTTPTimeout time.Duration
	// SignListenKey routes the listenKey lifecycle through Signer and
	// APIPrefix. false keeps the unsigned /fapi/v1/listenKey calls.
	SignListenKey bool
}

// Client is a Binance USDⓈ-M REST client. It is safe for concurrent use.
// It performs no retries: the caller decides how to react to each error
// (see IsUncertain / IsRateLimited / IsUnknownOrder).
type Client struct {
	baseURL    string
	apiKey     string
	apiSecret  string
	recvWindow time.Duration
	http       *http.Client

	apiPrefix            string
	signer               AsterSignerLike
	signListenKey        bool
	positionRiskPath     string
	accountPath          string
	balancePath          string
	leverageBracketsPath string

	// timeOffset is server−local in milliseconds, applied to every signed
	// timestamp. Updated by SyncTime.
	timeOffset atomic.Int64

	// Rate-limit headers captured from the most recent response.
	usedWeight    atomic.Int64
	orderCount10s atomic.Int64
	orderCount1m  atomic.Int64
}

// New builds a Client. Unknown networks are rejected; a missing BaseURL falls
// back to the network default. APIKey / APISecret may be empty (public
// endpoints such as time and exchangeInfo do not need them).
func New(cfg Config) (*Client, error) {
	base := strings.TrimRight(cfg.BaseURL, "/")
	if base == "" {
		switch cfg.Network {
		case "", Mainnet:
			base = mainnetBaseURL
		case Testnet:
			base = testnetBaseURL
		default:
			return nil, &ConfigError{Reason: "unknown network " + string(cfg.Network)}
		}
	}
	recv := cfg.RecvWindow
	if recv <= 0 {
		recv = defaultRecvWindow
	}
	hc := cfg.HTTP
	if hc == nil {
		hc = &http.Client{Timeout: cmp.Or(cfg.HTTPTimeout, defaultHTTPTimeout)}
	}
	return &Client{
		baseURL:    base,
		apiKey:     cfg.APIKey,
		apiSecret:  cfg.APISecret,
		recvWindow: recv,
		http:       hc,

		apiPrefix:            cmp.Or(cfg.APIPrefix, defaultAPIPrefix),
		signer:               cfg.Signer,
		signListenKey:        cfg.SignListenKey,
		positionRiskPath:     cmp.Or(cfg.PositionRiskPath, defaultPositionRiskPath),
		accountPath:          cmp.Or(cfg.AccountPath, defaultAccountPath),
		balancePath:          cmp.Or(cfg.BalancePath, defaultBalancePath),
		leverageBracketsPath: cmp.Or(cfg.LeverageBracketsPath, defaultLeverageBracketsPath),
	}, nil
}

// BaseURL returns the resolved REST base URL (useful for logging/tests).
func (c *Client) BaseURL() string { return c.baseURL }

// ─────────────────────────────────────────────────────────────
// Signed-query construction
// ─────────────────────────────────────────────────────────────

// params is an insertion-ordered key/value set. The order values are added is
// the order they are encoded, signed and sent — url.Values would sort keys
// alphabetically and is deliberately not used.
type params struct {
	keys []string
	vals map[string]string
}

func newParams() *params {
	return &params{vals: make(map[string]string)}
}

// add appends or replaces a parameter, preserving first-insertion order.
func (p *params) add(key, value string) {
	if _, ok := p.vals[key]; !ok {
		p.keys = append(p.keys, key)
	}
	p.vals[key] = value
}

// encode renders the params as an application/x-www-form-urlencoded string in
// insertion order.
func (p *params) encode() string {
	var b strings.Builder
	for i, k := range p.keys {
		if i > 0 {
			b.WriteByte('&')
		}
		b.WriteString(url.QueryEscape(k))
		b.WriteByte('=')
		b.WriteString(url.QueryEscape(p.vals[k]))
	}
	return b.String()
}

// signQuery returns hex(HMAC_SHA256(secret, payload)). The payload is the
// exact query string that will be sent.
func signQuery(secret, payload string) string {
	m := hmac.New(sha256.New, []byte(secret))
	m.Write([]byte(payload))
	return hex.EncodeToString(m.Sum(nil))
}

// signedPath places a signed route under APIPrefix. Public market-data routes
// keep their literal /fapi/v1 path and do not come through here.
func (c *Client) signedPath(route string) string { return c.apiPrefix + route }

// do executes an HTTP request against path. When signed, either the HMAC path
// appends recvWindow, timestamp and signature (in that order) to the encoded
// params, or — with a Signer configured — the params are signed once and the
// request carries nonce, signer and that signature instead, with no API key
// header. The signed text is byte-identical to the text sent before the
// signature: the venue re-derives it from the received parameters.
func (c *Client) do(ctx context.Context, method, path string, p *params, signed bool) ([]byte, error) {
	body, _, err := c.doObservingWeightHeader(ctx, method, path, p, signed)
	return body, err
}

// doObservingWeightHeader is do and reports whether the response carried an
// X-MBX-USED-WEIGHT-1M header, so an endpoint that omits it can charge its
// documented constant instead (S4).
func (c *Client) doObservingWeightHeader(ctx context.Context, method, path string, p *params, signed bool) ([]byte, bool, error) {
	q := ""
	if p != nil {
		q = p.encode()
	}
	if signed {
		switch {
		case c.signer == nil:
			if q != "" {
				q += "&"
			}
			q += "recvWindow=" + strconv.FormatInt(c.recvWindow.Milliseconds(), 10)
			ts := time.Now().UnixMilli() + c.timeOffset.Load()
			q += "&timestamp=" + strconv.FormatInt(ts, 10)
			q += "&signature=" + signQuery(c.apiSecret, q)
		default:
			nonce, signature, err := c.signer.Sign(q)
			if err != nil {
				return nil, false, &ConfigError{Reason: "sign request: " + err.Error()}
			}
			if q != "" {
				q += "&"
			}
			q += "nonce=" + strconv.FormatInt(nonce, 10)
			q += "&signer=" + c.signer.Signer()
			q += "&signature=" + signature
		}
	}

	u := c.baseURL + path
	if q != "" {
		u += "?" + q
	}

	req, err := http.NewRequestWithContext(ctx, method, u, nil)
	if err != nil {
		return nil, false, &transportError{err: err}
	}
	if c.signer == nil && c.apiKey != "" {
		req.Header.Set("X-MBX-APIKEY", c.apiKey)
	}

	resp, err := c.http.Do(req)
	if err != nil {
		return nil, false, &transportError{err: err}
	}
	defer resp.Body.Close()

	body, rerr := io.ReadAll(resp.Body)
	sawWeightHeader := resp.Header.Get("X-MBX-USED-WEIGHT-1M") != ""
	c.recordUsage(resp.Header)
	if rerr != nil {
		return nil, sawWeightHeader, &transportError{err: rerr}
	}
	if resp.StatusCode >= 400 {
		return nil, sawWeightHeader, parseAPIError(resp.StatusCode, resp.Header, body)
	}
	return body, sawWeightHeader, nil
}

// parseAPIError turns an error response body into an *APIError. Binance error
// bodies are {"code":N,"msg":"..."}; anything else (e.g. an HTML 502) keeps
// the HTTP status and the raw body as the message. The Retry-After header, sent
// on a 429 and on the 418 that follows repeated 429s, is carried on the error
// as a duration so the caller waits exactly as long as the venue asked.
func parseAPIError(status int, h http.Header, body []byte) *APIError {
	retryAfter := parseRetryAfter(h.Get("Retry-After"))
	var e struct {
		Code int    `json:"code"`
		Msg  string `json:"msg"`
	}
	if err := json.Unmarshal(body, &e); err == nil && (e.Code != 0 || e.Msg != "") {
		return &APIError{HTTPStatus: status, Code: e.Code, Msg: e.Msg, RetryAfter: retryAfter}
	}
	return &APIError{HTTPStatus: status, Msg: strings.TrimSpace(string(body)), RetryAfter: retryAfter}
}

// parseRetryAfter parses a Retry-After header. Binance sends delay-seconds
// (an integer number of seconds) on 429/418; the HTTP-date form is accepted
// too. Anything else — no header, a negative count, an unparsable value —
// yields 0, which callers must read as "the venue did not say".
func parseRetryAfter(raw string) time.Duration {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0
	}
	if secs, err := strconv.ParseInt(raw, 10, 64); err == nil {
		if secs <= 0 {
			return 0
		}
		return time.Duration(secs) * time.Second
	}
	if t, err := http.ParseTime(raw); err == nil {
		if d := time.Until(t); d > 0 {
			return d
		}
	}
	return 0
}

// recordUsage stores the rate-limit headers carried by every response.
func (c *Client) recordUsage(h http.Header) {
	setIfPresent(&c.usedWeight, h.Get("X-MBX-USED-WEIGHT-1M"))
	setIfPresent(&c.orderCount10s, h.Get("X-MBX-ORDER-COUNT-10S"))
	setIfPresent(&c.orderCount1m, h.Get("X-MBX-ORDER-COUNT-1M"))
}

func setIfPresent(dst *atomic.Int64, raw string) {
	if raw == "" {
		return
	}
	if v, err := strconv.ParseInt(strings.TrimSpace(raw), 10, 64); err == nil {
		dst.Store(v)
	}
}

// Usage reports the most recently observed rate-limit headers. A field stays
// at its previous value when the header was absent from the last response.
type Usage struct {
	UsedWeight1M  int64
	OrderCount10s int64
	OrderCount1M  int64
}

// Usage returns the last observed rate-limit usage counters.
func (c *Client) Usage() Usage {
	return Usage{
		UsedWeight1M:  c.usedWeight.Load(),
		OrderCount10s: c.orderCount10s.Load(),
		OrderCount1M:  c.orderCount1m.Load(),
	}
}

// ─────────────────────────────────────────────────────────────
// Time
// ─────────────────────────────────────────────────────────────

// SyncTime calls GET /fapi/v1/time and stores the server−local clock offset
// (atomic) used for the timestamp on every subsequent signed request. The
// offset is computed from the midpoint of the round trip to reduce skew.
func (c *Client) SyncTime(ctx context.Context) error {
	before := time.Now().UnixMilli()
	body, err := c.do(ctx, http.MethodGet, "/fapi/v1/time", nil, false)
	if err != nil {
		return err
	}
	after := time.Now().UnixMilli()

	var out struct {
		ServerTime int64 `json:"serverTime"`
	}
	if err := json.Unmarshal(body, &out); err != nil {
		return &transportError{err: err}
	}
	if out.ServerTime == 0 {
		return &transportError{err: errNoServerTime}
	}
	local := (before + after) / 2
	c.timeOffset.Store(out.ServerTime - local)
	return nil
}
