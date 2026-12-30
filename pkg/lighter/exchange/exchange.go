// Package exchange is Lighter's signed-execution client: it signs L2
// transactions from the API-key nonce lane, posts them to sendTx or
// sendTxBatch, and resolves each item to a typed result.
package exchange

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/algoboy-kevin/go-exchange-connector/pkg/lighter"
	sdkclient "github.com/elliottech/lighter-go/client"
)

const (
	apiPrefix              = "/api/v1"
	venueOK                = 200
	defaultHTTPTimeout     = 10 * time.Second
	maxResponseBytes       = 8 << 20
	defaultConfirmTimeout  = 5 * time.Second
	defaultConfirmInterval = 200 * time.Millisecond
)

// Config configures a Client. APIKey is the hex private key that signs for the
// API-key lane (32-byte ECDSA, or 40-byte legacy Schnorr); the lane's nonces
// come from the lane's own strictly incremental sequence, seeded from nextNonce
// at construction and reseeded by SeedNonce.
type Config struct {
	Network      lighter.Network // mainnet (default) | testnet
	BaseURL      string          // overrides Network
	ChainID      uint32          // 0 selects the network's chain id: 304 mainnet, 300 testnet
	APIKey       string          // hex private key: 32-byte ECDSA or 40-byte legacy Schnorr
	AccountIndex int64
	APIKeyIndex  uint8
	HTTP         *http.Client
	HTTPTimeout  time.Duration // applied when HTTP is nil or carries no timeout; zero selects 10s

	// Quota is the action-quota budget every request is charged to; nil builds
	// one from QuotaConfig.
	Quota *lighter.Quota

	// QuotaConfig configures the budget New builds when Quota is nil. An empty
	// Tier selects the account tier detected from accountLimits; an explicit
	// Tier wins over detection.
	QuotaConfig lighter.QuotaConfig

	// ConfirmTimeout bounds the wait for a signed transaction's venue status;
	// zero selects 5s. ConfirmInterval is the read spacing while the venue
	// reports the transaction pending; zero or negative selects 200ms.
	ConfirmTimeout  time.Duration
	ConfirmInterval time.Duration
}

// Client signs and submits Lighter transactions. It is safe for concurrent use.
type Client struct {
	rest    *lighter.Client
	signer  *lighter.Signer
	account *sdkclient.TxClient
	baseURL string
	http    *http.Client
	quota   *lighter.Quota

	accountIndex int64
	apiKeyIndex  uint8
	chainID      uint32

	markets map[int64]Market

	confirmTimeout  time.Duration
	confirmInterval time.Duration
}

// New builds a Client, reads each market's decimals from orderBookDetails and
// seeds the API-key nonce lane from nextNonce, so the client can place
// immediately.
func New(ctx context.Context, cfg Config) (*Client, error) {
	if cfg.ConfirmTimeout < 0 {
		return nil, &lighter.ConfigError{Reason: "negative confirm timeout"}
	}
	if err := validateAPIKeyShape(cfg.APIKey); err != nil {
		return nil, err
	}
	hc := buildHTTPClient(cfg.HTTP, cfg.HTTPTimeout)
	probe, err := lighter.New(lighter.Config{
		Network: cfg.Network,
		BaseURL: cfg.BaseURL,
		HTTP:    hc,
	})
	if err != nil {
		return nil, err
	}
	chainID := cfg.ChainID
	if chainID == 0 {
		chainID = probe.ChainID()
	}
	signer, err := lighter.NewSigner(lighter.SignerConfig{
		APIKey:       cfg.APIKey,
		AccountIndex: cfg.AccountIndex,
		APIKeyIndex:  cfg.APIKeyIndex,
		ChainID:      chainID,
	})
	if err != nil {
		return nil, &lighter.ConfigError{Reason: "api key is not a usable signing key"}
	}
	quota, err := newQuota(ctx, cfg, probe, signer)
	if err != nil {
		return nil, err
	}
	rest, err := lighter.New(lighter.Config{
		Network: cfg.Network,
		BaseURL: cfg.BaseURL,
		HTTP:    hc,
		Quota:   quota,
	})
	if err != nil {
		return nil, err
	}
	// pkg/lighter.Signer covers the L2 order forms only; S5's L2UpdateLeverage
	// and L2UpdateMargin are signed by the same SDK client construction.
	accountTx, err := sdkclient.NewTxClient(nil, cfg.APIKey, cfg.AccountIndex, cfg.APIKeyIndex, chainID)
	if err != nil {
		return nil, &lighter.ConfigError{Reason: "api key is not a usable signing key"}
	}
	markets, err := readMarkets(ctx, rest, quota)
	if err != nil {
		return nil, err
	}
	confirmTimeout := cfg.ConfirmTimeout
	if confirmTimeout == 0 {
		confirmTimeout = defaultConfirmTimeout
	}
	confirmInterval := cfg.ConfirmInterval
	if confirmInterval <= 0 {
		confirmInterval = defaultConfirmInterval
	}
	c := &Client{
		rest:            rest,
		signer:          signer,
		account:         accountTx,
		baseURL:         rest.BaseURL(),
		http:            hc,
		quota:           quota,
		accountIndex:    cfg.AccountIndex,
		apiKeyIndex:     cfg.APIKeyIndex,
		chainID:         chainID,
		markets:         markets,
		confirmTimeout:  confirmTimeout,
		confirmInterval: confirmInterval,
	}
	if err := c.SeedNonce(ctx); err != nil {
		return nil, err
	}
	return c, nil
}

func buildHTTPClient(given *http.Client, timeout time.Duration) *http.Client {
	if timeout <= 0 {
		timeout = defaultHTTPTimeout
	}
	if given == nil {
		return &http.Client{Timeout: timeout}
	}
	if given.Timeout > 0 {
		return given
	}
	clone := *given
	clone.Timeout = timeout
	return &clone
}

// validateAPIKeyShape reports only the shape of the key, never its bytes.
func validateAPIKeyShape(key string) error {
	trimmed := strings.TrimSpace(key)
	trimmed = strings.TrimPrefix(strings.TrimPrefix(trimmed, "0x"), "0X")
	if trimmed == "" {
		return &lighter.ConfigError{Reason: "api key is empty"}
	}
	if _, err := hex.DecodeString(trimmed); err != nil {
		return &lighter.ConfigError{Reason: "api key is not valid hex (" + strconv.Itoa(len(trimmed)) + " hex characters; want 64 for ECDSA or 80 for legacy Schnorr)"}
	}
	switch len(trimmed) {
	case 64, 80:
		return nil
	}
	return &lighter.ConfigError{Reason: "api key has " + strconv.Itoa(len(trimmed)) + " hex characters; want 64 (ECDSA) or 80 (legacy Schnorr)"}
}

func readMarkets(ctx context.Context, rest *lighter.Client, quota *lighter.Quota) (map[int64]Market, error) {
	var details lighter.OrderBookDetails
	err := quota.Do(ctx, lighter.Action{Endpoint: "orderBookDetails"}, func(ctx context.Context) error {
		var err error
		details, err = rest.OrderBookDetails(ctx, lighter.OrderBookDetailsRequest{})
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("lighter: read market details: %w", err)
	}
	markets := make(map[int64]Market, len(details.Perps)+len(details.Spot))
	for _, list := range [][]lighter.OrderBookDetail{details.Perps, details.Spot} {
		for _, detail := range list {
			markets[detail.MarketID] = Market{
				MarketID:       detail.MarketID,
				Symbol:         detail.Symbol,
				MarketType:     detail.MarketType,
				PriceDecimals:  detail.PriceDecimals,
				SizeDecimals:   detail.SizeDecimals,
				MinBaseAmount:  string(detail.MinBaseAmount),
				MinQuoteAmount: string(detail.MinQuoteAmount),
			}
		}
	}
	if len(markets) == 0 {
		return nil, errors.New("lighter: orderBookDetails returned no markets")
	}
	return markets, nil
}

// BaseURL is the REST base the client talks to.
func (c *Client) BaseURL() string { return c.baseURL }

// AccountIndex is the Lighter account the client signs for.
func (c *Client) AccountIndex() int64 { return c.accountIndex }

// APIKeyIndex is the API key index the client signs with.
func (c *Client) APIKeyIndex() uint8 { return c.apiKeyIndex }

// ChainID is the signing chain id: 304 mainnet, 300 testnet.
func (c *Client) ChainID() uint32 { return c.chainID }

// Quota returns one snapshot per action-quota bucket the configured tier charges.
func (c *Client) Quota() []lighter.BucketSnapshot { return c.quota.Snapshot() }

// NonceLane is the API-key nonce lane every transaction nonce comes from.
func (c *Client) NonceLane() *lighter.NonceLane {
	return c.rest.NonceLane(c.accountIndex, c.apiKeyIndex)
}

// SeedNonce reads nextNonce (weight 6) and seeds or resyncs the nonce lane. An
// API-server refusal of sendTx or sendTxBatch consumes no venue nonce, so the
// lane must be resynced before the next send.
func (c *Client) SeedNonce(ctx context.Context) error {
	return c.quota.Do(ctx, lighter.Action{Endpoint: "nextNonce"}, func(ctx context.Context) error {
		_, err := c.rest.SeedNonce(ctx, c.accountIndex, c.apiKeyIndex)
		return err
	})
}

// Market returns the cached orderBookDetails entry of marketIndex.
func (c *Client) Market(marketIndex int64) (Market, bool) {
	market, ok := c.markets[marketIndex]
	return market, ok
}

// Markets returns every cached market, ordered by market id.
func (c *Client) Markets() []Market {
	out := make([]Market, 0, len(c.markets))
	for _, market := range c.markets {
		out = append(out, market)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].MarketID < out[j].MarketID })
	return out
}

func (c *Client) postForm(ctx context.Context, path string, form url.Values, out any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+apiPrefix+path, strings.NewReader(form.Encode()))
	if err != nil {
		return &lighter.ConfigError{Reason: "build request: " + err.Error()}
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	return c.do(req, out)
}

func (c *Client) getQuery(ctx context.Context, path string, query url.Values, out any) error {
	endpoint := c.baseURL + apiPrefix + path
	if len(query) > 0 {
		endpoint += "?" + query.Encode()
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return &lighter.ConfigError{Reason: "build request: " + err.Error()}
	}
	return c.do(req, out)
}

func (c *Client) do(req *http.Request, out any) error {
	resp, err := c.http.Do(req)
	if err != nil {
		return &transportError{err: err}
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes))
	if err != nil {
		return &unreadableResponseError{err: err}
	}
	if resp.StatusCode != http.StatusOK {
		return newAPIError(resp, body)
	}
	if err := json.Unmarshal(body, out); err != nil {
		return &unreadableResponseError{err: err}
	}
	return nil
}

func newAPIError(resp *http.Response, body []byte) *lighter.APIError {
	ae := &lighter.APIError{
		HTTPStatus: resp.StatusCode,
		RetryAfter: parseRetryAfter(resp.Header.Get("Retry-After")),
	}
	var envelope struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
	}
	if json.Unmarshal(body, &envelope) == nil && envelope.Code != 0 {
		ae.Code = envelope.Code
		ae.Msg = envelope.Message
		return ae
	}
	ae.Msg = truncateBody(body)
	return ae
}

func parseRetryAfter(header string) time.Duration {
	header = strings.TrimSpace(header)
	if header == "" {
		return 0
	}
	if seconds, err := strconv.Atoi(header); err == nil {
		if seconds <= 0 {
			return 0
		}
		return time.Duration(seconds) * time.Second
	}
	if when, err := http.ParseTime(header); err == nil {
		if wait := time.Until(when); wait > 0 {
			return wait
		}
	}
	return 0
}

func truncateBody(body []byte) string {
	const maxLen = 256
	text := strings.TrimSpace(string(body))
	if len(text) > maxLen {
		return text[:maxLen]
	}
	return text
}
