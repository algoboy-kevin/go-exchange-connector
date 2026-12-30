// Package lighter is the native client for the Lighter (zkLighter) perp DEX:
// REST reads, market-data streams, offline L2 transaction signing and the
// per-API-key nonce lane.
package lighter

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Network selects a Lighter environment.
type Network string

const (
	Mainnet Network = "mainnet"
	Testnet Network = "testnet"
)

const (
	mainnetRESTURL   = "https://mainnet.zklighter.elliot.ai"
	testnetRESTURL   = "https://api.testnet.lighter.xyz"
	mainnetStreamURL = "wss://mainnet.zklighter.elliot.ai/stream"
	testnetStreamURL = "wss://api.testnet.lighter.xyz/stream"

	apiPrefix          = "/api/v1"
	venueOK            = 200
	defaultHTTPTimeout = 10 * time.Second
	maxResponseBytes   = 64 << 20
)

// Config configures a Client. Network selects the REST and stream hosts (empty
// means Mainnet); BaseURL and StreamURL override them; HTTP is used as given
// when set, else a client with HTTPTimeout (default 10s) is built. Quota is
// the action-quota budget the client reports through Quota(); nil builds a
// Standard-tier one.
type Config struct {
	Network     Network
	BaseURL     string
	StreamURL   string
	HTTP        *http.Client
	HTTPTimeout time.Duration
	Quota       *Quota
}

// Client is a Lighter REST client. It is safe for concurrent use and performs
// no retries.
type Client struct {
	baseURL   string
	streamURL string
	chainID   uint32
	http      *http.Client
	quota     *Quota

	lanesMu sync.Mutex
	lanes   map[LaneKey]*NonceLane
}

// New builds a Client.
func New(cfg Config) (*Client, error) {
	rest, stream, chainID, err := resolveEndpoints(cfg.Network)
	if err != nil {
		return nil, err
	}
	if base := strings.TrimRight(cfg.BaseURL, "/"); base != "" {
		rest = base
	}
	if streamURL := strings.TrimRight(cfg.StreamURL, "/"); streamURL != "" {
		stream = streamURL
	}
	hc := cfg.HTTP
	if hc == nil {
		timeout := cfg.HTTPTimeout
		if timeout <= 0 {
			timeout = defaultHTTPTimeout
		}
		hc = &http.Client{Timeout: timeout}
	}
	quota := cfg.Quota
	if quota == nil {
		quota, err = NewQuota(QuotaConfig{Tier: TierStandard})
		if err != nil {
			return nil, err
		}
	}
	return &Client{
		baseURL:   rest,
		streamURL: stream,
		chainID:   chainID,
		http:      hc,
		quota:     quota,
		lanes:     make(map[LaneKey]*NonceLane),
	}, nil
}

func resolveEndpoints(n Network) (rest, stream string, chainID uint32, err error) {
	switch n {
	case "", Mainnet:
		return mainnetRESTURL, mainnetStreamURL, MainnetChainID, nil
	case Testnet:
		return testnetRESTURL, testnetStreamURL, TestnetChainID, nil
	default:
		return "", "", 0, &ConfigError{Reason: "unknown network " + string(n)}
	}
}

// BaseURL is the REST base the client talks to.
func (c *Client) BaseURL() string { return c.baseURL }

// StreamURL is the WebSocket market-data endpoint for the network.
func (c *Client) StreamURL() string { return c.streamURL }

// ChainID is the signing chain ID of the network: 304 mainnet, 300 testnet.
func (c *Client) ChainID() uint32 { return c.chainID }

// Quota returns the client's action-quota budget: one snapshot per bucket the
// configured tier charges.
func (c *Client) Quota() []BucketSnapshot { return c.quota.Snapshot() }

// NonceLane returns the nonce lane of (accountIndex, apiKeyIndex), creating an
// unseeded one on first use.
func (c *Client) NonceLane(accountIndex int64, apiKeyIndex uint8) *NonceLane {
	key := LaneKey{AccountIndex: accountIndex, APIKeyIndex: apiKeyIndex}
	c.lanesMu.Lock()
	defer c.lanesMu.Unlock()
	lane, ok := c.lanes[key]
	if !ok {
		lane = newNonceLane(key)
		c.lanes[key] = lane
	}
	return lane
}

// NextNonce reads the venue's next nonce for the key lane (weight 6). It seeds
// or resyncs a lane; the lane is the source for every transaction nonce.
func (c *Client) NextNonce(ctx context.Context, accountIndex int64, apiKeyIndex uint8) (int64, error) {
	q := url.Values{}
	q.Set("account_index", strconv.FormatInt(accountIndex, 10))
	q.Set("api_key_index", strconv.FormatUint(uint64(apiKeyIndex), 10))
	body, err := c.getRaw(ctx, "/nextNonce", q)
	if err != nil {
		return 0, err
	}
	var resp struct {
		Nonce int64 `json:"nonce"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return 0, &unreadableResponseError{err: err}
	}
	return resp.Nonce, nil
}

// SeedNonce reads nextNonce and seeds or resyncs the key lane with it.
func (c *Client) SeedNonce(ctx context.Context, accountIndex int64, apiKeyIndex uint8) (*NonceLane, error) {
	next, err := c.NextNonce(ctx, accountIndex, apiKeyIndex)
	if err != nil {
		return nil, err
	}
	lane := c.NonceLane(accountIndex, apiKeyIndex)
	if err := lane.Seed(next); err != nil {
		return nil, err
	}
	return lane, nil
}

type envelope struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

func (c *Client) getRaw(ctx context.Context, path string, query url.Values) ([]byte, error) {
	return c.getRawWithHeader(ctx, path, query, nil)
}

func (c *Client) getRawWithHeader(ctx context.Context, path string, query url.Values, header map[string]string) ([]byte, error) {
	endpoint := c.baseURL + apiPrefix + path
	if len(query) > 0 {
		endpoint += "?" + query.Encode()
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, &ConfigError{Reason: "build request: " + err.Error()}
	}
	for name, value := range header {
		req.Header.Set(name, value)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, &transportError{err: err}
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes))
	if err != nil {
		return nil, &unreadableResponseError{err: err}
	}
	if resp.StatusCode != http.StatusOK {
		return nil, newAPIError(resp, body)
	}
	var env envelope
	if err := json.Unmarshal(body, &env); err != nil {
		return nil, &unreadableResponseError{err: err}
	}
	if env.Code != venueOK {
		return nil, &APIError{HTTPStatus: resp.StatusCode, Code: env.Code, Msg: env.Message}
	}
	return body, nil
}

func newAPIError(resp *http.Response, body []byte) *APIError {
	ae := &APIError{
		HTTPStatus: resp.StatusCode,
		RetryAfter: parseRetryAfter(resp.Header.Get("Retry-After")),
	}
	var env envelope
	if json.Unmarshal(body, &env) == nil && env.Code != 0 {
		ae.Code = env.Code
		ae.Msg = env.Message
		return ae
	}
	ae.Msg = truncateBody(body)
	return ae
}

func truncateBody(body []byte) string {
	const maxLen = 256
	s := strings.TrimSpace(string(body))
	if len(s) > maxLen {
		return s[:maxLen]
	}
	return s
}
