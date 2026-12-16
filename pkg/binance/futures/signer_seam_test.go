package futures

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"
)

const (
	seamAPIKey    = "TESTKEY"
	seamSecret    = testSecret
	seamAddress   = "0x21cF8Ae13Bb72632562c6Fff438652Ba1a151bb0"
	seamNonce     = int64(1748310859508867)
	seamSignature = "d82a6784f5eff00b95ecb88145cf7a5fa6803ea6f67e0217262073da628750a742bb3ba555af418320e55029afe358957808d4f810d73ea663d9c91852cd6d941c"
)

type seamSigner struct {
	params []string
	err    error
}

func (*seamSigner) Signer() string { return seamAddress }

func (s *seamSigner) Sign(param string) (int64, string, error) {
	s.params = append(s.params, param)
	if s.err != nil {
		return 0, "", s.err
	}
	return seamNonce, seamSignature, nil
}

type seamRequest struct {
	method string
	path   string
	query  string
	apiKey string
	hits   int
}

func (r *seamRequest) reset() { *r = seamRequest{} }

// seamWire is the venue's layout: the signed parameter text, then nonce,
// signer and signature, with empty parts skipped.
func seamWire(param string, nonce int64, signature string) string {
	parts := make([]string, 0, 3)
	for _, part := range []string{param, "nonce=" + strconv.FormatInt(nonce, 10), "signer=" + seamAddress} {
		if part != "" {
			parts = append(parts, part)
		}
	}
	return strings.Join(parts, "&") + "&signature=" + signature
}

func (r *seamRequest) signedText(t *testing.T) (text, signature string) {
	t.Helper()
	i := strings.LastIndex(r.query, "&signature=")
	if i < 0 {
		t.Fatalf("no signature in %q", r.query)
	}
	return r.query[:i], r.query[i+len("&signature="):]
}

func newSeamClient(t *testing.T, cfg Config) (*Client, *seamRequest) {
	t.Helper()
	seen := &seamRequest{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen.method, seen.path, seen.query = r.Method, r.URL.Path, r.URL.RawQuery
		seen.apiKey = r.Header.Get("X-MBX-APIKEY")
		seen.hits++
		switch {
		case r.URL.Path == "/fapi/v1/time":
			_, _ = w.Write([]byte(`{"serverTime":1700000000000}`))
		case strings.HasSuffix(r.URL.Path, "/batchOrders"),
			strings.HasSuffix(r.URL.Path, "/openOrders"),
			strings.HasSuffix(r.URL.Path, "/positionRisk"),
			strings.HasSuffix(r.URL.Path, "/ticker/24hr"),
			strings.HasSuffix(r.URL.Path, "/premiumIndex"),
			strings.HasSuffix(r.URL.Path, "/ticker/bookTicker") && r.URL.RawQuery == "":
			_, _ = w.Write([]byte(`[]`))
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/listenKey"):
			_, _ = w.Write([]byte(`{"listenKey":"LISTEN-KEY"}`))
		default:
			_, _ = w.Write([]byte(`{}`))
		}
	}))
	t.Cleanup(srv.Close)

	cfg.BaseURL = srv.URL
	cfg.APIKey = seamAPIKey
	cfg.APISecret = seamSecret
	c, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return c, seen
}

type seamCall struct {
	name      string
	route     string
	wantQuery string
	call      func(context.Context, *Client) error
}

func signedRouteCalls() []seamCall {
	order := OrderReq{Symbol: "BTCUSDT", Side: "BUY", Type: "LIMIT", TimeInForce: "GTC", Quantity: "0.001", Price: "60000.0"}
	return []seamCall{
		{
			name:      "place order",
			route:     "/order",
			wantQuery: "symbol=BTCUSDT&side=BUY&type=LIMIT&timeInForce=GTC&quantity=0.001&price=60000.0&reduceOnly=false&newOrderRespType=ACK",
			call: func(ctx context.Context, c *Client) error {
				_, err := c.NewOrder(ctx, order)
				return err
			},
		},
		{
			name:      "cancel order by client id",
			route:     "/order",
			wantQuery: "symbol=BTCUSDT&origClientOrderId=cid1",
			call: func(ctx context.Context, c *Client) error {
				_, err := c.CancelOrder(ctx, "BTCUSDT", "cid1")
				return err
			},
		},
		{
			name:      "cancel order by order id",
			route:     "/order",
			wantQuery: "symbol=BTCUSDT&orderId=42",
			call: func(ctx context.Context, c *Client) error {
				_, err := c.CancelOrderByID(ctx, "BTCUSDT", 42)
				return err
			},
		},
		{
			name:      "get order",
			route:     "/order",
			wantQuery: "symbol=BTCUSDT&orderId=42",
			call: func(ctx context.Context, c *Client) error {
				_, err := c.GetOrder(ctx, "BTCUSDT", 42, "")
				return err
			},
		},
		{
			name:  "batch orders",
			route: "/batchOrders",
			call: func(ctx context.Context, c *Client) error {
				_, err := c.BatchOrders(ctx, []OrderReq{order})
				return err
			},
		},
		{
			name:  "cancel batch by client id",
			route: "/batchOrders",
			call: func(ctx context.Context, c *Client) error {
				_, err := c.CancelBatch(ctx, "BTCUSDT", []string{"cid1"})
				return err
			},
		},
		{
			name:  "cancel batch by order id",
			route: "/batchOrders",
			call: func(ctx context.Context, c *Client) error {
				_, err := c.CancelBatchByID(ctx, "BTCUSDT", []int64{42})
				return err
			},
		},
		{
			name:  "open orders",
			route: "/openOrders",
			call: func(ctx context.Context, c *Client) error {
				_, err := c.OpenOrders(ctx, "BTCUSDT")
				return err
			},
		},
		{
			name:  "cancel all open orders",
			route: "/allOpenOrders",
			call: func(ctx context.Context, c *Client) error {
				return c.CancelAll(ctx, "BTCUSDT")
			},
		},
		{
			name:  "countdown cancel all",
			route: "/countdownCancelAll",
			call: func(ctx context.Context, c *Client) error {
				return c.CountdownCancelAll(ctx, "BTCUSDT", 60000)
			},
		},
		{
			name:      "set leverage",
			route:     "/leverage",
			wantQuery: "symbol=BTCUSDT&leverage=20",
			call: func(ctx context.Context, c *Client) error {
				return c.SetLeverage(ctx, "BTCUSDT", 20)
			},
		},
		{
			name:  "set margin type",
			route: "/marginType",
			call: func(ctx context.Context, c *Client) error {
				return c.SetMarginType(ctx, "BTCUSDT", "ISOLATED")
			},
		},
		{
			name:  "read position mode",
			route: "/positionSide/dual",
			call: func(ctx context.Context, c *Client) error {
				_, err := c.PositionMode(ctx)
				return err
			},
		},
		{
			name:  "set position mode",
			route: "/positionSide/dual",
			call: func(ctx context.Context, c *Client) error {
				return c.SetPositionMode(ctx, true)
			},
		},
	}
}

func TestSeamKeepsHMACPathWithoutSigner(t *testing.T) {
	c, seen := newSeamClient(t, Config{})
	for _, call := range signedRouteCalls() {
		t.Run(call.name, func(t *testing.T) {
			seen.reset()
			if err := call.call(context.Background(), c); err != nil {
				t.Fatalf("%s: %v", call.name, err)
			}
			if want := "/fapi/v1" + call.route; seen.path != want {
				t.Errorf("path = %s, want %s", seen.path, want)
			}
			if seen.apiKey != seamAPIKey {
				t.Errorf("X-MBX-APIKEY = %q, want %q", seen.apiKey, seamAPIKey)
			}
			if call.wantQuery != "" && !strings.HasPrefix(seen.query, call.wantQuery+"&") {
				t.Errorf("query = %q, want it to start with %q", seen.query, call.wantQuery+"&")
			}
			if !strings.Contains(seen.query, "recvWindow=5000&timestamp=") {
				t.Errorf("query without recvWindow=5000&timestamp=: %q", seen.query)
			}
			text, signature := seen.signedText(t)
			if got := signQuery(seamSecret, text); got != signature {
				t.Errorf("signature = %s, want HMAC of the text sent (%s)", signature, got)
			}
		})
	}
}

func TestSeamSignsRoutesWithSigner(t *testing.T) {
	signer := &seamSigner{}
	c, seen := newSeamClient(t, Config{APIPrefix: "/fapi/v3", Signer: signer})
	for _, call := range signedRouteCalls() {
		t.Run(call.name, func(t *testing.T) {
			seen.reset()
			signer.params = nil
			if err := call.call(context.Background(), c); err != nil {
				t.Fatalf("%s: %v", call.name, err)
			}
			if want := "/fapi/v3" + call.route; seen.path != want {
				t.Errorf("path = %s, want %s", seen.path, want)
			}
			if seen.apiKey != "" {
				t.Errorf("X-MBX-APIKEY = %q, want no key header with a signer", seen.apiKey)
			}
			if len(signer.params) != 1 {
				t.Fatalf("signer saw %d parameter sets, want exactly 1", len(signer.params))
			}
			want := seamWire(signer.params[0], seamNonce, seamSignature)
			if seen.query != want {
				t.Errorf("query = %q, want %q (the text signed, plus nonce, signer and signature)", seen.query, want)
			}
			for _, banned := range []string{"timestamp=", "recvWindow="} {
				if strings.Contains(seen.query, banned) {
					t.Errorf("query carries %s: %q", banned, seen.query)
				}
			}
		})
	}
}

func TestSeamKeepsPublicRoutesV1AndUnsigned(t *testing.T) {
	signer := &seamSigner{}
	c, seen := newSeamClient(t, Config{APIPrefix: "/fapi/v3", Signer: signer})

	cases := []struct {
		name  string
		path  string
		query string
		call  func(context.Context, *Client) error
	}{
		{"time", "/fapi/v1/time", "", func(ctx context.Context, c *Client) error { return c.SyncTime(ctx) }},
		{"exchange info", "/fapi/v1/exchangeInfo", "", func(ctx context.Context, c *Client) error {
			_, err := c.ExchangeInfo(ctx)
			return err
		}},
		{"ticker 24h all symbols", "/fapi/v1/ticker/24hr", "", func(ctx context.Context, c *Client) error {
			_, err := c.Ticker24h(ctx)
			return err
		}},
		{"book ticker", "/fapi/v1/ticker/bookTicker", "symbol=BTCUSDT", func(ctx context.Context, c *Client) error {
			_, err := c.BookTicker(ctx, "BTCUSDT")
			return err
		}},
		{"premium index", "/fapi/v1/premiumIndex", "", func(ctx context.Context, c *Client) error {
			_, err := c.PremiumIndex(ctx)
			return err
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			seen.reset()
			signer.params = nil
			if err := tc.call(context.Background(), c); err != nil {
				t.Fatalf("%s: %v", tc.name, err)
			}
			if seen.path != tc.path {
				t.Errorf("path = %s, want %s", seen.path, tc.path)
			}
			if seen.query != tc.query {
				t.Errorf("query = %q, want %q", seen.query, tc.query)
			}
			if seen.apiKey != "" {
				t.Errorf("X-MBX-APIKEY = %q, want no key header with a signer", seen.apiKey)
			}
			if len(signer.params) != 0 {
				t.Errorf("signer was asked for %d signatures on a public route", len(signer.params))
			}
		})
	}
}

func TestSeamPositionRiskKeepsConfiguredPath(t *testing.T) {
	signer := &seamSigner{}
	c, seen := newSeamClient(t, Config{APIPrefix: "/fapi/v3", Signer: signer, PositionRiskPath: "/fapi/v3/positionRisk"})
	if _, err := c.PositionRisk(context.Background()); err != nil {
		t.Fatalf("PositionRisk: %v", err)
	}
	if seen.path != "/fapi/v3/positionRisk" {
		t.Errorf("path = %s, want /fapi/v3/positionRisk (APIPrefix does not rewrite the configured route)", seen.path)
	}
	if _, signature := seen.signedText(t); signature != seamSignature {
		t.Errorf("signature = %s, want %s", signature, seamSignature)
	}
}

func TestSeamListenKeySigningFollowsConfig(t *testing.T) {
	t.Run("signed lifecycle per verb", func(t *testing.T) {
		signer := &seamSigner{}
		c, seen := newSeamClient(t, Config{APIPrefix: "/fapi/v3", Signer: signer, SignListenKey: true})
		verbs := []struct {
			method string
			call   func(context.Context, *Client) error
		}{
			{http.MethodPost, func(ctx context.Context, c *Client) error {
				_, err := c.NewListenKey(ctx)
				return err
			}},
			{http.MethodPut, func(ctx context.Context, c *Client) error { return c.KeepAliveListenKey(ctx) }},
			{http.MethodDelete, func(ctx context.Context, c *Client) error { return c.CloseListenKey(ctx) }},
		}
		for _, verb := range verbs {
			seen.reset()
			signer.params = nil
			if err := verb.call(context.Background(), c); err != nil {
				t.Fatalf("%s: %v", verb.method, err)
			}
			if seen.method != verb.method {
				t.Errorf("method = %s, want %s", seen.method, verb.method)
			}
			if seen.path != "/fapi/v3/listenKey" {
				t.Errorf("%s path = %s, want /fapi/v3/listenKey", verb.method, seen.path)
			}
			want := seamWire(signer.params[0], seamNonce, seamSignature)
			if seen.query != want {
				t.Errorf("%s query = %q, want %q", verb.method, seen.query, want)
			}
			if seen.apiKey != "" {
				t.Errorf("%s sent X-MBX-APIKEY = %q", verb.method, seen.apiKey)
			}
		}
	})

	t.Run("unsigned when disabled", func(t *testing.T) {
		signer := &seamSigner{}
		c, seen := newSeamClient(t, Config{APIPrefix: "/fapi/v3", Signer: signer})
		if _, err := c.NewListenKey(context.Background()); err != nil {
			t.Fatalf("NewListenKey: %v", err)
		}
		if seen.path != "/fapi/v1/listenKey" {
			t.Errorf("path = %s, want the unsigned /fapi/v1/listenKey", seen.path)
		}
		if seen.query != "" {
			t.Errorf("query = %q, want empty", seen.query)
		}
		if len(signer.params) != 0 {
			t.Errorf("signer was asked for %d signatures on an unsigned listenKey call", len(signer.params))
		}
	})
}

func TestSeamNonceRejectionsAreDefiniteNonExecution(t *testing.T) {
	cases := []struct {
		name   string
		status int
		body   string
		code   int
	}{
		{"nonce window", http.StatusBadRequest, `{"code":-4227,"msg":"Request was not processed within the nonceWindow"}`, -4227},
		{"nonce window behind a 500", http.StatusInternalServerError, `{"code":-4227,"msg":"Request was not processed within the nonceWindow"}`, -4227},
		{"replayed nonce", http.StatusBadRequest, `{"code":-1000,"msg":"Nonce used"}`, codeUnknown},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var hits int
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				hits++
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer srv.Close()
			c, err := New(Config{BaseURL: srv.URL, APIPrefix: "/fapi/v3", Signer: &seamSigner{}})
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			_, err = c.NewOrder(context.Background(), OrderReq{Symbol: "BTCUSDT", Side: "BUY", Type: "MARKET", Quantity: "0.001"})
			var apiErr *APIError
			if !errors.As(err, &apiErr) {
				t.Fatalf("err = %v, want an *APIError", err)
			}
			if apiErr.Code != tc.code {
				t.Errorf("code = %d, want %d", apiErr.Code, tc.code)
			}
			if IsUncertain(err) {
				t.Errorf("IsUncertain(%v) = true, want false: the venue did not process the request", err)
			}
			if hits != 1 {
				t.Errorf("requests = %d, want exactly 1 (no retry in the request builder)", hits)
			}
		})
	}
}

func TestSeamSignerFailureSendsNothing(t *testing.T) {
	signer := &seamSigner{err: errors.New("no key material")}
	c, seen := newSeamClient(t, Config{APIPrefix: "/fapi/v3", Signer: signer})
	_, err := c.NewOrder(context.Background(), OrderReq{Symbol: "BTCUSDT", Side: "BUY", Type: "MARKET", Quantity: "0.001"})
	if err == nil {
		t.Fatal("NewOrder with a failing signer returned no error")
	}
	if seen.hits != 0 {
		t.Errorf("requests = %d, want 0: a signing failure must not reach the venue", seen.hits)
	}
	if IsUncertain(err) {
		t.Errorf("IsUncertain(%v) = true, want false", err)
	}
}

func TestSeamHTTPTimeout(t *testing.T) {
	cases := []struct {
		name string
		cfg  Config
		want time.Duration
	}{
		{"default", Config{}, defaultHTTPTimeout},
		{"configured", Config{HTTPTimeout: 30 * time.Second}, 30 * time.Second},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c, err := New(tc.cfg)
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			if c.http.Timeout != tc.want {
				t.Errorf("http timeout = %s, want %s", c.http.Timeout, tc.want)
			}
		})
	}
	explicit := &http.Client{Timeout: time.Second}
	c, err := New(Config{HTTP: explicit, HTTPTimeout: 30 * time.Second})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if c.http != explicit {
		t.Error("a supplied HTTP client was replaced by the timeout path")
	}
}
