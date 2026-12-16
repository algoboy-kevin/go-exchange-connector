package futures

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	coderws "github.com/coder/websocket"
	"github.com/ethereum/go-ethereum/signer/core/apitypes"
)

// walletClient builds a client whose signer is the venue's documented example
// API wallet.
func walletClient(t *testing.T, baseURL string) *Client {
	t.Helper()
	c, err := New(Config{BaseURL: baseURL, APIWalletAddress: venueSignerAddress, APIWalletPrivateKey: venueSignerKey})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return c
}

// recoverSignedWire checks that the venue can rebuild the message from the
// received query: the text before &signature= must recover to the API wallet.
func recoverSignedWire(t *testing.T, query string) string {
	t.Helper()
	i := strings.LastIndex(query, "&signature=")
	if i < 0 {
		t.Fatalf("no signature in %q", query)
	}
	signedText, signature := query[:i], query[i+len("&signature="):]
	digest, _, err := apitypes.TypedDataAndHash(asterRequestTypedData(signedText))
	if err != nil {
		t.Fatalf("typed-data hash: %v", err)
	}
	return recoverSigner(t, digest, signature)
}

// An order placed through an API-wallet client is signed over exactly the
// parameters sent, and posted to the v3 route.
func TestAPIWalletSignsTheWireString(t *testing.T) {
	var method, path, query, apiKey string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		method, path, query = r.Method, r.URL.Path, r.URL.RawQuery
		apiKey = r.Header.Get("X-MBX-APIKEY")
		_, _ = w.Write([]byte(`{"orderId":22542179,"status":"NEW"}`))
	}))
	defer srv.Close()

	c := walletClient(t, srv.URL)
	o, err := c.NewOrder(context.Background(), OrderReq{Symbol: "ASTERUSDT", Side: "BUY", Type: "LIMIT", TimeInForce: "GTC", Quantity: "20", Price: "0.5"})
	if err != nil {
		t.Fatalf("NewOrder: %v", err)
	}
	if o.OrderID != 22542179 {
		t.Errorf("order = %+v", o)
	}
	if method != http.MethodPost || path != "/fapi/v3/order" {
		t.Fatalf("%s %s, want POST /fapi/v3/order", method, path)
	}
	if apiKey != "" {
		t.Errorf("X-MBX-APIKEY = %q, want none: the API-wallet signature is the credential", apiKey)
	}
	for _, banned := range []string{"timestamp=", "recvWindow="} {
		if strings.Contains(query, banned) {
			t.Errorf("query carries %s: %q", banned, query)
		}
	}

	const wantParams = "symbol=ASTERUSDT&side=BUY&type=LIMIT&timeInForce=GTC&quantity=20&price=0.5&reduceOnly=false&newOrderRespType=ACK"
	if !strings.HasPrefix(query, wantParams+"&nonce=") {
		t.Fatalf("query = %q, want it to start with %q", query, wantParams+"&nonce=")
	}
	parts := strings.Split(query, "&")
	if parts[len(parts)-2] != "signer="+venueSignerAddress {
		t.Errorf("signer parameter = %q, want %q", parts[len(parts)-2], "signer="+venueSignerAddress)
	}
	if recovered := recoverSignedWire(t, query); recovered != venueSignerAddress {
		t.Fatalf("the wire string recovers to %s, want the API wallet %s", recovered, venueSignerAddress)
	}
}

// Positions, orders and the listen key lifecycle all live under v3, and the
// public market routes stay on v1.
func TestWalletClientRoutesAndListenKey(t *testing.T) {
	type hit struct{ method, path, query, apiKey string }
	var mu sync.Mutex
	var hits []hit
	record := func(r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		hits = append(hits, hit{method: r.Method, path: r.URL.Path, query: r.URL.RawQuery, apiKey: r.Header.Get("X-MBX-APIKEY")})
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		record(r)
		switch {
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/listenKey"):
			_, _ = w.Write([]byte(`{"listenKey":"LK123"}`))
		case strings.HasSuffix(r.URL.Path, "/positionRisk"):
			_, _ = w.Write([]byte(`[]`))
		default:
			_, _ = w.Write([]byte(`{}`))
		}
	}))
	defer srv.Close()

	c := walletClient(t, srv.URL)
	key, err := c.NewListenKey(context.Background())
	if err != nil {
		t.Fatalf("NewListenKey: %v", err)
	}
	if key != "LK123" {
		t.Fatalf("listen key = %q, want LK123", key)
	}
	if err := c.KeepAliveListenKey(context.Background()); err != nil {
		t.Fatalf("KeepAliveListenKey: %v", err)
	}
	if err := c.CloseListenKey(context.Background()); err != nil {
		t.Fatalf("CloseListenKey: %v", err)
	}
	if _, err := c.PositionRisk(context.Background()); err != nil {
		t.Fatalf("PositionRisk: %v", err)
	}

	mu.Lock()
	recorded := append([]hit(nil), hits...)
	mu.Unlock()
	if len(recorded) != 4 {
		t.Fatalf("hits = %d, want 4", len(recorded))
	}
	for _, h := range recorded {
		if h.apiKey != "" {
			t.Errorf("%s %s sent X-MBX-APIKEY = %q", h.method, h.path, h.apiKey)
		}
		if !strings.HasPrefix(h.path, "/fapi/v3/") {
			t.Errorf("%s %s is not a v3 route", h.method, h.path)
		}
		if strings.Contains(h.query, "timestamp=") || strings.Contains(h.query, "recvWindow=") {
			t.Errorf("%s %s carries the HMAC parameters: %q", h.method, h.path, h.query)
		}
		if recovered := recoverSignedWire(t, h.query); recovered != venueSignerAddress {
			t.Errorf("%s %s recovers to %s, want %s", h.method, h.path, recovered, venueSignerAddress)
		}
	}
	if recorded[3].path != PositionRiskPath {
		t.Errorf("positions path = %s, want %s", recorded[3].path, PositionRiskPath)
	}
}

// R11.3: the user-data stream creates its listen key through the signed v3
// route and dials the key in the path.
func TestUserStreamStartsThroughSignedV3ListenKey(t *testing.T) {
	var mu sync.Mutex
	var listenKeyQuery, wsURI string
	mux := http.NewServeMux()
	mux.HandleFunc("/fapi/v3/listenKey", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		listenKeyQuery = r.URL.RawQuery
		mu.Unlock()
		_, _ = w.Write([]byte(`{"listenKey":"LK123"}`))
	})
	mux.HandleFunc("/ws/", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		wsURI = r.URL.RequestURI()
		mu.Unlock()
		conn, err := coderws.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.CloseNow()
		frame := `{"e":"ORDER_TRADE_UPDATE","E":1568879465651,"T":1568879465650,"o":{"s":"ASTERUSDT","c":"TEST","S":"SELL","o":"LIMIT","f":"GTX","q":"0.001","p":"7100","ap":"0","x":"NEW","X":"NEW","i":8886774,"l":"0","z":"0","L":"0","t":0,"m":false,"R":false,"ps":"BOTH","T":1568879465651}}`
		_ = conn.Write(r.Context(), coderws.MessageText, []byte(frame))
		<-r.Context().Done()
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	c := walletClient(t, srv.URL)
	u, err := NewUserStream(UserStreamConfig{Client: c, WSURL: "ws" + strings.TrimPrefix(srv.URL, "http"), ReconnectIntervalMs: 20})
	if err != nil {
		t.Fatalf("NewUserStream: %v", err)
	}
	got := make(chan OrderTradeUpdate, 1)
	u.SetOnOrderUpdate(func(e OrderTradeUpdate) {
		select {
		case got <- e:
		default:
		}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := u.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer u.Stop()
	select {
	case e := <-got:
		if e.Order.OrderID != 8886774 {
			t.Errorf("event = %+v", e.Order)
		}
	case <-ctx.Done():
		t.Fatal("no ORDER_TRADE_UPDATE delivered")
	}

	mu.Lock()
	defer mu.Unlock()
	if wsURI != "/ws/LK123" {
		t.Errorf("dialed %q, want /ws/LK123", wsURI)
	}
	if recovered := recoverSignedWire(t, listenKeyQuery); recovered != venueSignerAddress {
		t.Errorf("listen key request recovers to %s, want %s", recovered, venueSignerAddress)
	}
}

func TestNewRequiresBothWalletFields(t *testing.T) {
	for _, cfg := range []Config{
		{APIWalletAddress: venueSignerAddress},
		{APIWalletPrivateKey: venueSignerKey},
	} {
		if _, err := New(cfg); err == nil {
			t.Errorf("New(%+v) returned no error for half an API wallet", cfg)
		}
	}
	if _, err := New(Config{}); err != nil {
		t.Errorf("New with no wallet: %v", err)
	}
}
