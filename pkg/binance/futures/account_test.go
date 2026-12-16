package futures

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

const (
	balancePayload = `[{"accountAlias":"SgsR","asset":"BUSD","balance":"0.00000000","crossWalletBalance":"0.00000000","crossUnPnl":"0.00000000","availableBalance":"0.00000000","maxWithdrawAmount":"0.00000000","marginAvailable":true,"updateTime":1617939110373},
	                   {"accountAlias":"SgsR","asset":"USDT","balance":"122607.35137903","crossWalletBalance":"23.72469206","crossUnPnl":"0.00000000","availableBalance":"23.72469206","maxWithdrawAmount":"23.72469206","marginAvailable":true,"updateTime":1617939110373}]`

	bracketsPayload = `[{"symbol":"ETHUSDT","brackets":[{"bracket":1,"initialLeverage":75,"notionalCap":10000,"notionalFloor":0,"maintMarginRatio":0.0065,"cum":0},
	                                                          {"bracket":2,"initialLeverage":50,"notionalCap":50000,"notionalFloor":10000,"maintMarginRatio":0.01,"cum":50}]},
	                    {"symbol":"BTCUSDT","brackets":[{"bracket":1,"initialLeverage":125,"notionalCap":50000,"notionalFloor":0,"maintMarginRatio":0.004,"cum":0}]}]`
)

type accountReadRequest struct {
	method string
	path   string
	query  string
	apiKey string
}

func accountReadServer(t *testing.T, answer func(path string) (int, string)) (*Client, *accountReadRequest) {
	t.Helper()
	seen := &accountReadRequest{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		*seen = accountReadRequest{
			method: r.Method,
			path:   r.URL.Path,
			query:  r.URL.RawQuery,
			apiKey: r.Header.Get("X-MBX-APIKEY"),
		}
		status, body := answer(r.URL.Path)
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(srv.Close)
	return testClient(t, srv.URL), seen
}

func assertHMACSignedRead(t *testing.T, seen *accountReadRequest) {
	t.Helper()
	if seen.method != http.MethodGet {
		t.Errorf("method = %s, want GET", seen.method)
	}
	if seen.apiKey != "TESTKEY" {
		t.Errorf("X-MBX-APIKEY = %q, want TESTKEY", seen.apiKey)
	}
	i := strings.LastIndex(seen.query, "&signature=")
	if i < 0 {
		t.Fatalf("query %q carries no signature", seen.query)
	}
	if got, want := seen.query[i+len("&signature="):], signQuery(testSecret, seen.query[:i]); got != want {
		t.Errorf("signature = %s, want HMAC of the sent text %s", got, want)
	}
	signed := seen.query[:i]
	params := strings.Split(signed, "&")
	if len(params) != 2 || !strings.HasPrefix(params[0], "recvWindow=") || !strings.HasPrefix(params[1], "timestamp=") {
		t.Errorf("signed text = %q, want exactly recvWindow then timestamp and no venue parameter", signed)
	}
}

func TestBalanceSignsTheV2Route(t *testing.T) {
	c, seen := accountReadServer(t, func(string) (int, string) { return http.StatusOK, balancePayload })

	rows, err := c.Balance(context.Background())
	if err != nil {
		t.Fatalf("Balance: %v", err)
	}
	if seen.path != "/fapi/v2/balance" {
		t.Fatalf("path = %s, want /fapi/v2/balance: the balance route is v2 while defaultAPIPrefix is v1", seen.path)
	}
	assertHMACSignedRead(t, seen)

	if len(rows) != 2 {
		t.Fatalf("rows = %d, want 2", len(rows))
	}
	usdt := rows[1]
	if usdt.Asset != "USDT" || usdt.Balance != "122607.35137903" || usdt.AvailableBalance != "23.72469206" {
		t.Errorf("USDT row = %+v, want the venue decimals verbatim", usdt)
	}
	if usdt.CrossWalletBalance != "23.72469206" || usdt.CrossUnPnl != "0.00000000" || usdt.MaxWithdrawAmount != "23.72469206" {
		t.Errorf("USDT row decimals = %+v, want the venue decimals verbatim", usdt)
	}
	if !usdt.MarginAvailable {
		t.Error("marginAvailable = false, want true")
	}
	if usdt.UpdateTime != 1617939110373 {
		t.Errorf("updateTime = %d, want 1617939110373", usdt.UpdateTime)
	}
}

func TestLeverageBracketsSignsTheV1Route(t *testing.T) {
	c, seen := accountReadServer(t, func(string) (int, string) { return http.StatusOK, bracketsPayload })

	brackets, err := c.LeverageBrackets(context.Background())
	if err != nil {
		t.Fatalf("LeverageBrackets: %v", err)
	}
	if seen.path != "/fapi/v1/leverageBracket" {
		t.Fatalf("path = %s, want /fapi/v1/leverageBracket (singular on Binance)", seen.path)
	}
	assertHMACSignedRead(t, seen)

	if len(brackets) != 2 {
		t.Fatalf("symbols = %d, want 2", len(brackets))
	}
	eth := brackets[0]
	if eth.Symbol != "ETHUSDT" || len(eth.Brackets) != 2 {
		t.Fatalf("first symbol = %+v, want ETHUSDT with 2 tiers", eth)
	}
	want := BracketTier{Bracket: 2, InitialLeverage: 50, NotionalCap: 50000, NotionalFloor: 10000, MaintMarginRatio: 0.01, Cum: 50}
	if eth.Brackets[1] != want {
		t.Errorf("tier = %+v, want %+v", eth.Brackets[1], want)
	}
}

func TestAccountReadPathsAreAbsoluteNotRewrittenByAPIPrefix(t *testing.T) {
	var paths []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		paths = append(paths, r.URL.Path)
		if strings.HasSuffix(r.URL.Path, "balance") {
			_, _ = w.Write([]byte(balancePayload))
			return
		}
		_, _ = w.Write([]byte(bracketsPayload))
	}))
	t.Cleanup(srv.Close)
	c, err := New(Config{BaseURL: srv.URL, APIKey: "TESTKEY", APISecret: testSecret, APIPrefix: "/fapi/v3"})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	if _, err := c.Balance(context.Background()); err != nil {
		t.Fatalf("Balance: %v", err)
	}
	if _, err := c.LeverageBrackets(context.Background()); err != nil {
		t.Fatalf("LeverageBrackets: %v", err)
	}
	want := []string{"/fapi/v2/balance", "/fapi/v1/leverageBracket"}
	if strings.Join(paths, ",") != strings.Join(want, ",") {
		t.Errorf("paths = %v, want %v", paths, want)
	}
}

func TestAccountReadPathsFollowTheConfigOverride(t *testing.T) {
	var paths []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		paths = append(paths, r.URL.Path)
		_, _ = w.Write([]byte(`[]`))
	}))
	t.Cleanup(srv.Close)
	c, err := New(Config{
		BaseURL:              srv.URL,
		APIKey:               "TESTKEY",
		APISecret:            testSecret,
		BalancePath:          "/fapi/v3/balance",
		LeverageBracketsPath: "/fapi/v3/leverageBrackets",
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	if _, err := c.Balance(context.Background()); err != nil {
		t.Fatalf("Balance: %v", err)
	}
	if _, err := c.LeverageBrackets(context.Background()); err != nil {
		t.Fatalf("LeverageBrackets: %v", err)
	}
	want := []string{"/fapi/v3/balance", "/fapi/v3/leverageBrackets"}
	if strings.Join(paths, ",") != strings.Join(want, ",") {
		t.Errorf("paths = %v, want %v", paths, want)
	}
}

func TestBalanceSurfacesTheVenueRejection(t *testing.T) {
	c, _ := accountReadServer(t, func(string) (int, string) {
		return http.StatusUnauthorized, `{"code":-2015,"msg":"Invalid API-key, IP, or permissions for action."}`
	})

	_, err := c.Balance(context.Background())
	var apiErr *APIError
	if !errors.As(err, &apiErr) {
		t.Fatalf("error %v is not an *APIError", err)
	}
	if apiErr.Code != -2015 || apiErr.HTTPStatus != http.StatusUnauthorized {
		t.Errorf("APIError = %+v, want code -2015 on HTTP 401", apiErr)
	}
	if apiErr.Msg != "Invalid API-key, IP, or permissions for action." {
		t.Errorf("APIError.Msg = %q, want the venue message verbatim", apiErr.Msg)
	}
}
