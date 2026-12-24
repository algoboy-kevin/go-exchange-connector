package futures

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

const (
	asterBalancePayload = `[{"accountAlias":"SgsR","asset":"USDT","balance":"122607.35137903","crossWalletBalance":"23.72469206","crossUnPnl":"0.00000000","availableBalance":"23.72469206","maxWithdrawAmount":"23.72469206","marginAvailable":true,"updateTime":1617939110373}]`

	asterBracketsPayload = `[{"symbol":"ETHUSDT","brackets":[{"bracket":"1","initialLeverage":"75","notionalCap":"10000","notionalFloor":"0","maintMarginRatio":"0.0065","cum":"0"}]}]`

	asterJoinMarginAccountPayload = `{"totalWalletBalance":"99.84307328","totalMarginBalance":"99.84307328","availableBalance":"99.96354234","assets":[{"asset":"USDT","walletBalance":"0.00000000","availableBalance":"99.962"},{"asset":"USD1","walletBalance":"101.00000000","availableBalance":"99.000"}],"updateTime":1617939110373}`
)

type accountReadHit struct {
	method string
	path   string
	query  string
	apiKey string
}

func accountReadRecorder(t *testing.T, answer map[string]string) (*Client, func() []accountReadHit) {
	t.Helper()
	var mu sync.Mutex
	var hits []accountReadHit
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		hits = append(hits, accountReadHit{
			method: r.Method,
			path:   r.URL.Path,
			query:  r.URL.RawQuery,
			apiKey: r.Header.Get("X-MBX-APIKEY"),
		})
		mu.Unlock()
		body, ok := answer[r.URL.Path]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"code":-1,"msg":"route not found"}`))
			return
		}
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(srv.Close)
	return walletClient(t, srv.URL), func() []accountReadHit {
		mu.Lock()
		defer mu.Unlock()
		return append([]accountReadHit(nil), hits...)
	}
}

func assertWalletSignedRead(t *testing.T, h accountReadHit) {
	t.Helper()
	if h.method != http.MethodGet {
		t.Errorf("%s: method = %s, want GET", h.path, h.method)
	}
	if h.apiKey != "" {
		t.Errorf("%s: X-MBX-APIKEY = %q, want none: the API-wallet signature is the credential", h.path, h.apiKey)
	}
	for _, banned := range []string{"timestamp=", "recvWindow="} {
		if strings.Contains(h.query, banned) {
			t.Errorf("%s: query carries %s: %q", h.path, banned, h.query)
		}
	}
	if !strings.HasPrefix(h.query, "nonce=") {
		t.Fatalf("%s: query = %q, want it to open with nonce= on a parameterless read", h.path, h.query)
	}
	parts := strings.Split(h.query, "&")
	if len(parts) != 3 || parts[1] != "signer="+venueSignerAddress || !strings.HasPrefix(parts[2], "signature=") {
		t.Fatalf("%s: query = %q, want nonce, signer and signature only", h.path, h.query)
	}
	if recovered := recoverSignedWire(t, h.query); recovered != venueSignerAddress {
		t.Fatalf("%s: the wire string recovers to %s, want the API wallet %s", h.path, recovered, venueSignerAddress)
	}
}

func TestAccountReadsUseTheV3RoutesAndTheAPISignature(t *testing.T) {
	c, hits := accountReadRecorder(t, map[string]string{
		"/fapi/v3/balance":          asterBalancePayload,
		"/fapi/v3/leverageBrackets": asterBracketsPayload,
	})

	rows, err := c.Balance(context.Background())
	if err != nil {
		t.Fatalf("Balance: %v", err)
	}
	brackets, err := c.LeverageBrackets(context.Background())
	if err != nil {
		t.Fatalf("LeverageBrackets: %v", err)
	}

	recorded := hits()
	if len(recorded) != 2 {
		t.Fatalf("hits = %d, want 2", len(recorded))
	}
	if recorded[0].path != "/fapi/v3/balance" {
		t.Errorf("balance path = %s, want /fapi/v3/balance", recorded[0].path)
	}
	if recorded[1].path != "/fapi/v3/leverageBrackets" {
		t.Errorf("bracket path = %s, want the plural /fapi/v3/leverageBrackets", recorded[1].path)
	}
	if recorded[0].path != BalancePath || recorded[1].path != LeverageBracketsPath {
		t.Errorf("paths = %s, %s; want the exported constants %s, %s",
			recorded[0].path, recorded[1].path, BalancePath, LeverageBracketsPath)
	}
	for _, h := range recorded {
		assertWalletSignedRead(t, h)
	}

	if len(rows) != 1 || rows[0].Asset != "USDT" || rows[0].Balance != "122607.35137903" || rows[0].AvailableBalance != "23.72469206" {
		t.Errorf("balance rows = %+v, want the USDT row verbatim", rows)
	}
	if rows[0].UpdateTime != 1617939110373 {
		t.Errorf("updateTime = %d, want 1617939110373", rows[0].UpdateTime)
	}
	want := BracketTier{Bracket: 1, InitialLeverage: 75, NotionalCap: 10000, NotionalFloor: 0, MaintMarginRatio: 0.0065, Cum: 0}
	if len(brackets) != 1 || brackets[0].Symbol != "ETHUSDT" || len(brackets[0].Brackets) != 1 || brackets[0].Brackets[0] != want {
		t.Errorf("brackets = %+v, want one ETHUSDT tier %+v", brackets, want)
	}
}

func TestJoinMarginAccountReadUsesTheV3RouteAndTheAPISignature(t *testing.T) {
	c, hits := accountReadRecorder(t, map[string]string{
		"/fapi/v3/accountWithJoinMargin": asterJoinMarginAccountPayload,
	})

	acc, err := c.Account(context.Background())
	if err != nil {
		t.Fatalf("Account: %v", err)
	}
	recorded := hits()
	if len(recorded) != 1 {
		t.Fatalf("hits = %d, want 1", len(recorded))
	}
	if recorded[0].path != "/fapi/v3/accountWithJoinMargin" {
		t.Errorf("account path = %s, want the join-margin route /fapi/v3/accountWithJoinMargin", recorded[0].path)
	}
	if recorded[0].path != AccountPath {
		t.Errorf("account path = %s, want the exported constant %s", recorded[0].path, AccountPath)
	}
	assertWalletSignedRead(t, recorded[0])

	if acc.TotalWalletBalance != "99.84307328" || acc.TotalMarginBalance != "99.84307328" {
		t.Errorf("totals = %q / %q, want 99.84307328 on both: only the join-margin read folds USDT and USD1",
			acc.TotalWalletBalance, acc.TotalMarginBalance)
	}
	if acc.AvailableBalance != "99.96354234" {
		t.Errorf("availableBalance = %q, want 99.96354234", acc.AvailableBalance)
	}
	if acc.UpdateTime != 1617939110373 {
		t.Errorf("updateTime = %d, want 1617939110373", acc.UpdateTime)
	}
	if len(acc.Assets) != 2 || acc.Assets[1].Asset != "USD1" || acc.Assets[1].WalletBalance != "101.00000000" {
		t.Errorf("assets = %+v, want the USDT and USD1 rows of the read", acc.Assets)
	}
}

func TestBalanceSurfacesTheVenueRejectionVerbatim(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"code":-2015,"msg":"Invalid API-key, IP, or permissions for action."}`))
	}))
	t.Cleanup(srv.Close)
	c := walletClient(t, srv.URL)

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
	if IsUncertain(err) {
		t.Error("-2015 reported as uncertain: a refused request must not be reconciled as possibly executed")
	}
}
