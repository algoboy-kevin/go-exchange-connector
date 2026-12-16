package futures

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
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

const binanceAccountPayload = `{"feeTier":0,"totalInitialMargin":"0.00000000","totalMaintMargin":"0.00000000",
	"totalUnrealizedProfit":"15.00000000","totalWalletBalance":"122607.35137903","totalMarginBalance":"122622.35137903",
	"availableBalance":"23.72469206","maxWithdrawAmount":"23.72469206",
	"assets":[{"asset":"BUSD","walletBalance":"5.00000000","availableBalance":"5.00000000","marginBalance":"5.00000000","unrealizedProfit":"0.00000000","marginAvailable":false,"updateTime":1617939110373},
	          {"asset":"USDT","walletBalance":"122607.35137903","availableBalance":"23.72469206","marginBalance":"122622.35137903","unrealizedProfit":"15.00000000","marginAvailable":true,"updateTime":1617939110373}],
	"updateTime":1617939110373}`

func TestAccountSignsTheV3AccountRoute(t *testing.T) {
	c, seen := accountReadServer(t, func(string) (int, string) { return http.StatusOK, binanceAccountPayload })

	acc, err := c.Account(context.Background())
	if err != nil {
		t.Fatalf("Account: %v", err)
	}
	if seen.path != "/fapi/v3/account" {
		t.Fatalf("path = %s, want /fapi/v3/account (the Binance default)", seen.path)
	}
	assertHMACSignedRead(t, seen)

	if acc.TotalWalletBalance != "122607.35137903" {
		t.Errorf("totalWalletBalance = %q, want the venue decimal verbatim", acc.TotalWalletBalance)
	}
	if acc.TotalMarginBalance != "122622.35137903" {
		t.Errorf("totalMarginBalance = %q, want the venue decimal verbatim", acc.TotalMarginBalance)
	}
	if acc.AvailableBalance != "23.72469206" {
		t.Errorf("availableBalance = %q, want the venue decimal verbatim", acc.AvailableBalance)
	}
	if acc.UpdateTime != 1617939110373 {
		t.Errorf("updateTime = %d, want 1617939110373", acc.UpdateTime)
	}
	if len(acc.Assets) != 2 {
		t.Fatalf("assets = %d rows, want 2", len(acc.Assets))
	}
	want := AccountAsset{
		Asset:            "USDT",
		WalletBalance:    "122607.35137903",
		AvailableBalance: "23.72469206",
		MarginBalance:    "122622.35137903",
		UnrealizedProfit: "15.00000000",
		MarginAvailable:  true,
	}
	if acc.Assets[1] != want {
		t.Errorf("USDT asset = %+v, want %+v", acc.Assets[1], want)
	}
	if got := acc.Assets[0]; got.Asset != "BUSD" || got.MarginAvailable {
		t.Errorf("BUSD asset = %+v, want the non-margin asset row", got)
	}
}

func TestAccountPathFollowsTheConfigOverride(t *testing.T) {
	var paths []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		paths = append(paths, r.URL.Path)
		_, _ = w.Write([]byte(`{"totalMarginBalance":"1.0"}`))
	}))
	t.Cleanup(srv.Close)
	c, err := New(Config{
		BaseURL:     srv.URL,
		APIKey:      "TESTKEY",
		APISecret:   testSecret,
		AccountPath: "/fapi/v3/accountWithJoinMargin",
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	if _, err := c.Account(context.Background()); err != nil {
		t.Fatalf("Account: %v", err)
	}
	if want := "/fapi/v3/accountWithJoinMargin"; len(paths) != 1 || paths[0] != want {
		t.Errorf("paths = %v, want [%s]", paths, want)
	}
}

func TestJoinMarginAccountDecodesTheRecordedAsterPayload(t *testing.T) {
	payload, err := os.ReadFile("testdata/aster_account_join_margin.json")
	if err != nil {
		t.Fatalf("read the fixture: %v", err)
	}
	var acc Account
	if err := json.Unmarshal(payload, &acc); err != nil {
		t.Fatalf("decode the join-margin account: %v", err)
	}

	if acc.TotalWalletBalance != "99.84307328" {
		t.Errorf("totalWalletBalance = %q, want 99.84307328", acc.TotalWalletBalance)
	}
	if acc.TotalMarginBalance != "99.84307328" {
		t.Errorf("totalMarginBalance = %q, want 99.84307328: the join-margin read folds USDT and USD1", acc.TotalMarginBalance)
	}
	if acc.AvailableBalance != "99.96354234" {
		t.Errorf("availableBalance = %q, want 99.96354234", acc.AvailableBalance)
	}
	if len(acc.Assets) != 2 {
		t.Fatalf("assets = %d rows, want USDT and USD1", len(acc.Assets))
	}
	if got := acc.Assets[0]; got.Asset != "USDT" || got.WalletBalance != "0.00000000" || got.AvailableBalance != "99.962" {
		t.Errorf("USDT asset = %+v, want the USDT row of the same read", got)
	}
	if got := acc.Assets[1]; got.Asset != "USD1" || got.WalletBalance != "101.00000000" || got.AvailableBalance != "99.000" {
		t.Errorf("USD1 asset = %+v, want the USD1 row of the same read", got)
	}
}

func TestAccountUpdateTimeAcceptsBothWireForms(t *testing.T) {
	for _, body := range []string{
		`{"totalMarginBalance":"1.5","updateTime":1617939110373}`,
		`{"totalMarginBalance":"1.5","updateTime":"1617939110373"}`,
	} {
		var acc Account
		if err := json.Unmarshal([]byte(body), &acc); err != nil {
			t.Fatalf("decode %s: %v", body, err)
		}
		if acc.UpdateTime != 1617939110373 {
			t.Errorf("%s: updateTime = %d, want 1617939110373", body, acc.UpdateTime)
		}
	}
}

func TestAccountRejectsAMalformedUpdateTime(t *testing.T) {
	var acc Account
	err := json.Unmarshal([]byte(`{"updateTime":"yesterday"}`), &acc)
	if err == nil {
		t.Fatalf("decode returned %+v and no error for a non-numeric updateTime", acc)
	}
}

func TestLeverageBracketsDecodesBothWireFormsToTheSameTiers(t *testing.T) {
	var numericForm, stringForm []Bracket
	if err := json.Unmarshal([]byte(bracketsPayload), &numericForm); err != nil {
		t.Fatalf("decode the numeric form: %v", err)
	}
	if err := json.Unmarshal([]byte(stringEncodedNumbers(t, bracketsPayload)), &stringForm); err != nil {
		t.Fatalf("decode the string form: %v", err)
	}
	if !reflect.DeepEqual(numericForm, stringForm) {
		t.Errorf("tiers differ between the two wire forms:\n numeric %+v\n  string %+v", numericForm, stringForm)
	}
	if len(numericForm) != 2 || len(numericForm[0].Brackets) != 2 {
		t.Fatalf("numeric form = %+v, want the fixture's two symbols and two ETHUSDT tiers", numericForm)
	}
	want := BracketTier{Bracket: 2, InitialLeverage: 50, NotionalCap: 50000, NotionalFloor: 10000, MaintMarginRatio: 0.01, Cum: 50}
	if stringForm[0].Brackets[1] != want {
		t.Errorf("string form tier = %+v, want %+v", stringForm[0].Brackets[1], want)
	}
}

func TestLeverageBracketsDecodesTheRecordedAsterPayload(t *testing.T) {
	payload, err := os.ReadFile("testdata/aster_leverage_brackets.json")
	if err != nil {
		t.Fatalf("read the fixture: %v", err)
	}
	var brackets []Bracket
	if err := json.Unmarshal(payload, &brackets); err != nil {
		t.Fatalf("decode the Aster string payload: %v", err)
	}

	want := BracketTier{Bracket: 1, InitialLeverage: 5, NotionalCap: 500000, NotionalFloor: 0, MaintMarginRatio: 0.1, Cum: 0}
	if len(brackets) != 1 || brackets[0].Symbol != "SUSHIUSDT" || len(brackets[0].Brackets) != 1 {
		t.Fatalf("brackets = %+v, want one SUSHIUSDT ladder", brackets)
	}
	if brackets[0].Brackets[0] != want {
		t.Errorf("tier = %+v, want %+v", brackets[0].Brackets[0], want)
	}
}

func TestLeverageBracketsRejectsAMalformedTier(t *testing.T) {
	for _, body := range []string{
		`[{"symbol":"ETHUSDT","brackets":[{"bracket":"one"}]}]`,
		`[{"symbol":"ETHUSDT","brackets":[{"bracket":"1","initialLeverage":"75x"}]}]`,
		`[{"symbol":"ETHUSDT","brackets":[{"bracket":"1","notionalCap":true}]}]`,
		`[{"symbol":"ETHUSDT","brackets":[{"bracket":"1","maintMarginRatio":{}}]}]`,
		`[{"symbol":"ETHUSDT","brackets":[{"bracket":"1","notionalFloor":""}]}]`,
	} {
		var brackets []Bracket
		if err := json.Unmarshal([]byte(body), &brackets); err == nil {
			t.Errorf("decode %s returned %+v and no error, want a decode failure", body, brackets)
		}
	}
}

func stringEncodedNumbers(t *testing.T, payload string) string {
	t.Helper()
	dec := json.NewDecoder(strings.NewReader(payload))
	dec.UseNumber()
	var value any
	if err := dec.Decode(&value); err != nil {
		t.Fatalf("decode %s: %v", payload, err)
	}
	out, err := json.Marshal(quoteNumbers(value))
	if err != nil {
		t.Fatalf("encode the string form: %v", err)
	}
	return string(out)
}

func quoteNumbers(value any) any {
	switch v := value.(type) {
	case map[string]any:
		for key, inner := range v {
			v[key] = quoteNumbers(inner)
		}
		return v
	case []any:
		for i, inner := range v {
			v[i] = quoteNumbers(inner)
		}
		return v
	case json.Number:
		return v.String()
	}
	return value
}
