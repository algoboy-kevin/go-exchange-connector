package bnnet

import "testing"

// fixedEnv is a stand-in for the process environment: a fixed table plus the
// lookup that resolve consumes. It is what the contract test seeds, so the
// endpoint matrix is asserted without mutating the process environment.
type fixedEnv map[string]string

func (f fixedEnv) get(key string) string { return f[key] }

// TestResolveEndpointMatrix pins the resolved configuration for every market
// and network pair: the REST, WebSocket and key-variable strings, the values
// the seeded lookup supplies, and which variable MissingVar reports. It is a
// pure config-contract test - it calls resolve with a fake environment and
// constructs no client, dials nothing and reads no process variable.
//
// The venue literals belong here and only here. The one test that exercises
// the real environment boundary is TestResolveReadsTheRealEnvironment in
// bnnet_test.go.
func TestResolveEndpointMatrix(t *testing.T) {
	// Only the spot testnet key is seeded, so MissingVar still has to report
	// the secret variable for that pair and the key variable for the rest.
	env := fixedEnv{"BINANCE_SPOT_TESTNET_API_KEY": "k"}

	cases := []struct {
		market, network string
		rest, wsAPI, ws string
		keyVar          string
		secretVar       string
		key, secret     string
		missing         string
	}{
		{
			market: Spot, network: "testnet",
			rest:      "https://demo-api.binance.com",
			wsAPI:     "wss://demo-ws-api.binance.com/ws-api/v3",
			ws:        "wss://demo-stream.binance.com",
			keyVar:    "BINANCE_SPOT_TESTNET_API_KEY",
			secretVar: "BINANCE_SPOT_TESTNET_API_SECRET",
			key:       "k",
			missing:   "BINANCE_SPOT_TESTNET_API_SECRET",
		},
		{
			market: Spot, network: "mainnet",
			rest:      "https://api.binance.com",
			wsAPI:     "wss://ws-api.binance.com:443/ws-api/v3",
			ws:        "wss://stream.binance.com:9443",
			keyVar:    "BINANCE_SPOT_MAINNET_API_KEY",
			secretVar: "BINANCE_SPOT_MAINNET_API_SECRET",
			missing:   "BINANCE_SPOT_MAINNET_API_KEY",
		},
		{
			market: Futures, network: "mainnet",
			rest:      "https://fapi.binance.com",
			wsAPI:     "wss://ws-fapi.binance.com/ws-fapi/v1",
			ws:        "wss://fstream.binance.com",
			keyVar:    "BINANCE_FUTURES_MAINNET_API_KEY",
			secretVar: "BINANCE_FUTURES_MAINNET_API_SECRET",
			missing:   "BINANCE_FUTURES_MAINNET_API_KEY",
		},
		{
			market: Futures, network: "testnet",
			rest:      "https://demo-fapi.binance.com",
			wsAPI:     "wss://testnet.binancefuture.com/ws-fapi/v1",
			ws:        "wss://demo-fstream.binance.com",
			keyVar:    "BINANCE_FUTURES_TESTNET_API_KEY",
			secretVar: "BINANCE_FUTURES_TESTNET_API_SECRET",
			missing:   "BINANCE_FUTURES_TESTNET_API_KEY",
		},
	}

	for _, tc := range cases {
		t.Run(tc.market+"/"+tc.network, func(t *testing.T) {
			e, err := resolve(env.get, tc.market, tc.network)
			if err != nil {
				t.Fatalf("resolve(%q, %q): %v", tc.market, tc.network, err)
			}
			if e.Market != tc.market || e.Network != tc.network {
				t.Errorf("Env = %q/%q, want %q/%q", e.Market, e.Network, tc.market, tc.network)
			}
			if e.RESTURL != tc.rest {
				t.Errorf("RESTURL = %q, want %q", e.RESTURL, tc.rest)
			}
			if e.WSAPIURL != tc.wsAPI {
				t.Errorf("WSAPIURL = %q, want %q", e.WSAPIURL, tc.wsAPI)
			}
			if e.WSURL != tc.ws {
				t.Errorf("WSURL = %q, want %q", e.WSURL, tc.ws)
			}
			if e.KeyVar != tc.keyVar {
				t.Errorf("KeyVar = %q, want %q", e.KeyVar, tc.keyVar)
			}
			if e.SecretVar != tc.secretVar {
				t.Errorf("SecretVar = %q, want %q", e.SecretVar, tc.secretVar)
			}
			if e.Key != tc.key || e.Secret != tc.secret {
				t.Errorf("Key/Secret = %q/%q, want %q/%q", e.Key, e.Secret, tc.key, tc.secret)
			}
			if got := e.MissingVar(); got != tc.missing {
				t.Errorf("MissingVar = %q, want %q", got, tc.missing)
			}
		})
	}

	// Unknown market or network is rejected before any lookup.
	for _, tc := range []struct{ market, network string }{
		{"spot", "devnet"},
		{"margin", "testnet"},
	} {
		if _, err := resolve(env.get, tc.market, tc.network); err == nil {
			t.Errorf("resolve(%q, %q) accepted an unknown market/network", tc.market, tc.network)
		}
	}
}
