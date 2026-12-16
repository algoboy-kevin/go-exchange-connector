package futures

import "testing"

// TestEndpointContract is the package's venue-literal test. It pins the
// production hosts and the v3 positions route as a pure configuration
// contract: it reads the exported constants and the derived MarketOptions and
// never constructs a Client, dials, or starts a server. Every test in this
// package that builds a client drives an httptest server, so no dial-capable
// test here names a venue host.
func TestEndpointContract(t *testing.T) {
	if BaseURL != "https://fapi.asterdex.com" {
		t.Errorf("BaseURL = %q, want the Aster production REST host", BaseURL)
	}
	if WSBaseURL != "wss://fstream.asterdex.com" {
		t.Errorf("WSBaseURL = %q, want the Aster production WebSocket host", WSBaseURL)
	}
	if PositionRiskPath != "/fapi/v3/positionRisk" {
		t.Errorf("PositionRiskPath = %q, want the v3 route Aster serves", PositionRiskPath)
	}
	if BalancePath != "/fapi/v3/balance" {
		t.Errorf("BalancePath = %q, want the v3 balance route", BalancePath)
	}
	if LeverageBracketsPath != "/fapi/v3/leverageBrackets" {
		t.Errorf("LeverageBracketsPath = %q, want the v3 plural bracket route", LeverageBracketsPath)
	}
	o := MarketOptions()
	if o.PerpMarketWS != "wss://fstream.asterdex.com/ws" {
		t.Errorf("MarketOptions().PerpMarketWS = %q", o.PerpMarketWS)
	}
	if o.PerpPublicWS != "wss://fstream.asterdex.com/ws" {
		t.Errorf("MarketOptions().PerpPublicWS = %q", o.PerpPublicWS)
	}
	if o.PerpREST != "https://fapi.asterdex.com" {
		t.Errorf("MarketOptions().PerpREST = %q", o.PerpREST)
	}
	if o.PerpMarketWS != o.PerpPublicWS {
		t.Error("MarketOptions() must advertise one market-data WS endpoint")
	}
}
