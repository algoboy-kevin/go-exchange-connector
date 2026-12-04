package futures

import "testing"

// TestEndpointContract is the package's venue-literal test. It pins the
// production hosts and the v2 positions route as a pure configuration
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
	if PositionRiskPath != "/fapi/v2/positionRisk" {
		t.Errorf("PositionRiskPath = %q, want the v2 route Aster documents", PositionRiskPath)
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
