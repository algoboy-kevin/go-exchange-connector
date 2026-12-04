package bnnet

import "testing"

// TestResolveReadsTheRealEnvironment is the only test in this package that
// touches the process environment, and it has to stay that way: it is the
// test that proves the exported Resolve feeds os.Getenv rather than a fixed
// lookup. A resolver backed by a test-only table would pass every contract
// assertion in endpoints_contract_test.go and still read no keys in
// production. That is why it is env-bound.
//
// The environment setter is process-global, so this test cannot run in
// parallel; the package has no parallel tests today and none of these need
// to be concurrent. It binds one variable on purpose: the point is that the
// environment reaches the resolver. The missing-key order and the rest of
// the key matrix belong to the contract test, which seeds them through
// resolve instead of the process environment.
func TestResolveReadsTheRealEnvironment(t *testing.T) {
	t.Setenv("BINANCE_SPOT_TESTNET_API_KEY", "k")

	e, err := Resolve(Spot, "testnet")
	if err != nil {
		t.Fatal(err)
	}
	if e.Key != "k" {
		t.Errorf("Key = %q, want the value from the environment", e.Key)
	}
}
