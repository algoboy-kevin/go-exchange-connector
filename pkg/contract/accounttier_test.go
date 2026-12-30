package contract

import (
	"context"
	"errors"
	"testing"
)

type fakeTierReader struct {
	tier AccountTier
	err  error
}

func (f fakeTierReader) AccountTier(context.Context) (AccountTier, error) {
	return f.tier, f.err
}

func TestAccountTierConstantsCarryTheVenueNames(t *testing.T) {
	cases := []struct {
		tier AccountTier
		want string
	}{
		{AccountTierStandard, "standard"},
		{AccountTierPlus, "plus"},
		{AccountTierAdvanced, "advanced"},
		{AccountTierBuilder, "builder"},
	}
	for _, c := range cases {
		if string(c.tier) != c.want {
			t.Errorf("AccountTier %q = %q, want %q", c.tier, string(c.tier), c.want)
		}
	}
}

func TestValidAccountTierAcceptsTheFourTiers(t *testing.T) {
	for _, tier := range []AccountTier{AccountTierStandard, AccountTierPlus, AccountTierAdvanced, AccountTierBuilder} {
		if !ValidAccountTier(tier) {
			t.Errorf("ValidAccountTier(%q) = false, want true", tier)
		}
	}
}

func TestValidAccountTierRejectsEveryOtherValue(t *testing.T) {
	for _, bad := range []AccountTier{"", "STANDARD", "premium", "gold", " standard", "standard "} {
		if ValidAccountTier(bad) {
			t.Errorf("ValidAccountTier(%q) = true, want false", bad)
		}
	}
}

func TestCheckAccountTierAcceptsEveryValidTier(t *testing.T) {
	for _, want := range []AccountTier{AccountTierStandard, AccountTierPlus, AccountTierAdvanced, AccountTierBuilder} {
		got, err := CheckAccountTier(context.Background(), fakeTierReader{tier: want})
		if err != nil || got != want {
			t.Errorf("CheckAccountTier(%q) = %q, %v; want %q, nil", want, got, err, want)
		}
	}
}

func TestCheckAccountTierRejectsAnEmptyOrUnknownTier(t *testing.T) {
	for _, bad := range []AccountTier{"", "premium", "gold"} {
		_, err := CheckAccountTier(context.Background(), fakeTierReader{tier: bad})
		if err == nil {
			t.Errorf("CheckAccountTier(%q) = nil error, want an error", bad)
		}
	}
}

func TestCheckAccountTierPropagatesTheReaderError(t *testing.T) {
	boom := errors.New("venue unreachable")
	_, err := CheckAccountTier(context.Background(), fakeTierReader{tier: AccountTierStandard, err: boom})
	if !errors.Is(err, boom) {
		t.Errorf("CheckAccountTier error = %v, want it to wrap %v", err, boom)
	}
}

func TestAccountTierReaderIsAnOptionalCapability(t *testing.T) {
	var tr Trader = fakeTrader{}
	if _, ok := tr.(AccountTierReader); ok {
		t.Error("fakeTrader has no AccountTier method, the assertion must fail")
	}
	var adapter any = fakeTierReader{tier: AccountTierStandard}
	reader, ok := adapter.(AccountTierReader)
	if !ok {
		t.Fatal("fakeTierReader does not satisfy AccountTierReader")
	}
	got, err := CheckAccountTier(context.Background(), reader)
	if err != nil || got != AccountTierStandard {
		t.Errorf("neutral reader = %q, %v; want %q, nil", got, err, AccountTierStandard)
	}
}
