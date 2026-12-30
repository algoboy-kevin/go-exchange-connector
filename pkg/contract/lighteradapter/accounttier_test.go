package lighteradapter

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"sync"
	"testing"

	"github.com/algoboy-kevin/go-exchange-connector/pkg/contract"
	"github.com/algoboy-kevin/go-exchange-connector/pkg/lighter"
)

type tierVenue struct {
	mu    sync.Mutex
	tier  string
	calls int
}

func (v *tierVenue) set(tier string) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.tier = tier
}

func (v *tierVenue) count() int {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.calls
}

func (v *tierVenue) handler() func(http.ResponseWriter, venueCall) {
	return func(w http.ResponseWriter, _ venueCall) {
		v.mu.Lock()
		tier := v.tier
		v.calls++
		v.mu.Unlock()
		reply(w, http.StatusOK, `{"code":200,"user_tier":"`+tier+`","user_tier_name":"`+tier+`"}`)
	}
}

func adapterForTier(t *testing.T, tier string) (*Adapter, *tierVenue, *fakeVenue) {
	t.Helper()
	tv := &tierVenue{tier: tier}
	a, v := newTestAdapter(t, map[string]func(http.ResponseWriter, venueCall){
		"/api/v1/accountLimits": tv.handler(),
	})
	return a, tv, v
}

func TestAdapterImplementsAccountTierReader(t *testing.T) {
	a := New(nil)
	if _, ok := any(a).(contract.AccountTierReader); !ok {
		t.Error("Adapter does not implement contract.AccountTierReader")
	}
}

func TestAccountTierMapsEveryUserTier(t *testing.T) {
	cases := []struct {
		userTier string
		want     contract.AccountTier
	}{
		{"standard", contract.AccountTierStandard},
		{"plus", contract.AccountTierPlus},
		{"advanced", contract.AccountTierAdvanced},
		{"premium", contract.AccountTierAdvanced},
		{"builder", contract.AccountTierBuilder},
	}
	for _, tc := range cases {
		t.Run(tc.userTier, func(t *testing.T) {
			a, _, v := adapterForTier(t, tc.userTier)
			got, err := contract.CheckAccountTier(context.Background(), a)
			if err != nil {
				t.Fatalf("CheckAccountTier: %v", err)
			}
			if got != tc.want {
				t.Errorf("AccountTier = %q, want %q", got, tc.want)
			}
			calls := v.callsTo("/api/v1/accountLimits")
			last := calls[len(calls)-1]
			if got := last.Query.Get("account_index"); got != strconv.FormatInt(testAccountIndex, 10) {
				t.Errorf("accountLimits account_index = %q, want %d", got, testAccountIndex)
			}
			if last.Header.Get("Authorization") == "" {
				t.Error("accountLimits carried no Authorization header")
			}
		})
	}
}

func TestAccountTierCachesTheFirstReadAndRefreshTierReReads(t *testing.T) {
	a, tv, v := adapterForTier(t, "standard")
	ctx := context.Background()
	afterConstruction := tv.count()

	tier, err := a.AccountTier(ctx)
	if err != nil || tier != contract.AccountTierStandard {
		t.Fatalf("first AccountTier = %q, %v; want standard", tier, err)
	}
	if got := tv.count(); got != afterConstruction+1 {
		t.Fatalf("accountLimits reads after the first call = %d, want %d", got, afterConstruction+1)
	}
	if _, err := a.AccountTier(ctx); err != nil {
		t.Fatalf("second AccountTier: %v", err)
	}
	if got := tv.count(); got != afterConstruction+1 {
		t.Fatalf("a cached AccountTier re-read the venue: %d reads, want %d", got, afterConstruction+1)
	}

	tv.set("plus")
	if tier, _ := a.AccountTier(ctx); tier != contract.AccountTierStandard {
		t.Fatalf("cached AccountTier = %q after the venue changed, want standard", tier)
	}
	tier, err = a.RefreshTier(ctx)
	if err != nil || tier != contract.AccountTierPlus {
		t.Fatalf("RefreshTier = %q, %v; want plus", tier, err)
	}
	if got := tv.count(); got != afterConstruction+2 {
		t.Fatalf("accountLimits reads after RefreshTier = %d, want %d", got, afterConstruction+2)
	}
	tier, err = a.AccountTier(ctx)
	if err != nil || tier != contract.AccountTierPlus {
		t.Fatalf("AccountTier after RefreshTier = %q, %v; want plus", tier, err)
	}
	if got := tv.count(); got != afterConstruction+2 {
		t.Fatalf("AccountTier re-read the refreshed tier: %d reads, want %d", got, afterConstruction+2)
	}
	if len(v.callsTo("/api/v1/accountLimits")) != afterConstruction+2 {
		t.Fatalf("venue saw %d accountLimits calls, want %d", len(v.callsTo("/api/v1/accountLimits")), afterConstruction+2)
	}
}

func TestAccountTierRejectsAnUnknownUserTierAsATypedError(t *testing.T) {
	a, tv, _ := adapterForTier(t, "gold")
	ctx := context.Background()
	readsBefore := tv.count()
	tier, err := a.AccountTier(ctx)
	if err == nil {
		t.Fatalf("AccountTier on user_tier gold = %q, want an error", tier)
	}
	var unknown *lighter.UnknownTierError
	if !errors.As(err, &unknown) {
		t.Fatalf("AccountTier error = %v, want a *lighter.UnknownTierError", err)
	}
	if unknown.Value != "gold" {
		t.Errorf("UnknownTierError.Value = %q, want gold", unknown.Value)
	}
	if tier == contract.AccountTierStandard {
		t.Error("an unknown user_tier reported standard")
	}
	if _, err := a.AccountTier(ctx); err == nil {
		t.Error("second AccountTier on an unknown tier succeeded")
	}
	if got := tv.count(); got != readsBefore+2 {
		t.Fatalf("accountLimits reads = %d, want %d: a failed read must not cache", got, readsBefore+2)
	}
}

func TestAccountTierPropagatesAVenueRefusal(t *testing.T) {
	a, v := newTestAdapter(t, map[string]func(http.ResponseWriter, venueCall){
		"/api/v1/accountLimits": fixedReply(http.StatusBadRequest, `{"code":20001,"message":"invalid auth"}`),
	})
	if _, err := a.AccountTier(context.Background()); err == nil {
		t.Fatal("AccountTier on a venue refusal succeeded")
	}
	if len(v.callsTo("/api/v1/accountLimits")) == 0 {
		t.Fatal("AccountTier issued no accountLimits read")
	}
}
