package lighter

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type quotaClock struct {
	t      time.Time
	sleeps []time.Duration
}

func installQuotaClock(q *Quota) *quotaClock {
	fc := &quotaClock{t: time.Unix(1_800_000_000, 0)}
	q.clock = func() time.Time { return fc.t }
	q.sleep = func(ctx context.Context, d time.Duration) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		fc.sleeps = append(fc.sleeps, d)
		fc.t = fc.t.Add(d)
		return nil
	}
	q.jitter = func(d time.Duration) time.Duration { return d }
	return fc
}

func (fc *quotaClock) advance(d time.Duration) { fc.t = fc.t.Add(d) }

func mustQuota(t *testing.T, cfg QuotaConfig) *Quota {
	t.Helper()
	q, err := NewQuota(cfg)
	if err != nil {
		t.Fatalf("NewQuota(%+v): %v", cfg, err)
	}
	return q
}

func snapshotOf(t *testing.T, q *Quota, name Bucket) BucketSnapshot {
	t.Helper()
	for _, snap := range q.Snapshot() {
		if snap.Name == name {
			return snap
		}
	}
	t.Fatalf("no %s bucket in snapshot %+v", name, q.Snapshot())
	return BucketSnapshot{}
}

type quotaReply struct {
	status     int
	body       string
	retryAfter string
}

func quotaHTTPServer(t *testing.T, script []quotaReply) (*httptest.Server, *int32) {
	t.Helper()
	var hits int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		i := int(atomic.AddInt32(&hits, 1)) - 1
		if i >= len(script) {
			i = len(script) - 1
		}
		rp := script[i]
		if rp.retryAfter != "" {
			w.Header().Set("Retry-After", rp.retryAfter)
		}
		w.WriteHeader(rp.status)
		_, _ = w.Write([]byte(rp.body))
	}))
	t.Cleanup(srv.Close)
	return srv, &hits
}

func nextNonceAttempt(t *testing.T, srv *httptest.Server) func(context.Context) error {
	t.Helper()
	c, err := New(Config{BaseURL: srv.URL})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return func(ctx context.Context) error {
		_, err := c.NextNonce(ctx, 1, 0)
		return err
	}
}

func TestEndpointWeightsMatchDocumentedTable(t *testing.T) {
	cases := map[string]int64{
		"nextNonce":                        6,
		"/api/v1/nextNonce":                6,
		"/api/v1/nextNonce?account=1":      6,
		"/api/v1/tv/history":               10,
		"/api/v1/tv/streaming":             10,
		"publicPools":                      50,
		"txFromL1TxHash":                   50,
		"/stream":                          90,
		"stream":                           90,
		"accountActiveOrders":              100,
		"accountInactiveOrders":            100,
		"accountOrders":                    100,
		"deposit/latest":                   100,
		"/api/v1/accountActiveOrders":      100,
		"exchangeMetrics":                  120,
		"executeStats":                     120,
		"apikeys":                          150,
		"trades":                           200,
		"account":                          300,
		"/api/v1/account":                  300,
		"unknownEndpoint":                  300,
		"transferFeeInfo":                  500,
		"recentTrades":                     600,
		"/api/v1/rfq/create":               800,
		"changeAccountTier":                3000,
		"tokens/revoke":                    3000,
		"setAccountMetadata":               3000,
		"notification/ack":                 3000,
		"createIntentAddress":              3000,
		"fastwithdraw":                     3000,
		"/api/v1/referral/create":          3000,
		"/api/v1/referral/use":             3000,
		"/api/v1/referral/update":          3000,
		"/api/v1/referral/kickback/update": 3000,
		"tokens/create":                    10000,
		"sendTx":                           6,
		"sendTxBatch":                      6,
	}
	for endpoint, want := range cases {
		if got := EndpointWeight(endpoint); got != want {
			t.Errorf("EndpointWeight(%q) = %d, want %d", endpoint, got, want)
		}
	}
	table := EndpointWeights()
	table["nextNonce"] = 999
	if EndpointWeights()["nextNonce"] != 6 {
		t.Error("EndpointWeights must return a copy of the table")
	}
}

func TestSnapshotReportsTierBuckets(t *testing.T) {
	cases := []struct {
		tier Tier
		want map[Bucket]int64
	}{
		{TierStandard, map[Bucket]int64{BucketGeneral: 60}},
		{TierPlus, map[Bucket]int64{BucketGeneral: 24000, BucketSendTx: 24000, BucketCancel: 24000}},
		{TierAdvanced, map[Bucket]int64{BucketGeneral: 24000, BucketSendTx: 24000, BucketCancel: 24000}},
		{TierBuilder, map[Bucket]int64{BucketGeneral: 240000, BucketSendTx: 360, BucketCancel: 360}},
	}
	for _, tc := range cases {
		t.Run(string(tc.tier), func(t *testing.T) {
			q := mustQuota(t, QuotaConfig{Tier: tc.tier})
			snaps := q.Snapshot()
			if len(snaps) != len(tc.want) {
				t.Fatalf("snapshot has %d buckets, want %d: %+v", len(snaps), len(tc.want), snaps)
			}
			for _, snap := range snaps {
				if snap.Tier != tc.tier {
					t.Errorf("%s tier = %q, want %q", snap.Name, snap.Tier, tc.tier)
				}
				if want, ok := tc.want[snap.Name]; !ok || snap.Limit != want {
					t.Errorf("%s limit = %d, want %d (present %v)", snap.Name, snap.Limit, want, ok)
				}
			}
		})
	}
}

func TestClientQuotaReportsDefaultStandardBudget(t *testing.T) {
	c, err := New(Config{})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	snaps := c.Quota()
	if len(snaps) != 1 {
		t.Fatalf("default client quota has %d buckets, want 1: %+v", len(snaps), snaps)
	}
	snap := snaps[0]
	if snap.Name != BucketGeneral || snap.Tier != TierStandard || snap.Limit != 60 || snap.Used != 0 || !snap.CooldownUntil.IsZero() {
		t.Errorf("default client quota = %+v, want an unused standard general bucket of 60", snap)
	}
}

func TestClientQuotaReportsTheConfiguredBudget(t *testing.T) {
	q := mustQuota(t, QuotaConfig{Tier: TierAdvanced})
	fc := installQuotaClock(q)
	if _, err := q.Charge(Action{Endpoint: "sendTx", TxTypes: []TxType{TxCreateOrder}}); err != nil {
		t.Fatalf("Charge: %v", err)
	}
	c, err := New(Config{Quota: q})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	snaps := c.Quota()
	if len(snaps) != 3 {
		t.Fatalf("client quota has %d buckets, want 3: %+v", len(snaps), snaps)
	}
	sendTxIndex := -1
	for i := range snaps {
		if snaps[i].Name == BucketSendTx {
			sendTxIndex = i
		}
	}
	if sendTxIndex < 0 {
		t.Fatalf("no sendTx bucket in %+v", snaps)
	}
	sendTx := snaps[sendTxIndex]
	if sendTx.Used != 6 || sendTx.Limit != 24000 || sendTx.Tier != TierAdvanced || !sendTx.WindowReset.Equal(fc.t.Add(time.Minute)) {
		t.Errorf("sendTx snapshot = %+v, want used 6 of 24000, reset %v", sendTx, fc.t.Add(time.Minute))
	}
}

func TestQuotaSnapshotTracksUsedAndWindowReset(t *testing.T) {
	q := mustQuota(t, QuotaConfig{Tier: TierPlus})
	fc := installQuotaClock(q)
	bucket, err := q.Charge(Action{Endpoint: "/api/v1/account"})
	if err != nil || bucket != BucketGeneral {
		t.Fatalf("Charge = %q, %v; want general bucket and no error", bucket, err)
	}
	snap := snapshotOf(t, q, BucketGeneral)
	if snap.Used != 300 || snap.Limit != 24000 {
		t.Errorf("used %d of %d, want 300 of 24000", snap.Used, snap.Limit)
	}
	if !snap.WindowReset.Equal(fc.t.Add(time.Minute)) {
		t.Errorf("WindowReset = %v, want %v", snap.WindowReset, fc.t.Add(time.Minute))
	}
	if !snap.CooldownUntil.IsZero() {
		t.Errorf("CooldownUntil = %v, want zero", snap.CooldownUntil)
	}
	fc.advance(59 * time.Second)
	if used := snapshotOf(t, q, BucketGeneral).Used; used != 300 {
		t.Errorf("used after 59s = %d, want 300", used)
	}
	fc.advance(time.Second)
	snap = snapshotOf(t, q, BucketGeneral)
	if snap.Used != 0 || !snap.WindowReset.IsZero() {
		t.Errorf("after the window: used %d reset %v, want 0 and zero reset", snap.Used, snap.WindowReset)
	}
}

func TestStandardTierChargesOnlyTheGeneralBucket(t *testing.T) {
	q := mustQuota(t, QuotaConfig{Tier: TierStandard})
	installQuotaClock(q)
	for i := 0; i < 60; i++ {
		bucket, err := q.Charge(Action{Endpoint: "nextNonce"})
		if err != nil || bucket != BucketGeneral {
			t.Fatalf("charge %d = %q, %v; want general bucket", i+1, bucket, err)
		}
	}
	if _, err := q.Charge(Action{Endpoint: "nextNonce"}); !IsQuotaExceeded(err) {
		t.Errorf("61st charge error = %v, want a QuotaError", err)
	}
	snaps := q.Snapshot()
	if len(snaps) != 1 || snaps[0].Name != BucketGeneral || snaps[0].Used != 60 {
		t.Errorf("snapshot = %+v, want one general bucket at 60 of 60", snaps)
	}

	other := mustQuota(t, QuotaConfig{Tier: TierStandard})
	installQuotaClock(other)
	bucket, err := other.Charge(Action{Endpoint: "sendTx", TxTypes: []TxType{TxCreateOrder}})
	if err != nil || bucket != BucketGeneral {
		t.Fatalf("standard sendTx = %q, %v; want the general bucket", bucket, err)
	}
	if got := snapshotOf(t, other, BucketGeneral).Used; got != 1 {
		t.Errorf("standard sendTx used weight = %d, want 1", got)
	}
}

func TestStandardTierCapsHeavyEndpoints(t *testing.T) {
	q := mustQuota(t, QuotaConfig{Tier: TierStandard})
	fc := installQuotaClock(q)
	for i := 0; i < 8; i++ {
		if _, err := q.Charge(Action{Endpoint: "changeAccountTier"}); err != nil {
			t.Fatalf("changeAccountTier charge %d: %v", i+1, err)
		}
	}
	if _, err := q.Charge(Action{Endpoint: "changeAccountTier"}); !IsQuotaExceeded(err) {
		t.Fatalf("9th changeAccountTier error = %v, want a QuotaError (24000/3000 = 8 per minute)", err)
	}
	if got := snapshotOf(t, q, BucketGeneral).Used; got != 8 {
		t.Errorf("a refused charge moved the bucket: used = %d, want 8", got)
	}
	if _, err := q.Charge(Action{Endpoint: "nextNonce"}); err != nil {
		t.Errorf("nextNonce refused under the general budget: %v", err)
	}
	fc.advance(time.Minute)
	if _, err := q.Charge(Action{Endpoint: "changeAccountTier"}); err != nil {
		t.Errorf("changeAccountTier after the window: %v", err)
	}

	heavy := mustQuota(t, QuotaConfig{Tier: TierStandard})
	installQuotaClock(heavy)
	for i := 0; i < 48; i++ {
		if _, err := heavy.Charge(Action{Endpoint: "transferFeeInfo"}); err != nil {
			t.Fatalf("transferFeeInfo charge %d: %v", i+1, err)
		}
	}
	if _, err := heavy.Charge(Action{Endpoint: "transferFeeInfo"}); !IsQuotaExceeded(err) {
		t.Errorf("49th transferFeeInfo error = %v, want a QuotaError (24000/500 = 48 per minute)", err)
	}
}

func TestWeightedTiersRouteSendTxAndCancelBuckets(t *testing.T) {
	cases := []struct {
		name   string
		action Action
		want   Bucket
	}{
		{"read", Action{Endpoint: "/api/v1/account"}, BucketGeneral},
		{"sendTx create", Action{Endpoint: "sendTx", TxTypes: []TxType{TxCreateOrder}}, BucketSendTx},
		{"sendTxBatch creates", Action{Endpoint: "sendTxBatch", TxTypes: []TxType{TxCreateOrder, TxCreateOrder}}, BucketSendTx},
		{"sendTxBatch grouped", Action{Endpoint: "sendTxBatch", TxTypes: []TxType{TxCreateGroupedOrders}}, BucketSendTx},
		{"sendTx cancel-only", Action{Endpoint: "sendTx", TxTypes: []TxType{TxCancelOrder}}, BucketCancel},
		{"sendTxBatch cancel-only", Action{Endpoint: "sendTxBatch", TxTypes: []TxType{TxCancelOrder, TxCancelOrder}}, BucketCancel},
		{"sendTxBatch mixed", Action{Endpoint: "sendTxBatch", TxTypes: []TxType{TxCreateOrder, TxCancelOrder}}, BucketSendTx},
		{"cancel-all", Action{Endpoint: "sendTx", TxTypes: []TxType{TxCancelAllOrders}}, BucketSendTx},
	}
	for _, tier := range []Tier{TierPlus, TierAdvanced, TierBuilder} {
		for _, tc := range cases {
			t.Run(string(tier)+"/"+tc.name, func(t *testing.T) {
				q := mustQuota(t, QuotaConfig{Tier: tier})
				installQuotaClock(q)
				bucket, err := q.Charge(tc.action)
				if err != nil || bucket != tc.want {
					t.Fatalf("Charge = %q, %v; want %q", bucket, err, tc.want)
				}
				wantWeight := int64(300)
				if tc.want != BucketGeneral {
					wantWeight = SendTxWeight
				}
				if used := snapshotOf(t, q, tc.want).Used; used != wantWeight {
					t.Errorf("%s used = %d, want %d", tc.want, used, wantWeight)
				}
			})
		}
	}
}

func TestSendTxBucketIsIndependentOfGeneralAndCancel(t *testing.T) {
	q := mustQuota(t, QuotaConfig{Tier: TierAdvanced, SendTxPerMinute: 2})
	fc := installQuotaClock(q)
	sendTx := Action{Endpoint: "sendTx", TxTypes: []TxType{TxCreateOrder}}
	for i := 0; i < 2; i++ {
		if _, err := q.Charge(sendTx); err != nil {
			t.Fatalf("sendTx charge %d: %v", i+1, err)
		}
	}
	if _, err := q.Charge(sendTx); !IsQuotaExceeded(err) {
		t.Fatalf("3rd sendTx error = %v, want a QuotaError", err)
	}
	snap := snapshotOf(t, q, BucketSendTx)
	if snap.Limit != 12 || snap.Used != 12 {
		t.Errorf("sendTx bucket used %d of %d, want 12 of 12", snap.Used, snap.Limit)
	}
	if _, err := q.Charge(Action{Endpoint: "sendTx", TxTypes: []TxType{TxCancelOrder}}); err != nil {
		t.Errorf("cancel bucket blocked by an exhausted sendTx bucket: %v", err)
	}
	if _, err := q.Charge(Action{Endpoint: "account"}); err != nil {
		t.Errorf("general bucket blocked by an exhausted sendTx bucket: %v", err)
	}
	if got := snapshotOf(t, q, BucketGeneral).Used; got != 300 {
		t.Errorf("general used = %d, want 300", got)
	}
	fc.advance(time.Minute)
	if _, err := q.Charge(sendTx); err != nil {
		t.Errorf("sendTx after the window: %v", err)
	}
}

func TestCancelBucketExhaustsSeparately(t *testing.T) {
	q := mustQuota(t, QuotaConfig{Tier: TierPlus, SendTxPerMinute: 2})
	installQuotaClock(q)
	cancel := Action{Endpoint: "sendTxBatch", TxTypes: []TxType{TxCancelOrder}}
	for i := 0; i < 2; i++ {
		if _, err := q.Charge(cancel); err != nil {
			t.Fatalf("cancel charge %d: %v", i+1, err)
		}
	}
	if _, err := q.Charge(cancel); !IsQuotaExceeded(err) {
		t.Fatalf("3rd cancel request error = %v, want a QuotaError", err)
	}
	if _, err := q.Charge(Action{Endpoint: "sendTx", TxTypes: []TxType{TxCreateOrder}}); err != nil {
		t.Errorf("sendTx bucket blocked by an exhausted cancel bucket: %v", err)
	}
}

func TestAdvancedSendTxPerMinuteSchedule(t *testing.T) {
	for staked, want := range map[int64]int64{
		0:      4000,
		999:    4000,
		1000:   5000,
		3000:   6000,
		10000:  7000,
		30000:  8000,
		100000: 12000,
		300000: 24000,
		500000: 72000,
	} {
		if got := AdvancedSendTxPerMinute(staked); got != want {
			t.Errorf("AdvancedSendTxPerMinute(%d) = %d, want %d", staked, got, want)
		}
	}
	q := mustQuota(t, QuotaConfig{Tier: TierAdvanced, SendTxPerMinute: AdvancedSendTxPerMinute(100000)})
	if got := snapshotOf(t, q, BucketSendTx).Limit; got != 12000*SendTxWeight {
		t.Errorf("advanced 100k LIT sendTx limit = %d, want %d", got, 12000*SendTxWeight)
	}
}

func TestQuotaConfigValidation(t *testing.T) {
	q := mustQuota(t, QuotaConfig{})
	if q.Tier() != TierStandard {
		t.Errorf("empty tier = %q, want standard", q.Tier())
	}
	for _, cfg := range []QuotaConfig{{Tier: Tier("whale")}, {Tier: TierAdvanced, SendTxPerMinute: -1}} {
		if _, err := NewQuota(cfg); err == nil {
			t.Errorf("NewQuota(%+v) accepted", cfg)
		} else {
			var ce *ConfigError
			if !errors.As(err, &ce) {
				t.Errorf("NewQuota(%+v) error = %T, want *ConfigError", cfg, err)
			}
		}
	}
}

func TestTxTypeLimitsMatchDocumentedTable(t *testing.T) {
	cases := []struct {
		txType TxType
		want   []TxLimit
	}{
		{TxWithdraw, []TxLimit{{2, time.Minute}, {3, 2 * time.Hour}}},
		{TxCreateSubAccount, []TxLimit{{2, time.Minute}}},
		{TxCreatePublicPool, []TxLimit{{2, time.Minute}}},
		{TxUpdateLeverage, []TxLimit{{40, time.Minute}}},
		{TxChangePubKey, []TxLimit{{300, time.Minute}}},
		{TxChangeECDSAPubKey, []TxLimit{{300, time.Minute}}},
		{TxTransfer, []TxLimit{{120, time.Minute}}},
		{TxMintShares, []TxLimit{{1, 15 * time.Second}}},
		{TxUnstakeAssets, []TxLimit{{1, 15 * time.Second}}},
		{TxFastWithdraw, []TxLimit{{10, time.Hour}}},
		{TxCreateOrder, []TxLimit{{40, time.Minute}}},
		{TxType("L2Unlisted"), []TxLimit{{40, time.Minute}}},
	}
	for _, tc := range cases {
		got := TxLimits(tc.txType)
		if len(got) != len(tc.want) {
			t.Errorf("TxLimits(%s) = %+v, want %+v", tc.txType, got, tc.want)
			continue
		}
		for i := range got {
			if got[i] != tc.want[i] {
				t.Errorf("TxLimits(%s)[%d] = %+v, want %+v", tc.txType, i, got[i], tc.want[i])
			}
		}
	}
}

func TestTxTypeOfMapsTheL2Codes(t *testing.T) {
	for code, want := range map[uint8]TxType{
		8: TxChangePubKey, 9: TxCreateSubAccount, 10: TxCreatePublicPool, 12: TxTransfer,
		13: TxWithdraw, 14: TxCreateOrder, 15: TxCancelOrder, 16: TxCancelAllOrders,
		17: TxModifyOrder, 18: TxMintShares, 20: TxUpdateLeverage, 28: TxCreateGroupedOrders,
		29: TxUpdateMargin, 35: TxStakeAssets, 36: TxUnstakeAssets, 54: TxChangeECDSAPubKey,
	} {
		got, ok := TxTypeOf(code)
		if !ok || got != want {
			t.Errorf("TxTypeOf(%d) = %q, %v; want %q", code, got, ok, want)
		}
	}
	if got, ok := TxTypeOf(1); ok {
		t.Errorf("TxTypeOf(1) = %q, want the L1 deposit not mapped", got)
	}
}

func TestTransactionTypeLimitsEnforced(t *testing.T) {
	t.Run("default 40 per minute", func(t *testing.T) {
		q := mustQuota(t, QuotaConfig{Tier: TierAdvanced})
		fc := installQuotaClock(q)
		forty := make([]TxType, 40)
		for i := range forty {
			forty[i] = TxCreateOrder
		}
		if _, err := q.Charge(Action{Endpoint: "sendTxBatch", TxTypes: forty}); err != nil {
			t.Fatalf("40 create orders in one batch: %v", err)
		}
		_, err := q.Charge(Action{Endpoint: "sendTx", TxTypes: []TxType{TxCreateOrder}})
		var qe *QuotaError
		if !errors.As(err, &qe) || qe.TxType != TxCreateOrder || qe.TxLimit != 40 || qe.TxUsed != 40 || qe.TxWindow != time.Minute {
			t.Fatalf("41st create order error = %+v, want the default 40/min QuotaError", err)
		}
		if used := snapshotOf(t, q, BucketSendTx).Used; used != SendTxWeight {
			t.Errorf("a refused batch moved the bucket: used = %d, want %d", used, SendTxWeight)
		}
		fc.advance(time.Minute)
		if _, err := q.Charge(Action{Endpoint: "sendTx", TxTypes: []TxType{TxCreateOrder}}); err != nil {
			t.Errorf("create order after the window: %v", err)
		}
	})

	t.Run("withdraw 2 per minute", func(t *testing.T) {
		q := mustQuota(t, QuotaConfig{Tier: TierAdvanced})
		installQuotaClock(q)
		if _, err := q.Charge(Action{Endpoint: "sendTxBatch", TxTypes: []TxType{TxWithdraw, TxWithdraw}}); err != nil {
			t.Fatalf("2 withdraws: %v", err)
		}
		if _, err := q.Charge(Action{Endpoint: "sendTx", TxTypes: []TxType{TxWithdraw}}); !IsQuotaExceeded(err) {
			t.Errorf("3rd withdraw error = %v, want a QuotaError", err)
		}
	})

	t.Run("mint shares 1 per 15 seconds", func(t *testing.T) {
		q := mustQuota(t, QuotaConfig{Tier: TierAdvanced})
		fc := installQuotaClock(q)
		if _, err := q.Charge(Action{Endpoint: "sendTx", TxTypes: []TxType{TxMintShares}}); err != nil {
			t.Fatalf("first mint shares: %v", err)
		}
		if _, err := q.Charge(Action{Endpoint: "sendTx", TxTypes: []TxType{TxMintShares}}); !IsQuotaExceeded(err) {
			t.Errorf("second mint shares within 15s error = %v, want a QuotaError", err)
		}
		fc.advance(15 * time.Second)
		if _, err := q.Charge(Action{Endpoint: "sendTx", TxTypes: []TxType{TxMintShares}}); err != nil {
			t.Errorf("mint shares after 15s: %v", err)
		}
	})

	t.Run("update leverage 40 per minute", func(t *testing.T) {
		q := mustQuota(t, QuotaConfig{Tier: TierStandard})
		installQuotaClock(q)
		forty := make([]TxType, 40)
		for i := range forty {
			forty[i] = TxUpdateLeverage
		}
		if _, err := q.Charge(Action{Endpoint: "sendTxBatch", TxTypes: forty}); err != nil {
			t.Fatalf("40 update-leverage transactions: %v", err)
		}
		if _, err := q.Charge(Action{Endpoint: "sendTx", TxTypes: []TxType{TxUpdateLeverage}}); !IsQuotaExceeded(err) {
			t.Errorf("41st update-leverage error = %v, want a QuotaError", err)
		}
	})
}

func TestWithdrawThreePerTwoHours(t *testing.T) {
	q := mustQuota(t, QuotaConfig{Tier: TierAdvanced})
	fc := installQuotaClock(q)
	if _, err := q.Charge(Action{Endpoint: "sendTxBatch", TxTypes: []TxType{TxWithdraw, TxWithdraw}}); err != nil {
		t.Fatalf("first two withdraws: %v", err)
	}
	fc.advance(61 * time.Second)
	if _, err := q.Charge(Action{Endpoint: "sendTx", TxTypes: []TxType{TxWithdraw}}); err != nil {
		t.Fatalf("third withdraw a minute later: %v", err)
	}
	_, err := q.Charge(Action{Endpoint: "sendTx", TxTypes: []TxType{TxWithdraw}})
	var qe *QuotaError
	if !errors.As(err, &qe) || qe.TxLimit != 3 || qe.TxWindow != 2*time.Hour || qe.TxUsed != 3 {
		t.Fatalf("4th withdraw error = %+v, want the 3 per 2 hours QuotaError", err)
	}
	fc.advance(2 * time.Hour)
	if _, err := q.Charge(Action{Endpoint: "sendTx", TxTypes: []TxType{TxWithdraw}}); err != nil {
		t.Errorf("withdraw after two hours: %v", err)
	}
}

func TestBatchCountsEachTransactionAgainstItsOwnType(t *testing.T) {
	q := mustQuota(t, QuotaConfig{Tier: TierAdvanced})
	fc := installQuotaClock(q)
	if _, err := q.Charge(Action{Endpoint: "sendTxBatch", TxTypes: []TxType{TxWithdraw, TxCreateOrder, TxCreateOrder}}); err != nil {
		t.Fatalf("mixed batch: %v", err)
	}
	if _, err := q.Charge(Action{Endpoint: "sendTx", TxTypes: []TxType{TxWithdraw}}); err != nil {
		t.Fatalf("second withdraw: %v", err)
	}
	_, err := q.Charge(Action{Endpoint: "sendTx", TxTypes: []TxType{TxWithdraw}})
	var qe *QuotaError
	if !errors.As(err, &qe) || qe.TxType != TxWithdraw || qe.TxUsed != 2 {
		t.Fatalf("third withdraw error = %+v, want the withdraw limit", err)
	}
	if _, err := q.Charge(Action{Endpoint: "sendTx", TxTypes: []TxType{TxCreateOrder}}); err != nil {
		t.Errorf("third create order: %v", err)
	}
	fc.advance(time.Minute)
}

func TestChargeRefusesDuringCooldown(t *testing.T) {
	q := mustQuota(t, QuotaConfig{Tier: TierPlus})
	fc := installQuotaClock(q)
	action := Action{Endpoint: "account"}
	if d := q.Observe(action, &APIError{HTTPStatus: http.StatusTooManyRequests}); d != 750*time.Millisecond {
		t.Fatalf("Observe cooldown = %v, want 750ms", d)
	}
	snap := snapshotOf(t, q, BucketGeneral)
	if !snap.CooldownUntil.Equal(fc.t.Add(750 * time.Millisecond)) {
		t.Errorf("CooldownUntil = %v, want %v", snap.CooldownUntil, fc.t.Add(750*time.Millisecond))
	}
	_, err := q.Charge(action)
	var qe *QuotaError
	if !errors.As(err, &qe) || qe.CooldownUntil.IsZero() {
		t.Fatalf("charge during cooldown error = %+v, want a cooldown QuotaError", err)
	}
	if used := snapshotOf(t, q, BucketGeneral).Used; used != 0 {
		t.Errorf("a refused charge moved the bucket: used = %d", used)
	}
	fc.advance(750 * time.Millisecond)
	if snap := snapshotOf(t, q, BucketGeneral); !snap.CooldownUntil.IsZero() {
		t.Errorf("CooldownUntil after expiry = %v, want zero", snap.CooldownUntil)
	}
	if _, err := q.Charge(action); err != nil {
		t.Errorf("charge after cooldown: %v", err)
	}
	if d := q.Observe(action, &APIError{HTTPStatus: http.StatusBadRequest}); d != 0 {
		t.Errorf("Observe(400) = %v, want 0 and no cooldown", d)
	}
	if d := q.Observe(action, &APIError{HTTPStatus: http.StatusTooManyRequests, RetryAfter: 2 * time.Second}); d != 2*time.Second {
		t.Errorf("Observe with Retry-After = %v, want 2s to beat the formula", d)
	}
}

func TestIsRateLimitedClassifiesStatusesAndCodes(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"429", &APIError{HTTPStatus: http.StatusTooManyRequests}, true},
		{"405", &APIError{HTTPStatus: http.StatusMethodNotAllowed}, true},
		{"23000", &APIError{HTTPStatus: http.StatusOK, Code: 23000}, true},
		{"30009", &APIError{HTTPStatus: http.StatusOK, Code: 30009}, true},
		{"30010", &APIError{HTTPStatus: http.StatusOK, Code: 30010}, true},
		{"400", &APIError{HTTPStatus: http.StatusBadRequest}, false},
		{"404 venue code", &APIError{HTTPStatus: http.StatusNotFound, Code: 21706}, false},
		{"500", &APIError{HTTPStatus: http.StatusInternalServerError}, false},
		{"transport", &transportError{err: errors.New("reset")}, false},
		{"validation", &ValidationError{Reason: "bad"}, false},
		{"wrapped 405", fmt.Errorf("attempt: %w", &APIError{HTTPStatus: http.StatusMethodNotAllowed}), true},
		{"wrapped 30009", fmt.Errorf("ws: %w", &APIError{HTTPStatus: http.StatusOK, Code: 30009}), true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := IsRateLimited(tc.err); got != tc.want {
				t.Errorf("IsRateLimited(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
	if IsRateLimited(nil) {
		t.Error("IsRateLimited(nil) = true")
	}
}

func TestRateLimitCooldownFormula(t *testing.T) {
	cases := []struct {
		name   string
		err    error
		weight int64
		limit  int64
		want   time.Duration
	}{
		{"account on 24000", &APIError{HTTPStatus: 429}, 300, 24000, 750 * time.Millisecond},
		{"nextNonce on 24000", &APIError{HTTPStatus: 429}, 6, 24000, 15 * time.Millisecond},
		{"sendTx weight on 24000", &APIError{HTTPStatus: 200, Code: 23000}, 6, 24000, 15 * time.Millisecond},
		{"changeAccountTier on 24000", &APIError{HTTPStatus: 429}, 3000, 24000, 7500 * time.Millisecond},
		{"tokens/create on 24000", &APIError{HTTPStatus: 429}, 10000, 24000, 25 * time.Second},
		{"firewall 405", &APIError{HTTPStatus: 405}, 300, 24000, 60 * time.Second},
		{"firewall 405 on a heavy endpoint", &APIError{HTTPStatus: 405}, 10000, 24000, 60 * time.Second},
		{"ws 30009 on 200 messages", &APIError{HTTPStatus: 200, Code: 30009}, 1, 200, 300 * time.Millisecond},
		{"ws 30010 on 200 messages", &APIError{HTTPStatus: 200, Code: 30010}, 1, 200, 300 * time.Millisecond},
		{"standard request", &APIError{HTTPStatus: 429}, 1, 60, time.Second},
		{"not a rate limit", &APIError{HTTPStatus: 400}, 300, 24000, 0},
		{"zero limit", &APIError{HTTPStatus: 429}, 300, 0, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := RateLimitCooldown(tc.err, tc.weight, tc.limit); got != tc.want {
				t.Errorf("RateLimitCooldown = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestDoDefaultMakesOneAttempt(t *testing.T) {
	srv, hits := quotaHTTPServer(t, []quotaReply{{status: 429, body: `{"code":23000,"message":"Too Many Requests!"}`}})
	q := mustQuota(t, QuotaConfig{Tier: TierPlus})
	fc := installQuotaClock(q)
	err := q.Do(context.Background(), Action{Endpoint: "/nextNonce"}, nextNonceAttempt(t, srv))
	if !IsRateLimited(err) || atomic.LoadInt32(hits) != 1 || len(fc.sleeps) != 0 {
		t.Fatalf("err = %v after %d requests, sleeps %v; want one attempt and the 429", err, atomic.LoadInt32(hits), fc.sleeps)
	}
	snap := snapshotOf(t, q, BucketGeneral)
	if snap.Used != 6 || !snap.CooldownUntil.Equal(fc.t.Add(15*time.Millisecond)) {
		t.Errorf("snapshot used %d cooldown %v, want 6 and %v", snap.Used, snap.CooldownUntil, fc.t.Add(15*time.Millisecond))
	}
}

func TestDoRetryRecoversWithExponentialBackoff(t *testing.T) {
	srv, hits := quotaHTTPServer(t, []quotaReply{
		{status: 429, body: `{"code":23000,"message":"slow down"}`},
		{status: 429, body: `{"code":23000,"message":"slow down"}`},
		{status: 200, body: `{"code":200,"nonce":7}`},
	})
	q := mustQuota(t, QuotaConfig{Tier: TierPlus}).WithRetry(3, 100*time.Millisecond, 10*time.Second)
	fc := installQuotaClock(q)
	if err := q.Do(context.Background(), Action{Endpoint: "/nextNonce"}, nextNonceAttempt(t, srv)); err != nil {
		t.Fatalf("Do: %v", err)
	}
	if atomic.LoadInt32(hits) != 3 {
		t.Errorf("%d requests, want 3", atomic.LoadInt32(hits))
	}
	if len(fc.sleeps) != 2 || fc.sleeps[0] != 100*time.Millisecond || fc.sleeps[1] != 200*time.Millisecond {
		t.Errorf("backoff sleeps = %v, want [100ms 200ms]", fc.sleeps)
	}
	if used := snapshotOf(t, q, BucketGeneral).Used; used != 18 {
		t.Errorf("retries did not consume the bucket: used = %d, want 18 (3 x 6)", used)
	}
}

func TestDoRetryHonoursRetryAfter(t *testing.T) {
	srv, _ := quotaHTTPServer(t, []quotaReply{
		{status: 429, body: `slow down`, retryAfter: "2"},
		{status: 200, body: `{"code":200,"nonce":7}`},
	})
	q := mustQuota(t, QuotaConfig{Tier: TierPlus}).WithRetry(2, 100*time.Millisecond, 10*time.Second)
	fc := installQuotaClock(q)
	if err := q.Do(context.Background(), Action{Endpoint: "/nextNonce"}, nextNonceAttempt(t, srv)); err != nil {
		t.Fatalf("Do: %v", err)
	}
	if len(fc.sleeps) != 1 || fc.sleeps[0] != 2*time.Second {
		t.Errorf("sleeps = %v, want [2s] (Retry-After beats the 100ms backoff)", fc.sleeps)
	}
}

func TestDoRetryHonoursVenueCooldown(t *testing.T) {
	srv, hits := quotaHTTPServer(t, []quotaReply{
		{status: 429, body: `slow down`},
		{status: 200, body: `{"code":200}`},
	})
	c, err := New(Config{BaseURL: srv.URL})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	q := mustQuota(t, QuotaConfig{Tier: TierPlus}).WithRetry(2, 100*time.Millisecond, 10*time.Second)
	fc := installQuotaClock(q)
	if err := q.Do(context.Background(), Action{Endpoint: "/account"}, func(ctx context.Context) error {
		_, err := c.getRaw(ctx, "/account", nil)
		return err
	}); err != nil {
		t.Fatalf("Do: %v", err)
	}
	if atomic.LoadInt32(hits) != 2 {
		t.Errorf("%d requests, want 2", atomic.LoadInt32(hits))
	}
	if len(fc.sleeps) != 1 || fc.sleeps[0] != 750*time.Millisecond {
		t.Errorf("sleeps = %v, want [750ms] (weight 300 over 24000/min)", fc.sleeps)
	}
}

func TestDoRetryAfterBeyondCapFailsImmediately(t *testing.T) {
	srv, hits := quotaHTTPServer(t, []quotaReply{
		{status: 429, body: `slow down`, retryAfter: "600"},
		{status: 200, body: `{"code":200,"nonce":7}`},
	})
	q := mustQuota(t, QuotaConfig{Tier: TierPlus}).WithRetry(5, time.Millisecond, time.Second)
	fc := installQuotaClock(q)
	err := q.Do(context.Background(), Action{Endpoint: "/nextNonce"}, nextNonceAttempt(t, srv))
	if !IsRateLimited(err) || atomic.LoadInt32(hits) != 1 || len(fc.sleeps) != 0 {
		t.Errorf("err = %v, %d requests, sleeps %v; want an immediate 429 for a 10-minute hint", err, atomic.LoadInt32(hits), fc.sleeps)
	}
}

func TestDoFirewallCooldownIsHonoured(t *testing.T) {
	srv, hits := quotaHTTPServer(t, []quotaReply{
		{status: 405, body: `Method Not Allowed`},
		{status: 200, body: `{"code":200,"nonce":7}`},
	})
	q := mustQuota(t, QuotaConfig{Tier: TierPlus}).WithRetry(2, 100*time.Millisecond, 10*time.Second)
	fc := installQuotaClock(q)
	if err := q.Do(context.Background(), Action{Endpoint: "/nextNonce"}, nextNonceAttempt(t, srv)); err != nil {
		t.Fatalf("Do: %v", err)
	}
	if atomic.LoadInt32(hits) != 2 {
		t.Errorf("%d requests, want 2", atomic.LoadInt32(hits))
	}
	if len(fc.sleeps) != 1 || fc.sleeps[0] != 60*time.Second {
		t.Errorf("sleeps = %v, want [60s] for a firewall block", fc.sleeps)
	}
}

func TestDoRetryExhaustedKeepsTheVenueError(t *testing.T) {
	srv, hits := quotaHTTPServer(t, []quotaReply{{status: 429, body: `{"code":23000,"message":"slow down"}`}})
	q := mustQuota(t, QuotaConfig{Tier: TierPlus}).WithRetry(2, time.Millisecond, time.Second)
	installQuotaClock(q)
	err := q.Do(context.Background(), Action{Endpoint: "/nextNonce"}, nextNonceAttempt(t, srv))
	var ae *APIError
	if !errors.As(err, &ae) || ae.HTTPStatus != 429 || !IsRateLimited(err) {
		t.Fatalf("err = %v, want the *APIError 429 preserved", err)
	}
	if atomic.LoadInt32(hits) != 3 {
		t.Errorf("%d requests, want 1 + 2 retries", atomic.LoadInt32(hits))
	}
	if !IsRateLimited(fmt.Errorf("wrapped: %w", err)) {
		t.Error("IsRateLimited must see through wrapping")
	}
}

func TestDoRetryClassificationByActionKind(t *testing.T) {
	read := Action{Endpoint: "/account"}
	sendTx := Action{Endpoint: "sendTx", TxTypes: []TxType{TxCreateOrder}}
	cancelBatch := Action{Endpoint: "sendTxBatch", TxTypes: []TxType{TxCancelOrder}}
	cases := []struct {
		name     string
		action   Action
		err      error
		wantHits int32
	}{
		{"read 500 retried", read, &APIError{HTTPStatus: 500}, 3},
		{"read 502 retried", read, &APIError{HTTPStatus: 502}, 3},
		{"read 503 retried", read, &APIError{HTTPStatus: 503}, 3},
		{"read 504 retried", read, &APIError{HTTPStatus: 504}, 3},
		{"read 400 not retried", read, &APIError{HTTPStatus: 400}, 1},
		{"read 404 not retried", read, &APIError{HTTPStatus: 404}, 1},
		{"read transport retried", read, &transportError{err: errors.New("reset")}, 3},
		{"read unreadable not retried", read, &unreadableResponseError{err: errors.New("html")}, 1},
		{"read validation not retried", read, &ValidationError{Reason: "bad"}, 1},
		{"sendTx 503 not retried", sendTx, &APIError{HTTPStatus: 503}, 1},
		{"sendTx 500 not retried", sendTx, &APIError{HTTPStatus: 500}, 1},
		{"sendTx transport not retried", sendTx, &transportError{err: errors.New("reset")}, 1},
		{"sendTx rate limit retried", sendTx, &APIError{HTTPStatus: 429}, 3},
		{"cancel batch rate limit retried", cancelBatch, &APIError{HTTPStatus: 429}, 3},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			q := mustQuota(t, QuotaConfig{Tier: TierPlus}).WithRetry(2, time.Millisecond, time.Second)
			fc := installQuotaClock(q)
			var hits int32
			err := q.Do(context.Background(), tc.action, func(context.Context) error {
				atomic.AddInt32(&hits, 1)
				return tc.err
			})
			if err != tc.err {
				t.Errorf("err = %v, want the attempt error unchanged", err)
			}
			if hits != tc.wantHits {
				t.Errorf("%d attempts, want %d", hits, tc.wantHits)
			}
			if int32(len(fc.sleeps)) != tc.wantHits-1 {
				t.Errorf("sleeps = %v, want %d", fc.sleeps, tc.wantHits-1)
			}
		})
	}
}

func TestDoRefusesWhenBucketExhausted(t *testing.T) {
	q := mustQuota(t, QuotaConfig{Tier: TierPlus, SendTxPerMinute: 1})
	installQuotaClock(q)
	action := Action{Endpoint: "sendTx", TxTypes: []TxType{TxCreateOrder}}
	if err := q.Do(context.Background(), action, func(context.Context) error { return nil }); err != nil {
		t.Fatalf("first Do: %v", err)
	}
	var calls int32
	err := q.Do(context.Background(), action, func(context.Context) error {
		atomic.AddInt32(&calls, 1)
		return nil
	})
	if !IsQuotaExceeded(err) || calls != 0 {
		t.Errorf("err = %v after %d attempts; want a QuotaError and no attempt", err, calls)
	}
}

func TestDoStopsWhenContextCancelledWhileWaiting(t *testing.T) {
	srv, hits := quotaHTTPServer(t, []quotaReply{
		{status: 429, body: `slow down`},
		{status: 200, body: `{"code":200,"nonce":7}`},
	})
	q := mustQuota(t, QuotaConfig{Tier: TierPlus}).WithRetry(10, time.Millisecond, time.Second)
	installQuotaClock(q)
	ctx, cancel := context.WithCancel(context.Background())
	q.sleep = func(ctx context.Context, d time.Duration) error {
		cancel()
		return ctx.Err()
	}
	err := q.Do(ctx, Action{Endpoint: "/nextNonce"}, nextNonceAttempt(t, srv))
	if !IsRateLimited(err) || atomic.LoadInt32(hits) != 1 {
		t.Errorf("err = %v after %d requests; want the venue error and no further attempt", err, atomic.LoadInt32(hits))
	}
}

func TestWithRetryNormalizesOptions(t *testing.T) {
	q := mustQuota(t, QuotaConfig{Tier: TierPlus})
	q.WithRetry(-3, 0, 0)
	retries, base, max := q.retryConfig()
	if retries != 0 || base != 500*time.Millisecond || max != 10*time.Second {
		t.Errorf("retries %d base %v max %v, want 0 500ms 10s", retries, base, max)
	}
	q.WithRetry(2, 2*time.Second, time.Second)
	if _, _, max := q.retryConfig(); max != 2*time.Second {
		t.Errorf("max below base raised to %v, want 2s", max)
	}
}

func TestStreamLimitsMatchDocumentedTables(t *testing.T) {
	if got, want := DefaultStreamLimits, (StreamLimits{50, 1000, 1000, 200, 200, 50}); got != want {
		t.Errorf("DefaultStreamLimits = %+v, want %+v", got, want)
	}
	if got, want := AdvancedStreamLimits, (StreamLimits{255, 1000, 5000, 5000, 1000, 50}); got != want {
		t.Errorf("AdvancedStreamLimits = %+v, want %+v", got, want)
	}
	if got, want := BuilderStreamLimits, (StreamLimits{255, 1000, 10000, 10000, 10000, 50}); got != want {
		t.Errorf("BuilderStreamLimits = %+v, want %+v", got, want)
	}
	cases := []struct {
		tier          Tier
		authenticated bool
		want          StreamLimits
	}{
		{TierStandard, false, DefaultStreamLimits},
		{TierPlus, false, DefaultStreamLimits},
		{TierAdvanced, false, DefaultStreamLimits},
		{TierBuilder, false, DefaultStreamLimits},
		{TierStandard, true, DefaultStreamLimits},
		{TierPlus, true, DefaultStreamLimits},
		{TierAdvanced, true, AdvancedStreamLimits},
		{TierBuilder, true, BuilderStreamLimits},
	}
	for _, tc := range cases {
		if got := StreamLimitsFor(tc.tier, tc.authenticated); got != tc.want {
			t.Errorf("StreamLimitsFor(%s, %v) = %+v, want %+v", tc.tier, tc.authenticated, got, tc.want)
		}
	}
}

func TestStreamQuotaAccountsMessagesPerMinute(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	s := NewStreamQuota(DefaultStreamLimits)
	s.clock = func() time.Time { return now }
	for i := 0; i < 200; i++ {
		if err := s.ChargeMessage(); err != nil {
			t.Fatalf("message %d: %v", i+1, err)
		}
	}
	err := s.ChargeMessage()
	var le *StreamLimitError
	if !errors.As(err, &le) || le.Limit != 200 || le.Used != 200 || !le.WindowReset.Equal(now.Add(time.Minute)) {
		t.Fatalf("201st message error = %+v, want a StreamLimitError at 200 of 200", err)
	}
	snap := s.Snapshot()
	if snap.MessagesInWindow != 200 || !snap.WindowReset.Equal(now.Add(time.Minute)) {
		t.Errorf("snapshot = %+v, want 200 in window resetting at %v", snap, now.Add(time.Minute))
	}
	now = now.Add(30 * time.Second)
	if err := s.ChargeMessage(); err == nil {
		t.Error("message accepted 30s into the window; want the ceiling to still hold")
	}
	now = now.Add(30 * time.Second)
	if err := s.ChargeMessage(); err != nil {
		t.Errorf("message after the window: %v", err)
	}
	if got := s.Snapshot().MessagesInWindow; got != 1 {
		t.Errorf("messages in window after the reset = %d, want 1", got)
	}
}

func TestStreamQuotaInFlightCeiling(t *testing.T) {
	s := NewStreamQuota(DefaultStreamLimits)
	for i := 0; i < 50; i++ {
		if err := s.BeginInFlight(); err != nil {
			t.Fatalf("in-flight %d: %v", i+1, err)
		}
	}
	err := s.BeginInFlight()
	var le *StreamLimitError
	if !errors.As(err, &le) || le.Limit != 50 || le.Used != 50 || !le.WindowReset.IsZero() {
		t.Fatalf("51st in-flight error = %+v, want a StreamLimitError at 50 of 50", err)
	}
	if snap := s.Snapshot(); snap.InFlight != 50 {
		t.Errorf("in-flight = %d, want 50", snap.InFlight)
	}
	s.EndInFlight()
	if err := s.BeginInFlight(); err != nil {
		t.Errorf("in-flight after a release: %v", err)
	}
	for i := 0; i < 100; i++ {
		s.EndInFlight()
	}
	if snap := s.Snapshot(); snap.InFlight != 0 {
		t.Errorf("EndInFlight released below zero: in-flight = %d", snap.InFlight)
	}
}

func TestStreamQuotaConcurrentInFlightSlots(t *testing.T) {
	s := NewStreamQuota(DefaultStreamLimits)
	var granted int64
	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := s.BeginInFlight(); err == nil {
				atomic.AddInt64(&granted, 1)
			}
		}()
	}
	wg.Wait()
	if granted != 50 || s.Snapshot().InFlight != 50 {
		t.Errorf("granted %d slots and in-flight %d, want 50 of 50", granted, s.Snapshot().InFlight)
	}
	for i := 0; i < 50; i++ {
		s.EndInFlight()
	}
	if got := s.Snapshot().InFlight; got != 0 {
		t.Errorf("in-flight after 50 releases = %d, want 0", got)
	}
}
