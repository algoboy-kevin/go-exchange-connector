package lighter

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/elliottech/lighter-go/types/txtypes"
)

// Tier is a Lighter account tier as the rate-limits page names it.
type Tier string

const (
	TierStandard Tier = "standard"
	TierPlus     Tier = "plus"
	TierAdvanced Tier = "advanced"
	TierBuilder  Tier = "builder"
)

// Bucket names one action-quota bucket.
type Bucket string

const (
	BucketGeneral Bucket = "general"
	BucketSendTx  Bucket = "sendTx"
	BucketCancel  Bucket = "cancel"
)

// Venue rate-limit error codes: 23000 REST quota exhausted, 30009 WebSocket
// per-minute message limit, 30010 WebSocket in-flight message limit.
const (
	VenueCodeTooManyRequests          = 23000
	VenueCodeWebsocketRateLimit       = 30009
	VenueCodeWebsocketTooManyInflight = 30010
)

const (
	// FirewallCooldown is the static cooldown after a firewall block (HTTP 405).
	FirewallCooldown = 60 * time.Second

	// RetryAfterCap is the longest wait a Retry-After hint or venue cooldown buys.
	RetryAfterCap = 2 * time.Minute

	// SendTxWeight is the weight of one sendTx or sendTxBatch request in the
	// Plus/Advanced/Builder sendTx and cancel buckets; a batch counts as one.
	SendTxWeight int64 = 6

	// DefaultEndpointWeight is the weight of a REST endpoint the table does not name.
	DefaultEndpointWeight int64 = 300

	rollingWindow             = time.Minute
	standardPerMinute         = int64(60)
	advancedWeightedPerMinute = int64(24000)
	builderWeightedPerMinute  = int64(240000)
	advancedBaseSendTxPerMin  = int64(4000)
	builderSendTxPerMin       = int64(60)
	defaultRetryBase          = 500 * time.Millisecond
	defaultRetryMax           = 10 * time.Second
)

var endpointWeights = map[string]int64{
	"nextNonce":                6,
	"sendTx":                   SendTxWeight,
	"sendTxBatch":              SendTxWeight,
	"tv/history":               10,
	"tv/streaming":             10,
	"publicPools":              50,
	"txFromL1TxHash":           50,
	"stream":                   90,
	"accountInactiveOrders":    100,
	"accountActiveOrders":      100,
	"accountOrders":            100,
	"deposit/latest":           100,
	"exchangeMetrics":          120,
	"executeStats":             120,
	"apikeys":                  150,
	"trades":                   200,
	"transferFeeInfo":          500,
	"recentTrades":             600,
	"rfq/create":               800,
	"changeAccountTier":        3000,
	"tokens/revoke":            3000,
	"setAccountMetadata":       3000,
	"notification/ack":         3000,
	"createIntentAddress":      3000,
	"fastwithdraw":             3000,
	"referral/create":          3000,
	"referral/use":             3000,
	"referral/update":          3000,
	"referral/kickback/update": 3000,
	"tokens/create":            10000,
}

// EndpointWeight returns the documented weight of a Lighter REST endpoint or
// WebSocket path (with or without the /api/v1 prefix); an endpoint the table
// does not name weighs DefaultEndpointWeight.
func EndpointWeight(endpoint string) int64 {
	if w, ok := endpointWeights[normalizeEndpoint(endpoint)]; ok {
		return w
	}
	return DefaultEndpointWeight
}

// EndpointWeights returns a copy of the documented endpoint weight table.
func EndpointWeights() map[string]int64 {
	out := make(map[string]int64, len(endpointWeights))
	for k, v := range endpointWeights {
		out[k] = v
	}
	return out
}

func normalizeEndpoint(endpoint string) string {
	if i := strings.IndexByte(endpoint, '?'); i >= 0 {
		endpoint = endpoint[:i]
	}
	endpoint = strings.TrimSuffix(endpoint, "/")
	endpoint = strings.TrimPrefix(endpoint, apiPrefix+"/")
	return strings.TrimPrefix(endpoint, "/")
}

// TxType names a Lighter transaction type for the per-transaction-type limits.
type TxType string

const (
	TxCreateOrder         TxType = "L2CreateOrder"
	TxCancelOrder         TxType = "L2CancelOrder"
	TxCancelAllOrders     TxType = "L2CancelAllOrders"
	TxModifyOrder         TxType = "L2ModifyOrder"
	TxCreateGroupedOrders TxType = "L2CreateGroupedOrders"
	TxUpdateLeverage      TxType = "L2UpdateLeverage"
	TxUpdateMargin        TxType = "L2UpdateMargin"
	TxWithdraw            TxType = "L2Withdraw"
	TxTransfer            TxType = "L2Transfer"
	TxCreateSubAccount    TxType = "L2CreateSubAccount"
	TxCreatePublicPool    TxType = "L2CreatePublicPool"
	TxChangePubKey        TxType = "L2ChangePubKey"
	TxChangeECDSAPubKey   TxType = "L2ChangeECDSAPubKey"
	TxMintShares          TxType = "L2MintShares"
	TxStakeAssets         TxType = "L2StakeAssets"
	TxUnstakeAssets       TxType = "L2UnstakeAssets"
	TxFastWithdraw        TxType = "fastwithdraw"
)

// TxLimit is one rolling-window ceiling of a transaction type.
type TxLimit struct {
	Max    int64
	Window time.Duration
}

var txLimitsByType = map[TxType][]TxLimit{
	TxWithdraw:          {{2, time.Minute}, {3, 2 * time.Hour}},
	TxCreateSubAccount:  {{2, time.Minute}},
	TxCreatePublicPool:  {{2, time.Minute}},
	TxUpdateLeverage:    {{40, time.Minute}},
	TxChangePubKey:      {{300, time.Minute}},
	TxChangeECDSAPubKey: {{300, time.Minute}},
	TxTransfer:          {{120, time.Minute}},
	TxMintShares:        {{1, 15 * time.Second}},
	TxUnstakeAssets:     {{1, 15 * time.Second}},
	TxFastWithdraw:      {{10, time.Hour}},
}

var defaultTxLimit = []TxLimit{{40, time.Minute}}

// TxLimits returns the documented rolling-window limits of txType; a type the
// table does not name gets the default 40 requests per minute.
func TxLimits(txType TxType) []TxLimit {
	if l, ok := txLimitsByType[txType]; ok {
		return l
	}
	return defaultTxLimit
}

// TxTypeOf maps a Lighter transaction type code to its name; false when the
// code is not an L2 transaction.
func TxTypeOf(code uint8) (TxType, bool) {
	switch code {
	case txtypes.TxTypeL2ChangePubKey:
		return TxChangePubKey, true
	case txtypes.TxTypeL2CreateSubAccount:
		return TxCreateSubAccount, true
	case txtypes.TxTypeL2CreatePublicPool:
		return TxCreatePublicPool, true
	case txtypes.TxTypeL2Transfer:
		return TxTransfer, true
	case txtypes.TxTypeL2Withdraw:
		return TxWithdraw, true
	case txtypes.TxTypeL2CreateOrder:
		return TxCreateOrder, true
	case txtypes.TxTypeL2CancelOrder:
		return TxCancelOrder, true
	case txtypes.TxTypeL2CancelAllOrders:
		return TxCancelAllOrders, true
	case txtypes.TxTypeL2ModifyOrder:
		return TxModifyOrder, true
	case txtypes.TxTypeL2MintShares:
		return TxMintShares, true
	case txtypes.TxTypeL2UpdateLeverage:
		return TxUpdateLeverage, true
	case txtypes.TxTypeL2CreateGroupedOrders:
		return TxCreateGroupedOrders, true
	case txtypes.TxTypeL2UpdateMargin:
		return TxUpdateMargin, true
	case txtypes.TxTypeL2StakeAssets:
		return TxStakeAssets, true
	case txtypes.TxTypeL2UnstakeAssets:
		return TxUnstakeAssets, true
	case txtypes.TxTypeL2ChangeECDSAPubKey:
		return TxChangeECDSAPubKey, true
	}
	return "", false
}

// AdvancedSendTxPerMinute maps staked LIT (fee credits count) to the documented
// Advanced sendTx/sendTxBatch requests per minute.
func AdvancedSendTxPerMinute(stakedLIT int64) int64 {
	switch {
	case stakedLIT >= 500_000:
		return 72000
	case stakedLIT >= 300_000:
		return 24000
	case stakedLIT >= 100_000:
		return 12000
	case stakedLIT >= 30_000:
		return 8000
	case stakedLIT >= 10_000:
		return 7000
	case stakedLIT >= 3_000:
		return 6000
	case stakedLIT >= 1_000:
		return 5000
	default:
		return 4000
	}
}

// Action is one chargeable Lighter request: the REST endpoint (or "/stream")
// and, for sendTx/sendTxBatch, the transaction types it carries.
type Action struct {
	Endpoint string
	TxTypes  []TxType
}

func (a Action) endpoint() string { return normalizeEndpoint(a.Endpoint) }

func (a Action) isSendTx() bool {
	switch a.endpoint() {
	case "sendTx", "sendTxBatch":
		return true
	}
	return false
}

func (a Action) isCancelOnly() bool {
	if len(a.TxTypes) == 0 {
		return false
	}
	for _, tx := range a.TxTypes {
		if tx != TxCancelOrder {
			return false
		}
	}
	return true
}

func (a Action) bucket(tier Tier) (Bucket, int64) {
	if !a.isSendTx() {
		if tier == TierStandard {
			return BucketGeneral, 1
		}
		return BucketGeneral, EndpointWeight(a.endpoint())
	}
	if tier == TierStandard {
		return BucketGeneral, 1
	}
	if a.isCancelOnly() {
		return BucketCancel, SendTxWeight
	}
	return BucketSendTx, SendTxWeight
}

// BucketSnapshot is the readable state of one action-quota bucket.
type BucketSnapshot struct {
	Name          Bucket
	Tier          Tier
	Limit         int64
	Used          int64
	WindowReset   time.Time
	CooldownUntil time.Time
}

// QuotaConfig configures a Quota. Tier selects the documented limit table
// (empty means Standard); SendTxPerMinute overrides the sendTx/sendTxBatch
// requests per minute of Plus/Advanced/Builder accounts (0 selects the tier
// default: Plus/Advanced 4000, Builder 60).
type QuotaConfig struct {
	Tier            Tier
	SendTxPerMinute int64
}

type bucketState struct {
	name          Bucket
	limit         int64
	charges       []charge
	cooldownUntil time.Time
}

type charge struct {
	at       time.Time
	weight   int64
	endpoint string
}

// Quota is the Lighter action-quota budget: weighted rolling-minute buckets, the
// per-transaction-type limits, the documented cooldown and the opt-in retry.
// It is safe for concurrent use.
type Quota struct {
	mu       sync.Mutex
	tier     Tier
	clock    func() time.Time
	sleep    func(context.Context, time.Duration) error
	jitter   func(time.Duration) time.Duration
	buckets  map[Bucket]*bucketState
	txEvents map[TxType][]time.Time

	maxRetries int
	backoffMin time.Duration
	backoffMax time.Duration
}

// NewQuota builds a budget for the configured tier. A client built with no
// quota has no budget; callers that issue more than a handful of requests build
// one and charge it.
func NewQuota(cfg QuotaConfig) (*Quota, error) {
	tier := cfg.Tier
	if tier == "" {
		tier = TierStandard
	}
	buckets, err := newBuckets(tier, cfg.SendTxPerMinute)
	if err != nil {
		return nil, err
	}
	return &Quota{
		tier:     tier,
		clock:    time.Now,
		sleep:    sleepCtx,
		jitter:   jitterHalfToFull,
		buckets:  buckets,
		txEvents: make(map[TxType][]time.Time),
	}, nil
}

func newBuckets(tier Tier, sendTxPerMinute int64) (map[Bucket]*bucketState, error) {
	if sendTxPerMinute < 0 {
		return nil, &ConfigError{Reason: "negative sendTx per-minute limit"}
	}
	buckets := make(map[Bucket]*bucketState, 3)
	switch tier {
	case TierStandard:
		buckets[BucketGeneral] = &bucketState{name: BucketGeneral, limit: standardPerMinute}
	case TierPlus, TierAdvanced, TierBuilder:
		general := advancedWeightedPerMinute
		defaultSendTx := advancedBaseSendTxPerMin
		if tier == TierBuilder {
			general = builderWeightedPerMinute
			defaultSendTx = builderSendTxPerMin
		}
		if sendTxPerMinute == 0 {
			sendTxPerMinute = defaultSendTx
		}
		buckets[BucketGeneral] = &bucketState{name: BucketGeneral, limit: general}
		sendTxCap := sendTxPerMinute * SendTxWeight
		buckets[BucketSendTx] = &bucketState{name: BucketSendTx, limit: sendTxCap}
		buckets[BucketCancel] = &bucketState{name: BucketCancel, limit: sendTxCap}
	default:
		return nil, &ConfigError{Reason: "unknown tier " + string(tier)}
	}
	return buckets, nil
}

// Tier is the budget's account tier.
func (q *Quota) Tier() Tier { return q.tier }

// Snapshot returns one snapshot per bucket the tier charges, ordered general,
// sendTx, cancel.
func (q *Quota) Snapshot() []BucketSnapshot {
	q.mu.Lock()
	defer q.mu.Unlock()
	now := q.clock()
	out := make([]BucketSnapshot, 0, len(q.buckets))
	for _, name := range []Bucket{BucketGeneral, BucketSendTx, BucketCancel} {
		state := q.buckets[name]
		if state == nil {
			continue
		}
		pruneCharges(state, now.Add(-rollingWindow))
		snap := BucketSnapshot{
			Name:          name,
			Tier:          q.tier,
			Limit:         state.limit,
			Used:          sumWeights(state.charges),
			CooldownUntil: state.cooldownUntil,
		}
		if snap.Used > 0 {
			snap.WindowReset = state.charges[0].at.Add(rollingWindow)
		}
		if !snap.CooldownUntil.After(now) {
			snap.CooldownUntil = time.Time{}
		}
		out = append(out, snap)
	}
	return out
}

// QuotaError is a local refusal from the action-quota budget: the charged
// bucket's rolling-minute weight, a transaction-type limit or a cooldown would
// be exceeded. Nothing was sent to the venue.
type QuotaError struct {
	Bucket        Bucket
	Limit         int64
	Used          int64
	WindowReset   time.Time
	CooldownUntil time.Time
	TxType        TxType
	TxLimit       int64
	TxUsed        int64
	TxWindow      time.Duration
}

func (e *QuotaError) Error() string {
	switch {
	case !e.CooldownUntil.IsZero():
		return fmt.Sprintf("lighter: %s bucket cooling down until %s", e.Bucket, e.CooldownUntil.UTC().Format(time.RFC3339Nano))
	case e.TxType != "":
		return fmt.Sprintf("lighter: transaction type %s limit %d per %s reached (%d used)", e.TxType, e.TxLimit, e.TxWindow, e.TxUsed)
	default:
		return fmt.Sprintf("lighter: %s bucket limit %d per minute reached (%d used)", e.Bucket, e.Limit, e.Used)
	}
}

// IsQuotaExceeded reports whether err is a local action-quota refusal.
func IsQuotaExceeded(err error) bool {
	var qe *QuotaError
	return errors.As(err, &qe)
}

// Charge records one attempt of action against its bucket and against the
// per-transaction-type limits. It refuses with *QuotaError, charging nothing,
// when a limit or the bucket's cooldown would be exceeded.
func (q *Quota) Charge(action Action) (Bucket, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	now := q.clock()
	name, weight := action.bucket(q.tier)
	state := q.buckets[name]
	pruneCharges(state, now.Add(-rollingWindow))
	used := sumWeights(state.charges)
	if state.cooldownUntil.After(now) {
		return name, &QuotaError{Bucket: name, Limit: state.limit, Used: used, WindowReset: resetOf(state), CooldownUntil: state.cooldownUntil}
	}
	if used+weight > state.limit {
		return name, &QuotaError{Bucket: name, Limit: state.limit, Used: used, WindowReset: resetOf(state)}
	}
	endpoint := action.endpoint()
	if q.tier == TierStandard {
		if countEndpoint(state.charges, endpoint)+1 > q.standardEndpointCap(endpoint) {
			return name, &QuotaError{Bucket: name, Limit: state.limit, Used: used, WindowReset: resetOf(state)}
		}
	}
	if err := q.checkTxTypes(action.TxTypes, now, name, state); err != nil {
		return name, err
	}
	state.charges = append(state.charges, charge{at: now, weight: weight, endpoint: endpoint})
	for _, tx := range action.TxTypes {
		q.txEvents[tx] = append(q.txEvents[tx], now)
	}
	return name, nil
}

func (q *Quota) standardEndpointCap(endpoint string) int64 {
	weight := EndpointWeight(endpoint)
	if weight <= 0 {
		return standardPerMinute
	}
	if capped := advancedWeightedPerMinute / weight; capped < standardPerMinute {
		return capped
	}
	return standardPerMinute
}

func (q *Quota) checkTxTypes(txTypes []TxType, now time.Time, bucket Bucket, state *bucketState) error {
	pending := make(map[TxType]int64, len(txTypes))
	for _, tx := range txTypes {
		limits := TxLimits(tx)
		var longest time.Duration
		for _, l := range limits {
			if l.Window > longest {
				longest = l.Window
			}
		}
		events := pruneTimes(q.txEvents[tx], now.Add(-longest))
		q.txEvents[tx] = events
		pending[tx]++
		for _, l := range limits {
			used := countSince(events, now.Add(-l.Window)) + pending[tx] - 1
			if used+1 > l.Max {
				return &QuotaError{
					Bucket:      bucket,
					Limit:       state.limit,
					Used:        sumWeights(state.charges),
					WindowReset: resetOf(state),
					TxType:      tx,
					TxLimit:     l.Max,
					TxUsed:      used,
					TxWindow:    l.Window,
				}
			}
		}
	}
	return nil
}

// Observe notes a venue rate-limit error on the bucket action charges: the
// bucket cools down until now plus the documented cooldown (or the larger
// Retry-After hint). It returns 0 and changes nothing for any other error.
func (q *Quota) Observe(action Action, err error) time.Duration {
	if !IsRateLimited(err) {
		return 0
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	name, weight := action.bucket(q.tier)
	state := q.buckets[name]
	if state == nil {
		return 0
	}
	cooldown := cooldownOf(err, weight, state.limit)
	if cooldown <= 0 {
		return 0
	}
	if until := q.clock().Add(cooldown); until.After(state.cooldownUntil) {
		state.cooldownUntil = until
	}
	return cooldown
}

func cooldownOf(err error, weight, bucketLimitPerMinute int64) time.Duration {
	cooldown := RateLimitCooldown(err, weight, bucketLimitPerMinute)
	var ae *APIError
	if errors.As(err, &ae) && ae.RetryAfter > cooldown {
		cooldown = ae.RetryAfter
	}
	return cooldown
}

// RateLimitCooldown is the documented cooldown of a rate-limit error: 60 s for
// a firewall block (HTTP 405) and weight/(totalWeight/60) seconds for an
// API-server limit, where totalWeight is the bucket's per-minute weight limit.
// It returns 0 for an error that is not a rate limit.
func RateLimitCooldown(err error, weight, bucketLimitPerMinute int64) time.Duration {
	if !IsRateLimited(err) {
		return 0
	}
	var ae *APIError
	if errors.As(err, &ae) && ae.HTTPStatus == http.StatusMethodNotAllowed {
		return FirewallCooldown
	}
	if weight <= 0 || bucketLimitPerMinute <= 0 {
		return 0
	}
	return time.Duration(weight) * time.Minute / time.Duration(bucketLimitPerMinute)
}

// WithRetry enables opt-in retries: at most maxRetries further attempts after a
// failed one, with jittered exponential backoff (base, doubling, capped at
// max). With no call to it every Do makes one attempt. base/max <= 0 select
// 500 ms and 10 s; a max below base is raised to base.
func (q *Quota) WithRetry(maxRetries int, base, max time.Duration) *Quota {
	if maxRetries < 0 {
		maxRetries = 0
	}
	if base <= 0 {
		base = defaultRetryBase
	}
	if max <= 0 {
		max = defaultRetryMax
	}
	if max < base {
		max = base
	}
	q.mu.Lock()
	q.maxRetries, q.backoffMin, q.backoffMax = maxRetries, base, max
	q.mu.Unlock()
	return q
}

// Do charges action for every attempt, runs attempt, and retries only when
// WithRetry was set. A rate-limit error sets the bucket's cooldown; a retry
// waits the larger of the backoff, the Retry-After hint and the recorded
// cooldown, and fails at once when that wait exceeds RetryAfterCap. A read
// action also retries 5xx and transport failures; a sendTx/sendTxBatch request
// retries only rate-limit rejections, because anything else on a signed
// transaction is IsUncertain and belongs to reconciliation.
func (q *Quota) Do(ctx context.Context, action Action, attempt func(context.Context) error) error {
	for n := 0; ; n++ {
		bucket, err := q.Charge(action)
		if err != nil {
			return err
		}
		err = attempt(ctx)
		if err == nil {
			return nil
		}
		if IsRateLimited(err) {
			q.Observe(action, err)
		}
		maxRetries, base, max := q.retryConfig()
		if n >= maxRetries || ctx.Err() != nil || !retryableAction(action, err) {
			return err
		}
		wait, ok := q.retryWait(n, base, max, bucket, err)
		if !ok {
			return err
		}
		if q.sleep(ctx, wait) != nil {
			return err
		}
	}
}

func (q *Quota) retryConfig() (int, time.Duration, time.Duration) {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.maxRetries, q.backoffMin, q.backoffMax
}

func (q *Quota) retryWait(attempt int, base, max time.Duration, bucket Bucket, err error) (time.Duration, bool) {
	d := base << uint(min(attempt, 20))
	if d <= 0 || d > max {
		d = max
	}
	d = q.jitter(d)
	var ae *APIError
	if errors.As(err, &ae) && ae.RetryAfter > 0 {
		if ae.RetryAfter > RetryAfterCap {
			return 0, false
		}
		if ae.RetryAfter > d {
			d = ae.RetryAfter
		}
	}
	remaining := q.cooldownRemaining(bucket)
	if remaining > RetryAfterCap {
		return 0, false
	}
	if remaining > d {
		d = remaining
	}
	return d, true
}

func (q *Quota) cooldownRemaining(bucket Bucket) time.Duration {
	q.mu.Lock()
	defer q.mu.Unlock()
	state := q.buckets[bucket]
	if state == nil {
		return 0
	}
	return state.cooldownUntil.Sub(q.clock())
}

func retryableAction(action Action, err error) bool {
	if IsRateLimited(err) {
		return true
	}
	if action.isSendTx() {
		return false
	}
	var ae *APIError
	if errors.As(err, &ae) {
		switch ae.HTTPStatus {
		case http.StatusInternalServerError, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
			return true
		}
		return false
	}
	var te *transportError
	return errors.As(err, &te)
}

func pruneCharges(state *bucketState, cutoff time.Time) {
	i := 0
	for i < len(state.charges) && !state.charges[i].at.After(cutoff) {
		i++
	}
	if i > 0 {
		state.charges = append(state.charges[:0], state.charges[i:]...)
	}
}

func pruneTimes(events []time.Time, cutoff time.Time) []time.Time {
	i := 0
	for i < len(events) && !events[i].After(cutoff) {
		i++
	}
	if i == 0 {
		return events
	}
	return append(events[:0], events[i:]...)
}

func countSince(events []time.Time, cutoff time.Time) int64 {
	var n int64
	for _, at := range events {
		if at.After(cutoff) {
			n++
		}
	}
	return n
}

func sumWeights(charges []charge) int64 {
	var total int64
	for _, c := range charges {
		total += c.weight
	}
	return total
}

func countEndpoint(charges []charge, endpoint string) int64 {
	var n int64
	for _, c := range charges {
		if c.endpoint == endpoint {
			n++
		}
	}
	return n
}

func resetOf(state *bucketState) time.Time {
	if len(state.charges) == 0 {
		return time.Time{}
	}
	return state.charges[0].at.Add(rollingWindow)
}

func jitterHalfToFull(d time.Duration) time.Duration {
	if d <= 1 {
		return d
	}
	return d/2 + time.Duration(rand.Int64N(int64(d/2)+1))
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// StreamLimits is one per-IP Lighter WebSocket limit set.
type StreamLimits struct {
	Connections                int
	SubscriptionsPerConnection int
	SubscriptionsPerIP         int
	UniqueAccountsPerIP        int
	MessagesPerMinute          int64
	MaxInflight                int64
}

// The documented per-IP WebSocket limit sets; Advanced needs 1,000+ staked LIT
// and an authenticated connection, Builder an authenticated connection.
var (
	DefaultStreamLimits  = StreamLimits{Connections: 50, SubscriptionsPerConnection: 1000, SubscriptionsPerIP: 1000, UniqueAccountsPerIP: 200, MessagesPerMinute: 200, MaxInflight: 50}
	AdvancedStreamLimits = StreamLimits{Connections: 255, SubscriptionsPerConnection: 1000, SubscriptionsPerIP: 5000, UniqueAccountsPerIP: 5000, MessagesPerMinute: 1000, MaxInflight: 50}
	BuilderStreamLimits  = StreamLimits{Connections: 255, SubscriptionsPerConnection: 1000, SubscriptionsPerIP: 10000, UniqueAccountsPerIP: 10000, MessagesPerMinute: 10000, MaxInflight: 50}
)

// StreamLimitsFor returns the per-IP WebSocket limits a connection of tier is
// checked against, raised only when the connection is authenticated.
func StreamLimitsFor(tier Tier, authenticated bool) StreamLimits {
	if !authenticated {
		return DefaultStreamLimits
	}
	switch tier {
	case TierAdvanced:
		return AdvancedStreamLimits
	case TierBuilder:
		return BuilderStreamLimits
	}
	return DefaultStreamLimits
}

// StreamLimitError is a local refusal of a WebSocket client message: the
// per-minute message ceiling or the in-flight ceiling would be exceeded.
type StreamLimitError struct {
	Limit       int64
	Used        int64
	WindowReset time.Time
}

func (e *StreamLimitError) Error() string {
	if e.WindowReset.IsZero() {
		return fmt.Sprintf("lighter: %d websocket messages in flight, limit %d", e.Used, e.Limit)
	}
	return fmt.Sprintf("lighter: %d websocket messages in the rolling minute, limit %d", e.Used, e.Limit)
}

// StreamSnapshot is the stream budget's accounted state.
type StreamSnapshot struct {
	Limits           StreamLimits
	MessagesInWindow int64
	WindowReset      time.Time
	InFlight         int64
}

// StreamQuota accounts one WebSocket connection's client messages against the
// per-IP limits: messages per rolling minute and in-flight messages. It never
// waits and never loops: an over-limit message is refused with a
// *StreamLimitError. sendTx/sendTxBatch frames are not counted here; they
// charge a Quota.
type StreamQuota struct {
	mu       sync.Mutex
	limits   StreamLimits
	clock    func() time.Time
	messages []time.Time
	inFlight int64
}

// NewStreamQuota builds the message budget of one connection.
func NewStreamQuota(limits StreamLimits) *StreamQuota {
	return &StreamQuota{limits: limits, clock: time.Now}
}

// ChargeMessage counts one client message, refusing it past the per-minute ceiling.
func (s *StreamQuota) ChargeMessage() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.clock()
	s.messages = pruneTimes(s.messages, now.Add(-rollingWindow))
	if int64(len(s.messages))+1 > s.limits.MessagesPerMinute {
		var reset time.Time
		if len(s.messages) > 0 {
			reset = s.messages[0].Add(rollingWindow)
		}
		return &StreamLimitError{Limit: s.limits.MessagesPerMinute, Used: int64(len(s.messages)), WindowReset: reset}
	}
	s.messages = append(s.messages, now)
	return nil
}

// BeginInFlight reserves one in-flight slot, refusing it past MaxInflight.
func (s *StreamQuota) BeginInFlight() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.inFlight+1 > s.limits.MaxInflight {
		return &StreamLimitError{Limit: s.limits.MaxInflight, Used: s.inFlight}
	}
	s.inFlight++
	return nil
}

// EndInFlight releases one in-flight slot.
func (s *StreamQuota) EndInFlight() {
	s.mu.Lock()
	if s.inFlight > 0 {
		s.inFlight--
	}
	s.mu.Unlock()
}

// Snapshot returns the accounted message and in-flight state.
func (s *StreamQuota) Snapshot() StreamSnapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.clock()
	s.messages = pruneTimes(s.messages, now.Add(-rollingWindow))
	snap := StreamSnapshot{
		Limits:           s.limits,
		MessagesInWindow: int64(len(s.messages)),
		InFlight:         s.inFlight,
	}
	if len(s.messages) > 0 {
		snap.WindowReset = s.messages[0].Add(rollingWindow)
	}
	return snap
}
