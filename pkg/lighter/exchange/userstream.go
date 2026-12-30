package exchange

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	connector "github.com/algoboy-kevin/go-exchange-connector"
	"github.com/algoboy-kevin/go-exchange-connector/pkg/lighter"
	ws "github.com/algoboy-kevin/go-exchange-connector/pkg/websocket"
	coderws "github.com/coder/websocket"
)

const (
	defaultUserReadLimitBytes = 4 << 20
	defaultUserEventQueueSize = 1024
	defaultUserSubscribePace  = 25 * time.Millisecond
)

type userChannelKind string

const (
	userChannelAccount userChannelKind = "account_all"
	userChannelOrders  userChannelKind = "account_all_orders"
	userChannelTrades  userChannelKind = "account_all_trades"
)

// AccountAllChannel is the account_all subscribe name of an account.
func AccountAllChannel(accountIndex int64) string {
	return userChannelName(userChannelAccount, accountIndex)
}

// AccountAllOrdersChannel is the account_all_orders subscribe name of an account.
func AccountAllOrdersChannel(accountIndex int64) string {
	return userChannelName(userChannelOrders, accountIndex)
}

// AccountAllTradesChannel is the account_all_trades subscribe name of an account.
func AccountAllTradesChannel(accountIndex int64) string {
	return userChannelName(userChannelTrades, accountIndex)
}

func userChannelName(kind userChannelKind, accountIndex int64) string {
	return fmt.Sprintf("%s/%d", kind, accountIndex)
}

type userChannel struct {
	kind    userChannelKind
	account int64
	name    string
}

func parseUserChannel(channel string) (userChannel, error) {
	kind, idText, ok := strings.Cut(channel, "/")
	if !ok {
		return userChannel{}, invalidf("channel %q is not <channel>/<account_index>", channel)
	}
	switch userChannelKind(kind) {
	case userChannelAccount, userChannelOrders, userChannelTrades:
	default:
		return userChannel{}, invalidf("unknown account channel %q", channel)
	}
	id, err := strconv.ParseInt(idText, 10, 64)
	if err != nil || id < 0 || strconv.FormatInt(id, 10) != idText {
		return userChannel{}, invalidf("channel %q has an invalid account index", channel)
	}
	return userChannel{kind: userChannelKind(kind), account: id, name: channel}, nil
}

// AccountEvent is one account_all snapshot or update: the account's assets,
// positions, trades and funding histories with the venue's exact decimal
// strings and millisecond timestamps. Assets is nil on an update the venue sent
// with assets: null, meaning unchanged.
type AccountEvent struct {
	SeqID            int64
	ReceivedAt       time.Time
	FrameID          uint64
	ConnID           uint64
	IsSnapshot       bool
	Account          int64
	Assets           []AccountAsset
	Positions        []Position
	Trades           []Fill
	FundingHistories []PositionFunding
	TransactionTime  time.Time
	Timestamp        time.Time
}

// OrderEvent is one order from the account_all_orders channel; a frame carrying
// several orders yields one OrderEvent per order.
type OrderEvent struct {
	SeqID      int64
	ReceivedAt time.Time
	FrameID    uint64
	ConnID     uint64
	IsSnapshot bool
	Order      Order
}

// FillEvent is one fill from the account_all_trades channel; a frame carrying
// several fills yields one FillEvent per fill.
type FillEvent struct {
	SeqID      int64
	ReceivedAt time.Time
	FrameID    uint64
	ConnID     uint64
	IsSnapshot bool
	Fill       Fill
}

// Fill is one trade as the account channels report it; the decimals are exact
// strings and the timestamps have millisecond resolution.
type Fill struct {
	TradeID                 int64
	TradeIDStr              string
	TxHash                  string
	Type                    string
	MarketID                int64
	MarketSymbol            string
	MarketKind              string
	Size                    string
	Price                   string
	USDAmount               string
	AskID                   int64
	BidID                   int64
	AskIDStr                string
	BidIDStr                string
	AskClientID             int64
	BidClientID             int64
	AskClientIDStr          string
	BidClientIDStr          string
	AskAccountID            int64
	BidAccountID            int64
	IsMakerAsk              bool
	BlockHeight             int64
	Timestamp               time.Time
	TransactionTime         time.Time
	TakerFee                int64
	MakerFee                int64
	AskAccountPnl           string
	BidAccountPnl           string
	TakerPositionSizeBefore string
	TakerEntryQuoteBefore   string
	MakerPositionSizeBefore string
	MakerEntryQuoteBefore   string
}

// UserStreamErrorEvent is a venue error frame received on the account stream.
type UserStreamErrorEvent struct {
	SeqID      int64
	ReceivedAt time.Time
	FrameID    uint64
	ConnID     uint64
	Code       int
	Message    string
	Channel    string
}

type wireFill struct {
	TradeID                 int64           `json:"trade_id"`
	TradeIDStr              string          `json:"trade_id_str"`
	TxHash                  string          `json:"tx_hash"`
	Type                    string          `json:"type"`
	MarketID                int64           `json:"market_id"`
	MarketSymbol            string          `json:"market_symbol"`
	MarketKind              string          `json:"market_kind"`
	Size                    lighter.Decimal `json:"size"`
	Price                   lighter.Decimal `json:"price"`
	USDAmount               lighter.Decimal `json:"usd_amount"`
	AskID                   int64           `json:"ask_id"`
	BidID                   int64           `json:"bid_id"`
	AskIDStr                string          `json:"ask_id_str"`
	BidIDStr                string          `json:"bid_id_str"`
	AskClientID             int64           `json:"ask_client_id"`
	BidClientID             int64           `json:"bid_client_id"`
	AskClientIDStr          string          `json:"ask_client_id_str"`
	BidClientIDStr          string          `json:"bid_client_id_str"`
	AskAccountID            int64           `json:"ask_account_id"`
	BidAccountID            int64           `json:"bid_account_id"`
	IsMakerAsk              bool            `json:"is_maker_ask"`
	BlockHeight             int64           `json:"block_height"`
	Timestamp               int64           `json:"timestamp"`
	TransactionTime         int64           `json:"transaction_time"`
	TakerFee                int64           `json:"taker_fee"`
	MakerFee                int64           `json:"maker_fee"`
	AskAccountPnl           lighter.Decimal `json:"ask_account_pnl"`
	BidAccountPnl           lighter.Decimal `json:"bid_account_pnl"`
	TakerPositionSizeBefore lighter.Decimal `json:"taker_position_size_before"`
	TakerEntryQuoteBefore   lighter.Decimal `json:"taker_entry_quote_before"`
	MakerPositionSizeBefore lighter.Decimal `json:"maker_position_size_before"`
	MakerEntryQuoteBefore   lighter.Decimal `json:"maker_entry_quote_before"`
}

func (w wireFill) typed() Fill {
	return Fill{
		TradeID:                 w.TradeID,
		TradeIDStr:              w.TradeIDStr,
		TxHash:                  w.TxHash,
		Type:                    w.Type,
		MarketID:                w.MarketID,
		MarketSymbol:            w.MarketSymbol,
		MarketKind:              w.MarketKind,
		Size:                    string(w.Size),
		Price:                   string(w.Price),
		USDAmount:               string(w.USDAmount),
		AskID:                   w.AskID,
		BidID:                   w.BidID,
		AskIDStr:                w.AskIDStr,
		BidIDStr:                w.BidIDStr,
		AskClientID:             w.AskClientID,
		BidClientID:             w.BidClientID,
		AskClientIDStr:          w.AskClientIDStr,
		BidClientIDStr:          w.BidClientIDStr,
		AskAccountID:            w.AskAccountID,
		BidAccountID:            w.BidAccountID,
		IsMakerAsk:              w.IsMakerAsk,
		BlockHeight:             w.BlockHeight,
		Timestamp:               timeFromMillis(w.Timestamp),
		TransactionTime:         timeFromMicros(w.TransactionTime),
		TakerFee:                w.TakerFee,
		MakerFee:                w.MakerFee,
		AskAccountPnl:           string(w.AskAccountPnl),
		BidAccountPnl:           string(w.BidAccountPnl),
		TakerPositionSizeBefore: string(w.TakerPositionSizeBefore),
		TakerEntryQuoteBefore:   string(w.TakerEntryQuoteBefore),
		MakerPositionSizeBefore: string(w.MakerPositionSizeBefore),
		MakerEntryQuoteBefore:   string(w.MakerEntryQuoteBefore),
	}
}

type userStreamOptions struct {
	url                  string
	accountIndex         int64
	authToken            string
	tokenSource          func() (string, error)
	logger               *slog.Logger
	reconnectInterval    time.Duration
	reconnectMaxInterval time.Duration
	readLimit            int64
	eventQueueSize       int
	subscribePace        time.Duration
}

// UserStreamOption configures a UserStream.
type UserStreamOption func(*userStreamOptions)

// WithUserStreamURL overrides the stream endpoint.
func WithUserStreamURL(url string) UserStreamOption {
	return func(o *userStreamOptions) { o.url = url }
}

// WithUserStreamAuthToken sets a static auth token sent with every account
// subscribe; a read-only token works. When empty the client signs one per
// connection from its API key.
func WithUserStreamAuthToken(token string) UserStreamOption {
	return func(o *userStreamOptions) { o.authToken = token }
}

// WithUserStreamLogger sets the logger the stream and its WebSocket layer log through.
func WithUserStreamLogger(l *slog.Logger) UserStreamOption {
	return func(o *userStreamOptions) { o.logger = l }
}

// WithUserStreamReconnectInterval sets the base reconnect delay (default 5s).
func WithUserStreamReconnectInterval(d time.Duration) UserStreamOption {
	return func(o *userStreamOptions) { o.reconnectInterval = d }
}

// WithUserStreamReconnectMaxInterval sets the reconnect backoff cap (default 30s).
func WithUserStreamReconnectMaxInterval(d time.Duration) UserStreamOption {
	return func(o *userStreamOptions) { o.reconnectMaxInterval = d }
}

// WithUserStreamReadLimit sets the per-message read limit in bytes.
func WithUserStreamReadLimit(n int64) UserStreamOption {
	return func(o *userStreamOptions) { o.readLimit = n }
}

// WithUserStreamEventQueueSize sets the depth of the frame decode queue.
func WithUserStreamEventQueueSize(n int) UserStreamOption {
	return func(o *userStreamOptions) { o.eventQueueSize = n }
}

// WithUserStreamSubscribePace sets the gap between replay subscribe frames.
func WithUserStreamSubscribePace(d time.Duration) UserStreamOption {
	return func(o *userStreamOptions) { o.subscribePace = d }
}

// UserStream is the account-channel WebSocket stream of one Lighter account:
// account_all/{id}, account_all_orders/{id} and account_all_trades/{id}. It
// fails the connection on a full decode queue and, on every reconnect, emits a
// connector.HyperliquidGapEvent before any event of the new connection (R7).
type UserStream struct {
	base *connector.Connector
	opts userStreamOptions
	conn *userStreamConn

	onStatusChange func(ws.ConnectionStatus)
	onDisconnect   func(error)
}

// UserStreamURL is the account stream endpoint for the client's network.
func (c *Client) UserStreamURL() string { return c.rest.StreamURL() }

// UserStream builds the account stream for the client's account; the auth token
// is signed from the client's API key on every connection unless
// WithUserStreamAuthToken supplies one.
func (c *Client) UserStream(opts ...UserStreamOption) (*UserStream, error) {
	o := userStreamOptions{
		url:            c.rest.StreamURL(),
		accountIndex:   c.accountIndex,
		readLimit:      defaultUserReadLimitBytes,
		eventQueueSize: defaultUserEventQueueSize,
		subscribePace:  defaultUserSubscribePace,
		tokenSource: func() (string, error) {
			return c.signer.AuthToken(time.Time{})
		},
	}
	for _, opt := range opts {
		opt(&o)
	}
	if strings.TrimSpace(o.url) == "" {
		return nil, &lighter.ConfigError{Reason: "account stream has no URL"}
	}
	if strings.TrimSpace(o.authToken) == "" && o.tokenSource == nil {
		return nil, &lighter.ConfigError{Reason: "account stream needs an auth token"}
	}
	if o.readLimit <= 0 {
		o.readLimit = defaultUserReadLimitBytes
	}
	if o.eventQueueSize <= 0 {
		o.eventQueueSize = defaultUserEventQueueSize
	}
	if o.subscribePace < 0 {
		o.subscribePace = 0
	}
	s := &UserStream{base: connector.New(false, nil), opts: o}
	s.conn = newUserStreamConn(s)
	return s, nil
}

func (s *UserStream) auth() (string, error) {
	if token := strings.TrimSpace(s.opts.authToken); token != "" {
		return token, nil
	}
	token, err := s.opts.tokenSource()
	if err != nil {
		return "", err
	}
	if strings.TrimSpace(token) == "" {
		return "", &lighter.ConfigError{Reason: "account stream auth token is empty"}
	}
	return token, nil
}

// SetDispatcher routes dispatched events to d.
func (s *UserStream) SetDispatcher(d func(any)) {
	s.base.SetDispatcher(d)
}

// SetOnStatusChange registers a callback fired on every connection status change.
func (s *UserStream) SetOnStatusChange(fn func(ws.ConnectionStatus)) {
	s.onStatusChange = fn
}

// SetOnDisconnect registers a callback receiving the error that ended the connection.
func (s *UserStream) SetOnDisconnect(fn func(error)) {
	s.onDisconnect = fn
}

// SetOnFrameDropped registers the per-frame callback for frames that never
// reach the dispatcher.
func (s *UserStream) SetOnFrameDropped(fn func(connector.DroppedFrame)) {
	s.conn.fa.setOnDrop(fn)
}

// Stats returns the frame accounting snapshot.
func (s *UserStream) Stats() connector.FrameStats {
	return s.conn.fa.snapshot(s.conn.connID.Load())
}

// ConnID returns the current connection generation: 0 before the first dial,
// +1 on every successful (re)connect.
func (s *UserStream) ConnID() uint64 {
	return s.conn.connID.Load()
}

// Start dials the venue and starts the event dispatcher.
func (s *UserStream) Start(ctx context.Context) error {
	c := s.conn
	dispatchCtx, cancel := context.WithCancel(ctx)
	c.dispatchMu.Lock()
	c.dispatchCancel = cancel
	c.dispatchMu.Unlock()
	c.dispatchWg.Add(1)
	go func() {
		defer c.dispatchWg.Done()
		c.eventDispatcher(dispatchCtx)
	}()

	opts := ws.DefaultWSOptions()
	opts.ReadLimit = s.opts.readLimit
	opts.Logger = s.opts.logger
	if s.opts.reconnectInterval > 0 {
		opts.ReconnectInterval = s.opts.reconnectInterval.Milliseconds()
	}
	if s.opts.reconnectMaxInterval > 0 {
		opts.ReconnectMaxInterval = s.opts.reconnectMaxInterval.Milliseconds()
	}
	if err := c.Connect(ctx, s.opts.url, opts); err != nil {
		cancel()
		c.dispatchWg.Wait()
		return fmt.Errorf("lighter: connect %s: %w", s.opts.url, err)
	}
	return nil
}

// Stop closes the connection and stops the dispatcher. Safe to call twice.
func (s *UserStream) Stop() {
	c := s.conn
	c.stopOnce.Do(func() {
		c.dispatchMu.Lock()
		cancel := c.dispatchCancel
		c.dispatchCancel = nil
		c.dispatchMu.Unlock()
		if cancel != nil {
			cancel()
		}
		c.Close()
		c.dispatchWg.Wait()
		c.drainEvents()
	})
}

// Subscribe registers an account channel and sends its subscribe frame with the
// auth token; a channel already registered is skipped.
func (s *UserStream) Subscribe(ctx context.Context, channel string) error {
	sub, err := parseUserChannel(channel)
	if err != nil {
		return err
	}
	if sub.account != s.opts.accountIndex {
		return invalidf("channel %q is not account %d", channel, s.opts.accountIndex)
	}
	c := s.conn
	if !c.addSubscription(sub) {
		return nil
	}
	return c.sendSubscribe(ctx, sub)
}

// Unsubscribe removes an account channel from the registry and stops its delivery.
func (s *UserStream) Unsubscribe(ctx context.Context, channel string) error {
	sub, err := parseUserChannel(channel)
	if err != nil {
		return err
	}
	if sub.account != s.opts.accountIndex {
		return invalidf("channel %q is not account %d", channel, s.opts.accountIndex)
	}
	c := s.conn
	if _, ok := c.removeSubscription(sub.name); !ok {
		return nil
	}
	return c.sendUnsubscribe(ctx, sub.name)
}

// SubscribeAccount subscribes to account_all/{id}.
func (s *UserStream) SubscribeAccount(ctx context.Context) error {
	return s.Subscribe(ctx, AccountAllChannel(s.opts.accountIndex))
}

// UnsubscribeAccount unsubscribes from account_all/{id}.
func (s *UserStream) UnsubscribeAccount(ctx context.Context) error {
	return s.Unsubscribe(ctx, AccountAllChannel(s.opts.accountIndex))
}

// SubscribeOrders subscribes to account_all_orders/{id}.
func (s *UserStream) SubscribeOrders(ctx context.Context) error {
	return s.Subscribe(ctx, AccountAllOrdersChannel(s.opts.accountIndex))
}

// UnsubscribeOrders unsubscribes from account_all_orders/{id}.
func (s *UserStream) UnsubscribeOrders(ctx context.Context) error {
	return s.Unsubscribe(ctx, AccountAllOrdersChannel(s.opts.accountIndex))
}

// SubscribeTrades subscribes to account_all_trades/{id}.
func (s *UserStream) SubscribeTrades(ctx context.Context) error {
	return s.Subscribe(ctx, AccountAllTradesChannel(s.opts.accountIndex))
}

// UnsubscribeTrades unsubscribes from account_all_trades/{id}.
func (s *UserStream) UnsubscribeTrades(ctx context.Context) error {
	return s.Unsubscribe(ctx, AccountAllTradesChannel(s.opts.accountIndex))
}

type userFrame struct {
	data   []byte
	rx     time.Time
	connID uint64
	id     uint64
	gap    *userGap
}

type userGap struct {
	prevConnID uint64
	lostFrames uint64
	cause      string
}

type userFrameAccounting struct {
	frameSeq     atomic.Uint64
	read         atomic.Uint64
	dropped      atomic.Uint64
	drained      atomic.Uint64
	queueLen     atomic.Int64
	highWater    atomic.Int64
	disc         atomic.Uint64
	lostSinceGap atomic.Uint64
	overflowed   atomic.Bool
	queueCap     int

	dropMu sync.RWMutex
	onDrop func(connector.DroppedFrame)
}

func (a *userFrameAccounting) cap() int {
	if a.queueCap <= 0 {
		return defaultUserEventQueueSize
	}
	return a.queueCap
}

func (a *userFrameAccounting) enqueued() {
	n := a.queueLen.Add(1)
	for {
		cur := a.highWater.Load()
		if n <= cur || a.highWater.CompareAndSwap(cur, n) {
			return
		}
	}
}

func (a *userFrameAccounting) dequeued() { a.queueLen.Add(-1) }

func (a *userFrameAccounting) noteDrop(f userFrame, cause connector.DropCause) {
	a.lostSinceGap.Add(1)
	switch cause {
	case connector.DropQueueFull:
		a.dropped.Add(1)
	case connector.DropDrainedOnDisconnect:
		a.drained.Add(1)
	}
	a.dropMu.RLock()
	fn := a.onDrop
	a.dropMu.RUnlock()
	if fn == nil {
		return
	}
	fn(connector.DroppedFrame{FrameID: f.id, ConnID: f.connID, At: f.rx, Cause: cause})
}

func (a *userFrameAccounting) setOnDrop(fn func(connector.DroppedFrame)) {
	a.dropMu.Lock()
	a.onDrop = fn
	a.dropMu.Unlock()
}

func (a *userFrameAccounting) snapshot(connID uint64) connector.FrameStats {
	return connector.FrameStats{
		FramesRead:     a.read.Load(),
		FramesDropped:  a.dropped.Load(),
		FramesDrained:  a.drained.Load(),
		QueueLen:       int(a.queueLen.Load()),
		QueueCap:       a.cap(),
		QueueHighWater: int(a.highWater.Load()),
		ConnID:         connID,
		Disconnects:    a.disc.Load(),
	}
}

type userStreamConn struct {
	*ws.BaseWebSocket
	s *UserStream

	mu    sync.RWMutex
	subs  map[string]userChannel
	order []string

	sentMu    sync.Mutex
	sent      map[string]bool
	connReady atomic.Bool
	connID    atomic.Uint64

	eventCh chan userFrame
	fa      userFrameAccounting

	dispatchMu     sync.Mutex
	dispatchCancel context.CancelFunc
	dispatchWg     sync.WaitGroup
	stopOnce       sync.Once
}

func newUserStreamConn(s *UserStream) *userStreamConn {
	c := &userStreamConn{
		BaseWebSocket: &ws.BaseWebSocket{},
		s:             s,
		subs:          make(map[string]userChannel),
		sent:          make(map[string]bool),
		eventCh:       make(chan userFrame, s.opts.eventQueueSize),
	}
	c.fa.queueCap = s.opts.eventQueueSize
	c.OnConnect = c.onConnect
	c.OnMessage = c.onMessage
	c.OnDisconnect = c.onDisconnect
	c.OnError = func(err error) {
		c.log().Warn("lighter: account ws error", "err", err)
	}
	return c
}

func (c *userStreamConn) log() *slog.Logger {
	if c.s.opts.logger != nil {
		return c.s.opts.logger
	}
	return slog.Default()
}

func (c *userStreamConn) addSubscription(sub userChannel) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.subs[sub.name]; ok {
		return false
	}
	c.subs[sub.name] = sub
	c.order = append(c.order, sub.name)
	return true
}

func (c *userStreamConn) removeSubscription(name string) (userChannel, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	sub, ok := c.subs[name]
	if !ok {
		return userChannel{}, false
	}
	delete(c.subs, name)
	for i, ch := range c.order {
		if ch == name {
			c.order = append(c.order[:i], c.order[i+1:]...)
			break
		}
	}
	return sub, true
}

func (c *userStreamConn) subscription(name string) (userChannel, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	sub, ok := c.subs[name]
	return sub, ok
}

func (c *userStreamConn) orderedSubscriptions() []userChannel {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]userChannel, 0, len(c.order))
	for _, name := range c.order {
		out = append(out, c.subs[name])
	}
	return out
}

type userChannelRequest struct {
	Type    string `json:"type"`
	Channel string `json:"channel"`
	Auth    string `json:"auth,omitempty"`
}

func (c *userStreamConn) sendSubscribe(ctx context.Context, sub userChannel) error {
	if !c.connReady.Load() {
		return nil
	}
	c.sentMu.Lock()
	if c.sent[sub.name] {
		c.sentMu.Unlock()
		return nil
	}
	c.sent[sub.name] = true
	c.sentMu.Unlock()
	token, err := c.s.auth()
	if err != nil {
		c.forgetSent(sub.name)
		return err
	}
	data, err := json.Marshal(userChannelRequest{Type: "subscribe", Channel: sub.name, Auth: token})
	if err != nil {
		c.forgetSent(sub.name)
		return err
	}
	if err := c.SendText(ctx, string(data)); err != nil {
		c.forgetSent(sub.name)
		return err
	}
	return nil
}

func (c *userStreamConn) forgetSent(name string) {
	c.sentMu.Lock()
	delete(c.sent, name)
	c.sentMu.Unlock()
}

func (c *userStreamConn) sendUnsubscribe(ctx context.Context, name string) error {
	c.sentMu.Lock()
	wasSent := c.sent[name]
	delete(c.sent, name)
	c.sentMu.Unlock()
	if !wasSent || !c.connReady.Load() {
		return nil
	}
	data, err := json.Marshal(userChannelRequest{Type: "unsubscribe", Channel: name})
	if err != nil {
		return err
	}
	return c.SendText(ctx, string(data))
}

func (c *userStreamConn) onConnect(ctx context.Context, _ *coderws.Conn) error {
	c.sentMu.Lock()
	c.sent = make(map[string]bool)
	c.sentMu.Unlock()

	id := c.connID.Add(1)
	c.connReady.Store(true)
	c.enqueueGap(id)
	subs := c.orderedSubscriptions()
	if c.s.opts.subscribePace > 0 {
		go c.replay(ctx, subs)
	} else {
		c.replay(ctx, subs)
	}
	c.log().Info("lighter: account stream connected", "subscriptions", len(subs), "conn_id", id)
	if fn := c.s.onStatusChange; fn != nil {
		fn(ws.StatusConnected)
	}
	return nil
}

func (c *userStreamConn) replay(ctx context.Context, subs []userChannel) {
	pace := c.s.opts.subscribePace
	for i, sub := range subs {
		if i > 0 && pace > 0 {
			t := time.NewTimer(pace)
			select {
			case <-ctx.Done():
				t.Stop()
				return
			case <-t.C:
			}
		}
		if ctx.Err() != nil {
			return
		}
		if err := c.sendSubscribe(ctx, sub); err != nil {
			c.log().Warn("lighter: account subscribe failed", "channel", sub.name, "err", err)
			return
		}
	}
}

// enqueueGap queues the synthetic gap event ahead of any frame of a reconnected
// connection; the first connection and a market-less registry have nothing lost.
func (c *userStreamConn) enqueueGap(connID uint64) {
	if connID <= 1 {
		return
	}
	if len(c.eventCh) >= cap(c.eventCh) {
		c.drainEvents()
	}
	cause := connector.HyperliquidGapDisconnect
	if c.fa.overflowed.Swap(false) {
		cause = connector.HyperliquidGapQueueOverflow
	}
	gap := &userGap{
		prevConnID: connID - 1,
		lostFrames: c.fa.lostSinceGap.Swap(0),
		cause:      cause,
	}
	f := userFrame{rx: time.Now(), connID: connID, gap: gap}
	select {
	case c.eventCh <- f:
		c.fa.enqueued()
	default:
		c.log().Error("lighter: could not enqueue account gap event, event queue full",
			"conn_id", connID, "lost_frames", gap.lostFrames)
	}
}

func (c *userStreamConn) onDisconnect(err error) {
	c.connReady.Store(false)
	c.drainEvents()
	c.fa.disc.Add(1)
	if err != nil {
		c.log().Info("lighter: account stream disconnected", "reason", err)
	} else {
		c.log().Info("lighter: account stream disconnected")
	}
	if fn := c.s.onDisconnect; fn != nil {
		fn(err)
	}
	if fn := c.s.onStatusChange; fn != nil {
		fn(ws.StatusDisconnected)
	}
}

func (c *userStreamConn) onMessage(_ context.Context, data []byte) error {
	rx := time.Now()
	id := c.fa.frameSeq.Add(1)
	c.fa.read.Add(1)
	f := userFrame{data: data, rx: rx, connID: c.connID.Load(), id: id}
	select {
	case c.eventCh <- f:
		c.fa.enqueued()
		return nil
	default:
	}
	c.fa.noteDrop(f, connector.DropQueueFull)
	c.fa.overflowed.Store(true)
	c.log().Warn("lighter: failing account stream, event queue full",
		"frame_id", id, "conn_id", f.connID, "queue_cap", c.fa.cap(),
		"dropped", c.fa.dropped.Load(), "drained", c.fa.drained.Load())
	c.Disconnect()
	return nil
}

func (c *userStreamConn) drainEvents() {
	for {
		select {
		case f := <-c.eventCh:
			c.fa.dequeued()
			c.fa.noteDrop(f, connector.DropDrainedOnDisconnect)
		default:
			return
		}
	}
}

func (c *userStreamConn) eventDispatcher(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case f := <-c.eventCh:
			c.fa.dequeued()
			c.handleFrame(f)
		}
	}
}

type userWireError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type userEnvelope struct {
	Type             string          `json:"type"`
	Channel          string          `json:"channel"`
	Timestamp        int64           `json:"timestamp"`
	TransactionTime  int64           `json:"transaction_time"`
	Account          int64           `json:"account"`
	Assets           json.RawMessage `json:"assets"`
	Positions        json.RawMessage `json:"positions"`
	Orders           json.RawMessage `json:"orders"`
	Trades           json.RawMessage `json:"trades"`
	FundingHistories json.RawMessage `json:"funding_histories"`
	Error            *userWireError  `json:"error"`
}

func wireUserChannel(channel string) string {
	return strings.Replace(channel, ":", "/", 1)
}

func (c *userStreamConn) handleFrame(f userFrame) {
	if f.gap != nil {
		c.s.base.DispatchEvent(&connector.HyperliquidGapEvent{
			SeqID:           c.s.base.NextSeqID(),
			ReceivedAt:      f.rx,
			FrameID:         0,
			ConnID:          f.connID,
			PrevConnID:      f.gap.prevConnID,
			Cause:           f.gap.cause,
			LostFrames:      f.gap.lostFrames,
			AccountChannels: true,
		})
		return
	}
	var env userEnvelope
	if err := json.Unmarshal(f.data, &env); err != nil {
		c.log().Warn("lighter: decode account frame failed", "frame_id", f.id, "err", err)
		return
	}
	if env.Error != nil {
		c.log().Warn("lighter: account stream venue error frame",
			"code", env.Error.Code, "message", env.Error.Message, "channel", env.Channel)
		c.s.base.DispatchEvent(&UserStreamErrorEvent{
			SeqID:      c.s.base.NextSeqID(),
			ReceivedAt: f.rx,
			FrameID:    f.id,
			ConnID:     f.connID,
			Code:       env.Error.Code,
			Message:    env.Error.Message,
			Channel:    env.Channel,
		})
		return
	}
	switch {
	case env.Type == "connected", env.Type == "pong", env.Type == "authenticated":
		return
	case env.Type == "shutdown":
		c.log().Warn("lighter: server shutdown notice, reconnecting", "close_in_ms", env.Timestamp)
		c.Disconnect()
	case strings.HasPrefix(env.Type, "subscribed/"):
		c.handleChannelFrame(env, f, true)
	case strings.HasPrefix(env.Type, "update/"):
		c.handleChannelFrame(env, f, false)
	default:
		c.log().Debug("lighter: ignoring account frame type", "type", env.Type)
	}
}

func (c *userStreamConn) handleChannelFrame(env userEnvelope, f userFrame, snapshot bool) {
	sub, ok := c.subscription(wireUserChannel(env.Channel))
	if !ok {
		c.log().Debug("lighter: account frame for unsubscribed channel", "channel", env.Channel)
		return
	}
	switch sub.kind {
	case userChannelAccount:
		c.handleAccountFrame(env, f, snapshot, sub.account)
	case userChannelOrders:
		c.handleOrdersFrame(env, f, snapshot)
	case userChannelTrades:
		c.handleTradesFrame(env, f, snapshot)
	}
}

func (c *userStreamConn) handleAccountFrame(env userEnvelope, f userFrame, snapshot bool, accountIndex int64) {
	account := env.Account
	if account == 0 {
		account = accountIndex
	}
	assets, err := decodeAssetCollection(env.Assets)
	if err != nil {
		c.log().Warn("lighter: decode account assets failed", "frame_id", f.id, "err", err)
		return
	}
	positions, err := decodePositionCollection(env.Positions)
	if err != nil {
		c.log().Warn("lighter: decode account positions failed", "frame_id", f.id, "err", err)
		return
	}
	trades, err := decodeFillCollection(env.Trades)
	if err != nil {
		c.log().Warn("lighter: decode account trades failed", "frame_id", f.id, "err", err)
		return
	}
	funding, err := decodeFundingCollection(env.FundingHistories)
	if err != nil {
		c.log().Warn("lighter: decode account funding failed", "frame_id", f.id, "err", err)
		return
	}
	c.s.base.DispatchEvent(&AccountEvent{
		SeqID:            c.s.base.NextSeqID(),
		ReceivedAt:       f.rx,
		FrameID:          f.id,
		ConnID:           f.connID,
		IsSnapshot:       snapshot,
		Account:          account,
		Assets:           assets,
		Positions:        positions,
		Trades:           trades,
		FundingHistories: funding,
		TransactionTime:  timeFromMicros(env.TransactionTime),
		Timestamp:        timeFromMillis(env.Timestamp),
	})
}

func (c *userStreamConn) handleOrdersFrame(env userEnvelope, f userFrame, snapshot bool) {
	orders, err := decodeOrderCollection(env.Orders)
	if err != nil {
		c.log().Warn("lighter: decode account orders failed", "frame_id", f.id, "err", err)
		return
	}
	for _, order := range orders {
		c.s.base.DispatchEvent(&OrderEvent{
			SeqID:      c.s.base.NextSeqID(),
			ReceivedAt: f.rx,
			FrameID:    f.id,
			ConnID:     f.connID,
			IsSnapshot: snapshot,
			Order:      order,
		})
	}
}

func (c *userStreamConn) handleTradesFrame(env userEnvelope, f userFrame, snapshot bool) {
	fills, err := decodeFillCollection(env.Trades)
	if err != nil {
		c.log().Warn("lighter: decode account fills failed", "frame_id", f.id, "err", err)
		return
	}
	for _, fill := range fills {
		c.s.base.DispatchEvent(&FillEvent{
			SeqID:      c.s.base.NextSeqID(),
			ReceivedAt: f.rx,
			FrameID:    f.id,
			ConnID:     f.connID,
			IsSnapshot: snapshot,
			Fill:       fill,
		})
	}
}

func isAbsentJSON(raw json.RawMessage) bool {
	trimmed := bytes.TrimSpace(raw)
	return len(trimmed) == 0 || string(trimmed) == "null"
}

func sortedJSONKeys[T any](m map[string]T) []string {
	keys := make([]string, 0, len(m))
	for key := range m {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool {
		a, errA := strconv.ParseInt(keys[i], 10, 64)
		b, errB := strconv.ParseInt(keys[j], 10, 64)
		if errA == nil && errB == nil {
			return a < b
		}
		return keys[i] < keys[j]
	})
	return keys
}

func decodeAssetCollection(raw json.RawMessage) ([]AccountAsset, error) {
	if isAbsentJSON(raw) {
		return nil, nil
	}
	trimmed := bytes.TrimSpace(raw)
	var assets []AccountAsset
	if trimmed[0] == '[' {
		var list []wireAccountAsset
		if err := json.Unmarshal(trimmed, &list); err != nil {
			return nil, err
		}
		for _, asset := range list {
			assets = append(assets, asset.typed())
		}
	} else {
		var byID map[string]wireAccountAsset
		if err := json.Unmarshal(trimmed, &byID); err != nil {
			return nil, err
		}
		for _, key := range sortedJSONKeys(byID) {
			asset := byID[key]
			if asset.AssetID == 0 {
				asset.AssetID, _ = strconv.ParseInt(key, 10, 64)
			}
			assets = append(assets, asset.typed())
		}
	}
	sort.SliceStable(assets, func(i, j int) bool { return assets[i].AssetID < assets[j].AssetID })
	return assets, nil
}

func decodePositionCollection(raw json.RawMessage) ([]Position, error) {
	if isAbsentJSON(raw) {
		return nil, nil
	}
	trimmed := bytes.TrimSpace(raw)
	var positions []Position
	if trimmed[0] == '[' {
		var list []wirePosition
		if err := json.Unmarshal(trimmed, &list); err != nil {
			return nil, err
		}
		for _, position := range list {
			positions = append(positions, position.typed())
		}
	} else {
		var byMarket map[string]wirePosition
		if err := json.Unmarshal(trimmed, &byMarket); err != nil {
			return nil, err
		}
		for _, key := range sortedJSONKeys(byMarket) {
			position := byMarket[key]
			if position.MarketID == 0 {
				position.MarketID, _ = strconv.ParseInt(key, 10, 64)
			}
			positions = append(positions, position.typed())
		}
	}
	sort.SliceStable(positions, func(i, j int) bool { return positions[i].MarketID < positions[j].MarketID })
	return positions, nil
}

func decodeOrderCollection(raw json.RawMessage) ([]Order, error) {
	if isAbsentJSON(raw) {
		return nil, nil
	}
	trimmed := bytes.TrimSpace(raw)
	var orders []Order
	if trimmed[0] == '[' {
		var list []wireOrder
		if err := json.Unmarshal(trimmed, &list); err != nil {
			return nil, err
		}
		for _, order := range list {
			orders = append(orders, order.typed())
		}
		return orders, nil
	}
	var byMarket map[string][]wireOrder
	if err := json.Unmarshal(trimmed, &byMarket); err != nil {
		return nil, err
	}
	for _, key := range sortedJSONKeys(byMarket) {
		marketID, _ := strconv.ParseInt(key, 10, 64)
		for _, order := range byMarket[key] {
			if order.MarketIndex == 0 && marketID != 0 {
				order.MarketIndex = marketID
			}
			orders = append(orders, order.typed())
		}
	}
	return orders, nil
}

func decodeFillCollection(raw json.RawMessage) ([]Fill, error) {
	if isAbsentJSON(raw) {
		return nil, nil
	}
	trimmed := bytes.TrimSpace(raw)
	var fills []Fill
	if trimmed[0] == '[' {
		var list []wireFill
		if err := json.Unmarshal(trimmed, &list); err != nil {
			return nil, err
		}
		for _, fill := range list {
			fills = append(fills, fill.typed())
		}
		return fills, nil
	}
	var byMarket map[string][]wireFill
	if err := json.Unmarshal(trimmed, &byMarket); err != nil {
		return nil, err
	}
	for _, key := range sortedJSONKeys(byMarket) {
		marketID, _ := strconv.ParseInt(key, 10, 64)
		for _, fill := range byMarket[key] {
			if fill.MarketID == 0 && marketID != 0 {
				fill.MarketID = marketID
			}
			fills = append(fills, fill.typed())
		}
	}
	return fills, nil
}

func decodeFundingCollection(raw json.RawMessage) ([]PositionFunding, error) {
	if isAbsentJSON(raw) {
		return nil, nil
	}
	var byMarket map[string][]wirePositionFunding
	if err := json.Unmarshal(bytes.TrimSpace(raw), &byMarket); err != nil {
		return nil, err
	}
	var rows []PositionFunding
	for _, key := range sortedJSONKeys(byMarket) {
		marketID, _ := strconv.ParseInt(key, 10, 64)
		for _, row := range byMarket[key] {
			if row.MarketID == 0 && marketID != 0 {
				row.MarketID = marketID
			}
			rows = append(rows, row.typed())
		}
	}
	return rows, nil
}
