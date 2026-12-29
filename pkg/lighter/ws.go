package lighter

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	connector "github.com/algoboy-kevin/go-exchange-connector"
	ws "github.com/algoboy-kevin/go-exchange-connector/pkg/websocket"
	coderws "github.com/coder/websocket"
)

const (
	// defaultReadLimitBytes covers the venue's trade snapshot (observed ~52 KiB
	// on testnet): the 32 KiB coder/websocket default would close the socket.
	defaultReadLimitBytes = 4 << 20
	defaultEventQueueSize = 1024
	defaultSubscribePace  = 25 * time.Millisecond
	reseedWriteTimeout    = 5 * time.Second
)

// ChannelKind identifies one Lighter market-data WebSocket channel family.
type ChannelKind string

const (
	ChannelOrderBook   ChannelKind = "order_book"
	ChannelTicker      ChannelKind = "ticker"
	ChannelTrade       ChannelKind = "trade"
	ChannelMarketStats ChannelKind = "market_stats"
)

// OrderBookChannel is the subscribe channel name of a market's order book.
func OrderBookChannel(marketID int) string { return channelName(ChannelOrderBook, marketID) }

// TickerChannel is the subscribe channel name of a market's best bid/offer.
func TickerChannel(marketID int) string { return channelName(ChannelTicker, marketID) }

// TradeChannel is the subscribe channel name of a market's trades.
func TradeChannel(marketID int) string { return channelName(ChannelTrade, marketID) }

// MarketStatsChannel is the subscribe channel name of a market's statistics.
func MarketStatsChannel(marketID int) string {
	return channelName(ChannelMarketStats, marketID)
}

func channelName(kind ChannelKind, marketID int) string {
	return fmt.Sprintf("%s/%d", kind, marketID)
}

type channelID struct {
	kind     ChannelKind
	marketID int
}

func parseChannel(channel string) (channelID, error) {
	kind, idText, ok := strings.Cut(channel, "/")
	if !ok {
		return channelID{}, invalidf("channel %q is not <kind>/<market_id>", channel)
	}
	switch ChannelKind(kind) {
	case ChannelOrderBook, ChannelTicker, ChannelTrade, ChannelMarketStats:
	default:
		return channelID{}, invalidf("unknown channel %q", channel)
	}
	id, err := strconv.Atoi(idText)
	if err != nil || id < 0 || strconv.Itoa(id) != idText {
		return channelID{}, invalidf("channel %q has an invalid market id", channel)
	}
	return channelID{kind: ChannelKind(kind), marketID: id}, nil
}

type subscription struct {
	channel string
	id      channelID
}

type streamOptions struct {
	url                  string
	readOnly             bool
	logger               *slog.Logger
	reconnectInterval    time.Duration
	reconnectMaxInterval time.Duration
	readLimit            int64
	eventQueueSize       int
	subscribePace        time.Duration
	reseedMinInterval    time.Duration
	reseedPerMin         int
	configErr            error
}

// StreamOption configures a Stream.
type StreamOption func(*streamOptions)

// WithStreamURL overrides the WebSocket endpoint (default: Lighter mainnet).
func WithStreamURL(url string) StreamOption {
	return func(o *streamOptions) { o.url = url }
}

// WithNetwork selects the stream host of a Lighter environment.
func WithNetwork(n Network) StreamOption {
	return func(o *streamOptions) {
		_, stream, _, err := resolveEndpoints(n)
		if err != nil {
			o.configErr = err
			return
		}
		o.url = stream
	}
}

// WithReadOnly appends the venue's readonly=true query flag to the endpoint.
func WithReadOnly(readOnly bool) StreamOption {
	return func(o *streamOptions) { o.readOnly = readOnly }
}

// WithLogger sets the logger the stream and its WebSocket layer log through.
func WithLogger(l *slog.Logger) StreamOption {
	return func(o *streamOptions) { o.logger = l }
}

// WithReconnectInterval sets the base reconnect delay (default 5s).
func WithReconnectInterval(d time.Duration) StreamOption {
	return func(o *streamOptions) { o.reconnectInterval = d }
}

// WithReconnectMaxInterval sets the reconnect backoff cap (default 30s).
func WithReconnectMaxInterval(d time.Duration) StreamOption {
	return func(o *streamOptions) { o.reconnectMaxInterval = d }
}

// WithReadLimit sets the per-message read limit in bytes.
func WithReadLimit(n int64) StreamOption {
	return func(o *streamOptions) { o.readLimit = n }
}

// WithEventQueueSize sets the depth of the frame decode queue.
func WithEventQueueSize(n int) StreamOption {
	return func(o *streamOptions) { o.eventQueueSize = n }
}

// WithSubscribePace sets the gap between replay subscribe frames.
func WithSubscribePace(d time.Duration) StreamOption {
	return func(o *streamOptions) { o.subscribePace = d }
}

// WithReseedPolicy sets the gap-triggered order-book re-seed limits: the
// per-market minimum interval and the per-minute budget shared by all markets.
func WithReseedPolicy(minInterval time.Duration, perMin int) StreamOption {
	return func(o *streamOptions) {
		o.reseedMinInterval = minInterval
		o.reseedPerMin = perMin
	}
}

// Stream is the Lighter market-data WebSocket stream: it subscribes to
// order_book, ticker, trade and market_stats channels, maintains each
// subscribed market's order book locally and dispatches typed events through
// the connector base.
type Stream struct {
	base *connector.Connector
	opts streamOptions
	conn *streamConn

	onStatusChange func(ws.ConnectionStatus)
	onDisconnect   func(error)
}

// NewStream builds a Stream over a connector base.
func NewStream(base *connector.Connector, opts ...StreamOption) *Stream {
	if base == nil {
		base = connector.New(false, nil)
	}
	o := streamOptions{
		url:               mainnetStreamURL,
		readLimit:         defaultReadLimitBytes,
		eventQueueSize:    defaultEventQueueSize,
		subscribePace:     defaultSubscribePace,
		reseedMinInterval: defaultReseedMinInterval,
		reseedPerMin:      defaultReseedPerMin,
	}
	for _, opt := range opts {
		opt(&o)
	}
	if o.url == "" {
		o.url = mainnetStreamURL
	}
	if o.readLimit <= 0 {
		o.readLimit = defaultReadLimitBytes
	}
	if o.eventQueueSize <= 0 {
		o.eventQueueSize = defaultEventQueueSize
	}
	s := &Stream{base: base, opts: o}
	s.conn = newStreamConn(s)
	return s
}

// SetDispatcher routes dispatched events to d.
func (s *Stream) SetDispatcher(d func(any)) {
	s.base.SetDispatcher(d)
}

// SetOnStatusChange registers a callback fired on every connection status change.
func (s *Stream) SetOnStatusChange(fn func(ws.ConnectionStatus)) {
	s.onStatusChange = fn
}

// SetOnDisconnect registers a callback receiving the error that ended the connection.
func (s *Stream) SetOnDisconnect(fn func(error)) {
	s.onDisconnect = fn
}

// SetOnFrameDropped registers the per-frame callback for frames that never
// reach the dispatcher.
func (s *Stream) SetOnFrameDropped(fn func(connector.DroppedFrame)) {
	s.conn.fa.setOnDrop(fn)
}

// Stats returns the frame accounting snapshot.
func (s *Stream) Stats() connector.FrameStats {
	return s.conn.fa.snapshot(s.conn.connID.Load())
}

// ConnID returns the current connection generation: 0 before the first dial,
// +1 on every successful (re)connect.
func (s *Stream) ConnID() uint64 {
	return s.conn.connID.Load()
}

// ReseedStats returns the gap-triggered order-book re-seed ledger.
func (s *Stream) ReseedStats() ReseedStats {
	return s.conn.gate.snapshot()
}

// Book returns a copy of the locally maintained order book of a market.
func (s *Stream) Book(marketID int) (Book, bool) {
	s.conn.booksMu.Lock()
	b, ok := s.conn.books[marketID]
	s.conn.booksMu.Unlock()
	if !ok {
		return Book{}, false
	}
	return b.view(), true
}

// Start dials the venue and starts the event dispatcher.
func (s *Stream) Start(ctx context.Context) error {
	if s.opts.configErr != nil {
		return s.opts.configErr
	}
	c := s.conn
	if s.opts.subscribePace < 0 {
		s.opts.subscribePace = 0
	}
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
	endpoint := s.streamEndpoint()
	if err := c.Connect(ctx, endpoint, opts); err != nil {
		cancel()
		c.dispatchWg.Wait()
		return fmt.Errorf("lighter: connect %s: %w", endpoint, err)
	}
	return nil
}

// Stop closes the connection and stops the dispatcher. Safe to call twice.
func (s *Stream) Stop() {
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
		c.gate.abortAll()
	})
}

func (s *Stream) streamEndpoint() string {
	endpoint := s.opts.url
	if !s.opts.readOnly {
		return endpoint
	}
	sep := "?"
	if strings.Contains(endpoint, "?") {
		sep = "&"
	}
	return endpoint + sep + "readonly=true"
}

// Subscribe records a channel subscription and sends its subscribe frame when
// connected; a channel already registered is skipped. Subscriptions made
// before Start or while disconnected are sent on the next connect.
func (s *Stream) Subscribe(ctx context.Context, channel string) error {
	id, err := parseChannel(channel)
	if err != nil {
		return err
	}
	c := s.conn
	sub := subscription{channel: channel, id: id}
	if !c.addSubscription(sub) {
		return nil
	}
	if id.kind == ChannelOrderBook {
		c.bookFor(id.marketID).reset()
	}
	return c.sendSubscribe(ctx, sub)
}

// Unsubscribe removes a channel from the registry and stops its delivery.
func (s *Stream) Unsubscribe(ctx context.Context, channel string) error {
	id, err := parseChannel(channel)
	if err != nil {
		return err
	}
	c := s.conn
	if _, ok := c.removeSubscription(channel); !ok {
		return nil
	}
	if id.kind == ChannelOrderBook {
		c.gate.forget(id.marketID)
	}
	return c.sendUnsubscribe(ctx, channel)
}

// SubscribeOrderBook subscribes to order_book/{marketID}.
func (s *Stream) SubscribeOrderBook(ctx context.Context, marketID int) error {
	return s.Subscribe(ctx, OrderBookChannel(marketID))
}

// UnsubscribeOrderBook unsubscribes from order_book/{marketID}.
func (s *Stream) UnsubscribeOrderBook(ctx context.Context, marketID int) error {
	return s.Unsubscribe(ctx, OrderBookChannel(marketID))
}

// SubscribeTicker subscribes to ticker/{marketID}.
func (s *Stream) SubscribeTicker(ctx context.Context, marketID int) error {
	return s.Subscribe(ctx, TickerChannel(marketID))
}

// UnsubscribeTicker unsubscribes from ticker/{marketID}.
func (s *Stream) UnsubscribeTicker(ctx context.Context, marketID int) error {
	return s.Unsubscribe(ctx, TickerChannel(marketID))
}

// SubscribeTrade subscribes to trade/{marketID}.
func (s *Stream) SubscribeTrade(ctx context.Context, marketID int) error {
	return s.Subscribe(ctx, TradeChannel(marketID))
}

// UnsubscribeTrade unsubscribes from trade/{marketID}.
func (s *Stream) UnsubscribeTrade(ctx context.Context, marketID int) error {
	return s.Unsubscribe(ctx, TradeChannel(marketID))
}

// SubscribeMarketStats subscribes to market_stats/{marketID}.
func (s *Stream) SubscribeMarketStats(ctx context.Context, marketID int) error {
	return s.Subscribe(ctx, MarketStatsChannel(marketID))
}

// UnsubscribeMarketStats unsubscribes from market_stats/{marketID}.
func (s *Stream) UnsubscribeMarketStats(ctx context.Context, marketID int) error {
	return s.Unsubscribe(ctx, MarketStatsChannel(marketID))
}

// BookSnapshotEvent is the full order-book snapshot the venue sends on
// subscribe, as the exact decimal strings from the wire.
type BookSnapshotEvent struct {
	SeqID         int64
	ReceivedAt    time.Time
	FrameID       uint64
	ConnID        uint64
	MarketID      int
	Bids          []BookLevel
	Asks          []BookLevel
	Offset        int64
	BeginNonce    int64
	Nonce         int64
	LastUpdatedAt time.Time
	Timestamp     time.Time
}

// BookUpdateEvent is one incremental order-book update: the changed levels
// only, where a zero size removes the level.
type BookUpdateEvent struct {
	SeqID         int64
	ReceivedAt    time.Time
	FrameID       uint64
	ConnID        uint64
	MarketID      int
	Bids          []BookLevel
	Asks          []BookLevel
	Offset        int64
	BeginNonce    int64
	Nonce         int64
	LastUpdatedAt time.Time
	Timestamp     time.Time
}

// TickerEvent is a best bid/offer update (or its subscribe snapshot).
type TickerEvent struct {
	SeqID         int64
	ReceivedAt    time.Time
	FrameID       uint64
	ConnID        uint64
	MarketID      int
	Symbol        string
	Bid           BookLevel
	Ask           BookLevel
	Nonce         int64
	LastUpdatedAt time.Time
	Timestamp     time.Time
}

// TradeEvent is one trade print. A wire frame carrying several prints yields
// one event per print, sharing FrameID, ConnID, ReceivedAt and BatchLen.
type TradeEvent struct {
	SeqID           int64
	ReceivedAt      time.Time
	FrameID         uint64
	ConnID          uint64
	BatchIndex      int
	BatchLen        int
	Liquidation     bool
	TradeID         int64
	TradeIDStr      string
	TxHash          string
	Type            string
	MarketID        int
	MarketSymbol    string
	MarketKind      string
	Price           string
	Size            string
	USDAmount       string
	AskID           int64
	BidID           int64
	AskAccountID    int64
	BidAccountID    int64
	IsMakerAsk      bool
	BlockHeight     int64
	Timestamp       time.Time
	TransactionTime int64
}

// MarketStatsEvent is a market_stats update (or its subscribe snapshot). The
// venue's decimal strings are kept verbatim; the daily_* fields arrive as JSON
// numbers and are kept as their exact literals.
type MarketStatsEvent struct {
	SeqID                 int64
	ReceivedAt            time.Time
	FrameID               uint64
	ConnID                uint64
	MarketID              int
	Symbol                string
	IndexPrice            string
	MarkPrice             string
	MidPrice              string
	BestAskPrice          string
	BestBidPrice          string
	OpenInterest          string
	OpenInterestLimit     string
	FundingClampSmall     string
	FundingClampBig       string
	LastTradePrice        string
	CurrentFundingRate    string
	FundingRate           string
	FundingTimestamp      int64
	DailyBaseTokenVolume  string
	DailyQuoteTokenVolume string
	DailyPriceLow         string
	DailyPriceHigh        string
	DailyPriceChange      string
	BaseInterestRate      string
	Premium               string
	Timestamp             time.Time
}

// StreamErrorEvent is a venue error frame, e.g. a refused subscription.
type StreamErrorEvent struct {
	SeqID      int64
	ReceivedAt time.Time
	FrameID    uint64
	ConnID     uint64
	Code       int
	Message    string
	Channel    string
}

type frame struct {
	data   []byte
	rx     time.Time
	connID uint64
	id     uint64
}

type frameAccounting struct {
	frameSeq  atomic.Uint64
	read      atomic.Uint64
	dropped   atomic.Uint64
	drained   atomic.Uint64
	queueLen  atomic.Int64
	highWater atomic.Int64
	disc      atomic.Uint64
	queueCap  int

	dropMu sync.RWMutex
	onDrop func(connector.DroppedFrame)
}

func (a *frameAccounting) cap() int {
	if a.queueCap <= 0 {
		return defaultEventQueueSize
	}
	return a.queueCap
}

func (a *frameAccounting) enqueued() {
	n := a.queueLen.Add(1)
	for {
		cur := a.highWater.Load()
		if n <= cur || a.highWater.CompareAndSwap(cur, n) {
			return
		}
	}
}

func (a *frameAccounting) dequeued() { a.queueLen.Add(-1) }

func (a *frameAccounting) noteDrop(f frame, cause connector.DropCause) {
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

func (a *frameAccounting) setOnDrop(fn func(connector.DroppedFrame)) {
	a.dropMu.Lock()
	a.onDrop = fn
	a.dropMu.Unlock()
}

func (a *frameAccounting) snapshot(connID uint64) connector.FrameStats {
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

type streamConn struct {
	*ws.BaseWebSocket
	s *Stream

	mu    sync.RWMutex
	subs  map[string]subscription
	order []string

	booksMu sync.Mutex
	books   map[int]*localBook

	gate *reseedGate

	sentMu    sync.Mutex
	sent      map[string]bool
	connReady atomic.Bool
	connID    atomic.Uint64

	eventCh chan frame
	fa      frameAccounting

	dispatchMu     sync.Mutex
	dispatchCancel context.CancelFunc
	dispatchWg     sync.WaitGroup
	stopOnce       sync.Once
}

func newStreamConn(s *Stream) *streamConn {
	c := &streamConn{
		BaseWebSocket: &ws.BaseWebSocket{},
		s:             s,
		subs:          make(map[string]subscription),
		books:         make(map[int]*localBook),
		gate:          newReseedGate(s.opts.reseedMinInterval, s.opts.reseedPerMin),
		sent:          make(map[string]bool),
		eventCh:       make(chan frame, s.opts.eventQueueSize),
	}
	c.fa.queueCap = s.opts.eventQueueSize
	c.OnConnect = c.onConnect
	c.OnMessage = c.onMessage
	c.OnDisconnect = c.onDisconnect
	c.OnError = func(err error) {
		c.log().Warn("lighter: ws error", "err", err)
	}
	return c
}

func (c *streamConn) log() *slog.Logger {
	if c.s.opts.logger != nil {
		return c.s.opts.logger
	}
	return slog.Default()
}

func (c *streamConn) addSubscription(sub subscription) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.subs[sub.channel]; ok {
		return false
	}
	c.subs[sub.channel] = sub
	c.order = append(c.order, sub.channel)
	return true
}

func (c *streamConn) removeSubscription(channel string) (subscription, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	sub, ok := c.subs[channel]
	if !ok {
		return subscription{}, false
	}
	delete(c.subs, channel)
	for i, ch := range c.order {
		if ch == channel {
			c.order = append(c.order[:i], c.order[i+1:]...)
			break
		}
	}
	return sub, true
}

func (c *streamConn) subscription(channel string) (subscription, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	sub, ok := c.subs[channel]
	return sub, ok
}

func (c *streamConn) orderedSubscriptions() []subscription {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]subscription, 0, len(c.order))
	for _, ch := range c.order {
		out = append(out, c.subs[ch])
	}
	return out
}

func (c *streamConn) bookFor(marketID int) *localBook {
	c.booksMu.Lock()
	defer c.booksMu.Unlock()
	b, ok := c.books[marketID]
	if !ok {
		b = newLocalBook(marketID)
		c.books[marketID] = b
	}
	return b
}

func (c *streamConn) resetBooks() {
	c.booksMu.Lock()
	books := make([]*localBook, 0, len(c.books))
	for _, b := range c.books {
		books = append(books, b)
	}
	c.booksMu.Unlock()
	for _, b := range books {
		b.reset()
	}
}

type channelRequest struct {
	Type    string `json:"type"`
	Channel string `json:"channel"`
}

func (c *streamConn) writeChannelFrame(ctx context.Context, typ, channel string) error {
	data, err := json.Marshal(channelRequest{Type: typ, Channel: channel})
	if err != nil {
		return err
	}
	return c.SendText(ctx, string(data))
}

func (c *streamConn) sendSubscribe(ctx context.Context, sub subscription) error {
	if !c.connReady.Load() {
		return nil
	}
	c.sentMu.Lock()
	if c.sent[sub.channel] {
		c.sentMu.Unlock()
		return nil
	}
	c.sent[sub.channel] = true
	c.sentMu.Unlock()
	if err := c.writeChannelFrame(ctx, "subscribe", sub.channel); err != nil {
		c.sentMu.Lock()
		delete(c.sent, sub.channel)
		c.sentMu.Unlock()
		return err
	}
	return nil
}

func (c *streamConn) sendUnsubscribe(ctx context.Context, channel string) error {
	c.sentMu.Lock()
	wasSent := c.sent[channel]
	delete(c.sent, channel)
	c.sentMu.Unlock()
	if !wasSent || !c.connReady.Load() {
		return nil
	}
	return c.writeChannelFrame(ctx, "unsubscribe", channel)
}

func (c *streamConn) onConnect(ctx context.Context, _ *coderws.Conn) error {
	c.sentMu.Lock()
	c.sent = make(map[string]bool)
	c.sentMu.Unlock()

	id := c.connID.Add(1)
	c.connReady.Store(true)
	subs := c.orderedSubscriptions()

	if c.s.opts.subscribePace > 0 {
		go c.replay(ctx, subs)
	} else {
		c.replay(ctx, subs)
	}
	c.log().Info("lighter: connected", "subscriptions", len(subs), "conn_id", id)
	if fn := c.s.onStatusChange; fn != nil {
		fn(ws.StatusConnected)
	}
	return nil
}

// R5: every recorded subscription is replayed on each new connection, spaced
// by the subscribe pace so the venue never sees a burst.
func (c *streamConn) replay(ctx context.Context, subs []subscription) {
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
			c.log().Warn("lighter: replay subscribe failed", "channel", sub.channel, "err", err)
			return
		}
	}
}

func (c *streamConn) onDisconnect(err error) {
	c.connReady.Store(false)
	c.drainEvents()
	c.fa.disc.Add(1)
	c.resetBooks()
	c.gate.abortAll()
	if err != nil {
		c.log().Info("lighter: disconnected", "reason", err)
	} else {
		c.log().Info("lighter: disconnected")
	}
	if fn := c.s.onDisconnect; fn != nil {
		fn(err)
	}
	if fn := c.s.onStatusChange; fn != nil {
		fn(ws.StatusDisconnected)
	}
}

func (c *streamConn) onMessage(_ context.Context, data []byte) error {
	rx := time.Now()
	id := c.fa.frameSeq.Add(1)
	c.fa.read.Add(1)
	f := frame{data: data, rx: rx, connID: c.connID.Load(), id: id}
	select {
	case c.eventCh <- f:
		c.fa.enqueued()
		return nil
	default:
	}
	c.fa.noteDrop(f, connector.DropQueueFull)
	c.log().Warn("lighter: dropping frame, event queue full",
		"frame_id", id, "conn_id", f.connID, "queue_cap", c.fa.cap())
	return nil
}

func (c *streamConn) drainEvents() {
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

func (c *streamConn) eventDispatcher(ctx context.Context) {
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

func (c *streamConn) triggerReseed(marketID int) {
	if !c.gate.admit(marketID) {
		return
	}
	if !c.connReady.Load() {
		c.gate.abort(marketID)
		return
	}
	channel := OrderBookChannel(marketID)
	ctx, cancel := context.WithTimeout(context.Background(), reseedWriteTimeout)
	defer cancel()
	if err := c.writeChannelFrame(ctx, "unsubscribe", channel); err != nil {
		c.gate.abort(marketID)
		c.log().Warn("lighter: order-book re-seed unsubscribe failed", "market_id", marketID, "err", err)
		return
	}
	if err := c.writeChannelFrame(ctx, "subscribe", channel); err != nil {
		c.gate.abort(marketID)
		c.log().Warn("lighter: order-book re-seed subscribe failed", "market_id", marketID, "err", err)
	}
}

type wireError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type inboundEnvelope struct {
	Type              string           `json:"type"`
	Channel           string           `json:"channel"`
	Timestamp         int64            `json:"timestamp"`
	LastUpdatedAt     int64            `json:"last_updated_at"`
	Offset            int64            `json:"offset"`
	Nonce             int64            `json:"nonce"`
	OrderBook         *wireOrderBook   `json:"order_book"`
	Ticker            *wireTicker      `json:"ticker"`
	Trades            []wireTrade      `json:"trades"`
	LiquidationTrades []wireTrade      `json:"liquidation_trades"`
	MarketStats       *wireMarketStats `json:"market_stats"`
	Error             *wireError       `json:"error"`
	CloseInMs         int64            `json:"close_in_ms"`
}

type wireOrderBook struct {
	Code          int         `json:"code"`
	Bids          []BookLevel `json:"bids"`
	Asks          []BookLevel `json:"asks"`
	Offset        int64       `json:"offset"`
	Nonce         int64       `json:"nonce"`
	BeginNonce    int64       `json:"begin_nonce"`
	LastUpdatedAt int64       `json:"last_updated_at"`
}

type wireTicker struct {
	Symbol        string    `json:"s"`
	Ask           BookLevel `json:"a"`
	Bid           BookLevel `json:"b"`
	LastUpdatedAt int64     `json:"last_updated_at"`
}

type wireTrade struct {
	TradeID         int64  `json:"trade_id"`
	TradeIDStr      string `json:"trade_id_str"`
	TxHash          string `json:"tx_hash"`
	Type            string `json:"type"`
	MarketID        int    `json:"market_id"`
	MarketSymbol    string `json:"market_symbol"`
	MarketKind      string `json:"market_kind"`
	Price           string `json:"price"`
	Size            string `json:"size"`
	USDAmount       string `json:"usd_amount"`
	AskID           int64  `json:"ask_id"`
	BidID           int64  `json:"bid_id"`
	AskAccountID    int64  `json:"ask_account_id"`
	BidAccountID    int64  `json:"bid_account_id"`
	IsMakerAsk      bool   `json:"is_maker_ask"`
	BlockHeight     int64  `json:"block_height"`
	Timestamp       int64  `json:"timestamp"`
	TransactionTime int64  `json:"transaction_time"`
}

type wireMarketStats struct {
	Symbol                string      `json:"symbol"`
	MarketID              int         `json:"market_id"`
	IndexPrice            string      `json:"index_price"`
	MarkPrice             string      `json:"mark_price"`
	MidPrice              string      `json:"mid_price"`
	BestAskPrice          string      `json:"best_ask_price"`
	BestBidPrice          string      `json:"best_bid_price"`
	OpenInterest          string      `json:"open_interest"`
	OpenInterestLimit     string      `json:"open_interest_limit"`
	FundingClampSmall     string      `json:"funding_clamp_small"`
	FundingClampBig       string      `json:"funding_clamp_big"`
	LastTradePrice        string      `json:"last_trade_price"`
	CurrentFundingRate    string      `json:"current_funding_rate"`
	FundingRate           string      `json:"funding_rate"`
	FundingTimestamp      int64       `json:"funding_timestamp"`
	DailyBaseTokenVolume  json.Number `json:"daily_base_token_volume"`
	DailyQuoteTokenVolume json.Number `json:"daily_quote_token_volume"`
	DailyPriceLow         json.Number `json:"daily_price_low"`
	DailyPriceHigh        json.Number `json:"daily_price_high"`
	DailyPriceChange      json.Number `json:"daily_price_change"`
	BaseInterestRate      string      `json:"base_interest_rate"`
	Premium               string      `json:"premium"`
}

func wireChannelKey(channel string) string {
	return strings.Replace(channel, ":", "/", 1)
}

func (c *streamConn) handleFrame(f frame) {
	var env inboundEnvelope
	if err := json.Unmarshal(f.data, &env); err != nil {
		c.log().Warn("lighter: decode frame failed", "frame_id", f.id, "err", err)
		return
	}
	if env.Error != nil {
		c.log().Warn("lighter: venue error frame",
			"code", env.Error.Code, "message", env.Error.Message, "channel", env.Channel)
		c.s.base.DispatchEvent(&StreamErrorEvent{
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
	case env.Type == "connected", env.Type == "pong":
		return
	case env.Type == "shutdown":
		c.log().Warn("lighter: server shutdown notice, reconnecting", "close_in_ms", env.CloseInMs)
		c.Disconnect()
	case strings.HasPrefix(env.Type, "subscribed/"):
		c.handleChannelFrame(env, f, true)
	case strings.HasPrefix(env.Type, "update/"):
		c.handleChannelFrame(env, f, false)
	default:
		c.log().Debug("lighter: ignoring frame type", "type", env.Type)
	}
}

func (c *streamConn) handleChannelFrame(env inboundEnvelope, f frame, snapshot bool) {
	sub, ok := c.subscription(wireChannelKey(env.Channel))
	if !ok {
		c.log().Debug("lighter: frame for unsubscribed channel", "channel", env.Channel)
		return
	}
	switch sub.id.kind {
	case ChannelOrderBook:
		c.handleOrderBook(env, f, sub.id.marketID, snapshot)
	case ChannelTicker:
		c.handleTicker(env, f, sub.id.marketID)
	case ChannelTrade:
		c.handleTrades(env, f, sub.id.marketID)
	case ChannelMarketStats:
		c.handleMarketStats(env, f, sub.id.marketID)
	}
}

func firstNonZero(values ...int64) int64 {
	for _, v := range values {
		if v != 0 {
			return v
		}
	}
	return 0
}

func (c *streamConn) handleOrderBook(env inboundEnvelope, f frame, marketID int, snapshot bool) {
	ob := env.OrderBook
	if ob == nil {
		c.log().Warn("lighter: order_book frame without payload", "market_id", marketID)
		return
	}
	book := c.bookFor(marketID)
	offset := firstNonZero(ob.Offset, env.Offset)
	nonce := firstNonZero(ob.Nonce, env.Nonce)
	lastUpdatedAt := time.UnixMicro(firstNonZero(ob.LastUpdatedAt, env.LastUpdatedAt))
	ts := time.UnixMilli(env.Timestamp)

	if snapshot {
		book.applySnapshot(offset, nonce, ob.BeginNonce, lastUpdatedAt, ob.Bids, ob.Asks)
		c.gate.complete(marketID)
		c.s.base.DispatchEvent(&BookSnapshotEvent{
			SeqID:         c.s.base.NextSeqID(),
			ReceivedAt:    f.rx,
			FrameID:       f.id,
			ConnID:        f.connID,
			MarketID:      marketID,
			Bids:          copyLevels(ob.Bids),
			Asks:          copyLevels(ob.Asks),
			Offset:        offset,
			BeginNonce:    ob.BeginNonce,
			Nonce:         nonce,
			LastUpdatedAt: lastUpdatedAt,
			Timestamp:     ts,
		})
		return
	}

	if book.applyUpdate(ob.BeginNonce, nonce, offset, lastUpdatedAt, ob.Bids, ob.Asks) != updateApplied {
		c.triggerReseed(marketID)
		return
	}
	c.s.base.DispatchEvent(&BookUpdateEvent{
		SeqID:         c.s.base.NextSeqID(),
		ReceivedAt:    f.rx,
		FrameID:       f.id,
		ConnID:        f.connID,
		MarketID:      marketID,
		Bids:          copyLevels(ob.Bids),
		Asks:          copyLevels(ob.Asks),
		Offset:        offset,
		BeginNonce:    ob.BeginNonce,
		Nonce:         nonce,
		LastUpdatedAt: lastUpdatedAt,
		Timestamp:     ts,
	})
}

func (c *streamConn) handleTicker(env inboundEnvelope, f frame, marketID int) {
	t := env.Ticker
	if t == nil {
		c.log().Warn("lighter: ticker frame without payload", "market_id", marketID)
		return
	}
	nonce := env.Nonce
	lastUpdatedAt := time.UnixMicro(firstNonZero(t.LastUpdatedAt, env.LastUpdatedAt))
	c.s.base.DispatchEvent(&TickerEvent{
		SeqID:         c.s.base.NextSeqID(),
		ReceivedAt:    f.rx,
		FrameID:       f.id,
		ConnID:        f.connID,
		MarketID:      marketID,
		Symbol:        t.Symbol,
		Bid:           t.Bid,
		Ask:           t.Ask,
		Nonce:         nonce,
		LastUpdatedAt: lastUpdatedAt,
		Timestamp:     time.UnixMilli(env.Timestamp),
	})
}

func (c *streamConn) handleTrades(env inboundEnvelope, f frame, marketID int) {
	total := len(env.Trades) + len(env.LiquidationTrades)
	if total == 0 {
		return
	}
	index := 0
	for _, t := range env.Trades {
		c.dispatchTrade(t, false, index, total, f, marketID)
		index++
	}
	for _, t := range env.LiquidationTrades {
		c.dispatchTrade(t, true, index, total, f, marketID)
		index++
	}
}

func (c *streamConn) dispatchTrade(t wireTrade, liquidation bool, index, total int, f frame, marketID int) {
	id := t.MarketID
	if id == 0 {
		id = marketID
	}
	c.s.base.DispatchEvent(&TradeEvent{
		SeqID:           c.s.base.NextSeqID(),
		ReceivedAt:      f.rx,
		FrameID:         f.id,
		ConnID:          f.connID,
		BatchIndex:      index,
		BatchLen:        total,
		Liquidation:     liquidation,
		TradeID:         t.TradeID,
		TradeIDStr:      t.TradeIDStr,
		TxHash:          t.TxHash,
		Type:            t.Type,
		MarketID:        id,
		MarketSymbol:    t.MarketSymbol,
		MarketKind:      t.MarketKind,
		Price:           t.Price,
		Size:            t.Size,
		USDAmount:       t.USDAmount,
		AskID:           t.AskID,
		BidID:           t.BidID,
		AskAccountID:    t.AskAccountID,
		BidAccountID:    t.BidAccountID,
		IsMakerAsk:      t.IsMakerAsk,
		BlockHeight:     t.BlockHeight,
		Timestamp:       time.UnixMilli(t.Timestamp),
		TransactionTime: t.TransactionTime,
	})
}

func (c *streamConn) handleMarketStats(env inboundEnvelope, f frame, marketID int) {
	ms := env.MarketStats
	if ms == nil {
		c.log().Warn("lighter: market_stats frame without payload", "market_id", marketID)
		return
	}
	id := ms.MarketID
	if id == 0 {
		id = marketID
	}
	c.s.base.DispatchEvent(&MarketStatsEvent{
		SeqID:                 c.s.base.NextSeqID(),
		ReceivedAt:            f.rx,
		FrameID:               f.id,
		ConnID:                f.connID,
		MarketID:              id,
		Symbol:                ms.Symbol,
		IndexPrice:            ms.IndexPrice,
		MarkPrice:             ms.MarkPrice,
		MidPrice:              ms.MidPrice,
		BestAskPrice:          ms.BestAskPrice,
		BestBidPrice:          ms.BestBidPrice,
		OpenInterest:          ms.OpenInterest,
		OpenInterestLimit:     ms.OpenInterestLimit,
		FundingClampSmall:     ms.FundingClampSmall,
		FundingClampBig:       ms.FundingClampBig,
		LastTradePrice:        ms.LastTradePrice,
		CurrentFundingRate:    ms.CurrentFundingRate,
		FundingRate:           ms.FundingRate,
		FundingTimestamp:      ms.FundingTimestamp,
		DailyBaseTokenVolume:  ms.DailyBaseTokenVolume.String(),
		DailyQuoteTokenVolume: ms.DailyQuoteTokenVolume.String(),
		DailyPriceLow:         ms.DailyPriceLow.String(),
		DailyPriceHigh:        ms.DailyPriceHigh.String(),
		DailyPriceChange:      ms.DailyPriceChange.String(),
		BaseInterestRate:      ms.BaseInterestRate,
		Premium:               ms.Premium,
		Timestamp:             time.UnixMilli(env.Timestamp),
	})
}

func copyLevels(levels []BookLevel) []BookLevel {
	if len(levels) == 0 {
		return nil
	}
	out := make([]BookLevel, len(levels))
	copy(out, levels)
	return out
}
