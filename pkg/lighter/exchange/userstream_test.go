package exchange

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	connector "github.com/algoboy-kevin/go-exchange-connector"
	coderws "github.com/coder/websocket"
)

type userVenueRequest struct {
	Type    string `json:"type"`
	Channel string `json:"channel"`
	Auth    string `json:"auth"`
}

type userVenue struct {
	url string

	mu    sync.Mutex
	conns []*coderws.Conn
	reqs  [][]userVenueRequest
}

func newUserVenue(t *testing.T) *userVenue {
	t.Helper()
	v := &userVenue{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := coderws.Accept(w, r, nil)
		if err != nil {
			return
		}
		v.mu.Lock()
		gen := len(v.conns)
		v.conns = append(v.conns, c)
		v.reqs = append(v.reqs, nil)
		v.mu.Unlock()
		for {
			_, data, err := c.Read(context.Background())
			if err != nil {
				return
			}
			var req userVenueRequest
			if json.Unmarshal(data, &req) != nil {
				continue
			}
			v.mu.Lock()
			v.reqs[gen] = append(v.reqs[gen], req)
			v.mu.Unlock()
		}
	}))
	t.Cleanup(srv.Close)
	t.Cleanup(func() {
		v.mu.Lock()
		conns := append([]*coderws.Conn(nil), v.conns...)
		v.mu.Unlock()
		for _, c := range conns {
			_ = c.CloseNow()
		}
	})
	v.url = "ws" + strings.TrimPrefix(srv.URL, "http")
	return v
}

func (v *userVenue) numConns() int {
	v.mu.Lock()
	defer v.mu.Unlock()
	return len(v.conns)
}

func (v *userVenue) conn(gen int) *coderws.Conn {
	v.mu.Lock()
	defer v.mu.Unlock()
	if gen >= len(v.conns) {
		return nil
	}
	return v.conns[gen]
}

func (v *userVenue) requests(gen int) []userVenueRequest {
	v.mu.Lock()
	defer v.mu.Unlock()
	if gen >= len(v.reqs) {
		return nil
	}
	return append([]userVenueRequest(nil), v.reqs[gen]...)
}

func (v *userVenue) write(t *testing.T, gen int, frame string) {
	t.Helper()
	c := v.conn(gen)
	if c == nil {
		t.Fatalf("write on generation %d: no such connection", gen)
	}
	if err := c.Write(context.Background(), coderws.MessageText, []byte(frame)); err != nil {
		t.Fatalf("write on generation %d: %v", gen, err)
	}
}

func (v *userVenue) closeGen(gen int) {
	c := v.conn(gen)
	if c != nil {
		_ = c.CloseNow()
	}
}

type userCollector struct {
	mu     sync.Mutex
	events []any
}

func (c *userCollector) dispatch(ev any) {
	c.mu.Lock()
	c.events = append(c.events, ev)
	c.mu.Unlock()
}

func (c *userCollector) snapshot() []any {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]any(nil), c.events...)
}

func userEvents[T any](c *userCollector) []T {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []T
	for _, ev := range c.events {
		if v, ok := ev.(T); ok {
			out = append(out, v)
		}
	}
	return out
}

func waitUserEvents[T any](t *testing.T, c *userCollector, n int, timeout time.Duration, what string) []T {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		got := userEvents[T](c)
		if len(got) >= n {
			return got
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %v waiting for %d %s (got %d)", timeout, n, what, len(got))
		}
		time.Sleep(time.Millisecond)
	}
}

func waitUserFor(t *testing.T, what string, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if cond() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %v waiting for %s", timeout, what)
		}
		time.Sleep(time.Millisecond)
	}
}

func userQuiet(quiet time.Duration, cond func() bool) bool {
	deadline := time.Now().Add(quiet)
	for time.Now().Before(deadline) {
		if cond() {
			return true
		}
		time.Sleep(time.Millisecond)
	}
	return false
}

func discardUserLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func newTestUserStream(t *testing.T, v *userVenue, opts ...UserStreamOption) (*UserStream, *userCollector) {
	t.Helper()
	_, restURL := startAccountVenue(t, nil)
	c := accountClient(t, restURL)
	all := append([]UserStreamOption{
		WithUserStreamURL(v.url),
		WithUserStreamAuthToken("ro:readonly-token"),
		WithUserStreamLogger(discardUserLogger()),
		WithUserStreamSubscribePace(0),
	}, opts...)
	s, err := c.UserStream(all...)
	if err != nil {
		t.Fatalf("UserStream: %v", err)
	}
	col := &userCollector{}
	s.SetDispatcher(col.dispatch)
	return s, col
}

func startUserStream(t *testing.T, s *UserStream) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	if err := s.Start(ctx); err != nil {
		cancel()
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() {
		cancel()
		s.Stop()
	})
}

func waitUserSubscribed(t *testing.T, v *userVenue, gen, count int) []userVenueRequest {
	t.Helper()
	waitUserFor(t, "account subscribe frames on connection", 2*time.Second, func() bool {
		return len(v.requests(gen)) >= count
	})
	return v.requests(gen)
}

const userOrderSnapshot = `{"channel":"account_all_orders:3","orders":{"4095":[{"order_index":562949951104232,"client_order_index":270552,"order_id":"562949951104232","client_order_id":"270552","market_index":4095,"market_symbol":"ETH","market_kind":"perps","owner_account_index":3,"initial_base_amount":"0.0200","price":"1531.55","nonce":8,"remaining_base_amount":"0.0100","is_ask":false,"base_size":200,"base_price":153155,"filled_base_amount":"0.0100","filled_quote_amount":"15.315500","side":"buy","type":"limit","time_in_force":"good-till-time","reduce_only":false,"trigger_price":"0.00","order_expiry":1798603870552,"status":"open","trigger_status":"na","trigger_time":0,"parent_order_index":0,"parent_order_id":"","to_trigger_order_id_0":"","to_trigger_order_id_1":"","to_cancel_order_id_0":"","integrator_fee_collector_index":"","integrator_taker_fee":"0","integrator_maker_fee":"0","order_flags":0,"block_height":198321831,"timestamp":1773854156,"transaction_time":1773854156686065,"order_version":1}]},"type":"subscribed/account_all_orders"}`

const userOrderUpdate = `{"channel":"account_all_orders:3","orders":{"4095":[{"order_index":562949951104232,"client_order_index":270552,"market_index":4095,"market_symbol":"ETH","owner_account_index":3,"initial_base_amount":"0.0200","price":"1531.55","remaining_base_amount":"0.0000","is_ask":false,"filled_base_amount":"0.0200","filled_quote_amount":"30.631000","type":"limit","time_in_force":"good-till-time","status":"filled","timestamp":1773854156,"transaction_time":1773854156687000}]},"type":"update/account_all_orders"}`

const userTradeSnapshot = `{"channel":"account_all_trades:3","trades":[{"trade_id":16164557907,"trade_id_str":"16164557907","tx_hash":"0xsnap","type":"trade","market_id":4095,"market_symbol":"ETH","market_kind":"perps","size":"0.0100","price":"1531.55","usd_amount":"15.315500","ask_id":281476612587355,"bid_id":562948334068259,"ask_account_id":28,"bid_account_id":3,"is_maker_ask":false,"block_height":198321831,"timestamp":1773854156654,"transaction_time":1773854156686065,"taker_fee":196,"maker_fee":28,"ask_account_pnl":"0.000000","bid_account_pnl":"1.989696"}],"total_volume":0,"monthly_volume":0,"weekly_volume":0,"daily_volume":0,"type":"subscribed/account_all_trades"}`

const userTradeUpdate = `{"channel":"account_all_trades:3","trades":{"4095":[{"trade_id":16164557908,"trade_id_str":"16164557908","tx_hash":"0xupdate","type":"trade","market_id":4095,"market_symbol":"ETH","market_kind":"perps","size":"0.1336","price":"2181.83","usd_amount":"291.492488","ask_id":281476612587355,"bid_id":562948334068259,"ask_account_id":3,"bid_account_id":57890,"is_maker_ask":true,"block_height":198321832,"timestamp":1773854156654,"transaction_time":1773854156686065,"maker_fee":28,"bid_account_pnl":"-0.022890"},{"trade_id":16164557909,"trade_id_str":"16164557909","tx_hash":"0xupdate2","type":"deleverage","market_id":4095,"market_symbol":"ETH","market_kind":"perps","size":"0.5","price":"2182.00","usd_amount":"1091.0","is_maker_ask":false,"block_height":198321833,"timestamp":1773854156655,"transaction_time":1773854156687000,"taker_fee":196}]},"type":"update/account_all_trades"}`

const userAccountSnapshot = `{"channel":"account_all:3","account":3,"assets":{"3":{"symbol":"USDC","asset_id":3,"balance":"0.000000","locked_balance":"0.000000","margin_mode":"enabled","margin_balance":"10000.000000","multiplier":"1.000000000000000000"}},"positions":{"4095":{"market_id":4095,"symbol":"ETH","initial_margin_fraction":"5.00","open_order_count":0,"pending_order_count":0,"position_tied_order_count":0,"sign":-1,"position":"3.6956","avg_entry_price":"3024.66","position_value":"-3019.92","unrealized_pnl":"17.521309","realized_pnl":"2.000000","liquidation_price":"3100.00","margin_mode":1,"margin_set_flag":1,"allocated_margin":"463.420000"}},"trades":{},"funding_histories":{"4095":[{"timestamp":1773850000,"market_id":4095,"funding_id":2001,"change":"0.001","rate":"0.0001","position_size":"0.5","position_side":"long","discount":"0"}]},"transaction_time":1798600516741670,"timestamp":1798600516741,"type":"subscribed/account_all"}`

const userAccountUpdate = `{"channel":"account_all:3","account":3,"assets":null,"positions":{"4095":{"market_id":4095,"symbol":"ETH","sign":1,"position":"0.0000","avg_entry_price":"0.00"}},"trades":{},"funding_histories":{},"transaction_time":1798600526741670,"timestamp":1798600526741,"type":"update/account_all"}`

func TestUserStreamChannelNamesAndParse(t *testing.T) {
	if got, want := AccountAllChannel(674), "account_all/674"; got != want {
		t.Fatalf("AccountAllChannel = %q, want %q", got, want)
	}
	if got, want := AccountAllOrdersChannel(674), "account_all_orders/674"; got != want {
		t.Fatalf("AccountAllOrdersChannel = %q, want %q", got, want)
	}
	if got, want := AccountAllTradesChannel(674), "account_all_trades/674"; got != want {
		t.Fatalf("AccountAllTradesChannel = %q, want %q", got, want)
	}
	for _, channel := range []string{"account_all/674", "account_all_orders/674", "account_all_trades/674"} {
		sub, err := parseUserChannel(channel)
		if err != nil {
			t.Fatalf("parseUserChannel(%q): %v", channel, err)
		}
		if sub.account != 674 || sub.name != channel {
			t.Fatalf("parseUserChannel(%q) = %+v", channel, sub)
		}
	}
}

func TestUserStreamSubscribesToAccountChannelsWithAuthToken(t *testing.T) {
	v := newUserVenue(t)
	s, _ := newTestUserStream(t, v, WithUserStreamAuthToken("ro:readonly-token"))
	ctx := context.Background()

	if err := s.SubscribeAccount(ctx); err != nil {
		t.Fatalf("SubscribeAccount: %v", err)
	}
	if err := s.SubscribeOrders(ctx); err != nil {
		t.Fatalf("SubscribeOrders: %v", err)
	}
	if err := s.SubscribeTrades(ctx); err != nil {
		t.Fatalf("SubscribeTrades: %v", err)
	}
	if err := s.SubscribeOrders(ctx); err != nil {
		t.Fatalf("duplicate SubscribeOrders: %v", err)
	}
	if n := v.numConns(); n != 0 {
		t.Fatalf("venue saw %d connections before Start; subscriptions must be deferred", n)
	}

	startUserStream(t, s)
	reqs := waitUserSubscribed(t, v, 0, 3)
	if len(reqs) != 3 {
		t.Fatalf("subscribe frames = %d, want 3", len(reqs))
	}
	wantChannels := map[string]bool{
		"account_all/3":        true,
		"account_all_orders/3": true,
		"account_all_trades/3": true,
	}
	for _, req := range reqs {
		if req.Type != "subscribe" || !wantChannels[req.Channel] {
			t.Fatalf("subscribe frame = %+v, want subscribe of one of %v", req, wantChannels)
		}
		if req.Auth != "ro:readonly-token" {
			t.Fatalf("subscribe %s auth = %q, want the configured token", req.Channel, req.Auth)
		}
		delete(wantChannels, req.Channel)
	}
	if len(wantChannels) != 0 {
		t.Fatalf("missing subscribe frames for %v", wantChannels)
	}

	if err := s.UnsubscribeOrders(ctx); err != nil {
		t.Fatalf("UnsubscribeOrders: %v", err)
	}
	waitUserFor(t, "unsubscribe frame", 2*time.Second, func() bool {
		return len(v.requests(0)) >= 4
	})
	if req := v.requests(0)[3]; req.Type != "unsubscribe" || req.Channel != "account_all_orders/3" {
		t.Fatalf("unsubscribe frame = %+v, want unsubscribe account_all_orders/3", req)
	}
}

func TestUserStreamSignsAuthTokenFromTheClientKey(t *testing.T) {
	v := newUserVenue(t)
	_, restURL := startAccountVenue(t, nil)
	c := accountClient(t, restURL)
	s, err := c.UserStream(
		WithUserStreamURL(v.url),
		WithUserStreamLogger(discardUserLogger()),
		WithUserStreamSubscribePace(0),
	)
	if err != nil {
		t.Fatalf("UserStream: %v", err)
	}
	col := &userCollector{}
	s.SetDispatcher(col.dispatch)
	if err := s.SubscribeOrders(context.Background()); err != nil {
		t.Fatalf("SubscribeOrders: %v", err)
	}
	startUserStream(t, s)

	reqs := waitUserSubscribed(t, v, 0, 1)
	token := reqs[0].Auth
	parts := strings.Split(token, ":")
	if len(parts) != 4 || parts[1] != "3" || parts[2] != "4" || len(parts[3]) < 64 {
		t.Fatalf("signed auth token = %q, want <deadline>:3:4:<signature>", token)
	}
}

func TestUserStreamDeliversTypedOrderEvents(t *testing.T) {
	v := newUserVenue(t)
	s, col := newTestUserStream(t, v)
	if err := s.SubscribeOrders(context.Background()); err != nil {
		t.Fatalf("SubscribeOrders: %v", err)
	}
	startUserStream(t, s)
	reqs := waitUserSubscribed(t, v, 0, 1)
	if reqs[0].Channel != "account_all_orders/3" {
		t.Fatalf("subscribe channel = %q, want account_all_orders/3", reqs[0].Channel)
	}

	v.write(t, 0, userOrderSnapshot)
	orders := waitUserEvents[*OrderEvent](t, col, 1, 2*time.Second, "order events")
	snap := orders[0]
	if !snap.IsSnapshot || snap.FrameID != 1 || snap.ConnID != 1 {
		t.Fatalf("snapshot provenance = snapshot %v frame %d conn %d, want true/1/1", snap.IsSnapshot, snap.FrameID, snap.ConnID)
	}
	order := snap.Order
	if order.OrderIndex != 562949951104232 || order.ClientOrderIndex != 270552 || order.MarketIndex != 4095 {
		t.Fatalf("order identity = %+v", order)
	}
	if order.MarketSymbol != "ETH" || order.Price != "1531.55" || order.InitialBaseAmount != "0.0200" || order.RemainingBaseAmount != "0.0100" {
		t.Fatalf("order payload = %+v", order)
	}
	if order.Status != "open" || order.TimeInForce != "good-till-time" || order.IsAsk {
		t.Fatalf("order state = %+v", order)
	}
	if got, want := order.Timestamp.UnixMilli(), int64(1773854156000); got != want {
		t.Fatalf("order Timestamp = %d ms, want %d (venue seconds to milliseconds)", got, want)
	}
	if got, want := order.TransactionTime.UnixMilli(), int64(1773854156686); got != want {
		t.Fatalf("order TransactionTime = %d ms, want %d (venue microseconds to milliseconds)", got, want)
	}

	v.write(t, 0, userOrderUpdate)
	orders = waitUserEvents[*OrderEvent](t, col, 2, 2*time.Second, "order update events")
	upd := orders[1]
	if upd.IsSnapshot || upd.FrameID != 2 || upd.ConnID != 1 {
		t.Fatalf("update provenance = snapshot %v frame %d conn %d, want false/2/1", upd.IsSnapshot, upd.FrameID, upd.ConnID)
	}
	if upd.Order.Status != "filled" || upd.Order.RemainingBaseAmount != "0.0000" || upd.Order.FilledQuoteAmount != "30.631000" {
		t.Fatalf("order update = %+v", upd.Order)
	}
}

func TestUserStreamDeliversTypedFillEvents(t *testing.T) {
	v := newUserVenue(t)
	s, col := newTestUserStream(t, v)
	if err := s.SubscribeTrades(context.Background()); err != nil {
		t.Fatalf("SubscribeTrades: %v", err)
	}
	startUserStream(t, s)
	reqs := waitUserSubscribed(t, v, 0, 1)
	if reqs[0].Channel != "account_all_trades/3" {
		t.Fatalf("subscribe channel = %q, want account_all_trades/3", reqs[0].Channel)
	}

	v.write(t, 0, userTradeSnapshot)
	fills := waitUserEvents[*FillEvent](t, col, 1, 2*time.Second, "fill events")
	snap := fills[0]
	if !snap.IsSnapshot || snap.FrameID != 1 || snap.ConnID != 1 {
		t.Fatalf("snapshot provenance = snapshot %v frame %d conn %d, want true/1/1", snap.IsSnapshot, snap.FrameID, snap.ConnID)
	}
	fill := snap.Fill
	if fill.TradeID != 16164557907 || fill.TradeIDStr != "16164557907" || fill.Type != "trade" || fill.MarketID != 4095 {
		t.Fatalf("fill identity = %+v", fill)
	}
	if fill.Size != "0.0100" || fill.Price != "1531.55" || fill.USDAmount != "15.315500" || fill.BidAccountPnl != "1.989696" {
		t.Fatalf("fill decimals = %+v", fill)
	}
	if fill.IsMakerAsk || fill.TakerFee != 196 || fill.MakerFee != 28 || fill.AskAccountID != 28 || fill.BidAccountID != 3 {
		t.Fatalf("fill fields = %+v", fill)
	}
	if got, want := fill.Timestamp.UnixMilli(), int64(1773854156654); got != want {
		t.Fatalf("fill Timestamp = %d ms, want %d", got, want)
	}
	if got, want := fill.TransactionTime.UnixMilli(), int64(1773854156686); got != want {
		t.Fatalf("fill TransactionTime = %d ms, want %d", got, want)
	}

	v.write(t, 0, userTradeUpdate)
	fills = waitUserEvents[*FillEvent](t, col, 3, 2*time.Second, "fill update events")
	if fills[1].IsSnapshot || fills[2].IsSnapshot || fills[1].FrameID != 2 || fills[2].FrameID != 2 {
		t.Fatalf("update provenance = %+v / %+v", fills[1], fills[2])
	}
	if fills[1].Fill.TradeID != 16164557908 || !fills[1].Fill.IsMakerAsk || fills[1].Fill.Price != "2181.83" || fills[1].Fill.Size != "0.1336" {
		t.Fatalf("first update fill = %+v", fills[1].Fill)
	}
	if fills[1].Fill.BidAccountPnl != "-0.022890" || fills[2].Fill.Type != "deleverage" || fills[2].Fill.TradeID != 16164557909 {
		t.Fatalf("update fills = %+v / %+v", fills[1].Fill, fills[2].Fill)
	}
}

func TestUserStreamDeliversAccountSnapshotsAndUpdates(t *testing.T) {
	v := newUserVenue(t)
	s, col := newTestUserStream(t, v)
	if err := s.SubscribeAccount(context.Background()); err != nil {
		t.Fatalf("SubscribeAccount: %v", err)
	}
	startUserStream(t, s)
	reqs := waitUserSubscribed(t, v, 0, 1)
	if reqs[0].Channel != "account_all/3" {
		t.Fatalf("subscribe channel = %q, want account_all/3", reqs[0].Channel)
	}

	v.write(t, 0, userAccountSnapshot)
	accounts := waitUserEvents[*AccountEvent](t, col, 1, 2*time.Second, "account events")
	snap := accounts[0]
	if !snap.IsSnapshot || snap.FrameID != 1 || snap.ConnID != 1 || snap.Account != 3 {
		t.Fatalf("snapshot provenance = %+v", snap)
	}
	if len(snap.Assets) != 1 || snap.Assets[0].Symbol != "USDC" || snap.Assets[0].MarginBalance != "10000.000000" {
		t.Fatalf("assets = %+v", snap.Assets)
	}
	if len(snap.Positions) != 1 {
		t.Fatalf("positions = %d, want 1", len(snap.Positions))
	}
	if p := snap.Positions[0]; p.Symbol != "ETH" || p.Sign != -1 || p.Size != "3.6956" || p.Qty != "-3.6956" || p.UnrealizedPnl != "17.521309" {
		t.Fatalf("position = %+v", p)
	}
	if len(snap.FundingHistories) != 1 || snap.FundingHistories[0].Change != "0.001" || snap.FundingHistories[0].Timestamp.UnixMilli() != 1773850000000 {
		t.Fatalf("funding histories = %+v", snap.FundingHistories)
	}
	if got, want := snap.TransactionTime.UnixMilli(), int64(1798600516741); got != want {
		t.Fatalf("TransactionTime = %d ms, want %d", got, want)
	}
	if got, want := snap.Timestamp.UnixMilli(), int64(1798600516741); got != want {
		t.Fatalf("Timestamp = %d ms, want %d", got, want)
	}

	v.write(t, 0, userAccountUpdate)
	accounts = waitUserEvents[*AccountEvent](t, col, 2, 2*time.Second, "account update events")
	upd := accounts[1]
	if upd.IsSnapshot || upd.FrameID != 2 || upd.ConnID != 1 {
		t.Fatalf("update provenance = snapshot %v frame %d conn %d, want false/2/1", upd.IsSnapshot, upd.FrameID, upd.ConnID)
	}
	if upd.Assets != nil {
		t.Fatalf("assets on an assets:null update = %+v, want nil (unchanged)", upd.Assets)
	}
	if len(upd.Positions) != 1 || upd.Positions[0].Qty != "0.0000" || upd.Positions[0].Sign != 1 {
		t.Fatalf("updated positions = %+v", upd.Positions)
	}
}

func TestUserStreamAccountOverflowFailsConnectionAndAnnouncesGap(t *testing.T) {
	v := newUserVenue(t)
	base := connector.New(false, nil)
	var once sync.Once
	entered := make(chan struct{})
	release := make(chan struct{})
	base.SetDispatcher(func(ev any) {
		if _, ok := ev.(*OrderEvent); !ok {
			return
		}
		once.Do(func() {
			close(entered)
			<-release
		})
	})
	_, restURL := startAccountVenue(t, nil)
	c := accountClient(t, restURL)
	s, err := c.UserStream(
		WithUserStreamURL(v.url),
		WithUserStreamAuthToken("ro:readonly-token"),
		WithUserStreamLogger(discardUserLogger()),
		WithUserStreamSubscribePace(0),
		WithUserStreamEventQueueSize(2),
		WithUserStreamReconnectInterval(20*time.Millisecond),
		WithUserStreamReconnectMaxInterval(100*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("UserStream: %v", err)
	}
	col := &userCollector{}
	s.SetDispatcher(func(ev any) {
		col.dispatch(ev)
		base.DispatchEvent(ev)
	})
	if err := s.SubscribeOrders(context.Background()); err != nil {
		t.Fatalf("SubscribeOrders: %v", err)
	}
	if err := s.SubscribeTrades(context.Background()); err != nil {
		t.Fatalf("SubscribeTrades: %v", err)
	}
	startUserStream(t, s)
	waitUserSubscribed(t, v, 0, 2)

	v.write(t, 0, userTradeSnapshot)
	waitUserEvents[*FillEvent](t, col, 1, 2*time.Second, "typed fill event")

	orderFrame := func(id int64, status string) string {
		return `{"channel":"account_all_orders:3","orders":{"4095":[{"order_index":` + strconv.FormatInt(id, 10) +
			`,"client_order_index":1,"market_index":4095,"market_symbol":"ETH","owner_account_index":3,"price":"1531.55","remaining_base_amount":"0.0100","status":"` +
			status + `","timestamp":1773854156,"transaction_time":1773854156686065}]},"type":"update/account_all_orders"}`
	}

	v.write(t, 0, orderFrame(1, "open"))
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("dispatcher never received the first order event")
	}
	v.write(t, 0, orderFrame(2, "open"))
	waitUserFor(t, "queue depth 1", 2*time.Second, func() bool { return s.Stats().QueueLen == 1 })
	v.write(t, 0, orderFrame(3, "open"))
	waitUserFor(t, "queue depth 2", 2*time.Second, func() bool { return s.Stats().QueueLen == 2 })
	v.write(t, 0, orderFrame(4, "open"))

	waitUserFor(t, "overflowed connection failed and redialed", 3*time.Second, func() bool {
		return v.numConns() >= 2 && s.ConnID() == 2
	})
	waitUserSubscribed(t, v, 1, 2)
	statsAtOverflow := s.Stats()
	if statsAtOverflow.FramesRead != 5 || statsAtOverflow.FramesDropped != 1 || statsAtOverflow.Disconnects == 0 {
		t.Fatalf("stats after overflow = %+v, want 5 read, 1 dropped, disconnects >= 1", statsAtOverflow)
	}

	v.write(t, 1, orderFrame(5, "open"))
	close(release)

	gaps := waitUserEvents[*connector.HyperliquidGapEvent](t, col, 1, 3*time.Second, "gap events")
	waitUserEvents[*OrderEvent](t, col, 2, 3*time.Second, "new generation order events")
	gap := gaps[0]
	if gap.Cause != connector.HyperliquidGapQueueOverflow {
		t.Fatalf("gap cause = %q, want queue_overflow", gap.Cause)
	}
	if gap.FrameID != 0 || gap.PrevConnID != 1 || gap.ConnID != 2 || !gap.AccountChannels {
		t.Fatalf("gap provenance = %+v, want frame 0 prev 1 conn 2 account channels", gap)
	}
	if gap.LostFrames != 3 {
		t.Fatalf("gap LostFrames = %d, want 3 (1 dropped + 2 drained)", gap.LostFrames)
	}

	orderEvents := userEvents[*OrderEvent](col)
	fillEvents := userEvents[*FillEvent](col)
	if len(orderEvents) == 0 || len(fillEvents) == 0 || gap.Cause != connector.HyperliquidGapQueueOverflow {
		t.Fatalf("R24.2 typed events: order=%d fill=%d gap=%+v; want typed order and fill events and the lost account channel to fail the connection", len(orderEvents), len(fillEvents), gap)
	}

	events := col.snapshot()
	firstGen2 := -1
	gapIndex := -1
	for i, ev := range events {
		switch e := ev.(type) {
		case *connector.HyperliquidGapEvent:
			gapIndex = i
		case *OrderEvent:
			if e.ConnID == 2 && firstGen2 < 0 {
				firstGen2 = i
			}
		}
	}
	if gapIndex < 0 || firstGen2 < 0 || firstGen2 < gapIndex {
		t.Fatalf("event order = gap at %d, first gen-2 order at %d; the gap must precede the new generation", gapIndex, firstGen2)
	}

	st := s.Stats()
	if st.FramesDropped != 1 || st.FramesDrained != 2 || st.FramesRead != 6 {
		t.Fatalf("stats at rest = %+v, want read 6 dropped 1 drained 2", st)
	}
	delivered := len(orderEvents) + len(fillEvents)
	if st.FramesRead != uint64(delivered)+st.FramesDropped+st.FramesDrained {
		t.Fatalf("accounting does not balance: %+v vs delivered %d", st, delivered)
	}
}

func TestUserStreamDisconnectAnnouncesGapBeforeNewGenerationFrames(t *testing.T) {
	v := newUserVenue(t)
	s, col := newTestUserStream(t, v,
		WithUserStreamReconnectInterval(20*time.Millisecond),
		WithUserStreamReconnectMaxInterval(100*time.Millisecond),
	)
	if err := s.SubscribeOrders(context.Background()); err != nil {
		t.Fatalf("SubscribeOrders: %v", err)
	}
	startUserStream(t, s)
	waitUserSubscribed(t, v, 0, 1)

	v.write(t, 0, userOrderSnapshot)
	waitUserEvents[*OrderEvent](t, col, 1, 2*time.Second, "connection 1 order event")
	v.closeGen(0)

	waitUserFor(t, "second connection", 3*time.Second, func() bool { return v.numConns() >= 2 && s.ConnID() == 2 })
	replay := waitUserSubscribed(t, v, 1, 1)
	if replay[0].Channel != "account_all_orders/3" || replay[0].Auth == "" {
		t.Fatalf("replay subscribe = %+v, want account_all_orders/3 with auth", replay[0])
	}
	v.write(t, 1, userOrderUpdate)

	gaps := waitUserEvents[*connector.HyperliquidGapEvent](t, col, 1, 3*time.Second, "gap events")
	waitUserEvents[*OrderEvent](t, col, 2, 3*time.Second, "connection 2 order event")
	gap := gaps[0]
	if gap.Cause != connector.HyperliquidGapDisconnect || gap.LostFrames != 0 {
		t.Fatalf("gap = cause %q lost %d, want disconnect/0", gap.Cause, gap.LostFrames)
	}
	if gap.FrameID != 0 || gap.PrevConnID != 1 || gap.ConnID != 2 || !gap.AccountChannels {
		t.Fatalf("gap provenance = %+v", gap)
	}

	events := col.snapshot()
	firstGen2 := -1
	gapIndex := -1
	for i, ev := range events {
		switch e := ev.(type) {
		case *connector.HyperliquidGapEvent:
			gapIndex = i
		case *OrderEvent:
			if e.ConnID == 2 && firstGen2 < 0 {
				firstGen2 = i
			}
		}
	}
	if gapIndex < 0 || firstGen2 < 0 || firstGen2 < gapIndex {
		t.Fatalf("event order = gap at %d, first gen-2 order at %d; the gap must precede the new generation", gapIndex, firstGen2)
	}
	if gap.SeqID >= userEvents[*OrderEvent](col)[1].SeqID {
		t.Fatalf("gap SeqID %d is not before the new-generation order SeqID %d", gap.SeqID, userEvents[*OrderEvent](col)[1].SeqID)
	}
}

func TestUserStreamRejectsUnknownForeignAndMarketChannels(t *testing.T) {
	v := newUserVenue(t)
	s, _ := newTestUserStream(t, v)
	ctx := context.Background()
	for _, bad := range []string{
		"order_book/4095",
		"ticker/4095",
		"account_all/999",
		"account_all_orders/4",
		"account_all",
		"account_all/x",
		"account_all/-1",
		"account_all/03",
		"",
	} {
		if err := s.Subscribe(ctx, bad); err == nil || !IsValidation(err) {
			t.Fatalf("Subscribe(%q) error = %v, want *ValidationError", bad, err)
		}
		if err := s.Unsubscribe(ctx, bad); err == nil || !IsValidation(err) {
			t.Fatalf("Unsubscribe(%q) error = %v, want *ValidationError", bad, err)
		}
	}
	if n := v.numConns(); n != 0 {
		t.Fatalf("invalid subscriptions dialed %d connections", n)
	}
}

func TestUserStreamDispatchesVenueErrorFrameAndShutdown(t *testing.T) {
	v := newUserVenue(t)
	s, col := newTestUserStream(t, v,
		WithUserStreamReconnectInterval(20*time.Millisecond),
		WithUserStreamReconnectMaxInterval(100*time.Millisecond),
	)
	if err := s.SubscribeAccount(context.Background()); err != nil {
		t.Fatalf("SubscribeAccount: %v", err)
	}
	startUserStream(t, s)
	waitUserSubscribed(t, v, 0, 1)

	v.write(t, 0, `{"error":{"code":30005,"message":"Invalid Channel:  (marketId)"}}`)
	errs := waitUserEvents[*UserStreamErrorEvent](t, col, 1, 2*time.Second, "venue error events")
	ev := errs[0]
	if ev.Code != 30005 || ev.Message != "Invalid Channel:  (marketId)" || ev.FrameID != 1 || ev.ConnID != 1 {
		t.Fatalf("error event = %+v, want code 30005 frame 1 conn 1", ev)
	}

	v.write(t, 0, `{"type":"shutdown","close_in_ms":5000}`)
	waitUserFor(t, "shutdown-triggered reconnect", 3*time.Second, func() bool {
		return v.numConns() >= 2 && s.ConnID() == 2
	})
}
