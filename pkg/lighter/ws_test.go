package lighter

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
	ws "github.com/algoboy-kevin/go-exchange-connector/pkg/websocket"
	coderws "github.com/coder/websocket"
)

type clientRequest struct {
	Type    string `json:"type"`
	Channel string `json:"channel"`
}

type loopVenue struct {
	url string

	mu    sync.Mutex
	conns []*coderws.Conn
	reqs  [][]clientRequest
}

func newLoopVenue(t *testing.T) *loopVenue {
	t.Helper()
	v := &loopVenue{}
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
			var req clientRequest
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

func (v *loopVenue) numConns() int {
	v.mu.Lock()
	defer v.mu.Unlock()
	return len(v.conns)
}

func (v *loopVenue) conn(gen int) *coderws.Conn {
	v.mu.Lock()
	defer v.mu.Unlock()
	if gen >= len(v.conns) {
		return nil
	}
	return v.conns[gen]
}

func (v *loopVenue) requests(gen int) []clientRequest {
	v.mu.Lock()
	defer v.mu.Unlock()
	if gen >= len(v.reqs) {
		return nil
	}
	return append([]clientRequest(nil), v.reqs[gen]...)
}

func (v *loopVenue) write(t *testing.T, gen int, frame string) {
	t.Helper()
	c := v.conn(gen)
	if c == nil {
		t.Fatalf("write on generation %d: no such connection", gen)
	}
	if err := c.Write(context.Background(), coderws.MessageText, []byte(frame)); err != nil {
		t.Fatalf("write on generation %d: %v", gen, err)
	}
}

func (v *loopVenue) closeGen(gen int) {
	c := v.conn(gen)
	if c != nil {
		_ = c.CloseNow()
	}
}

type eventCollector struct {
	mu     sync.Mutex
	events []any
}

func (c *eventCollector) dispatch(ev any) {
	c.mu.Lock()
	c.events = append(c.events, ev)
	c.mu.Unlock()
}

func collectEvents[T any](c *eventCollector) []T {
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

func waitEvents[T any](t *testing.T, c *eventCollector, n int, timeout time.Duration, what string) []T {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		got := collectEvents[T](c)
		if len(got) >= n {
			return got
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %v waiting for %d %s (got %d)", timeout, n, what, len(got))
		}
		time.Sleep(time.Millisecond)
	}
}

func waitFor(t *testing.T, what string, timeout time.Duration, cond func() bool) {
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

func pollQuiet(quiet time.Duration, cond func() bool) bool {
	deadline := time.Now().Add(quiet)
	for time.Now().Before(deadline) {
		if cond() {
			return true
		}
		time.Sleep(time.Millisecond)
	}
	return false
}

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func newTestStream(t *testing.T, venue *loopVenue, opts ...StreamOption) (*Stream, *eventCollector) {
	t.Helper()
	base := connector.New(false, nil)
	col := &eventCollector{}
	base.SetDispatcher(col.dispatch)
	all := append([]StreamOption{
		WithStreamURL(venue.url),
		WithLogger(discardLogger()),
		WithSubscribePace(0),
	}, opts...)
	return NewStream(base, all...), col
}

func startStream(t *testing.T, s *Stream) {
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

func waitSubscribed(t *testing.T, v *loopVenue, gen, count int) []clientRequest {
	t.Helper()
	waitFor(t, "subscribe frames on connection", 2*time.Second, func() bool {
		return len(v.requests(gen)) >= count
	})
	return v.requests(gen)
}

const (
	orderBookSnapshot0  = `{"channel":"order_book:0","last_updated_at":1798568044794792,"offset":10,"order_book":{"code":0,"asks":[{"price":"102.00","size":"3.0"},{"price":"101.50","size":"0.5"}],"bids":[{"price":"100.50","size":"1.0"},{"price":"101.00","size":"2.0"}],"offset":10,"nonce":100,"last_updated_at":1798568044794792,"begin_nonce":0},"timestamp":1798568045131,"type":"subscribed/order_book"}`
	orderBookUpdate0    = `{"channel":"order_book:0","last_updated_at":1798568045314280,"offset":11,"order_book":{"code":0,"asks":[{"price":"102.00","size":"0.0000"},{"price":"101.60","size":"0.25"}],"bids":[{"price":"101.00","size":"0.0000"},{"price":"99.50","size":"4.0"}],"offset":11,"nonce":105,"last_updated_at":1798568045314280,"begin_nonce":100},"timestamp":1798568045323,"type":"update/order_book"}`
	orderBookSnapshot0b = `{"channel":"order_book:0","last_updated_at":1798568045794792,"offset":12,"order_book":{"code":0,"asks":[{"price":"120.00","size":"1.0"}],"bids":[{"price":"98.00","size":"7.0"}],"offset":12,"nonce":200,"last_updated_at":1798568045794792,"begin_nonce":0},"timestamp":1798568045800,"type":"subscribed/order_book"}`
)

func TestStreamDeliversOrderBookSnapshotThenUpdates(t *testing.T) {
	v := newLoopVenue(t)
	s, col := newTestStream(t, v)
	ctx := context.Background()

	if err := s.SubscribeOrderBook(ctx, 0); err != nil {
		t.Fatalf("SubscribeOrderBook: %v", err)
	}
	if err := s.SubscribeOrderBook(ctx, 0); err != nil {
		t.Fatalf("duplicate SubscribeOrderBook: %v", err)
	}
	if n := v.numConns(); n != 0 {
		t.Fatalf("venue saw %d connections before Start; subscriptions must be deferred", n)
	}

	startStream(t, s)
	reqs := waitSubscribed(t, v, 0, 1)
	if len(reqs) != 1 || reqs[0].Type != "subscribe" || reqs[0].Channel != "order_book/0" {
		t.Fatalf("subscribe frames = %+v, want one subscribe order_book/0", reqs)
	}

	v.write(t, 0, orderBookSnapshot0)
	snaps := waitEvents[*BookSnapshotEvent](t, col, 1, 2*time.Second, "book snapshot events")
	snap := snaps[0]
	if snap.MarketID != 0 || snap.FrameID != 1 || snap.ConnID != 1 {
		t.Fatalf("snapshot provenance = market %d frame %d conn %d, want 0/1/1", snap.MarketID, snap.FrameID, snap.ConnID)
	}
	if snap.Nonce != 100 || snap.BeginNonce != 0 || snap.Offset != 10 {
		t.Fatalf("snapshot continuity = nonce %d begin %d offset %d, want 100/0/10", snap.Nonce, snap.BeginNonce, snap.Offset)
	}
	if want := time.UnixMicro(1798568044794792); !snap.LastUpdatedAt.Equal(want) {
		t.Fatalf("LastUpdatedAt = %v, want %v (microseconds on the wire)", snap.LastUpdatedAt, want)
	}
	if want := time.UnixMilli(1798568045131); !snap.Timestamp.Equal(want) {
		t.Fatalf("Timestamp = %v, want %v (milliseconds on the wire)", snap.Timestamp, want)
	}
	if snap.ReceivedAt.IsZero() {
		t.Fatal("snapshot ReceivedAt is zero")
	}

	book, ok := s.Book(0)
	if !ok || !book.Seeded || book.Nonce != 100 {
		t.Fatalf("Book(0) after snapshot = %+v (ok=%v), want seeded nonce 100", book, ok)
	}
	if want := []string{"101.00@2.0", "100.50@1.0"}; !equalStrings(levelView(book.Bids), want) {
		t.Fatalf("book bids = %v, want %v", levelView(book.Bids), want)
	}
	if want := []string{"101.50@0.5", "102.00@3.0"}; !equalStrings(levelView(book.Asks), want) {
		t.Fatalf("book asks = %v, want %v", levelView(book.Asks), want)
	}

	v.write(t, 0, orderBookUpdate0)
	updates := waitEvents[*BookUpdateEvent](t, col, 1, 2*time.Second, "book update events")
	upd := updates[0]
	if upd.MarketID != 0 || upd.FrameID != 2 || upd.ConnID != 1 {
		t.Fatalf("update provenance = market %d frame %d conn %d, want 0/2/1", upd.MarketID, upd.FrameID, upd.ConnID)
	}
	if upd.BeginNonce != 100 || upd.Nonce != 105 || upd.Offset != 11 {
		t.Fatalf("update continuity = begin %d nonce %d offset %d, want 100/105/11", upd.BeginNonce, upd.Nonce, upd.Offset)
	}
	if len(upd.Bids) != 2 || len(upd.Asks) != 2 {
		t.Fatalf("update carries %d bids / %d asks, want the venue's 2/2 changed levels", len(upd.Bids), len(upd.Asks))
	}

	book, _ = s.Book(0)
	if book.Nonce != 105 || book.BeginNonce != 100 || book.Offset != 11 {
		t.Fatalf("book after update = %+v, want nonce 105 begin 100 offset 11", book)
	}
	if want := []string{"100.50@1.0", "99.50@4.0"}; !equalStrings(levelView(book.Bids), want) {
		t.Fatalf("book bids after update = %v, want %v", levelView(book.Bids), want)
	}
	if want := []string{"101.50@0.5", "101.60@0.25"}; !equalStrings(levelView(book.Asks), want) {
		t.Fatalf("book asks after update = %v, want %v", levelView(book.Asks), want)
	}
	if st := s.ReseedStats(); st.Triggers != 0 {
		t.Fatalf("chained updates triggered a re-seed: %+v", st)
	}
}

func TestStreamOrderBookGapTriggersOneSingleFlightReseed(t *testing.T) {
	v := newLoopVenue(t)
	s, col := newTestStream(t, v)
	ctx := context.Background()
	if err := s.SubscribeOrderBook(ctx, 0); err != nil {
		t.Fatalf("SubscribeOrderBook: %v", err)
	}
	startStream(t, s)
	waitSubscribed(t, v, 0, 1)
	v.write(t, 0, orderBookSnapshot0)
	waitEvents[*BookSnapshotEvent](t, col, 1, 2*time.Second, "initial snapshot")

	gapUpdate := func(nonce int) string {
		return `{"channel":"order_book:0","last_updated_at":1798568045314280,"offset":11,"order_book":{"code":0,"asks":[{"price":"101.70","size":"9.0"}],"bids":[],"offset":11,"nonce":` +
			itoa(nonce) + `,"last_updated_at":1798568045314280,"begin_nonce":99},"timestamp":1798568045323,"type":"update/order_book"}`
	}
	v.write(t, 0, gapUpdate(105))
	waitFor(t, "reseed unsubscribe+subscribe frames", 2*time.Second, func() bool {
		return len(v.requests(0)) >= 3
	})
	reqs := v.requests(0)
	if reqs[1].Type != "unsubscribe" || reqs[1].Channel != "order_book/0" ||
		reqs[2].Type != "subscribe" || reqs[2].Channel != "order_book/0" {
		t.Fatalf("reseed frames = %+v, want unsubscribe then subscribe of order_book/0", reqs[1:])
	}

	for i := 0; i < 4; i++ {
		v.write(t, 0, gapUpdate(106+i))
	}
	waitFor(t, "gapped frames read", 2*time.Second, func() bool {
		return s.Stats().FramesRead == 6
	})
	if pollQuiet(60*time.Millisecond, func() bool { return len(v.requests(0)) > 3 }) {
		t.Fatalf("re-seed was not single-flight: requests = %+v", v.requests(0))
	}
	book, _ := s.Book(0)
	if book.Seeded {
		t.Fatalf("gapped book still seeded: %+v", book)
	}
	st := s.ReseedStats()
	if st.Triggers != 5 || st.Reseeds != 1 || st.Coalesced != 4 || st.Deferred != 0 || st.Completed != 0 {
		t.Fatalf("reseed stats = %+v, want Triggers=5 Reseeds=1 Coalesced=4 Deferred=0 Completed=0", st)
	}
	if got := len(collectEvents[*BookUpdateEvent](col)); got != 0 {
		t.Fatalf("gapped updates delivered %d update events, want 0", got)
	}

	v.write(t, 0, orderBookSnapshot0b)
	snaps := waitEvents[*BookSnapshotEvent](t, col, 2, 2*time.Second, "re-seed snapshot")
	reseed := snaps[1]
	if reseed.FrameID != 7 || reseed.ConnID != 1 || reseed.Nonce != 200 {
		t.Fatalf("re-seed snapshot provenance = frame %d conn %d nonce %d, want 7/1/200", reseed.FrameID, reseed.ConnID, reseed.Nonce)
	}
	if st := s.ReseedStats(); st.Completed != 1 {
		t.Fatalf("reseed stats after snapshot = %+v, want Completed=1", st)
	}
	book, _ = s.Book(0)
	if !book.Seeded || book.Nonce != 200 {
		t.Fatalf("book after re-seed = %+v, want seeded nonce 200", book)
	}
	if want := []string{"98.00@7.0"}; !equalStrings(levelView(book.Bids), want) {
		t.Fatalf("book bids after re-seed = %v, want %v", levelView(book.Bids), want)
	}

	chained := `{"channel":"order_book:0","last_updated_at":1798568045900000,"offset":13,"order_book":{"code":0,"asks":[],"bids":[{"price":"97.00","size":"1.0"}],"offset":13,"nonce":201,"last_updated_at":1798568045900000,"begin_nonce":200},"timestamp":1798568045901,"type":"update/order_book"}`
	v.write(t, 0, chained)
	updates := waitEvents[*BookUpdateEvent](t, col, 1, 2*time.Second, "chained update after re-seed")
	if updates[0].FrameID != 8 || updates[0].ConnID != 1 || updates[0].BeginNonce != 200 || updates[0].Nonce != 201 {
		t.Fatalf("chained update = %+v, want frame 8 conn 1 begin 200 nonce 201", updates[0])
	}
}

func itoa(n int) string { return strconv.Itoa(n) }

func TestStreamDeliversTickerTradeMarketStatsAndUnsubscribeStopsDelivery(t *testing.T) {
	v := newLoopVenue(t)
	s, col := newTestStream(t, v)
	ctx := context.Background()
	for _, sub := range []func(context.Context, int) error{
		s.SubscribeTicker, s.SubscribeTrade, s.SubscribeMarketStats,
	} {
		if err := sub(ctx, 0); err != nil {
			t.Fatalf("subscribe: %v", err)
		}
	}
	startStream(t, s)
	reqs := waitSubscribed(t, v, 0, 3)
	wantChannels := map[string]bool{"ticker/0": true, "trade/0": true, "market_stats/0": true}
	for _, req := range reqs[:3] {
		if req.Type != "subscribe" || !wantChannels[req.Channel] {
			t.Fatalf("subscribe frame = %+v, want subscribe of one of %v", req, wantChannels)
		}
		delete(wantChannels, req.Channel)
	}
	if len(wantChannels) != 0 {
		t.Fatalf("missing subscribe frames for %v", wantChannels)
	}

	tickerFrame := `{"channel":"ticker:0","last_updated_at":1798568044794792,"nonce":555,"ticker":{"s":"ETH","a":{"price":"1532.01","size":"130.4483"},"b":{"price":"1531.58","size":"130.5839"},"last_updated_at":1798568044794792},"timestamp":1798568045131,"type":"subscribed/ticker"}`
	v.write(t, 0, tickerFrame)
	tickers := waitEvents[*TickerEvent](t, col, 1, 2*time.Second, "ticker events")
	tick := tickers[0]
	if tick.MarketID != 0 || tick.FrameID != 1 || tick.ConnID != 1 || tick.Nonce != 555 {
		t.Fatalf("ticker provenance = %+v, want market 0 frame 1 conn 1 nonce 555", tick)
	}
	if tick.Symbol != "ETH" || tick.Bid.Price != "1531.58" || tick.Bid.Size != "130.5839" ||
		tick.Ask.Price != "1532.01" || tick.Ask.Size != "130.4483" {
		t.Fatalf("ticker payload = %+v", tick)
	}
	if want := time.UnixMicro(1798568044794792); !tick.LastUpdatedAt.Equal(want) {
		t.Fatalf("ticker LastUpdatedAt = %v, want %v", tick.LastUpdatedAt, want)
	}

	tradeFrame := `{"channel":"trade:0","liquidation_trades":[{"trade_id":3,"trade_id_str":"3","tx_hash":"0xliq","type":"liquidation","market_id":0,"market_symbol":"ETH","market_kind":"perps","size":"0.5","price":"2100.0","usd_amount":"1050.0","ask_account_id":28,"bid_account_id":45,"is_maker_ask":true,"block_height":10,"timestamp":1773854156654,"transaction_time":1773854156686065}],"nonce":8630448841,"trades":[{"trade_id":1,"trade_id_str":"1","tx_hash":"0xa","type":"trade","market_id":0,"market_symbol":"ETH","market_kind":"perps","size":"0.1336","price":"2181.83","usd_amount":"291.492488","is_maker_ask":false,"block_height":198321831,"timestamp":1773854156654,"transaction_time":1773854156686065},{"trade_id":2,"trade_id_str":"2","tx_hash":"0xb","type":"trade","market_id":0,"market_symbol":"ETH","market_kind":"perps","size":"0.5","price":"2182.00","usd_amount":"1091.0","is_maker_ask":true,"block_height":198321832,"timestamp":1773854156655,"transaction_time":1773854156687000}],"type":"update/trade"}`
	v.write(t, 0, tradeFrame)
	trades := waitEvents[*TradeEvent](t, col, 3, 2*time.Second, "trade events")
	if trades[0].TradeID != 1 || trades[1].TradeID != 2 || trades[2].TradeID != 3 {
		t.Fatalf("trade ids = [%d %d %d], want [1 2 3]", trades[0].TradeID, trades[1].TradeID, trades[2].TradeID)
	}
	for i, tr := range trades {
		if tr.BatchIndex != i || tr.BatchLen != 3 {
			t.Fatalf("trade %d batch = %d/%d, want %d/3", i, tr.BatchIndex, tr.BatchLen, i)
		}
		if tr.FrameID != 2 || tr.ConnID != 1 || tr.MarketID != 0 {
			t.Fatalf("trade %d provenance = frame %d conn %d market %d, want 2/1/0", i, tr.FrameID, tr.ConnID, tr.MarketID)
		}
	}
	if trades[0].Liquidation || trades[1].Liquidation || !trades[2].Liquidation {
		t.Fatalf("liquidation flags = %v/%v/%v, want false/false/true",
			trades[0].Liquidation, trades[1].Liquidation, trades[2].Liquidation)
	}
	if trades[0].Price != "2181.83" || trades[0].Size != "0.1336" || trades[0].USDAmount != "291.492488" ||
		trades[0].TxHash != "0xa" || trades[0].MarketSymbol != "ETH" || trades[0].Type != "trade" {
		t.Fatalf("trade payload = %+v", trades[0])
	}
	if want := time.UnixMilli(1773854156654); !trades[0].Timestamp.Equal(want) {
		t.Fatalf("trade Timestamp = %v, want %v", trades[0].Timestamp, want)
	}
	if trades[0].TransactionTime != 1773854156686065 {
		t.Fatalf("trade TransactionTime = %d, want 1773854156686065", trades[0].TransactionTime)
	}

	statsFrame := `{"channel":"market_stats:0","market_stats":{"symbol":"ETH","market_id":0,"index_price":"1532.58","mark_price":"1531.79","mid_price":"1531.80","best_ask_price":"1532.01","best_bid_price":"1531.58","open_interest":"40690.929097","open_interest_limit":"72057594037927936.000000","open_interest_usd":"81381.858194","funding_clamp_small":"0.0500","funding_clamp_big":"4.0000","last_trade_price":"1532.28","current_funding_rate":"0.0012","funding_rate":"0.0012","funding_timestamp":1798567200000,"daily_base_token_volume":2110.0436,"daily_quote_token_volume":3295768.846973,"daily_price_low":1528.58,"daily_price_high":1586.23,"daily_price_change":-0.9975964644767787,"base_interest_rate":"0.0100","premium":"-0.0359"},"timestamp":1798568045132,"type":"update/market_stats"}`
	v.write(t, 0, statsFrame)
	stats := waitEvents[*MarketStatsEvent](t, col, 1, 2*time.Second, "market_stats events")
	ms := stats[0]
	if ms.MarketID != 0 || ms.FrameID != 3 || ms.ConnID != 1 || ms.Symbol != "ETH" {
		t.Fatalf("market stats provenance = %+v", ms)
	}
	if ms.IndexPrice != "1532.58" || ms.MarkPrice != "1531.79" || ms.MidPrice != "1531.80" ||
		ms.CurrentFundingRate != "0.0012" || ms.FundingRate != "0.0012" || ms.Premium != "-0.0359" ||
		ms.OpenInterest != "40690.929097" || ms.FundingTimestamp != 1798567200000 {
		t.Fatalf("market stats payload = %+v", ms)
	}
	if ms.DailyBaseTokenVolume != "2110.0436" || ms.DailyQuoteTokenVolume != "3295768.846973" ||
		ms.DailyPriceLow != "1528.58" || ms.DailyPriceHigh != "1586.23" ||
		ms.DailyPriceChange != "-0.9975964644767787" {
		t.Fatalf("market stats daily literals = %+v", ms)
	}
	if want := time.UnixMilli(1798568045132); !ms.Timestamp.Equal(want) {
		t.Fatalf("market stats Timestamp = %v, want %v", ms.Timestamp, want)
	}

	if err := s.UnsubscribeTicker(ctx, 0); err != nil {
		t.Fatalf("UnsubscribeTicker: %v", err)
	}
	waitFor(t, "ticker unsubscribe frame", 2*time.Second, func() bool {
		return len(v.requests(0)) >= 4
	})
	if req := v.requests(0)[3]; req.Type != "unsubscribe" || req.Channel != "ticker/0" {
		t.Fatalf("ticker unsubscribe frame = %+v", req)
	}
	v.write(t, 0, tickerFrame)
	if pollQuiet(80*time.Millisecond, func() bool { return len(collectEvents[*TickerEvent](col)) > 1 }) {
		t.Fatal("ticker event delivered after unsubscribe")
	}

	if err := s.UnsubscribeTrade(ctx, 0); err != nil {
		t.Fatalf("UnsubscribeTrade: %v", err)
	}
	if err := s.UnsubscribeMarketStats(ctx, 0); err != nil {
		t.Fatalf("UnsubscribeMarketStats: %v", err)
	}
	waitFor(t, "remaining unsubscribe frames", 2*time.Second, func() bool {
		return len(v.requests(0)) >= 6
	})
	v.write(t, 0, tradeFrame)
	v.write(t, 0, statsFrame)
	if pollQuiet(80*time.Millisecond, func() bool {
		return len(collectEvents[*TradeEvent](col)) > 3 || len(collectEvents[*MarketStatsEvent](col)) > 1
	}) {
		t.Fatal("events delivered after unsubscribe")
	}
	if err := s.UnsubscribeTrade(ctx, 0); err != nil {
		t.Fatalf("duplicate UnsubscribeTrade: %v", err)
	}

	for _, bad := range []string{"trades/0", "order_book/x", "order_book", "", "order_book/-1", "order_book/01"} {
		err := s.Subscribe(ctx, bad)
		if err == nil || !IsValidation(err) {
			t.Fatalf("Subscribe(%q) error = %v, want *ValidationError", bad, err)
		}
	}
	if got := len(v.requests(0)); got != 6 {
		t.Fatalf("invalid subscribes sent frames: requests = %+v", v.requests(0))
	}
}

func TestStreamReconnectReplaysSubscriptionsAndStampsConnID(t *testing.T) {
	v := newLoopVenue(t)
	s, col := newTestStream(t, v,
		WithReconnectInterval(20*time.Millisecond),
		WithReconnectMaxInterval(100*time.Millisecond),
	)
	ctx := context.Background()
	if err := s.SubscribeOrderBook(ctx, 0); err != nil {
		t.Fatalf("SubscribeOrderBook: %v", err)
	}
	if err := s.SubscribeTicker(ctx, 0); err != nil {
		t.Fatalf("SubscribeTicker: %v", err)
	}
	if err := s.SubscribeTrade(ctx, 0); err != nil {
		t.Fatalf("SubscribeTrade: %v", err)
	}
	var disconnects int32
	var disconnectMu sync.Mutex
	var disconnectErr error
	s.SetOnDisconnect(func(err error) {
		disconnectMu.Lock()
		disconnects++
		disconnectErr = err
		disconnectMu.Unlock()
	})
	var statusMu sync.Mutex
	streamConnects := 0
	s.SetOnStatusChange(func(st ws.ConnectionStatus) {
		if st != ws.StatusConnected {
			return
		}
		statusMu.Lock()
		streamConnects++
		statusMu.Unlock()
	})
	startStream(t, s)

	first := waitSubscribed(t, v, 0, 3)
	wantFirst := []string{"order_book/0", "ticker/0", "trade/0"}
	for i, want := range wantFirst {
		if first[i].Type != "subscribe" || first[i].Channel != want {
			t.Fatalf("connection 1 frame %d = %+v, want subscribe %s", i, first[i], want)
		}
	}

	v.write(t, 0, orderBookSnapshot0)
	snaps := waitEvents[*BookSnapshotEvent](t, col, 1, 2*time.Second, "connection 1 snapshot")
	if snaps[0].ConnID != 1 || snaps[0].FrameID != 1 {
		t.Fatalf("connection 1 snapshot provenance = conn %d frame %d, want 1/1", snaps[0].ConnID, snaps[0].FrameID)
	}
	v.write(t, 0, `{"channel":"ticker:0","last_updated_at":1798568044794792,"nonce":555,"ticker":{"s":"ETH","a":{"price":"1532.01","size":"130.4483"},"b":{"price":"1531.58","size":"130.5839"},"last_updated_at":1798568044794792},"timestamp":1798568045131,"type":"subscribed/ticker"}`)
	tickers := waitEvents[*TickerEvent](t, col, 1, 2*time.Second, "connection 1 ticker")
	if tickers[0].ConnID != 1 || tickers[0].FrameID != 2 {
		t.Fatalf("connection 1 ticker provenance = conn %d frame %d, want 1/2", tickers[0].ConnID, tickers[0].FrameID)
	}

	v.closeGen(0)
	// R22.6: the venue accepts the redial before the client finishes its
	// handshake, so only the stream's own connected notice pins the ConnID stamp.
	waitFor(t, "second connection", 3*time.Second, func() bool {
		statusMu.Lock()
		connects := streamConnects
		statusMu.Unlock()
		return v.numConns() >= 2 && connects >= 2
	})
	if s.ConnID() != 2 {
		t.Fatalf("ConnID after reconnect = %d, want 2", s.ConnID())
	}
	replay := waitSubscribed(t, v, 1, 3)
	for i, want := range wantFirst {
		if replay[i].Type != "subscribe" || replay[i].Channel != want {
			t.Fatalf("replay frame %d on connection 2 = %+v, want subscribe %s", i, replay[i], want)
		}
	}
	disconnectMu.Lock()
	gotDisconnects, gotErr := disconnects, disconnectErr
	disconnectMu.Unlock()
	if gotDisconnects == 0 || gotErr == nil {
		t.Fatalf("onDisconnect = %d calls err=%v, want a drop with its read error", gotDisconnects, gotErr)
	}

	v.write(t, 1, orderBookSnapshot0b)
	snaps = waitEvents[*BookSnapshotEvent](t, col, 2, 2*time.Second, "connection 2 snapshot")
	if snaps[1].ConnID != 2 || snaps[1].FrameID != 3 || snaps[1].Nonce != 200 {
		t.Fatalf("connection 2 snapshot = conn %d frame %d nonce %d, want 2/3/200", snaps[1].ConnID, snaps[1].FrameID, snaps[1].Nonce)
	}
	chained := `{"channel":"order_book:0","last_updated_at":1798568045900000,"offset":13,"order_book":{"code":0,"asks":[],"bids":[{"price":"97.00","size":"1.0"}],"offset":13,"nonce":201,"last_updated_at":1798568045900000,"begin_nonce":200},"timestamp":1798568045901,"type":"update/order_book"}`
	v.write(t, 1, chained)
	updates := waitEvents[*BookUpdateEvent](t, col, 1, 2*time.Second, "connection 2 update")
	if updates[0].ConnID != 2 || updates[0].FrameID != 4 || updates[0].Nonce != 201 {
		t.Fatalf("connection 2 update = conn %d frame %d nonce %d, want 2/4/201", updates[0].ConnID, updates[0].FrameID, updates[0].Nonce)
	}
	book, _ := s.Book(0)
	if !book.Seeded || book.Nonce != 201 {
		t.Fatalf("book after reconnect = %+v, want seeded nonce 201", book)
	}

	st := s.Stats()
	if st.FramesRead != 4 || st.FramesDropped != 0 || st.ConnID != 2 || st.Disconnects == 0 {
		t.Fatalf("Stats after reconnect = %+v, want 4 read, 0 dropped, conn 2, disconnects >= 1", st)
	}
}

func TestStreamFrameDropsAreCountedWithExactFrameIDs(t *testing.T) {
	v := newLoopVenue(t)
	base := connector.New(false, nil)

	var once sync.Once
	entered := make(chan struct{})
	release := make(chan struct{})
	var deliveredMu sync.Mutex
	var delivered []uint64
	base.SetDispatcher(func(ev any) {
		te, ok := ev.(*TickerEvent)
		if !ok {
			return
		}
		once.Do(func() {
			close(entered)
			<-release
		})
		deliveredMu.Lock()
		delivered = append(delivered, te.FrameID)
		deliveredMu.Unlock()
	})

	s := NewStream(base,
		WithStreamURL(v.url),
		WithLogger(discardLogger()),
		WithSubscribePace(0),
		WithEventQueueSize(2),
	)
	var droppedMu sync.Mutex
	var dropped []connector.DroppedFrame
	s.SetOnFrameDropped(func(d connector.DroppedFrame) {
		droppedMu.Lock()
		dropped = append(dropped, d)
		droppedMu.Unlock()
	})
	ctx := context.Background()
	if err := s.SubscribeTicker(ctx, 0); err != nil {
		t.Fatalf("SubscribeTicker: %v", err)
	}
	startStream(t, s)
	waitSubscribed(t, v, 0, 1)

	tickerFrame := func(nonce int) string {
		return `{"channel":"ticker:0","last_updated_at":1798568044794792,"nonce":` + itoa(nonce) +
			`,"ticker":{"s":"ETH","a":{"price":"1532.01","size":"130.4483"},"b":{"price":"1531.58","size":"130.5839"},"last_updated_at":1798568044794792},"timestamp":1798568045131,"type":"update/ticker"}`
	}

	v.write(t, 0, tickerFrame(1))
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("dispatcher never received the first frame")
	}
	v.write(t, 0, tickerFrame(2))
	waitFor(t, "queue depth 1", 2*time.Second, func() bool { return s.Stats().QueueLen == 1 })
	v.write(t, 0, tickerFrame(3))
	waitFor(t, "queue depth 2", 2*time.Second, func() bool { return s.Stats().QueueLen == 2 })
	for i := 4; i <= 6; i++ {
		v.write(t, 0, tickerFrame(i))
	}
	waitFor(t, "six frames read and three dropped", 2*time.Second, func() bool {
		st := s.Stats()
		return st.FramesRead == 6 && st.FramesDropped == 3
	})
	waitFor(t, "three drop hook calls", 2*time.Second, func() bool {
		droppedMu.Lock()
		defer droppedMu.Unlock()
		return len(dropped) == 3
	})

	droppedMu.Lock()
	for i, d := range dropped {
		wantID := uint64(4 + i)
		if d.FrameID != wantID || d.ConnID != 1 || d.Cause != connector.DropQueueFull || d.At.IsZero() {
			t.Fatalf("dropped[%d] = %+v, want frame %d conn 1 cause queue_full", i, d, wantID)
		}
	}
	droppedMu.Unlock()

	st := s.Stats()
	if st.FramesDropped != 3 || st.QueueCap != 2 || st.QueueHighWater != 2 || st.Disconnects != 0 || st.ConnID != 1 {
		t.Fatalf("Stats under queue pressure = %+v, want dropped 3 cap 2 high-water 2 conn 1 no disconnect", st)
	}

	close(release)
	waitFor(t, "three delivered frames", 2*time.Second, func() bool {
		deliveredMu.Lock()
		defer deliveredMu.Unlock()
		return len(delivered) == 3
	})
	deliveredMu.Lock()
	gotIDs := append([]uint64(nil), delivered...)
	deliveredMu.Unlock()
	if len(gotIDs) != 3 || gotIDs[0] != 1 || gotIDs[1] != 2 || gotIDs[2] != 3 {
		t.Fatalf("delivered FrameIDs = %v, want [1 2 3] with 4,5,6 missing", gotIDs)
	}
	st = s.Stats()
	if st.FramesRead != 6 || st.FramesDrained != 0 || st.QueueLen != 0 {
		t.Fatalf("Stats at rest = %+v, want read 6 drained 0 queue 0", st)
	}
	if st.FramesRead != uint64(len(gotIDs))+st.FramesDropped+st.FramesDrained {
		t.Fatalf("accounting does not balance: %+v vs delivered %d", st, len(gotIDs))
	}
}

func TestStreamEndpointReadOnlyAndChannelNames(t *testing.T) {
	s := NewStream(nil, WithReadOnly(true))
	if got, want := s.streamEndpoint(), mainnetStreamURL+"?readonly=true"; got != want {
		t.Fatalf("streamEndpoint = %q, want %q", got, want)
	}
	s = NewStream(nil, WithStreamURL("wss://example.test/stream?x=1"), WithReadOnly(true))
	if got, want := s.streamEndpoint(), "wss://example.test/stream?x=1&readonly=true"; got != want {
		t.Fatalf("streamEndpoint = %q, want %q", got, want)
	}
	s = NewStream(nil, WithStreamURL(testnetStreamURL))
	if got, want := s.streamEndpoint(), "wss://api.testnet.lighter.xyz/stream"; got != want {
		t.Fatalf("streamEndpoint = %q, want %q", got, want)
	}
	if got, want := NewStream(nil, WithNetwork(Testnet)).streamEndpoint(), testnetStreamURL; got != want {
		t.Fatalf("WithNetwork(Testnet) endpoint = %q, want %q", got, want)
	}
	if got, want := NewStream(nil, WithNetwork(Mainnet)).streamEndpoint(), mainnetStreamURL; got != want {
		t.Fatalf("WithNetwork(Mainnet) endpoint = %q, want %q", got, want)
	}
	if err := NewStream(nil, WithNetwork(Network("bogus"))).Start(context.Background()); err == nil {
		t.Fatal("Start with an unknown network returned nil error")
	}
	for _, tc := range []struct {
		got  string
		want string
	}{
		{OrderBookChannel(0), "order_book/0"},
		{TickerChannel(4095), "ticker/4095"},
		{TradeChannel(7), "trade/7"},
		{MarketStatsChannel(4097), "market_stats/4097"},
	} {
		if tc.got != tc.want {
			t.Fatalf("channel name = %q, want %q", tc.got, tc.want)
		}
		id, err := parseChannel(tc.got)
		if err != nil {
			t.Fatalf("parseChannel(%q): %v", tc.got, err)
		}
		if id.kind == "" {
			t.Fatalf("parseChannel(%q) returned an empty kind", tc.got)
		}
	}
	if _, err := parseChannel("order_book/x"); !IsValidation(err) {
		t.Fatalf("parseChannel(order_book/x) err = %v, want validation error", err)
	}
	if _, err := parseChannel("candle/0"); !IsValidation(err) {
		t.Fatalf("parseChannel(candle/0) err = %v, want validation error", err)
	}
}

func TestStreamDispatchesVenueErrorFrame(t *testing.T) {
	v := newLoopVenue(t)
	s, col := newTestStream(t, v)
	if err := s.SubscribeOrderBook(context.Background(), 999999); err != nil {
		t.Fatalf("SubscribeOrderBook: %v", err)
	}
	startStream(t, s)
	waitSubscribed(t, v, 0, 1)
	v.write(t, 0, `{"error":{"code":30005,"message":"Invalid Channel:  (marketId)"}}`)
	errs := waitEvents[*StreamErrorEvent](t, col, 1, 2*time.Second, "venue error events")
	ev := errs[0]
	if ev.Code != 30005 || ev.Message != "Invalid Channel:  (marketId)" || ev.FrameID != 1 || ev.ConnID != 1 {
		t.Fatalf("error event = %+v, want code 30005 frame 1 conn 1", ev)
	}
}
