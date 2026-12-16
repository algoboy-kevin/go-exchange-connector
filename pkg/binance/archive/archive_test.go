package archive

import (
	"archive/zip"
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

const noSuchKeyBody = `<?xml version="1.0" encoding="UTF-8"?><Error><Code>NoSuchKey</Code>` +
	`<Message>The specified key does not exist.</Message></Error>`

// fixtureServer serves the committed archive files by base name and answers
// every other path the way the venue does: 404 with an S3 NoSuchKey body.
func fixtureServer(t *testing.T) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := os.ReadFile(filepath.Join("testdata", path.Base(r.URL.Path)))
		if err != nil {
			w.WriteHeader(http.StatusNotFound)
			fmt.Fprint(w, noSuchKeyBody)
			return
		}
		w.Write(body)
	}))
	t.Cleanup(srv.Close)
	return srv
}

func fetchFrom(t *testing.T, srv *httptest.Server, req Request, opts ...Option) Result {
	t.Helper()
	opts = append(opts, WithBaseURL(srv.URL))
	res, err := New(opts...).Fetch(context.Background(), req)
	if err != nil {
		t.Fatalf("Fetch(%+v): %v", req, err)
	}
	return res
}

func onlyFile(t *testing.T, res Result) File {
	t.Helper()
	if len(res.Files) != 1 {
		t.Fatalf("Fetch returned %d files, want 1", len(res.Files))
	}
	return res.Files[0]
}

func assertContiguousUTCThrough(t *testing.T, closes []DailyClose, span string) {
	t.Helper()
	if len(closes) == 0 {
		t.Fatal("no closes")
	}
	for i := 1; i < len(closes); i++ {
		prev, err := time.Parse(dateLayout, closes[i-1].Date)
		if err != nil {
			t.Fatalf("date %q: %v", closes[i-1].Date, err)
		}
		if want := prev.AddDate(0, 0, 1).Format(dateLayout); closes[i].Date != want {
			t.Fatalf("close %d has date %q, want %q (one row per calendar day)", i, closes[i].Date, want)
		}
	}
	first, _ := time.Parse(dateLayout, closes[0].Date)
	last, _ := time.Parse(dateLayout, closes[len(closes)-1].Date)
	if got := int(last.Sub(first).Hours()/24) + 1; got != len(closes) {
		t.Fatalf("%d closes span %d days, want %s", len(closes), got, span)
	}
}

func zipOf(t *testing.T, member string, lines []string) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	w, err := zw.Create(member)
	if err != nil {
		t.Fatalf("zip create: %v", err)
	}
	if _, err := w.Write([]byte(strings.Join(lines, "\n") + "\n")); err != nil {
		t.Fatalf("zip write: %v", err)
	}
	if err := zw.Close(); err != nil {
		t.Fatalf("zip close: %v", err)
	}
	return buf.Bytes()
}

func fixtureLines(t *testing.T, name string) []string {
	t.Helper()
	zr, err := zip.OpenReader(filepath.Join("testdata", name))
	if err != nil {
		t.Fatalf("open fixture %s: %v", name, err)
	}
	defer zr.Close()
	if len(zr.File) != 1 {
		t.Fatalf("fixture %s: %d members, want 1", name, len(zr.File))
	}
	rc, err := zr.File[0].Open()
	if err != nil {
		t.Fatalf("fixture %s: %v", name, err)
	}
	defer rc.Close()
	var buf bytes.Buffer
	if _, err := buf.ReadFrom(rc); err != nil {
		t.Fatalf("fixture %s: %v", name, err)
	}
	return strings.Split(strings.TrimRight(buf.String(), "\n"), "\n")
}

func TestArchiveFileYieldsOneClosePerCalendarDay(t *testing.T) {
	srv := fixtureServer(t)
	cases := []struct {
		name  string
		req   Request
		rows  int
		first DailyClose
		last  DailyClose
	}{
		{
			name: "futures um month published before the header era",
			req: Request{Venue: FuturesUM, Interval: "1d", Symbols: []string{"BTCUSDT"},
				Periods: []Period{{2021, time.December, 0}}},
			rows:  31,
			first: DailyClose{"2021-12-01", "57209.29"},
			last:  DailyClose{"2021-12-31", "46210.56"},
		},
		{
			name: "futures um month published with a header row",
			req: Request{Venue: FuturesUM, Interval: "1d", Symbols: []string{"BTCUSDT"},
				Periods: []Period{{2022, time.January, 0}}},
			rows:  31,
			first: DailyClose{"2022-01-01", "47704.35"},
			last:  DailyClose{"2022-01-31", "38439.04"},
		},
		{
			name: "spot month on millisecond open times",
			req: Request{Venue: Spot, Interval: "1d", Symbols: []string{"BTCUSDT"},
				Periods: []Period{{2024, time.December, 0}}},
			rows:  31,
			first: DailyClose{"2024-12-01", "97185.18000000"},
			last:  DailyClose{"2024-12-31", "93576.00000000"},
		},
		{
			name: "spot month on microsecond open times",
			req: Request{Venue: Spot, Interval: "1d", Symbols: []string{"BTCUSDT"},
				Periods: []Period{{2025, time.January, 0}}},
			rows:  31,
			first: DailyClose{"2025-01-01", "94591.79000000"},
			last:  DailyClose{"2025-01-31", "102429.56000000"},
		},
		{
			name: "spot month of six bars a day",
			req: Request{Venue: Spot, Interval: "4h", Symbols: []string{"BTCUSDT"},
				Periods: []Period{{2025, time.January, 0}}},
			rows:  186,
			first: DailyClose{"2025-01-01", "94591.79000000"},
			last:  DailyClose{"2025-01-31", "102429.56000000"},
		},
		{
			name: "futures um single daily file",
			req: Request{Venue: FuturesUM, Interval: "1d", Symbols: []string{"BTCUSDT"},
				Periods: []Period{{2026, time.December, 15}}},
			rows:  1,
			first: DailyClose{"2026-12-15", "44281.30"},
			last:  DailyClose{"2026-12-15", "44281.30"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			file := onlyFile(t, fetchFrom(t, srv, tc.req))
			if file.Missing {
				t.Fatalf("file reported missing")
			}
			if file.Rows != tc.rows {
				t.Errorf("Rows = %d, want %d", file.Rows, tc.rows)
			}
			if got := file.Closes[0]; got != tc.first {
				t.Errorf("first close = %+v, want %+v", got, tc.first)
			}
			if got := file.Closes[len(file.Closes)-1]; got != tc.last {
				t.Errorf("last close = %+v, want %+v", got, tc.last)
			}
			assertContiguousUTCThrough(t, file.Closes, tc.name)
		})
	}
}

func TestDailyClosesAreTheVenuesExactDecimalStrings(t *testing.T) {
	srv := fixtureServer(t)
	res := fetchFrom(t, srv, Request{Venue: Spot, Interval: "1d", Symbols: []string{"BTCUSDT"},
		Periods: []Period{{2024, time.December, 0}}})
	file := onlyFile(t, res)
	for _, c := range file.Closes {
		if !strings.Contains(c.Close, ".") {
			t.Fatalf("close %q of %s lost its decimal scale", c.Close, c.Date)
		}
		if strings.HasSuffix(c.Close, ".0") || len(c.Close)-strings.IndexByte(c.Close, '.')-1 != 8 {
			t.Fatalf("close %q of %s is not the spot 8-digit string", c.Close, c.Date)
		}
	}
	if got := file.Closes[len(file.Closes)-1].Close; got != "93576.00000000" {
		t.Fatalf("last close = %q, want the trailing zeros the venue published", got)
	}
}

func TestFetchRequestsTheDocumentedArchivePaths(t *testing.T) {
	var mu sync.Mutex
	var paths []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		paths = append(paths, r.URL.Path)
		mu.Unlock()
		body, err := os.ReadFile(filepath.Join("testdata", path.Base(r.URL.Path)))
		if err != nil {
			w.WriteHeader(http.StatusNotFound)
			fmt.Fprint(w, noSuchKeyBody)
			return
		}
		w.Write(body)
	}))
	defer srv.Close()

	cases := []struct {
		req  Request
		want string
	}{
		{
			Request{Venue: FuturesUM, Interval: "1d", Symbols: []string{"BTCUSDT"},
				Periods: []Period{{2021, time.December, 0}}},
			"/data/futures/um/monthly/klines/BTCUSDT/1d/BTCUSDT-1d-2021-12.zip",
		},
		{
			Request{Venue: Spot, Interval: "5m", Symbols: []string{"BTCUSDT"},
				Periods: []Period{{2025, time.January, 0}}},
			"/data/spot/monthly/klines/BTCUSDT/5m/BTCUSDT-5m-2025-01.zip",
		},
		{
			Request{Venue: FuturesUM, Interval: "1d", Symbols: []string{"BTCUSDT"},
				Periods: []Period{{2026, time.December, 15}}},
			"/data/futures/um/daily/klines/BTCUSDT/1d/BTCUSDT-1d-2026-12-15.zip",
		},
	}
	for _, tc := range cases {
		fetchFrom(t, srv, tc.req)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(paths) != len(cases) {
		t.Fatalf("%d requests, want %d: %v", len(paths), len(cases), paths)
	}
	for i, tc := range cases {
		if paths[i] != tc.want {
			t.Errorf("request %d = %q, want %q", i, paths[i], tc.want)
		}
	}
}

func TestUnpublishedPeriodIsMissingNotAnError(t *testing.T) {
	srv := fixtureServer(t)
	res := fetchFrom(t, srv, Request{Venue: FuturesUM, Interval: "1d",
		Symbols: []string{"BTCUSDT", "NOSUCHSYMBOL"}, Periods: []Period{{2021, time.December, 0}}})

	if len(res.Files) != 2 {
		t.Fatalf("%d files, want 2", len(res.Files))
	}
	published, absent := res.Files[0], res.Files[1]
	if published.Symbol != "BTCUSDT" || published.Missing || published.Rows != 31 {
		t.Errorf("published file = %+v, want 31 rows and not missing", published)
	}
	if absent.Symbol != "NOSUCHSYMBOL" {
		t.Fatalf("second file is %q, want the symbol with no archive", absent.Symbol)
	}
	if !absent.Missing {
		t.Errorf("a 404 answer was not reported as Missing: %+v", absent)
	}
	if absent.Rows != 0 || len(absent.Closes) != 0 {
		t.Errorf("missing file carries rows %d and %d closes, want none", absent.Rows, len(absent.Closes))
	}
}

func TestPublishedEmptyFileIsNotEmptyMissing(t *testing.T) {
	header := "open_time,open,high,low,close,volume,close_time,quote_volume,count,taker_buy_volume,taker_buy_quote_volume,ignore"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write(zipOf(t, "BTCUSDT-1d-2021-12.csv", []string{header}))
	}))
	defer srv.Close()

	file := onlyFile(t, fetchFrom(t, srv, Request{Venue: FuturesUM, Interval: "1d",
		Symbols: []string{"BTCUSDT"}, Periods: []Period{{2021, time.December, 0}}}))
	if file.Missing {
		t.Fatalf("a published file with no rows was reported as missing")
	}
	if file.Rows != 0 || len(file.Closes) != 0 {
		t.Fatalf("Rows = %d, Closes = %d, want 0 and 0", file.Rows, len(file.Closes))
	}
}

func TestTransportFailureIsAnErrorNotAMissingPeriod(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "upstream exploded", http.StatusInternalServerError)
	}))
	defer srv.Close()

	_, err := New(WithBaseURL(srv.URL)).Fetch(context.Background(), Request{Venue: FuturesUM,
		Interval: "1d", Symbols: []string{"BTCUSDT"}, Periods: []Period{{2021, time.December, 0}}})
	if err == nil {
		t.Fatal("a 500 answer returned no error")
	}
	if !strings.Contains(err.Error(), "500") {
		t.Fatalf("error %q does not name the status", err)
	}
}

func TestFetchWalksSymbolPeriodSetWithBoundedConcurrency(t *testing.T) {
	const bound = 3
	probe := &concurrencyProbe{bound: bound, release: make(chan struct{})}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		probe.enter()
		probe.wait()
		body, err := os.ReadFile(filepath.Join("testdata", "BTCUSDT-1d-2021-12.zip"))
		if err != nil {
			t.Errorf("read fixture: %v", err)
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.Write(body)
		probe.leave()
	}))
	defer srv.Close()
	t.Cleanup(probe.releaseAll)

	symbols := []string{"BTCUSDT", "ETHUSDT", "SOLUSDT"}
	periods := []Period{{2021, time.December, 0}, {2022, time.January, 0}}
	res := fetchFrom(t, srv, Request{Venue: FuturesUM, Interval: "1d", Symbols: symbols, Periods: periods},
		WithConcurrency(bound))

	if len(res.Files) != 6 {
		t.Fatalf("%d files, want 6", len(res.Files))
	}
	order := []struct {
		symbol string
		period Period
	}{
		{"BTCUSDT", periods[0]}, {"BTCUSDT", periods[1]},
		{"ETHUSDT", periods[0]}, {"ETHUSDT", periods[1]},
		{"SOLUSDT", periods[0]}, {"SOLUSDT", periods[1]},
	}
	for i, want := range order {
		got := res.Files[i]
		if got.Symbol != want.symbol || got.Period != want.period {
			t.Errorf("file %d = %s %s, want %s %s", i, got.Symbol, got.Period, want.symbol, want.period)
		}
		if got.Interval != "1d" || got.Venue != FuturesUM {
			t.Errorf("file %d carries interval %q venue %q", i, got.Interval, got.Venue)
		}
		if got.Rows != 31 || len(got.Closes) != 31 {
			t.Errorf("file %d reports %d rows and %d closes, want 31 and 31", i, got.Rows, len(got.Closes))
		}
	}
	if got := probe.peak(); got != bound {
		t.Errorf("peak files in flight = %d, want exactly the bound %d", got, bound)
	}
	if got := probe.requests(); got != 6 {
		t.Errorf("%d requests, want 6", got)
	}
}

func TestFetchRejectsRequestsItCannotName(t *testing.T) {
	cases := []struct {
		name string
		req  Request
	}{
		{"unknown venue", Request{Venue: "futures", Interval: "1d", Symbols: []string{"BTCUSDT"},
			Periods: []Period{{2021, time.December, 0}}}},
		{"interval with a slash", Request{Venue: Spot, Interval: "1d/..", Symbols: []string{"BTCUSDT"},
			Periods: []Period{{2021, time.December, 0}}}},
		{"symbol with a slash", Request{Venue: Spot, Interval: "1d", Symbols: []string{"BTCUSDT/.."},
			Periods: []Period{{2021, time.December, 0}}}},
		{"lowercase symbol", Request{Venue: Spot, Interval: "1d", Symbols: []string{"btcusdt"},
			Periods: []Period{{2021, time.December, 0}}}},
		{"no symbols", Request{Venue: Spot, Interval: "1d", Periods: []Period{{2021, time.December, 0}}}},
		{"no periods", Request{Venue: Spot, Interval: "1d", Symbols: []string{"BTCUSDT"}}},
		{"month 13", Request{Venue: Spot, Interval: "1d", Symbols: []string{"BTCUSDT"},
			Periods: []Period{{2021, 13, 0}}}},
		{"february 30", Request{Venue: Spot, Interval: "1d", Symbols: []string{"BTCUSDT"},
			Periods: []Period{{2021, time.February, 30}}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := New().Fetch(context.Background(), tc.req); err == nil {
				t.Fatalf("Fetch(%+v) returned no error", tc.req)
			}
		})
	}
}

func TestCancelledFetchReturnsTheContextError(t *testing.T) {
	requestSeen := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		once.Do(func() { close(requestSeen) })
		<-release
		w.Write(zipOf(t, "BTCUSDT-1d-2021-12.csv",
			[]string{"1638316800000,56978.06,59100.00,56500.00,57209.29,273959.104,1638403199999,15768296334.55757,3149322,134469.846,7739580278.53539,0"}))
	}))
	defer srv.Close()

	ctx, cancel := context.WithCancel(context.Background())
	errs := make(chan error, 1)
	go func() {
		_, err := New(WithBaseURL(srv.URL)).Fetch(ctx, Request{Venue: FuturesUM, Interval: "1d",
			Symbols: []string{"BTCUSDT"}, Periods: []Period{{2021, time.December, 0}}})
		errs <- err
	}()
	<-requestSeen
	cancel()
	close(release)

	select {
	case err := <-errs:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Fetch returned %v, want a context.Canceled error", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Fetch did not return after the context was cancelled")
	}
}

type concurrencyProbe struct {
	bound     int
	release   chan struct{}
	closeOnce sync.Once

	mu       sync.Mutex
	inFlight int
	peakSeen int
	total    int
}

func (p *concurrencyProbe) enter() {
	p.mu.Lock()
	p.total++
	p.inFlight++
	if p.inFlight > p.peakSeen {
		p.peakSeen = p.inFlight
	}
	if p.inFlight >= p.bound {
		p.closeOnce.Do(func() { close(p.release) })
	}
	p.mu.Unlock()
}

func (p *concurrencyProbe) wait() {
	select {
	case <-p.release:
	case <-time.After(2 * time.Second):
	}
}

func (p *concurrencyProbe) leave() {
	p.mu.Lock()
	p.inFlight--
	p.mu.Unlock()
}

func (p *concurrencyProbe) releaseAll() { p.closeOnce.Do(func() { close(p.release) }) }

func (p *concurrencyProbe) peak() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.peakSeen
}

func (p *concurrencyProbe) requests() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.total
}
