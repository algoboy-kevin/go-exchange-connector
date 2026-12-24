// Package archive reads kline zip files from the Binance public-data archive
// (data.binance.vision): one UTC day's close per row, carried as the exact
// decimal string the venue published.
package archive

import (
	"archive/zip"
	"bytes"
	"cmp"
	"context"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"
)

// Venue is a market's archive path, which is also its directory under data/.
type Venue string

const (
	// FuturesUM is USDⓈ-M futures (data/futures/um).
	FuturesUM Venue = "futures/um"
	// Spot is spot (data/spot).
	Spot Venue = "spot"
)

const (
	baseURL           = "https://data.binance.vision"
	defaultConcurrent = 4
	httpTimeout       = 60 * time.Second
	maxArchiveBytes   = 64 << 20
	maxLineBytes      = 1 << 20
	bodySnippetBytes  = 200
)

var (
	symbolRE   = regexp.MustCompile(`^[A-Z0-9_]{2,30}$`)
	intervalRE = regexp.MustCompile(`^[0-9]+[mhdwM]$`)
)

// Period is one calendar month, or one calendar day when Day is set.
type Period struct {
	Year  int
	Month time.Month
	Day   int
}

// String is the period as the archive writes it in a file name: 2025-01 for a
// month, 2025-01-31 for a day.
func (p Period) String() string {
	if p.Day == 0 {
		return fmt.Sprintf("%04d-%02d", p.Year, p.Month)
	}
	return fmt.Sprintf("%04d-%02d-%02d", p.Year, p.Month, p.Day)
}

func (p Period) isDaily() bool { return p.Day != 0 }

func (p Period) validate() error {
	if p.Year < 2000 || p.Year > 2100 {
		return fmt.Errorf("period %s: year %d is outside 2000..2100", p, p.Year)
	}
	if p.Month < time.January || p.Month > time.December {
		return fmt.Errorf("period %s: month %d is outside 1..12", p, int(p.Month))
	}
	if p.Day == 0 {
		return nil
	}
	if time.Date(p.Year, p.Month, p.Day, 0, 0, 0, 0, time.UTC).Day() != p.Day {
		return fmt.Errorf("period %s: day %d does not exist in that month", p, p.Day)
	}
	return nil
}

// DailyClose is one UTC calendar day's last close, the close string verbatim.
type DailyClose struct {
	Date  string // UTC, YYYY-MM-DD
	Close string // the venue's own decimal string, never reformatted
}

// File is one archive file: the facts of what was published and its daily closes.
type File struct {
	Symbol   string
	Interval string
	Venue    Venue
	Period   Period
	Rows     int  // kline rows read, the header excluded
	Missing  bool // the venue answers 404 for it: a period it never published
	Closes   []DailyClose
}

// Result is every file of one Fetch, ordered by symbol then period.
type Result struct {
	Files []File
}

// Request is one archive walk: every symbol × period at one venue and interval.
type Request struct {
	Venue    Venue
	Interval string
	Symbols  []string
	Periods  []Period
}

func (req Request) validate() error {
	if req.Venue != FuturesUM && req.Venue != Spot {
		return fmt.Errorf("venue %q: want %q or %q", req.Venue, FuturesUM, Spot)
	}
	if !intervalRE.MatchString(req.Interval) {
		return fmt.Errorf("interval %q: want a binance kline interval such as 1d or 5m", req.Interval)
	}
	if len(req.Symbols) == 0 {
		return fmt.Errorf("no symbols")
	}
	for _, s := range req.Symbols {
		if !symbolRE.MatchString(s) {
			return fmt.Errorf("symbol %q: want uppercase letters, digits and underscore", s)
		}
	}
	if len(req.Periods) == 0 {
		return fmt.Errorf("no periods")
	}
	for _, p := range req.Periods {
		if err := p.validate(); err != nil {
			return err
		}
	}
	return nil
}

type fileJob struct {
	symbol   string
	interval string
	venue    Venue
	period   Period
}

func (req Request) jobs() []fileJob {
	symbols := slices.Clone(req.Symbols)
	slices.Sort(symbols)
	symbols = slices.Compact(symbols)

	periods := slices.Clone(req.Periods)
	slices.SortFunc(periods, comparePeriods)
	periods = slices.CompactFunc(periods, func(a, b Period) bool { return a == b })

	jobs := make([]fileJob, 0, len(symbols)*len(periods))
	for _, s := range symbols {
		for _, p := range periods {
			jobs = append(jobs, fileJob{symbol: s, interval: req.Interval, venue: req.Venue, period: p})
		}
	}
	return jobs
}

func comparePeriods(a, b Period) int {
	if a.Year != b.Year {
		return cmp.Compare(a.Year, b.Year)
	}
	if a.Month != b.Month {
		return cmp.Compare(a.Month, b.Month)
	}
	return cmp.Compare(a.Day, b.Day)
}

// Reader fetches archive files over HTTP. The zero value is not usable; New
// applies the defaults.
type Reader struct {
	baseURL     string
	client      *http.Client
	concurrency int
}

// Option configures a Reader built by New.
type Option func(*Reader)

// WithBaseURL replaces the archive host, for a mirror or a test server.
func WithBaseURL(raw string) Option {
	return func(r *Reader) { r.baseURL = strings.TrimSuffix(raw, "/") }
}

// WithHTTPClient replaces the client the reader dials with.
func WithHTTPClient(c *http.Client) Option {
	return func(r *Reader) {
		if c != nil {
			r.client = c
		}
	}
}

// WithConcurrency bounds how many files are in flight at once; values below 1
// keep the default.
func WithConcurrency(n int) Option {
	return func(r *Reader) {
		if n > 0 {
			r.concurrency = n
		}
	}
}

// New returns a Reader with the archive host, a 60s HTTP timeout and four files
// in flight.
func New(opts ...Option) *Reader {
	r := &Reader{
		baseURL:     baseURL,
		client:      &http.Client{Timeout: httpTimeout},
		concurrency: defaultConcurrent,
	}
	for _, opt := range opts {
		opt(r)
	}
	return r
}

var defaultReader = New()

// Fetch walks the request's symbol and period set on the default reader.
func Fetch(ctx context.Context, req Request) (Result, error) { return defaultReader.Fetch(ctx, req) }

// Fetch walks every symbol × period of one venue and interval with bounded
// concurrency, returning one entry per file.
func (r *Reader) Fetch(ctx context.Context, req Request) (Result, error) {
	if err := req.validate(); err != nil {
		return Result{}, fmt.Errorf("archive: %w", err)
	}
	jobs := req.jobs()
	files := make([]File, len(jobs))

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		wg       sync.WaitGroup
		errOnce  sync.Once
		firstErr error
	)
	next := make(chan int)
	for range min(r.concurrency, len(jobs)) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range next {
				if ctx.Err() != nil {
					continue
				}
				f, err := r.fetchFile(ctx, jobs[i])
				if err != nil {
					errOnce.Do(func() {
						firstErr = err
						cancel()
					})
					continue
				}
				files[i] = f
			}
		}()
	}
	for i := range jobs {
		next <- i
	}
	close(next)
	wg.Wait()

	if firstErr != nil {
		return Result{}, firstErr
	}
	if err := ctx.Err(); err != nil {
		return Result{}, fmt.Errorf("archive: %w", err)
	}
	return Result{Files: files}, nil
}

func (r *Reader) fetchFile(ctx context.Context, job fileJob) (File, error) {
	file := File{Symbol: job.symbol, Interval: job.interval, Venue: job.venue, Period: job.period}

	body, status, err := r.get(ctx, r.archiveURL(job))
	if err != nil {
		return File{}, err
	}
	if status == http.StatusNotFound {
		file.Missing = true
		return file, nil
	}

	csv, err := singleCSVMember(body)
	if err != nil {
		return File{}, fmt.Errorf("archive: %s %s: %w", job.symbol, job.period, err)
	}
	defer csv.Close()

	rows, closes, err := readKlines(csv)
	if err != nil {
		return File{}, fmt.Errorf("archive: %s %s: %w", job.symbol, job.period, err)
	}
	file.Rows = rows
	file.Closes = closes
	return file, nil
}

func (r *Reader) archiveURL(job fileJob) string {
	frequency := "monthly"
	if job.period.isDaily() {
		frequency = "daily"
	}
	stem := job.symbol + "-" + job.interval + "-" + job.period.String()
	return strings.Join([]string{
		r.baseURL, "data", string(job.venue), frequency, "klines",
		job.symbol, job.interval, stem + ".zip",
	}, "/")
}

func (r *Reader) get(ctx context.Context, url string) ([]byte, int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, 0, fmt.Errorf("archive: %s: %w", url, err)
	}
	resp, err := r.client.Do(req)
	if err != nil {
		return nil, 0, fmt.Errorf("archive: %s: %w", url, err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxArchiveBytes+1))
	if err != nil {
		return nil, resp.StatusCode, fmt.Errorf("archive: %s: read body: %w", url, err)
	}
	if len(body) > maxArchiveBytes {
		return nil, resp.StatusCode, fmt.Errorf("archive: %s: body exceeds %d bytes", url, maxArchiveBytes)
	}
	if resp.StatusCode == http.StatusNotFound {
		return nil, resp.StatusCode, nil
	}
	if resp.StatusCode != http.StatusOK {
		return nil, resp.StatusCode, fmt.Errorf("archive: %s: %s: %s", url, resp.Status, bodySnippet(body))
	}
	return body, resp.StatusCode, nil
}

func bodySnippet(body []byte) string {
	if len(body) <= bodySnippetBytes {
		return strings.TrimSpace(string(body))
	}
	return strings.TrimSpace(string(body[:bodySnippetBytes])) + "…"
}

func singleCSVMember(body []byte) (io.ReadCloser, error) {
	zr, err := zip.NewReader(bytes.NewReader(body), int64(len(body)))
	if err != nil {
		return nil, fmt.Errorf("zip: %w", err)
	}
	if len(zr.File) != 1 {
		return nil, fmt.Errorf("zip: %d members, want 1", len(zr.File))
	}
	f, err := zr.File[0].Open()
	if err != nil {
		return nil, fmt.Errorf("zip: %s: %w", zr.File[0].Name, err)
	}
	return f, nil
}
