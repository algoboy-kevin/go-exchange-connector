package archive

import (
	"bufio"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/algoboy-kevin/go-exchange-connector/pkg/binance/spot"
)

// Every archive file, spot and futures UM alike, is 12 columns: close is column
// 5, count column 9, ignore column 12 — the last column is never the count.
const (
	klineColumns  = 12
	openTimeIndex = 0
	closeIndex    = 4
	countIndex    = 8
)

const dateLayout = "2006-01-02"

func readKlines(csv io.Reader) (int, []DailyClose, error) {
	type lastBar struct {
		openMicros int64
		close      string
	}
	lastByDate := map[string]lastBar{}
	rows := 0
	lineNo := 0

	scanner := bufio.NewScanner(csv)
	scanner.Buffer(make([]byte, 0, 64<<10), maxLineBytes)
	for scanner.Scan() {
		lineNo++
		line := strings.TrimSuffix(strings.TrimPrefix(scanner.Text(), "\ufeff"), "\r")
		if line == "" {
			continue
		}
		fields := strings.Split(line, ",")
		if !isDigits(fields[openTimeIndex]) {
			continue
		}
		if len(fields) != klineColumns {
			return 0, nil, fmt.Errorf("line %d: %d columns, want %d", lineNo, len(fields), klineColumns)
		}
		openMicros, err := openTimeMicros(fields[openTimeIndex])
		if err != nil {
			return 0, nil, fmt.Errorf("line %d: %w", lineNo, err)
		}
		if _, err := strconv.ParseUint(fields[countIndex], 10, 64); err != nil {
			return 0, nil, fmt.Errorf("line %d: count %q is not an integer", lineNo, fields[countIndex])
		}
		closeField := fields[closeIndex]
		if !spot.ValidDecimal(closeField) {
			return 0, nil, fmt.Errorf("line %d: close %q is not a plain decimal", lineNo, closeField)
		}
		rows++

		date := time.UnixMicro(openMicros).UTC().Format(dateLayout)
		if prev, ok := lastByDate[date]; !ok || openMicros > prev.openMicros {
			lastByDate[date] = lastBar{openMicros: openMicros, close: closeField}
		}
	}
	if err := scanner.Err(); err != nil {
		return 0, nil, fmt.Errorf("read: %w", err)
	}

	dates := make([]string, 0, len(lastByDate))
	for date := range lastByDate {
		dates = append(dates, date)
	}
	slices.Sort(dates)

	closes := make([]DailyClose, len(dates))
	for i, date := range dates {
		closes[i] = DailyClose{Date: date, Close: lastByDate[date].close}
	}
	return rows, closes, nil
}

// openTimeMicros reads the unit from the magnitude: spot switched open_time to
// microseconds in 2025-01 while futures stayed on milliseconds, so no venue or
// interval constant can decide it.
func openTimeMicros(field string) (int64, error) {
	switch len(field) {
	case 13:
		ms, err := strconv.ParseInt(field, 10, 64)
		if err != nil {
			return 0, fmt.Errorf("open_time %q: %w", field, err)
		}
		return ms * 1000, nil
	case 16:
		us, err := strconv.ParseInt(field, 10, 64)
		if err != nil {
			return 0, fmt.Errorf("open_time %q: %w", field, err)
		}
		return us, nil
	}
	return 0, fmt.Errorf("open_time %q: %d digits, want 13 (ms) or 16 (us)", field, len(field))
}

func isDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := range len(s) {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}
