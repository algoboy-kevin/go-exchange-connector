package archive

import (
	"strings"
	"testing"
)

func mutateField(line string, column int, value string) string {
	fields := strings.Split(line, ",")
	fields[column] = value
	return strings.Join(fields, ",")
}

func dropLastField(line string) string {
	fields := strings.Split(line, ",")
	return strings.Join(fields[:len(fields)-1], ",")
}

func readCSV(t *testing.T, lines ...string) (int, []DailyClose, error) {
	t.Helper()
	return readKlines(strings.NewReader(strings.Join(lines, "\n") + "\n"))
}

func firstDataLine(t *testing.T, fixture string) string {
	t.Helper()
	data := fixtureDataLines(t, fixture)
	return data[0]
}

func fixtureDataLines(t *testing.T, fixture string) []string {
	t.Helper()
	var data []string
	for _, line := range fixtureLines(t, fixture) {
		if isDigits(strings.Split(line, ",")[openTimeIndex]) {
			data = append(data, line)
		}
	}
	if len(data) == 0 {
		t.Fatalf("fixture %s has no data row", fixture)
	}
	return data
}

func TestOpenTimeUnitIsDerivedFromEachRowsMagnitude(t *testing.T) {
	millisecondRow := firstDataLine(t, "BTCUSDT-1d-2024-12.zip")
	microsecondRow := firstDataLine(t, "BTCUSDT-1d-2025-01.zip")

	if got := len(strings.Split(millisecondRow, ",")[openTimeIndex]); got != 13 {
		t.Fatalf("the 2024-12 spot row has a %d-digit open_time, want 13 (ms)", got)
	}
	if got := len(strings.Split(microsecondRow, ",")[openTimeIndex]); got != 16 {
		t.Fatalf("the 2025-01 spot row has a %d-digit open_time, want 16 (us)", got)
	}
	if got := len(strings.Split(firstDataLine(t, "BTCUSDT-1d-2022-01.zip"), ",")[openTimeIndex]); got != 13 {
		t.Fatalf("the 2022-01 futures row has a %d-digit open_time, want 13 (ms)", got)
	}

	cases := []struct {
		name  string
		lines []string
		dates []string
	}{
		{"thirteen digits is milliseconds", []string{millisecondRow}, []string{"2024-12-01"}},
		{"sixteen digits is microseconds", []string{microsecondRow}, []string{"2025-01-01"}},
		{"one file, both magnitudes", []string{millisecondRow, microsecondRow},
			[]string{"2024-12-01", "2025-01-01"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rows, closes, err := readCSV(t, tc.lines...)
			if err != nil {
				t.Fatalf("readKlines: %v", err)
			}
			if rows != len(tc.lines) {
				t.Errorf("rows = %d, want %d", rows, len(tc.lines))
			}
			if len(closes) != len(tc.dates) {
				t.Fatalf("%d closes, want %d: %v", len(closes), len(tc.dates), closes)
			}
			for i, date := range tc.dates {
				if closes[i].Date != date {
					t.Errorf("close %d has date %q, want %q", i, closes[i].Date, date)
				}
			}
		})
	}
}

func TestLastBarOfTheDayCarriesTheDaysClose(t *testing.T) {
	fourHour := fixtureLines(t, "BTCUSDT-4h-2025-01.zip")
	rows, closes, err := readKlines(strings.NewReader(strings.Join(fourHour, "\n") + "\n"))
	if err != nil {
		t.Fatalf("readKlines: %v", err)
	}
	if rows != 186 || len(closes) != 31 {
		t.Fatalf("%d rows produced %d closes, want 186 and 31", rows, len(closes))
	}
	lastBarOfFirstDay := fourHour[5]
	if got := strings.Split(lastBarOfFirstDay, ",")[closeIndex]; closes[0].Close != got {
		t.Errorf("2025-01-01 close = %q, want the 20:00 bar's %q", closes[0].Close, got)
	}
}

func TestHeaderIsDetectedPerFileAndColumnsReadByPosition(t *testing.T) {
	cases := []struct {
		fixture     string
		header      bool
		rows        int
		firstClose  string
		firstDayBar int
	}{
		{"BTCUSDT-1d-2021-12.zip", false, 31, "57209.29", 0},
		{"BTCUSDT-1d-2022-01.zip", true, 31, "47704.35", 0},
		{"BTCUSDT-1d-2024-12.zip", false, 31, "97185.18000000", 0},
		{"BTCUSDT-1d-2025-01.zip", false, 31, "94591.79000000", 0},
		{"BTCUSDT-4h-2025-01.zip", false, 186, "94591.79000000", 5},
		{"BTCUSDT-1d-2026-12-15.zip", true, 1, "44281.30", 0},
	}
	for _, tc := range cases {
		t.Run(tc.fixture, func(t *testing.T) {
			lines := fixtureLines(t, tc.fixture)
			hasHeader := !isDigits(strings.Split(lines[0], ",")[openTimeIndex])
			if hasHeader != tc.header {
				t.Fatalf("fixture carries header %v, want %v", hasHeader, tc.header)
			}
			rows, closes, err := readKlines(strings.NewReader(strings.Join(lines, "\n") + "\n"))
			if err != nil {
				t.Fatalf("readKlines: %v", err)
			}
			if rows != tc.rows {
				t.Errorf("rows = %d, want %d (the header is not a row)", rows, tc.rows)
			}

			data := fixtureDataLines(t, tc.fixture)
			fields := strings.Split(data[tc.firstDayBar], ",")
			if len(fields) != 12 {
				t.Fatalf("%d columns, want 12", len(fields))
			}
			if closes[0].Close != fields[closeIndex] {
				t.Errorf("close = %q, want column 5 of the day's last bar %q", closes[0].Close, fields[closeIndex])
			}
			if closes[0].Close != tc.firstClose {
				t.Errorf("close = %q, want %q", closes[0].Close, tc.firstClose)
			}
			if fields[countIndex] == closes[0].Close {
				t.Fatalf("column 9 carries the close: the row layout is shifted")
			}
			for _, c := range closes {
				if c.Close == "" || c.Close == "0" {
					t.Fatalf("close for %s is %q: the reader took a non-close column", c.Date, c.Close)
				}
			}
		})
	}
}

func TestTrailingCountColumnIsRejected(t *testing.T) {
	row := firstDataLine(t, "BTCUSDT-1d-2021-12.zip")
	thirteen := row + ",3149322"
	_, _, err := readCSV(t, thirteen)
	if err == nil {
		t.Fatal("a 13-column row was accepted")
	}
	if !strings.Contains(err.Error(), "13 columns") {
		t.Fatalf("error %q does not name the column count", err)
	}
}

func TestMalformedKlineRowsAreRejected(t *testing.T) {
	row := firstDataLine(t, "BTCUSDT-1d-2021-12.zip")
	cases := []struct {
		name  string
		line  string
		wants string
	}{
		{"eleven columns", dropLastField(row), "columns"},
		{"twelve-digit open time", mutateField(row, openTimeIndex, "163831680000"), "digits"},
		{"close is not a decimal", mutateField(row, closeIndex, "57209.29e0"), "decimal"},
		{"count is not an integer", mutateField(row, countIndex, "3149322.5"), "integer"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := readCSV(t, tc.line)
			if err == nil {
				t.Fatalf("readKlines accepted %q", tc.line)
			}
			if !strings.Contains(err.Error(), tc.wants) {
				t.Fatalf("error %q does not mention %q", err, tc.wants)
			}
		})
	}
}
