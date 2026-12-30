package lighteradapter

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestReadmeIntegratedTableCarriesTheLighterRow(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "..", "README.md"))
	if err != nil {
		t.Fatalf("README.md: %v", err)
	}
	var row string
	inTable := false
	started := false
	for _, line := range strings.Split(string(raw), "\n") {
		if strings.TrimSpace(line) == "## Integrated" {
			inTable = true
			continue
		}
		if !inTable {
			continue
		}
		if !strings.HasPrefix(line, "|") {
			if started {
				break
			}
			continue
		}
		started = true
		if strings.HasPrefix(line, "| **Lighter**") {
			row = line
			break
		}
	}
	if row == "" {
		t.Fatal("README Integrated table has no Lighter row")
	}
	for _, want := range []string{"pkg/lighter", "pkg/lighter/exchange", "pkg/contract/lighteradapter"} {
		if !strings.Contains(row, want) {
			t.Errorf("Lighter row %q does not name %s", row, want)
		}
	}
}

func integratedTableRows(t *testing.T) map[string][]string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "..", "..", "README.md"))
	if err != nil {
		t.Fatalf("README.md: %v", err)
	}
	rows := map[string][]string{}
	inTable, started := false, false
	for _, line := range strings.Split(string(raw), "\n") {
		if strings.TrimSpace(line) == "## Integrated" {
			inTable = true
			continue
		}
		if !inTable {
			continue
		}
		if !strings.HasPrefix(line, "|") {
			if started {
				break
			}
			continue
		}
		started = true
		cells := strings.Split(strings.Trim(strings.TrimSpace(line), "|"), "|")
		if len(cells) < 2 {
			continue
		}
		name := strings.Trim(strings.TrimSpace(cells[0]), "*")
		rows[name] = cells
	}
	return rows
}

func TestReadmeIntegratedTableStatesTheAccountTierPerVenue(t *testing.T) {
	rows := integratedTableRows(t)
	header, ok := rows["Venue"]
	if !ok {
		t.Fatal("README Integrated table has no header row")
	}
	tierColumn := -1
	for i, cell := range header {
		if strings.TrimSpace(cell) == "Account tier" {
			tierColumn = i
		}
	}
	if tierColumn < 0 {
		t.Fatalf("README Integrated table has no Account tier column: %v", header)
	}
	for _, venue := range []string{"Hyperliquid", "Binance USDⓈ-M futures", "Binance spot", "Aster perps"} {
		cells, ok := rows[venue]
		if !ok {
			t.Fatalf("README Integrated table has no %s row", venue)
		}
		if len(cells) <= tierColumn {
			t.Fatalf("%s row has no Account tier cell: %v", venue, cells)
		}
		if got := strings.TrimSpace(cells[tierColumn]); got != "standard" {
			t.Errorf("%s Account tier = %q, want standard", venue, got)
		}
	}
	lighterCells := rows["Lighter"]
	if len(lighterCells) <= tierColumn {
		t.Fatalf("Lighter row has no Account tier cell: %v", lighterCells)
	}
	lighterTier := strings.TrimSpace(lighterCells[tierColumn])
	for _, want := range []string{"standard/plus/advanced/builder", "accountLimits"} {
		if !strings.Contains(lighterTier, want) {
			t.Errorf("Lighter Account tier %q does not name %s", lighterTier, want)
		}
	}
	if _, ok := rows["Polymarket"]; !ok {
		t.Fatal("README Integrated table has no Polymarket row")
	}
}
