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
