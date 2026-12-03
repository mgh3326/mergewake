package main

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// An explicit --until 0001-01-01 is a bound, not an omitted flag: it excludes
// every row, and it takes part in the --since range check.
func TestRoundRuleStatsExplicitZeroUntilIsABound(t *testing.T) {
	dir := t.TempDir()
	cfg := filepath.Join(dir, "config.yaml")
	body := "version: 1\nhost: test-host\nstate_dir: " + dir + "\nrepos:\n  - name: test/repo\n    branch: main\n"
	if err := os.WriteFile(cfg, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	repoDir := filepath.Join(dir, "test", "repo")
	if err := os.MkdirAll(repoDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repoDir, "decisions.jsonl"), []byte(roundRuleStatsFixture), 0o600); err != nil {
		t.Fatal(err)
	}

	var out, stderr bytes.Buffer
	args := []string{"round-rule-stats", "--config", cfg, "--repo", "test/repo", "--until", "0001-01-01", "--json"}
	if err := run(context.Background(), args, &out, &stderr); err != nil {
		t.Fatal(err)
	}
	if got := strings.TrimSpace(out.String()); got != "[]" {
		t.Fatalf("rows before --until 0001-01-01 = %s, want none", got)
	}

	out.Reset()
	stderr.Reset()
	args = []string{"round-rule-stats", "--config", cfg, "--repo", "test/repo", "--since", "2026-11-23", "--until", "0001-01-01T00:00:00Z"}
	err := run(context.Background(), args, &out, &stderr)
	if err == nil || !strings.Contains(err.Error(), "--until must be after --since") {
		t.Fatalf("error = %v, want --until after --since usage error for a zero --until", err)
	}
}
