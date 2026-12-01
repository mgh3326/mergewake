package main

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The fixture spans two ISO weeks (Monday 2026-11-23 and Monday 2026-11-30)
// and carries every audited ladder command, a notify failure that is not a
// call, an unknown ladder-foo row, a row before --since, a non-ladder row and
// one malformed line.
const roundRuleStatsFixture = `{"time":"2026-11-16T10:00:00Z","command":"ladder-escalated","value":{"pr":8,"round":5}}
{"time":"2026-11-23T10:00:00Z","command":"ladder-escalated","value":{"pr":1,"round":5,"rc":0}}
{"time":"2026-11-24T10:00:00Z","command":"ladder-pane-busy-retry","value":{"pr":1,"round":5,"rc":2,"code":"pane_busy","calls":1}}
{"time":"2026-11-25T10:00:00Z","command":"ladder-intact","value":{"pr":2,"round":5,"rc":2,"code":""}}
{"time":"2026-11-26T10:00:00Z","command":"ladder-pending","value":{"pr":2,"round":5}}
{"time":"2026-11-29T23:59:00Z","command":"ladder-ended-no-successor","value":{"pr":3,"round":5}}
{"time":"2026-11-29T23:59:30Z","command":"review","value":{"pr":5}}
{not json
{"time":"2026-11-30T00:00:00Z","command":"escalate-author-error","value":{"pr":3,"round":5,"error":"boom"}}
{"time":"2026-11-30T01:00:00Z","command":"ladder-refusal-notify-failed","value":{"pr":9,"round":5}}
{"time":"2026-11-30T02:00:00Z","command":"ladder-foo","value":{"pr":4,"round":5}}
`

const roundRuleStatsWant = `[{"repo":"test/repo","week":"2026-11-23","calls":5,"landed":1,"pending":1,"refused":2,"refused_by_code":{"pane_busy":1,"unknown":1},"ended":1,"errors":0,"prs":3,"other":0},{"repo":"test/repo","week":"2026-11-30","calls":2,"landed":0,"pending":0,"refused":0,"refused_by_code":{},"ended":0,"errors":1,"prs":2,"other":1}]`

func TestRoundRuleStatsJSONPerWeek(t *testing.T) {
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
	args := []string{"round-rule-stats", "--config", cfg, "--repo", "test/repo", "--since", "2026-11-23", "--json"}
	if err := run(context.Background(), args, &out, &stderr); err != nil {
		t.Fatal(err)
	}
	if got := strings.TrimSpace(out.String()); got != roundRuleStatsWant {
		t.Fatalf("stdout:\n%s\nwant:\n%s", got, roundRuleStatsWant)
	}
	if got := strings.TrimSpace(stderr.String()); got != "skipped 1 malformed line(s)" {
		t.Fatalf("stderr = %q", got)
	}
}

func TestRoundRuleStatsTextTable(t *testing.T) {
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
	if err := run(context.Background(), []string{"round-rule-stats", "--config", cfg}, &out, &stderr); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"2026-11-23", "2026-11-30", "pane_busy=1 unknown=1", "skipped: 1 malformed line(s)",
	} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("text output lacks %q:\n%s", want, out.String())
		}
	}
}

func TestRoundRuleStatsInstantBounds(t *testing.T) {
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
	rows := "{\"time\":\"2026-11-30T05:56:00Z\",\"command\":\"ladder-pending\",\"value\":{\"pr\":1}}\n" +
		"{\"time\":\"2026-11-30T05:58:00Z\",\"command\":\"ladder-pending\",\"value\":{\"pr\":2}}\n"
	if err := os.WriteFile(filepath.Join(repoDir, "decisions.jsonl"), []byte(rows), 0o600); err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name string
		args []string
	}{
		{"upper bound", []string{"--until", "2026-11-30T05:57:00Z"}},
		{"lower bound", []string{"--since", "2026-11-30T05:57:00Z"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			args := []string{"round-rule-stats", "--config", cfg, "--repo", "test/repo"}
			args = append(args, tt.args...)
			args = append(args, "--json")
			var out, stderr bytes.Buffer
			if err := run(context.Background(), args, &out, &stderr); err != nil {
				t.Fatal(err)
			}
			if got, want := strings.TrimSpace(out.String()), `[{"repo":"test/repo","week":"2026-11-30","calls":1,"landed":0,"pending":1,"refused":0,"refused_by_code":{},"ended":0,"errors":0,"prs":1,"other":0}]`; got != want {
				t.Fatalf("stdout = %s, want %s", got, want)
			}
		})
	}
}

func TestRoundRuleStatsUntilMustBeAfterSince(t *testing.T) {
	var out, stderr bytes.Buffer
	err := run(context.Background(), []string{"round-rule-stats", "--since", "2026-11-30T05:57:00Z", "--until", "2026-11-30T05:57:00Z"}, &out, &stderr)
	if err == nil || !strings.Contains(err.Error(), "--until must be after --since") {
		t.Fatalf("error = %v, want --until after --since usage error", err)
	}
}
