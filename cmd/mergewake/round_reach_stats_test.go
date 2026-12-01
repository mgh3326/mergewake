package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/mgh3326/mergewake/internal/github"
	"github.com/mgh3326/mergewake/internal/pipeline"
)

func TestRoundReachStatsJSON(t *testing.T) {
	dir := t.TempDir()
	configPath := filepath.Join(dir, "config.yaml")
	configBody := "version: 1\nhost: test-host\nstate_dir: " + dir + "\ntoken_env: ROUND_REACH_TEST_TOKEN\nrepos:\n  - name: example/project\n    branch: main\n"
	if err := os.WriteFile(configPath, []byte(configBody), 0o600); err != nil {
		t.Fatal(err)
	}
	repoDir := filepath.Join(dir, "example", "project")
	if err := os.MkdirAll(repoDir, 0o700); err != nil {
		t.Fatal(err)
	}
	decisions := `{"command":"review","value":{"pr":1,"round":1,"pass":1,"seat":"reviewer-a@medium","pr_grade":"B"}}
{"command":"review","value":{"pr":1,"round":2,"pass":2,"seat":"reviewer-b@medium","pr_grade":"B"}}
{"command":"review","value":{"pr":2,"round":1,"pass":1,"seat":"reviewer-b@medium","pr_grade":"C"}}
{"command":"review","value":{"pr":2,"round":5,"pass":3,"seat":"reviewer-c@high","pr_grade":"C"}}
{"command":"review","value":{"pr":3,"round":1,"pass":1,"seat":"reviewer-c@high","pr_grade":"A"}}
{"command":"review","value":{"pr":3,"round":7,"pass":4,"seat":"reviewer-d@high","pr_grade":"A"}}
`
	if err := os.WriteFile(filepath.Join(repoDir, "decisions.jsonl"), []byte(decisions), 0o600); err != nil {
		t.Fatal(err)
	}
	answers := map[int]struct {
		created, body string
		additions     int
	}{
		1: {"2026-11-24T10:00:00Z", "Mergewake-Author-Profile: codex-sol@low\n", 80},
		2: {"2026-11-25T10:00:00Z", "Mergewake-Grade: C\n", 1200},
		3: {"2026-11-30T10:00:00Z", "Mergewake-Author-Profile: codex-astra@high\nMergewake-Grade: A\n", 2500},
	}
	reads := map[int]int{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var n int
		if _, err := fmt.Sscanf(r.URL.Path, "/repos/example/project/pulls/%d", &n); err != nil {
			http.NotFound(w, r)
			return
		}
		reads[n]++
		p, ok := answers[n]
		if !ok {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"number":%d,"created_at":%q,"body":%q,"additions":%d,"merged":false}`, n, p.created, p.body, p.additions)
	}))
	defer server.Close()
	t.Setenv("ROUND_REACH_TEST_TOKEN", "test-token")
	var out, stderr strings.Builder
	err := runRoundReachStatsWithClientFactory(context.Background(), []string{"--config", configPath, "--repo", "example/project", "--json"}, &out, &stderr, func(token string) *github.Client {
		gh := github.New(token)
		gh.BaseURL = server.URL
		gh.HTTP = server.Client()
		return gh
	})
	if err != nil {
		t.Fatal(err)
	}
	want := `[{"week":"2026-11-23","table":"lines","key":"\u003c100","prs":1,"r3":0,"r5":0,"r7":0},{"week":"2026-11-23","table":"lines","key":"1000-1999","prs":1,"r3":1,"r5":1,"r7":0},{"week":"2026-11-23","table":"author_grade","key":"codex-sol@low / B","prs":1,"r3":0,"r5":0,"r7":0},{"week":"2026-11-23","table":"author_grade","key":"unknown / C","prs":1,"r3":1,"r5":1,"r7":0},{"week":"2026-11-23","table":"reviewer","key":"reviewer-a@medium","prs":1,"r3":0,"r5":0,"r7":0},{"week":"2026-11-23","table":"reviewer","key":"reviewer-b@medium","prs":1,"r3":1,"r5":1,"r7":0},{"week":"2026-11-30","table":"lines","key":"2000+","prs":1,"r3":1,"r5":1,"r7":1},{"week":"2026-11-30","table":"author_grade","key":"codex-astra@high / A","prs":1,"r3":1,"r5":1,"r7":1},{"week":"2026-11-30","table":"reviewer","key":"reviewer-c@high","prs":1,"r3":1,"r5":1,"r7":1}]`
	if got := strings.TrimSpace(out.String()); got != want {
		t.Fatalf("JSON output:\n%s\nwant:\n%s", got, want)
	}
	var rows []map[string]any
	if err := json.Unmarshal([]byte(out.String()), &rows); err != nil || len(rows) != 9 {
		t.Fatalf("invalid round-reach JSON: rows=%d err=%v", len(rows), err)
	}
	for n := 1; n <= 3; n++ {
		if reads[n] != 1 {
			t.Errorf("PR %d fetched %d times, want exactly once", n, reads[n])
		}
	}
	out.Reset()
	err = runRoundReachStatsWithClientFactory(context.Background(), []string{"--config", configPath, "--repo", "example/project", "--since", "2026-11-25", "--until", "2026-12-01", "--json"}, &out, &stderr, func(token string) *github.Client {
		gh := github.New(token)
		gh.BaseURL = server.URL
		gh.HTTP = server.Client()
		return gh
	})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(out.String(), `"key":"\u003c100"`) || !strings.Contains(out.String(), `"week":"2026-11-30"`) {
		t.Fatalf("creation-time bounds were not applied:\n%s", out.String())
	}
}

func TestRoundReachStatsTextShares(t *testing.T) {
	rows := []struct {
		Week, Table, Key string
		PRs, R3, R5, R7  int
	}{
		{"2026-11-23", "lines", "<100", 3, 2, 1, 0},
	}
	stats := make([]pipeline.RoundReachStatsRow, len(rows))
	for i, row := range rows {
		stats[i] = pipeline.RoundReachStatsRow{Week: row.Week, Table: row.Table, Key: row.Key, PRs: row.PRs, R3: row.R3, R5: row.R5, R7: row.R7}
	}
	var out strings.Builder
	if err := printRoundReachStats(stats, false, &out); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"Week of 2026-11-23", "<100", "2 (66.7%)", "1 (33.3%)", "0 (0.0%)"} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("text output missing %q:\n%s", want, out.String())
		}
	}
}

func TestRoundReachInvalidDateUsesOwnUsage(t *testing.T) {
	var out, stderr strings.Builder
	err := runRoundReachStatsWithClientFactory(context.Background(), []string{"--since", "not-a-date"}, &out, &stderr, nil)
	if err == nil || !strings.Contains(err.Error(), roundReachStatsUsage) || strings.Contains(err.Error(), roundRuleStatsUsage) {
		t.Fatalf("error=%v, want round-reach-stats usage", err)
	}
}
