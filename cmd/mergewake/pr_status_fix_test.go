package main

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/mergewake/internal/prstatus"
)

// pr-status names a finding whose posted head left the PR by its discussion
// id in the finding line, and marks it in the JSON.
func TestPRStatusCLIShowsFixUnverifiable(t *testing.T) {
	cfg, stateDir := prStatusHost(t)
	snap := prstatus.Snapshot{Repo: "o/r", PR: 7, Head: "aaaaaaa", State: "blocked",
		Reasons:    []string{"blocking_findings:2", "fix_unverifiable:1"},
		ObservedAt: time.Date(2026, 12, 1, 1, 2, 3, 0, time.UTC),
		Findings: []prstatus.Finding{
			{ID: "PRRT_gone", Location: "a.go:3", Blocking: true, FixUnverifiable: true, URL: "https://github.com/o/r/pull/7#discussion_r4242"},
			{ID: "PRRT_kept", Location: "b.go:5", Blocking: true, URL: "https://github.com/o/r/pull/7#discussion_r4243"},
		}}
	if e := prstatus.Write(stateDir, snap); e != nil {
		t.Fatal(e)
	}
	var out, stderr bytes.Buffer
	if e := run(context.Background(), []string{"pr-status", "--config", cfg, "--repo", "o/r", "--pr", "7"}, &out, &stderr); e != nil {
		t.Fatal(e)
	}
	for _, want := range []string{"reasons: blocking_findings:2, fix_unverifiable:1", "fix_unverifiable:r4242 a.go:3"} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("text output lacks %q:\n%s", want, out.String())
		}
	}
	if strings.Contains(out.String(), "fix_unverifiable:r4243") {
		t.Errorf("a finding whose posted head is kept is marked:\n%s", out.String())
	}

	out.Reset()
	if e := run(context.Background(), []string{"pr-status", "--config", cfg, "--repo", "o/r", "--pr", "7", "--json"}, &out, &stderr); e != nil {
		t.Fatal(e)
	}
	if got := strings.Count(out.String(), `"fix_unverifiable":true`); got != 1 {
		t.Fatalf("JSON marks %d findings, want 1:\n%s", got, out.String())
	}
}
