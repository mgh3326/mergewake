package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/mgh3326/mergewake/internal/integrations"
)

// A receipt's error text is one line, redacted, and never a raw secret.
func TestReceiptErrorIsOneLineAndRedacted(t *testing.T) {
	got := receiptError(errors.New("fetch failed\n  for https://user:hunter2@example.com/repo.git\tretry"))
	if strings.ContainsAny(got, "\r\n\t") || strings.Contains(got, "hunter2") || !strings.Contains(got, "[redacted]") {
		t.Fatalf("receiptError = %q, want one redacted line", got)
	}
	if receiptError(nil) != "" {
		t.Fatal("a nil error produced receipt text")
	}
}

// A long error is cut to at most receiptErrorMax bytes, marker included, and a
// multi-byte rune is never split.
func TestBoundReceiptErrorCutsWithMarker(t *testing.T) {
	// Words, not one unbroken run: a long run of token characters is a secret
	// shape and redacts whole, which is not what this checks.
	long := boundReceiptError(strings.Repeat("boom ", 205))
	if len(long) != receiptErrorMax || !strings.HasSuffix(long, receiptErrorMarker) {
		t.Fatalf("1 KB error: len %d, %q", len(long), long)
	}
	multi := boundReceiptError(strings.Repeat("é", 400))
	if len(multi) > receiptErrorMax || !utf8.ValidString(multi) || !strings.HasSuffix(multi, receiptErrorMarker) {
		t.Fatalf("multi-byte cut: len %d valid %v", len(multi), utf8.ValidString(multi))
	}
	if short := boundReceiptError("exit status 128"); short != "exit status 128" {
		t.Fatalf("short error = %q, want it unchanged", short)
	}
}

// A row with no error keeps the bytes it had before the field existed.
func TestReapReceiptWithoutErrorKeepsItsBytes(t *testing.T) {
	row := reapReceipt{Time: time.Date(2026, 12, 3, 0, 0, 0, 0, time.UTC), Action: "remove-worktree", Repo: "example/project", PR: 12, Host: "node", Worktree: "/work/a.wt", Result: "removed"}
	b, err := json.Marshal(row)
	if err != nil {
		t.Fatal(err)
	}
	want := `{"time":"2026-12-03T00:00:00Z","action":"remove-worktree","repo":"example/project","pr":12,"host":"node","worktree":"/work/a.wt","result":"removed"}`
	if string(b) != want {
		t.Fatalf("row bytes\n got %s\nwant %s", b, want)
	}
}

// A worker removal the node refuses as git-failed carries the node's detail as
// the row's error. An answer without a detail leaves no error key.
func TestWorkerRemoveRefusalCarriesNodeDetail(t *testing.T) {
	for _, tc := range []struct {
		name, detail string
	}{
		{"with detail", "git fetch --prune origin: exit status 128"},
		{"without detail", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, hub, _ := workerFixture(t, workerPR(40, true, "abc123"))
			jobState(s, "job", "completed")
			hub.removeOutcome = "git-failed"
			hub.removeDetail = tc.detail
			if err := s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
				t.Fatal(err)
			}
			rows := workerLogRows(t, s)
			if len(rows) != 1 || rows[0]["reason"] != "git-failed" {
				t.Fatalf("rows: %v", rows)
			}
			got, present := rows[0]["error"]
			if tc.detail == "" {
				if present {
					t.Fatalf("error key %v on a row with no detail", got)
				}
				return
			}
			if got != tc.detail {
				t.Fatalf("error = %v, want %q", got, tc.detail)
			}
		})
	}
}

// A worker removal whose node call fails is a guard-error row that names the
// error. The same failure is also returned as the pass error; the row is the
// receipt under test.
func TestWorkerGuardErrorRowNamesTheError(t *testing.T) {
	s, hub, _ := workerFixture(t, workerPR(40, true, "abc123"))
	jobState(s, "job", "completed")
	hub.removeErr = "node_timeout"
	_ = s.Reap(context.Background(), testRepo, 0, Options{})
	var found bool
	var got string
	for _, row := range workerLogRows(t, s) {
		if row["reason"] == "guard-error" {
			found = true
			got, _ = row["error"].(string)
		}
	}
	if !found || !strings.Contains(got, "node_timeout") {
		t.Fatalf("guard-error row: found %v, error %q", found, got)
	}
}

// A failed git command's message is only its exit, so the receipt's error
// carries the stderr tail that names the cause, redacted like any error text
// (hk 8380).
func TestReceiptErrorKeepsCommandStderr(t *testing.T) {
	cmd := &integrations.CommandError{
		Command: "git rev-parse",
		Err:     errors.New("exit status 128"),
		Stderr:  "fatal: detected dubious ownership in repository at '/work/a.wt'\n",
	}
	want := "git rev-parse failed: exit status 128: fatal: detected dubious ownership in repository at '/work/a.wt'"
	if got := receiptError(cmd); got != want {
		t.Fatalf("receiptError = %q, want %q", got, want)
	}
	if got := receiptError(fmt.Errorf("inspect: %w", cmd)); !strings.Contains(got, "fatal: detected dubious ownership") {
		t.Fatalf("wrapped CommandError lost its stderr: %q", got)
	}
	leaky := &integrations.CommandError{
		Command: "git fetch",
		Err:     errors.New("exit status 128"),
		Stderr:  "fatal: unable to access 'https://user:hunter2@example.com/repo.git/'\n",
	}
	if got := receiptError(leaky); strings.Contains(got, "hunter2") || !strings.Contains(got, "[redacted]") {
		t.Fatalf("stderr token not redacted: %q", got)
	}
}

// The worker's removal row: the same refusal with a new detail writes a new
// row, the same detail is still a repeat, and a row first written with no
// detail gains the cause when a later pass names one (hk 8380).
func TestWorkerRemoveRowRepeatFollowsItsError(t *testing.T) {
	s, hub, _ := workerFixture(t, workerPR(40, true, "abc123"))
	jobState(s, "job", "completed")
	// Each pass is a due age after the last, so it judges the kept row again.
	now := time.Now()
	s.Now = func() time.Time { return now }
	pass := func(outcome, detail string) {
		t.Helper()
		now = now.Add(workerDueAge)
		hub.removeOutcome, hub.removeDetail = outcome, detail
		if err := s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
			t.Fatal(err)
		}
	}
	pass("git-failed", "")
	pass("git-failed", "")
	if n := len(workerLogRows(t, s)); n != 1 {
		t.Fatalf("rows after two identical passes: %d, want 1", n)
	}
	pass("git-failed", "git failed: exit status 128: fatal: cause A")
	if rows := workerLogRows(t, s); len(rows) != 2 || rows[1]["error"] != "git failed: exit status 128: fatal: cause A" {
		t.Fatalf("a row that gained its cause was not written: %v", rows)
	}
	pass("git-failed", "git failed: exit status 128: fatal: cause A")
	pass("git-failed", "git failed: exit status 128: fatal: cause B")
	rows := workerLogRows(t, s)
	if len(rows) != 3 || rows[2]["error"] != "git failed: exit status 128: fatal: cause B" {
		t.Fatalf("a changed cause was not written: %v", rows)
	}
}

// The legacy sweep's repeat check follows the error too: a changed error is a
// new row, an identical one is not (hk 8380).
func TestLegacySweepRepeatFollowsItsError(t *testing.T) {
	s, _, _ := legacyFixture(t)
	w := &legacySweep{s: s, lastRow: map[string]legacyLast{}}
	row := func(errText string) reapReceipt {
		return reapReceipt{Action: legacyAction, Repo: testRepo.Name, Host: "node-a", Worktree: legacyCwd,
			Result: "skipped", Reason: "worktree-inspect-error", Error: errText}
	}
	for _, errText := range []string{"", "", "git failed: exit status 128: cause A", "git failed: exit status 128: cause A", "git failed: exit status 128: cause B"} {
		if err := w.note(row(errText)); err != nil {
			t.Fatal(err)
		}
	}
	var got []string
	for _, r := range reapLogRows(t, s, testRepo.Name) {
		got = append(got, fmt.Sprint(r["error"]))
	}
	want := []string{"<nil>", "git failed: exit status 128: cause A", "git failed: exit status 128: cause B"}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("legacy rows' errors %v, want %v", got, want)
	}
}
