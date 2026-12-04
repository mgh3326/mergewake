package pipeline

import (
	"context"
	"errors"
	"strings"
	"testing"
)

// A reap pass that cannot inspect a worktree records the failure's text on the
// worktree-inspect-error row: one line, with the credential redacted. This file
// uses only symbols the base already has, so it also runs against the base to
// show the failure there.
func TestReapInspectErrorRowCarriesRedactedOneLineError(t *testing.T) {
	boom := errors.New("boom: token=ghp_0123456789abcdef0123\nsecond line")
	r := &scriptRunner{outs: worktreeOuts("/repo"), errs: map[string]error{revParseOf("/live.wt"): boom}}
	s := svc(t, &reapGH{}, r)
	seedReapRows(t, s, "example/project",
		reapReceipt{Action: "remove-worktree", Repo: "example/project", PR: 12, Host: "local", Worktree: "/live.wt", Cwd: "/live.wt", Result: "skipped", Reason: "pane-in-use"},
	)
	if err := s.Reap(context.Background(), testRepo, 0, Options{Shadow: true}); err == nil {
		t.Fatal("inspect failure swallowed")
	}
	var found bool
	for _, row := range reapLogRows(t, s, "example/project") {
		if row["worktree"] != "/live.wt" || row["reason"] != "worktree-inspect-error" {
			continue
		}
		found = true
		got, _ := row["error"].(string)
		if got == "" || strings.ContainsAny(got, "\r\n") || strings.Contains(got, "ghp_") || !strings.Contains(got, "[redacted]") || !strings.Contains(got, "boom:") {
			t.Fatalf("error = %q, want one redacted line that keeps the boom text", got)
		}
	}
	if !found {
		t.Fatalf("no worktree-inspect-error row: %v", reapLogRows(t, s, "example/project"))
	}
}
