package pipeline

import (
	"context"
	"testing"

	"github.com/mgh3326/mergewake/internal/reap"
)

// A clone missing on a host whose hub sends no detail: both the status-free call
// and the plain fallback answer invalid_args, which is an absence. The host is
// not failed and the repository keeps no error row.
func TestWorkerMissingCloneWithoutDetailIsAbsence(t *testing.T) {
	s, hub, _ := workerFixture(t, workerPR(40, true, "abc123"))
	jobState(s, "job", "completed")
	hub.listErr = map[string]string{workerCommon: "invalid_args"}
	if err := s.Reap(context.Background(), testRepo, 0, Options{}); ReapNonBudgetErrors(err) != nil {
		t.Fatalf("a missing clone counted as a failure: %v", err)
	}
	var calls int
	for _, l := range hub.ops("worktree.list") {
		if l["common"] == workerCommon {
			calls++
		}
	}
	if calls != 2 {
		t.Fatalf("worktree.list calls for the missing clone: %d, want the status-free call and the fallback", calls)
	}
	for _, row := range workerLogRows(t, s) {
		if row["result"] == "error" {
			t.Fatalf("missing clone kept an error row: %v", row)
		}
	}
}

// The orphan stage keeps the plain call: its listing sends no status key.
func TestOrphanListingSendsNoStatusKey(t *testing.T) {
	hub := newFakeReapHub()
	hub.lists = map[string][]map[string]any{}
	s, _ := hubSvc(t, hub, &scriptRunner{})
	s.Config.Reap.OrphanWorktrees.Enabled = true
	rh := &reap.Hub{URL: hub.serve(t).URL, Client: "svc-mergewake", Token: "svc-token"}
	hs := &reapHost{
		host:   reap.Host{Name: "node", WorkRoot: "/work", Machine: "node-a"},
		ops:    timedHubOps{Ops: reap.HubHost{Hub: rh, Machine: "node-a"}},
		viaHub: true,
		trees:  map[string]*reap.Worktree{},
	}
	_ = s.reapOrphanWorktrees(context.Background(), testRepo, []*reapHost{hs}, false, true, orphanDetached{}, func(reapReceipt) {})
	lists := hub.ops("worktree.list")
	if len(lists) == 0 {
		t.Fatal("the orphan stage listed no clone")
	}
	for _, l := range lists {
		if _, has := l["status"]; has {
			t.Fatalf("orphan listing asked for status: %v", l)
		}
	}
}
