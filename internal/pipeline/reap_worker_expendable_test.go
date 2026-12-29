package pipeline

import (
	"context"
	"testing"
	"time"
)

// The closed-unmerged rule reads the task's job at each judgment: a task bound
// to another live job since an earlier pass of the same Service keeps the
// checkout, though the branch's own job has ended (hk 11781).
func TestWorkerWorktreeUnmergedReadsTheTaskBindingAgain(t *testing.T) {
	for _, tc := range []struct{ name, unboundAfter, want string }{
		{"unbound rule off", "0", "job-conflict"},
		{"unbound rule on", "", "job-active:spawned"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, hub, _ := workerFixture(t, workerPR(40, false, ""))
			s.Config.Reap.WorkerUnboundAfter = tc.unboundAfter
			now := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
			s.Now = func() time.Time { return now }
			s.Sink.(*jobSink).jobs["3074"] = "job"
			jobState(s, "job", "working")
			pass := func() {
				t.Helper()
				if err := s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
					t.Fatal(err)
				}
			}
			pass()

			// Between the passes the branch's job ends and the task goes to
			// another.
			jobState(s, "job", "completed")
			s.Sink.(*jobSink).jobs["3074"] = "next"
			jobState(s, "next", "spawned")
			now = now.Add(workerDueAge)
			pass()

			if n := len(hub.ops("worktree.remove")); n != 0 {
				t.Fatalf("removes: %d", n)
			}
			rows := workerLogRows(t, s)
			if len(rows) != 2 || rows[1]["reason"] != tc.want {
				t.Fatalf("rows: %v", rows)
			}
		})
	}
}
