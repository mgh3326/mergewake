package pipeline

import (
	"context"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/mgh3326/mergewake/internal/github"
)

// A checkout judged while its PR was closed, whose PR is then reopened and
// merged under the same number, is judged again although that judgment is
// fresh: in the pass that sees it merged, or, when that pass stops before it, in
// the next one.
func TestWorkerOrderReopenedMergeIsJudged(t *testing.T) {
	for _, tc := range []struct {
		name string
		// third is the repo budget of the pass that first sees the merge, none
		// when zero.
		third time.Duration
	}{
		{"the third pass stops before it", 50 * time.Millisecond},
		{"the third pass reaches it", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				useInProcessHub(t)
				f := newShareFix(t)
				target := f.add("node", "b1", "claimed")
				closed := workerPR(41, false, "")
				closed.Head.Ref = "wk/b1"
				f.gh.closed = []github.Pull{closed}
				if got := rowsOf(f.nodeStage(t, 0)); !slices.Equal(got, []string{"b1 skipped job-active:claimed"}) {
					t.Fatalf("first pass rows %v, want b1 kept for its job", got)
				}

				// Reopened. a1 was never judged, so it goes before the open PR's
				// checkout and its job read takes all the time there is.
				time.Sleep(10 * time.Minute)
				f.gh.closed, f.gh.open = nil, []github.Pull{openedPR(41, "b1")}
				f.add("node", "a1", "claimed")
				f.s.Sink = pacedJobs{f.sink, 100 * time.Millisecond}
				if rows := f.nodeStage(t, 50*time.Millisecond); len(rows) != 0 {
					t.Fatalf("second pass rows %v, want none", rowsOf(rows))
				}

				time.Sleep(10 * time.Minute)
				f.gh.open = nil
				f.merged(41, "b1", headSHA, mergedPull.MergeCommitSHA)
				f.nodeStage(t, tc.third)
				if tc.third > 0 {
					if got := f.removed(); len(got) != 0 {
						t.Fatalf("third pass removed %v, want it to stop before b1", got)
					}
					time.Sleep(10 * time.Minute)
					f.nodeStage(t, 0)
				}
				if got := f.removed(); !slices.Equal(got, []string{target}) {
					t.Fatalf("removed %v, want %s", got, target)
				}
			})
		})
	}
}

// A would-remove row stays first only while the pass removes. A pass that does
// not remove leaves a fresh one alone, so it takes no place under the removal
// cap from a checkout that is due.
func TestWorkerOrderWouldRemoveFollowsActing(t *testing.T) {
	for _, tc := range []struct {
		name   string
		acting bool
		want   []string
	}{
		{"the pass does not remove", false, []string{"a2"}},
		{"the pass removes", true, []string{"a1"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newShareFix(t)
			f.s.Config.Reap.WorktreeDrain.PerHost = 1
			f.add("node", "a1", "completed")
			f.merged(41, "a1", headSHA, mergedPull.MergeCommitSHA)
			f.add("node", "a2", "claimed")
			now := time.Now().UTC()
			writeKeptJSON(t, f.s.workerSeenPath(testRepo.Name), workerSeen{Hosts: map[string]workerSeenHost{"node": {Entries: map[string]workerSeenEntry{
				"/work/a1.wt": {Branch: "wk/a1", PR: 41, Reason: "would-remove", LastSeen: now, JudgedAt: now.Add(-time.Minute)},
				"/work/a2.wt": {Branch: "wk/a2", Reason: "job-active:claimed", LastSeen: now, JudgedAt: now.Add(-2 * time.Hour)},
			}}}})

			var rows []reapReceipt
			errs := f.s.reapWorkerWorktrees(context.Background(), testRepo, f.scan(t)[:1], newPassJobRecords(f.sink), tc.acting, true,
				func(r reapReceipt) error { rows = append(rows, r); return nil })
			if len(errs) != 0 {
				t.Fatal(errs)
			}
			if got := judgedOf(rows); !slices.Equal(got, tc.want) {
				t.Fatalf("judged %v, want %v", got, tc.want)
			}
		})
	}
}
