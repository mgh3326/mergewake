package pipeline

import (
	"testing"
	"time"
)

// One row per line of hk 10910's class table, the first line that matches
// deciding; then the same path on another branch and the edges of each due age.
func TestClassifyWorker(t *testing.T) {
	now := seenNow(0).UTC()
	const path, branch = "/work/a.wt", "wk/a"
	entry := func(reason string, pr int, age time.Duration) *workerSeenEntry {
		return &workerSeenEntry{Branch: branch, Reason: reason, PR: pr, JudgedAt: now.Add(-age)}
	}
	type row struct {
		name  string
		entry *workerSeenEntry
		pr    int
		open  bool
		want  workerClass
	}
	rows := []row{
		{"1: open PR, nothing recorded", nil, 0, true, workerLast},
		{"1: open PR over every other line", entry("would-remove", 7, 24*time.Hour), 8, true, workerLast},
		{"2: no entry", nil, 0, false, workerFirst},
		{"2: judged_at absent", &workerSeenEntry{Branch: branch, Reason: workerSeenNotJudged}, 0, false, workerFirst},
		{"3: a newer closed PR", entry("dirty", 7, time.Minute), 8, false, workerFirst},
		{"3: the first closed PR", entry("dirty", 0, time.Minute), 8, false, workerFirst},
		{"3: the recorded PR gone", entry("dirty", 7, time.Minute), 0, false, workerFirst},
		{"4: would-remove", entry("would-remove", 7, time.Minute), 7, false, workerFirst},
		{"4: open-pr", entry("open-pr", 0, time.Minute), 0, false, workerFirst},
		{"5: due by age", entry("dirty", 7, 7*time.Hour), 7, false, workerSecond},
		{"5: judged_at in the future", entry("dirty", 7, -time.Second), 7, false, workerSecond},
		{"6: judged and not due", entry("dirty", 7, time.Minute), 7, false, workerNotDue},
		{"6: judged now", entry("watch-pending", 0, 0), 0, false, workerNotDue},
	}
	for _, age := range []struct {
		reason string
		due    time.Duration
	}{{"watch-pending", time.Hour}, {"job-active:claimed", time.Hour}, {"dirty", 6 * time.Hour}, {"a-reason-of-tomorrow", 6 * time.Hour}} {
		rows = append(rows,
			row{age.reason + " 1s before its age", entry(age.reason, 0, age.due-time.Second), 0, false, workerNotDue},
			row{age.reason + " at its age", entry(age.reason, 0, age.due), 0, false, workerSecond},
			row{age.reason + " 1s after its age", entry(age.reason, 0, age.due+time.Second), 0, false, workerSecond})
	}
	for _, tc := range rows {
		if got := classifyWorker(tc.entry, tc.pr, tc.open, now); got != tc.want {
			t.Errorf("%s: class %d, want %d", tc.name, got, tc.want)
		}
	}

	// The entry of a path is its candidate's only on the same branch.
	host := workerSeenHost{Entries: map[string]workerSeenEntry{path: *entry("dirty", 0, time.Minute)}}
	for _, tc := range []struct {
		cand workerCand
		want workerClass
	}{
		{workerCand{path: path, branch: branch}, workerNotDue},
		{workerCand{path: path, branch: "wk/other"}, workerFirst},
		{workerCand{path: "/work/b.wt", branch: branch}, workerFirst},
	} {
		if got := classifyWorker(host.entry(tc.cand), 0, false, now); got != tc.want {
			t.Errorf("%s on %s: class %d, want %d", tc.cand.path, tc.cand.branch, got, tc.want)
		}
	}
}

// Every reason the stage records, and its due age. The due count follows the
// same ages.
func TestWorkerDueAgeOf(t *testing.T) {
	now := seenNow(0).UTC()
	for age, reasons := range map[time.Duration][]string{
		time.Hour: {
			"watch-pending", "too-young", "recovery-open", "job-active:claimed", "job-active:unknown",
			"pane-in-use", "pane-scan-failed", "busy",
			"ancestry-unread", "branch-head-unread", "verdict-unread", "open-pr-unread", "revert-check-failed", "merge-commit-unknown",
			"merged-at-unknown", "job-unreadable", "job-binding-error", "status-check-failed", "git-failed",
			"worktree-inspect-error", "guard-error",
		},
		6 * time.Hour: {
			"unpushed", "dirty", "ignored-files:2-abc", "reverted", "base-mismatch", "job-unknown", "job-conflict",
			"job-elsewhere", "open-pr", "would-remove", "not-judged", "revert-check-unavailable",
			"hub-guard-unavailable", "worktree-changed", "outside-work-root", "unregistered", "locked", "detached",
			"git_too_old", "cleanup-unknown:new-outcome", "a-reason-of-tomorrow", "",
		},
	} {
		for _, reason := range reasons {
			if got := workerDueAgeOf(reason); got != age {
				t.Errorf("%q: due age %s, want %s", reason, got, age)
			}
			for past, want := range map[time.Duration]int{age - time.Second: 0, age: 1} {
				h := workerSeenHost{Entries: map[string]workerSeenEntry{"/work/a.wt": {Reason: reason, JudgedAt: now.Add(-past)}}}
				if got := workerSeenDue(h, now); got != want {
					t.Errorf("%q judged %s ago: due %d, want %d", reason, past, got, want)
				}
			}
		}
	}
}
