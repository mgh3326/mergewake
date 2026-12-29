package pipeline

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/mgh3326/mergewake/internal/config"
	"github.com/mgh3326/mergewake/internal/github"
)

// expendableGlobs is the repos[].reap.expendable_changes list of these tests.
var expendableGlobs = []string{"*.meta", "ProjectSettings/"}

// expendableRepo is testRepo with the key set.
func expendableRepo() config.Repo {
	r := testRepo
	r.Reap.ExpendableChanges = expendableGlobs
	return r
}

// expendableFixture is workerFixture with the branch's job over.
func expendableFixture(t *testing.T, prs ...github.Pull) (*Service, *fakeReapHub, *workerGH) {
	t.Helper()
	s, hub, gh := workerFixture(t, prs...)
	jobState(s, "job", "completed")
	return s, hub, gh
}

// reapOnce runs one pass of r and returns the worker rows written so far.
func reapOnce(t *testing.T, s *Service, r config.Repo) []map[string]any {
	t.Helper()
	if err := s.Reap(context.Background(), r, 0, Options{}); err != nil {
		t.Fatal(err)
	}
	return workerLogRows(t, s)
}

// A merged PR's worktree is removed with the repository's expendable globs sent
// to the node, and its row names the changes that went with it.
func TestWorkerWorktreeMergedRemovalSendsExpendable(t *testing.T) {
	s, hub, _ := expendableFixture(t, workerPR(40, true, "abc123"))
	changed := []string{"Assets/a.meta", "ProjectSettings/x.asset"}
	hub.removeExtra = map[string]any{"changed": changed, "changed_total": 205}
	rows := reapOnce(t, s, expendableRepo())
	removes := hub.ops("worktree.remove")
	if len(removes) != 1 || !slices.Equal(toStrings(removes[0]["expendable"]), expendableGlobs) || removes[0]["detached"] != false {
		t.Fatalf("removes: %#v", removes)
	}
	if len(rows) != 1 || rows[0]["result"] != "removed" || rows[0]["reason"] != nil ||
		!slices.Equal(toStrings(rows[0]["changed"]), changed) || rows[0]["changed_total"] != float64(205) {
		t.Fatalf("rows: %v", rows)
	}
}

// A removal that names no change has neither field.
func TestWorkerWorktreeRemovedRowWithoutChanges(t *testing.T) {
	s, hub, _ := expendableFixture(t, workerPR(40, true, "abc123"))
	hub.removeExtra = map[string]any{"changed": []string{}, "changed_total": 0}
	rows := reapOnce(t, s, expendableRepo())
	if len(rows) != 1 || rows[0]["result"] != "removed" {
		t.Fatalf("rows: %v", rows)
	}
	for _, key := range []string{"changed", "changed_total", "files", "files_total"} {
		if _, ok := rows[0][key]; ok {
			t.Fatalf("row carries %s: %v", key, rows[0])
		}
	}
}

// The globs go only for a merged PR that stands, in a repository with the key.
// Each case still reaches the guarded removal.
func TestWorkerWorktreeExpendableNotSent(t *testing.T) {
	reverted := func(age time.Duration) func(*testing.T, *Service, *workerGH) {
		return func(t *testing.T, s *Service, gh *workerGH) {
			gh.recovery = &github.Pull{Number: 99, State: "closed", Merged: true,
				MergedAt: rfc(time.Now().Add(age)), MergeCommitSHA: "rev99"}
			greenHead(t, s, testRepo, "rev99")
		}
	}
	for _, tc := range []struct {
		name string
		prs  []github.Pull
		set  func(*testing.T, *Service, *workerGH)
		// repo is the repository with the key, unless the case names another.
		repo *config.Repo
	}{
		{name: "closed unmerged PR", prs: []github.Pull{workerPR(40, false, "")}},
		{name: "no PR"},
		{name: "reverted PR", prs: []github.Pull{workerPR(40, true, "abc123")}, set: reverted(-time.Minute)},
		// A revert merged after the revert rule's window leaves the removal to
		// the merge's own verdict; the changes stay all the same.
		{name: "reverted late", prs: []github.Pull{workerPR(40, true, "abc123")},
			set: func(t *testing.T, s *Service, gh *workerGH) {
				reverted(8*24*time.Hour)(t, s, gh)
				greenHead(t, s, testRepo, "abc123")
			}},
		{name: "repository without the key", prs: []github.Pull{workerPR(40, true, "abc123")}, repo: &testRepo},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, hub, gh := expendableFixture(t, tc.prs...)
			if tc.set != nil {
				tc.set(t, s, gh)
			}
			repo := expendableRepo()
			if tc.repo != nil {
				repo = *tc.repo
			}
			rows := reapOnce(t, s, repo)
			removes := hub.ops("worktree.remove")
			if len(removes) != 1 {
				t.Fatalf("removes: %#v rows: %v", removes, rows)
			}
			if v, ok := removes[0]["expendable"]; ok {
				t.Fatalf("expendable sent: %v", v)
			}
		})
	}
}

// The unbound-worker rule never sends the globs.
func TestWorkerWorktreeExpendableNotSentByUnboundRule(t *testing.T) {
	f := unboundFixture(t, "job-unknown")
	if rows := reapOnce(t, f.s, expendableRepo()); len(rows) != 1 || rows[0]["reason"] != "unbound:job-unknown" {
		t.Fatalf("rows: %v", rows)
	}
	removes := f.hub.ops("worktree.remove")
	if len(removes) != 1 {
		t.Fatalf("removes: %#v", removes)
	}
	if v, ok := removes[0]["expendable"]; ok {
		t.Fatalf("expendable sent: %v", v)
	}
}

// A node that predates an argument gets the removal again without expendable,
// with disposable, and only then without disposable. The oldest one answers
// today's verdict.
func TestWorkerWorktreeExpendableOlderNode(t *testing.T) {
	for _, tc := range []struct {
		name            string
		unknown         []string
		outcome, reason string
		// sent is, per request, whether it held expendable and disposable.
		sent [][2]bool
	}{
		{"expendable unknown", []string{"expendable"}, "removed", "", [][2]bool{{true, true}, {false, true}}},
		{"both unknown", []string{"expendable", "disposable"}, "skipped", "dirty", [][2]bool{{true, true}, {false, true}, {false, false}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, hub, _ := expendableFixture(t, workerPR(40, true, "abc123"))
			hub.removeUnknown = tc.unknown
			if tc.outcome == "skipped" {
				hub.removeOutcome = "dirty"
			}
			rows := reapOnce(t, s, expendableRepo())
			var sent [][2]bool
			for _, args := range hub.ops("worktree.remove") {
				_, expendable := args["expendable"]
				_, disposable := args["disposable"]
				sent = append(sent, [2]bool{expendable, disposable})
			}
			if !slices.Equal(sent, tc.sent) {
				t.Fatalf("requests (expendable, disposable): %v, want %v", sent, tc.sent)
			}
			reason, _ := rows[0]["reason"].(string)
			if len(rows) != 1 || rows[0]["result"] != tc.outcome || reason != tc.reason || rows[0]["files"] != nil {
				t.Fatalf("rows: %v", rows)
			}
		})
	}
}

// A dirty answer keeps its reason and records what kept the worktree: at most
// 20 names and the total. A row that names other paths is written again, after
// a row with no names too (an older node's).
func TestWorkerWorktreeDirtyRowNamesFiles(t *testing.T) {
	s, hub, _ := expendableFixture(t, workerPR(40, true, "abc123"))
	now := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	s.Now = func() time.Time { return now }
	hub.removeOutcome = "dirty"
	rows := reapOnce(t, s, expendableRepo())
	if len(rows) != 1 || rows[0]["reason"] != "dirty" || rows[0]["files"] != nil {
		t.Fatalf("first pass: %v", rows)
	}

	var files []string
	for i := range 25 {
		files = append(files, fmt.Sprintf("Assets/%02d.cs", i))
	}
	next := func() []map[string]any {
		now = now.Add(workerDueAge)
		return reapOnce(t, s, expendableRepo())
	}
	hub.removeExtra = map[string]any{"files": files, "files_total": 40}
	rows = next()
	if len(rows) != 2 || rows[1]["result"] != "skipped" || rows[1]["reason"] != "dirty" ||
		!slices.Equal(toStrings(rows[1]["files"]), files[:20]) || rows[1]["files_total"] != float64(40) {
		t.Fatalf("second pass: %v", rows)
	}
	if rows = next(); len(rows) != 2 {
		t.Fatalf("the same answer wrote a row: %v", rows)
	}
	hub.removeExtra = map[string]any{"files": []string{"Assets/other.cs"}, "files_total": 1}
	if rows = next(); len(rows) != 3 || !slices.Equal(toStrings(rows[2]["files"]), []string{"Assets/other.cs"}) {
		t.Fatalf("other files: %v", rows)
	}
}

// A checkout recreated at a removed path and removed again records its own
// lost changes.
func TestWorkerWorktreeRemovedAgainNamesItsChanges(t *testing.T) {
	s, hub, _ := expendableFixture(t, workerPR(40, true, "abc123"))
	hub.removeExtra = map[string]any{"changed": []string{"a.meta"}, "changed_total": 1}
	reapOnce(t, s, expendableRepo())
	hub.removeExtra = map[string]any{"changed": []string{"b.meta"}, "changed_total": 1}
	rows := reapOnce(t, s, expendableRepo())
	if len(rows) != 2 || !slices.Equal(toStrings(rows[1]["changed"]), []string{"b.meta"}) {
		t.Fatalf("rows: %v", rows)
	}
}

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

// The globs go only for a checkout the merged PR's head contains. A head found
// only in the base, one pushed to the branch after the merge, and a PR that
// names no head may hold the next try's changes. Each still reaches the guarded
// removal.
func TestWorkerWorktreeExpendableNeedsTheMergedHead(t *testing.T) {
	pastPR := [2]string{headSHA, "prhead"}
	pastBase := [2]string{headSHA, "main"}
	for _, tc := range []struct {
		name, prHead string
		notAncestor  map[[2]string]bool
		sent         bool
	}{
		{name: "behind the PR head", prHead: "prhead", sent: true},
		{name: "in the base only", prHead: "prhead", notAncestor: map[[2]string]bool{pastPR: true}},
		{name: "pushed after the merge", prHead: "prhead", notAncestor: map[[2]string]bool{pastPR: true, pastBase: true}},
		{name: "PR without a head", prHead: ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pr := workerPR(40, true, "abc123")
			pr.Head.SHA = tc.prHead
			s, hub, gh := expendableFixture(t, pr)
			gh.notAncestor, gh.head = tc.notAncestor, headSHA
			rows := reapOnce(t, s, expendableRepo())
			removes := hub.ops("worktree.remove")
			if len(removes) != 1 {
				t.Fatalf("removes: %#v rows: %v", removes, rows)
			}
			if _, sent := removes[0]["expendable"]; sent != tc.sent {
				t.Fatalf("expendable sent = %v, want %v", sent, tc.sent)
			}
		})
	}
}
