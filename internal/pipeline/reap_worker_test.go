package pipeline

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/mergewake/internal/config"
	"github.com/mgh3326/mergewake/internal/github"
	"github.com/mgh3326/mergewake/internal/integrations"
	"github.com/mgh3326/mergewake/internal/reap"
)

// workerCwd is the worker worktree the hub fixture lists: a wk/<job> branch
// under the host's work root, named by no pane, receipt or job record.
const workerCwd = "/work/project.job"

// workerCommon is the git common dir the fixture's clone is listed by.
const workerCommon = "/work/project/.git"

// workerGH is the closed/open inventory a worker pass reads, plus the revert
// watch the merged rule consults.
type workerGH struct {
	legacyGH
	recovery *github.Pull
	// headCalls lists the branches OpenPullsByHead was asked for; headErr
	// fails it, and headCached counts calls that could have read a cache.
	headCalls  []string
	headErr    error
	headCached int
}

// OpenPullsByHead answers from open, what GitHub holds now.
func (g *workerGH) OpenPullsByHead(ctx context.Context, _, branch string) ([]github.Pull, error) {
	g.headCalls = append(g.headCalls, branch)
	if !github.IsFresh(ctx) {
		g.headCached++
	}
	if g.headErr != nil {
		return nil, g.headErr
	}
	var out []github.Pull
	for _, p := range g.open {
		if p.Head.Ref == branch {
			out = append(out, p)
		}
	}
	return out, nil
}

func (g *workerGH) WatchRevert(context.Context, string, int, string) (*github.Pull, error) {
	return g.recovery, nil
}

// workerPR is a PR of the worker branch wk/<job>.
func workerPR(number int, merged bool, mergeSHA string) github.Pull {
	p := github.Pull{
		Number: number, State: "closed", Body: "Work.\n\nMergewake-Task: 3074\n",
		Head: github.Ref{Ref: "wk/job", SHA: headSHA}, Base: github.Ref{Ref: "main"},
		MergeCommitSHA: mergeSHA,
	}
	p.Head.Repo.FullName = "example/project"
	if merged {
		p.Merged, p.MergedAt = true, rfc(time.Now().Add(-time.Hour))
	}
	return p
}

// workerFixture is one hub host whose repository clone holds the main checkout
// and the worker's linked worktree.
func workerFixture(t *testing.T, prs ...github.Pull) (*Service, *fakeReapHub, *workerGH) {
	t.Helper()
	hub := newFakeReapHub()
	hub.agents["agents"], hub.agents["panes"] = []any{}, []any{}
	hub.wtHead = headSHA
	hub.wtPaths = map[string]bool{workerCwd: true}
	hub.branches = map[string]string{workerCwd: "wk/job"}
	hub.commons = map[string]string{workerCwd: workerCommon}
	hub.lists = map[string][]map[string]any{workerCommon: {
		listedRow("/work/project", "main"),
		listedRow(workerCwd, "wk/job"),
	}}
	s, _ := hubSvc(t, hub, &scriptRunner{})
	s.Config.Hosts[0].WorkRoot = "/work"
	gh := &workerGH{legacyGH: legacyGH{closed: prs}}
	s.GH = gh
	s.Sink = &jobSink{jobs: map[string]string{}, recs: map[string]integrations.JobRecord{}}
	return s, hub, gh
}

func workerLogRows(t *testing.T, s *Service) []map[string]any {
	t.Helper()
	var out []map[string]any
	if _, err := os.Stat(s.reapLog("example/project")); err != nil {
		return nil
	}
	for _, r := range reapLogRows(t, s, "example/project") {
		if r["action"] == "remove-worktree" && r["source"] == workerSource {
			out = append(out, r)
		}
	}
	return out
}

func jobState(s *Service, job, state string) {
	s.Sink.(*jobSink).recs[job] = integrations.JobRecord{State: state, Host: "node-a", Cwd: workerCwd, Label: job,
		Worktree: &integrations.JobWorktree{Origin: "git@github.com:example/project.git", Branch: new("wk/job")}}
}

// A worktree on a wk/ branch is discovered from the host's own worktree list,
// with no pane, receipt or job record naming it, and removed once its merge has
// a healthy watch verdict. The clone is listed by its git common dir.
func TestWorkerWorktreeDiscoveryNeedsNoPaneReceiptOrJob(t *testing.T) {
	s, hub, _ := workerFixture(t, workerPR(40, true, "abc123"))
	jobState(s, "job", "completed")
	if err := s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
		t.Fatal(err)
	}
	removes := hub.ops("worktree.remove")
	if len(removes) != 1 || removes[0]["cwd"] != workerCwd || removes[0]["expect_head"] != headSHA {
		t.Fatalf("removes: %#v", removes)
	}
	lists := hub.ops("worktree.list")
	if len(lists) == 0 || lists[0]["common"] != workerCommon {
		t.Fatalf("worktree.list args: %#v", lists)
	}
	rows := workerLogRows(t, s)
	if len(rows) != 1 || rows[0]["result"] != "removed" || rows[0]["source"] != workerSource {
		t.Fatalf("rows: %v", rows)
	}
}

// The worker stage's listing asks the node for no status: every worktree.list
// page of the worker clone carries status false, and the stage still removes
// the worktree it finds through such a page.
func TestWorkerListAsksForNoStatus(t *testing.T) {
	s, hub, _ := workerFixture(t, workerPR(40, true, "abc123"))
	jobState(s, "job", "completed")
	if err := s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
		t.Fatal(err)
	}
	var pages int
	for _, l := range hub.ops("worktree.list") {
		if l["common"] != workerCommon {
			continue
		}
		pages++
		if st, ok := l["status"]; !ok || st != false {
			t.Fatalf("worker clone page args %#v: want status false", l)
		}
	}
	if pages == 0 {
		t.Fatalf("no worktree.list of %s", workerCommon)
	}
	if removes := hub.ops("worktree.remove"); len(removes) != 1 || removes[0]["cwd"] != workerCwd {
		t.Fatalf("removes: %#v", removes)
	}
}

// A host with no node mapping never falls back to ssh or local commands: its
// checkouts stay and one row names the refusal.
func TestWorkerWorktreeNonHubHostIsRefused(t *testing.T) {
	outs := worktreeOuts("/repo")
	outs[key("git", "-C", "/repo.wt", "branch", "--show-current")] = "wk/x\n"
	r := &scriptRunner{outs: outs}
	s := svc(t, &workerGH{}, r)
	if err := s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
		t.Fatal(err)
	}
	var saw bool
	for _, row := range reapLogRows(t, s, "example/project") {
		if row["reason"] == "hub-required" && row["host"] == "local" {
			saw = true
		}
	}
	if !saw {
		t.Fatal("hub-required row missing")
	}
}

// The watch verdict decides, not the clock: a merge with no green main yet
// keeps its worktree.
func TestWorkerWorktreeWithoutWatchVerdictStays(t *testing.T) {
	s, hub, _ := workerFixture(t, workerPR(40, true, "abc123"))
	jobState(s, "job", "completed")
	if err := os.Remove(filepath.Join(s.state("example/project"), "last-green")); err != nil {
		t.Fatal(err)
	}
	if err := s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
		t.Fatal(err)
	}
	if n := len(hub.ops("worktree.remove")); n != 0 {
		t.Fatalf("removed without a verdict: %d", n)
	}
	rows := workerLogRows(t, s)
	if len(rows) != 1 || rows[0]["result"] != "skipped" || rows[0]["reason"] != "watch-pending" {
		t.Fatalf("rows: %v", rows)
	}
}

// A healthy verdict on main after the merge is what releases the worktree.
func TestWorkerWorktreeHealthyVerdictRemoves(t *testing.T) {
	s, hub, _ := workerFixture(t, workerPR(40, true, "abc123"))
	jobState(s, "job", "completed")
	greenHead(t, s, testRepo, "later-green")
	if err := s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
		t.Fatal(err)
	}
	if n := len(hub.ops("worktree.remove")); n != 1 {
		t.Fatalf("removes: %d", n)
	}
}

// A reverted PR keeps its worktree while its recovery PR is open, and until
// the revert's own merge has a healthy verdict; then it may go.
func TestWorkerWorktreeRevertedWaitsForFollowUp(t *testing.T) {
	recoveryLive := func() *github.Pull {
		return &github.Pull{Number: 99, State: "open"}
	}
	recoveryMerged := func() *github.Pull {
		return &github.Pull{Number: 99, State: "closed", Merged: true,
			MergedAt: rfc(time.Now().Add(-time.Hour)), MergeCommitSHA: "rev99"}
	}
	t.Run("recovery open", func(t *testing.T) {
		s, hub, gh := workerFixture(t, workerPR(40, true, "abc123"))
		jobState(s, "job", "completed")
		gh.recovery = recoveryLive()
		if err := s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
			t.Fatal(err)
		}
		if n := len(hub.ops("worktree.remove")); n != 0 {
			t.Fatalf("removes: %d", n)
		}
		if rows := workerLogRows(t, s); len(rows) != 1 || rows[0]["reason"] != "recovery-open" {
			t.Fatalf("rows: %v", rows)
		}
	})
	t.Run("reverted, revert not green", func(t *testing.T) {
		s, hub, gh := workerFixture(t, workerPR(40, true, "abc123"))
		jobState(s, "job", "completed")
		gh.recovery = recoveryMerged()
		gh.notAncestor = map[[2]string]bool{{"rev99", mergedPull.MergeCommitSHA}: true}
		if err := s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
			t.Fatal(err)
		}
		if n := len(hub.ops("worktree.remove")); n != 0 {
			t.Fatalf("removes: %d", n)
		}
		if rows := workerLogRows(t, s); len(rows) != 1 || rows[0]["reason"] != "reverted" {
			t.Fatalf("rows: %v", rows)
		}
	})
	t.Run("reverted, follow-up green", func(t *testing.T) {
		s, hub, gh := workerFixture(t, workerPR(40, true, "abc123"))
		jobState(s, "job", "completed")
		gh.recovery = recoveryMerged()
		greenHead(t, s, testRepo, "rev99")
		if err := s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
			t.Fatal(err)
		}
		if n := len(hub.ops("worktree.remove")); n != 1 {
			t.Fatalf("removes: %d", n)
		}
	})
}

// Unmerged work goes when its PR closed unmerged (or never existed) and the job
// encoded by wk/<job> is terminal; a live job keeps it.
func TestWorkerWorktreeUnmergedNeedsTerminalJob(t *testing.T) {
	t.Run("closed unmerged, job completed", func(t *testing.T) {
		s, hub, _ := workerFixture(t, workerPR(40, false, ""))
		jobState(s, "job", "completed")
		if err := s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
			t.Fatal(err)
		}
		if n := len(hub.ops("worktree.remove")); n != 1 {
			t.Fatalf("removes: %d", n)
		}
	})
	t.Run("no PR, job lost", func(t *testing.T) {
		s, hub, _ := workerFixture(t)
		jobState(s, "job", "lost")
		if err := s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
			t.Fatal(err)
		}
		if n := len(hub.ops("worktree.remove")); n != 1 {
			t.Fatalf("removes: %d", n)
		}
	})
	t.Run("no PR, live job", func(t *testing.T) {
		s, hub, _ := workerFixture(t)
		jobState(s, "job", "working")
		if err := s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
			t.Fatal(err)
		}
		if n := len(hub.ops("worktree.remove")); n != 0 {
			t.Fatalf("removes: %d", n)
		}
		if rows := workerLogRows(t, s); len(rows) != 1 || rows[0]["reason"] != "job-active:working" {
			t.Fatalf("rows: %v", rows)
		}
	})
}

// A closed PR that binds another job never stands in for the branch's own job:
// the checkout is kept while its own job is live.
func TestWorkerWorktreeConflictingJobBindingKeeps(t *testing.T) {
	s, hub, _ := workerFixture(t, workerPR(40, false, ""))
	s.Sink.(*jobSink).jobs["3074"] = "old"
	s.Sink.(*jobSink).recs["old"] = integrations.JobRecord{State: "completed", Host: "node-a", Label: "old"}
	jobState(s, "job", "working")
	if err := s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
		t.Fatal(err)
	}
	if n := len(hub.ops("worktree.remove")); n != 0 {
		t.Fatalf("removes: %d", n)
	}
	if rows := workerLogRows(t, s); len(rows) != 1 || rows[0]["reason"] != "job-conflict" {
		t.Fatalf("rows: %v", rows)
	}
}

// A merge whose list body carries no merge_commit_sha resolves it through Pull
// and still removes.
func TestWorkerWorktreeMergeCommitResolvedThroughPull(t *testing.T) {
	s, hub, gh := workerFixture(t, workerPR(40, true, ""))
	jobState(s, "job", "completed")
	gh.closed[0].MergeCommitSHA = "abc123"
	if err := s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
		t.Fatal(err)
	}
	if n := len(hub.ops("worktree.remove")); n != 1 {
		t.Fatalf("removes: %d", n)
	}
	for _, row := range workerLogRows(t, s) {
		if row["reason"] == "merge-commit-unknown" {
			t.Fatalf("merge commit stayed unknown: %v", row)
		}
	}
}

// Each guard failure keeps the worktree and names its reason.
func TestWorkerWorktreeGuardKeepsWithReason(t *testing.T) {
	for _, tc := range []struct{ name, outcome, want string }{
		{"unpushed", "unmerged-or-unpushed", "unpushed"},
		{"dirty", "dirty", "dirty"},
		{"locked", "locked", "locked"},
		{"ignored", "ignored-files", "ignored-files"},
		{"busy", "busy", "busy"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, hub, _ := workerFixture(t, workerPR(40, true, "abc123"))
			jobState(s, "job", "completed")
			hub.removeOutcome = tc.outcome
			if err := s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
				t.Fatal(err)
			}
			rows := workerLogRows(t, s)
			if len(rows) != 1 || rows[0]["result"] != "skipped" {
				t.Fatalf("rows: %v", rows)
			}
			if reason, _ := rows[0]["reason"].(string); !strings.HasPrefix(reason, tc.want) {
				t.Fatalf("reason %q, want %q", reason, tc.want)
			}
		})
	}
}

// A pane in the worktree keeps it.
func TestWorkerWorktreePaneInUseStays(t *testing.T) {
	s, hub, _ := workerFixture(t, workerPR(40, true, "abc123"))
	jobState(s, "job", "completed")
	hub.agents["panes"] = []any{map[string]any{"pane_id": "w3:p1", "agent_status": "idle", "cwd": workerCwd}}
	if err := s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
		t.Fatal(err)
	}
	if n := len(hub.ops("worktree.remove")); n != 0 {
		t.Fatalf("removes: %d", n)
	}
	if rows := workerLogRows(t, s); len(rows) != 1 || rows[0]["reason"] != "pane-in-use" {
		t.Fatalf("rows: %v", rows)
	}
}

// The disposable list is passed to the guarded removal, so the node that takes
// it may remove a checkout holding only the report draft.
func TestWorkerWorktreeDisposablePassedToGuard(t *testing.T) {
	s, hub, _ := workerFixture(t, workerPR(40, true, "abc123"))
	jobState(s, "job", "completed")
	if err := s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
		t.Fatal(err)
	}
	removes := hub.ops("worktree.remove")
	if len(removes) != 1 {
		t.Fatalf("removes: %d", len(removes))
	}
	if got := removes[0]["disposable"]; got == nil || !strings.Contains(strings.Join(toStrings(got), ","), "report.draft.md") {
		t.Fatalf("disposable arg: %#v", removes[0])
	}
}

func toStrings(v any) []string {
	rows, _ := v.([]any)
	out := make([]string, 0, len(rows))
	for _, r := range rows {
		if s, ok := r.(string); ok {
			out = append(out, s)
		}
	}
	return out
}

// The per-host cap holds: one host's backlog drains in bounded steps.
func TestWorkerWorktreePerHostCap(t *testing.T) {
	hub := newFakeReapHub()
	hub.agents["agents"], hub.agents["panes"] = []any{}, []any{}
	hub.wtHead = headSHA
	common := "/work/project/.git"
	hub.wtPaths = map[string]bool{"/work/a.wt": true, "/work/b.wt": true, "/work/c.wt": true}
	hub.branches = map[string]string{"/work/a.wt": "wk/a", "/work/b.wt": "wk/b", "/work/c.wt": "wk/c"}
	hub.commons = map[string]string{"/work/a.wt": common, "/work/b.wt": common, "/work/c.wt": common}
	hub.lists = map[string][]map[string]any{common: {
		listedRow("/work/project", "main"),
		listedRow("/work/a.wt", "wk/a"),
		listedRow("/work/b.wt", "wk/b"),
		listedRow("/work/c.wt", "wk/c"),
	}}
	s, _ := hubSvc(t, hub, &scriptRunner{})
	s.Config.Hosts[0].WorkRoot = "/work"
	s.Config.Reap.WorktreeDrain = config.ReviewerDrain{PerHost: 1}
	s.GH = &workerGH{legacyGH: legacyGH{}}
	s.Sink = &jobSink{jobs: map[string]string{}, recs: map[string]integrations.JobRecord{}}
	for _, job := range []string{"a", "b", "c"} {
		s.Sink.(*jobSink).recs[job] = integrations.JobRecord{State: "completed", Host: "node-a", Cwd: "/work/" + job + ".wt"}
	}
	if err := s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
		t.Fatal(err)
	}
	if n := len(hub.ops("worktree.remove")); n != 1 {
		t.Fatalf("removes %d, want the per-host cap", n)
	}
	// The next pass takes the next one.
	if err := s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
		t.Fatal(err)
	}
	if n := len(hub.ops("worktree.remove")); n != 2 {
		t.Fatalf("removes after the second pass %d", n)
	}
}

// A clone guessed from <work_root>/<repo> belongs to this repository only when
// its worktrees' origin says so; another owner's clone is left alone, and the
// same-named clone is never listed as this repo.
func TestWorkerWorktreeForeignCloneIsNotTouched(t *testing.T) {
	s, hub, _ := workerFixture(t, workerPR(40, true, "abc123"))
	jobState(s, "job", "completed")
	hub.foreign = map[string]bool{workerCwd: true}
	if err := s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
		t.Fatal(err)
	}
	if n := len(hub.ops("worktree.remove")); n != 0 {
		t.Fatalf("removes: %d", n)
	}
	if rows := workerLogRows(t, s); len(rows) != 0 {
		t.Fatalf("rows: %v", rows)
	}
}

// A stale first registration is inconclusive: the clone's identity is proven by
// the next registered candidate, which is then removed.
func TestWorkerWorktreeStaleFirstRegistrationDoesNotDropTheClone(t *testing.T) {
	s, hub, _ := workerFixture(t, workerPR(40, true, "abc123"))
	jobState(s, "job", "completed")
	hub.lists[workerCommon] = []map[string]any{
		listedRow("/work/project", "main"),
		listedRow("/work/gone.wt", "wk/gone"),
		listedRow(workerCwd, "wk/job"),
	}
	if err := s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
		t.Fatal(err)
	}
	removes := hub.ops("worktree.remove")
	if len(removes) != 1 || removes[0]["cwd"] != workerCwd {
		t.Fatalf("removes: %#v", removes)
	}
}

// A clone whose every registration is stale (its directory is gone) is skipped
// for the pass: no pass error, nothing removed, and one skipped row per UTC day.
func TestWorkerWorktreeStaleOnlyCloneIsSkippedNotAnError(t *testing.T) {
	s, hub, _ := workerFixture(t, workerPR(40, true, "abc123"))
	jobState(s, "job", "completed")
	hub.lists[workerCommon] = []map[string]any{
		listedRow("/work/project", "main"),
		listedRow("/work/gone.wt", "wk/gone"),
	}
	for pass := 1; pass <= 2; pass++ {
		if err := s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
			t.Fatalf("pass %d error: %v", pass, err)
		}
	}
	if n := len(hub.ops("worktree.remove")); n != 0 {
		t.Fatalf("removes: %d", n)
	}
	var skips []map[string]any
	for _, r := range reapLogRows(t, s, "example/project") {
		if r["reason"] == "repository-identity-inconclusive" {
			skips = append(skips, r)
		}
	}
	if len(skips) != 1 || skips[0]["result"] != "skipped" {
		t.Fatalf("skipped rows %d, want one per UTC day: %v", len(skips), skips)
	}
}

// The stale-only skip is one row per clone per UTC day, not one per pass: the
// second UTC day gets its own row, and a pass within a day writes nothing.
func TestWorkerWorktreeStaleOnlyCloneWritesOneRowPerUTCDay(t *testing.T) {
	s, hub, _ := workerFixture(t, workerPR(40, true, "abc123"))
	jobState(s, "job", "completed")
	hub.lists[workerCommon] = []map[string]any{
		listedRow("/work/project", "main"),
		listedRow("/work/gone.wt", "wk/gone"),
	}
	skipRows := func() int {
		n := 0
		for _, r := range reapLogRows(t, s, "example/project") {
			if r["reason"] == "repository-identity-inconclusive" {
				n++
			}
		}
		return n
	}
	day1 := time.Date(2026, 11, 27, 9, 0, 0, 0, time.UTC)
	day2 := day1.AddDate(0, 0, 1)
	passes := []struct {
		at   time.Time
		want int
	}{
		{day1, 1},
		{day1.Add(time.Hour), 1},
		{day2, 2},
		{day2.Add(time.Hour), 2},
	}
	for i, p := range passes {
		s.Now = func() time.Time { return p.at }
		if err := s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
			t.Fatalf("pass %d error: %v", i+1, err)
		}
		if n := skipRows(); n != p.want {
			t.Fatalf("pass %d at %s: skipped rows %d, want %d", i+1, p.at.Format(time.DateOnly), n, p.want)
		}
	}
}

// The stale-only skip is its own action, so no worker-worktree or author-sweep
// tally counts the main clone as a made worktree.
func TestWorkerWorktreeStaleOnlyCloneIsOutsideWorktreeTallies(t *testing.T) {
	s, hub, _ := workerFixture(t, workerPR(40, true, "abc123"))
	jobState(s, "job", "completed")
	hub.lists[workerCommon] = []map[string]any{
		listedRow("/work/project", "main"),
		listedRow("/work/gone.wt", "wk/gone"),
	}
	day := time.Date(2026, 11, 27, 9, 0, 0, 0, time.UTC)
	s.Now = func() time.Time { return day }
	if err := s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
		t.Fatal(err)
	}
	if n := len(reapLogRows(t, s, "example/project")); n != 1 {
		t.Fatalf("reap rows %d, want the one skipped row", n)
	}
	var scanned int
	if err := s.workerWorktreeScan(s.Config.Repos, func(workerWorktreeRow) { scanned++ }); err != nil {
		t.Fatal(err)
	}
	if scanned != 0 {
		t.Fatalf("worker worktree rows %d, want 0", scanned)
	}
	res, err := s.livenessForDay(s.Config.Repos, day.Format(reviewerSummaryDay))
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range res.Mechanisms {
		if m.Mechanism == MechAuthorWorktreeSweep && m.Made != 0 {
			t.Fatalf("author-worktree-sweep made %d, want 0", m.Made)
		}
	}
}

// A stale registration beside one whose inspect errors still reports the error:
// an unproven clone is never admitted, and the failure is not hidden as stale.
func TestWorkerWorktreeErroredInspectStillReported(t *testing.T) {
	s, hub, _ := workerFixture(t, workerPR(40, true, "abc123"))
	jobState(s, "job", "completed")
	hub.lists[workerCommon] = []map[string]any{
		listedRow("/work/project", "main"),
		listedRow("/work/gone.wt", "wk/gone"),
		listedRow("/work/err.wt", "wk/err"),
	}
	hub.inspectErr = map[string]string{"/work/err.wt": "worktree_unavailable"}
	err := s.Reap(context.Background(), testRepo, 0, Options{})
	if err == nil || !strings.Contains(err.Error(), "/work/err.wt") {
		t.Fatalf("error %v, want the inspect failure of /work/err.wt", err)
	}
	if n := len(hub.ops("worktree.remove")); n != 0 {
		t.Fatalf("removes: %d", n)
	}
}

// A past removed row does not hide a worktree that is checked out again.
func TestWorkerWorktreeRecreatedAtSamePathIsEvaluated(t *testing.T) {
	s, hub, _ := workerFixture(t, workerPR(40, true, "abc123"))
	jobState(s, "job", "completed")
	row, _ := json.Marshal(reapReceipt{Action: "remove-worktree", Repo: "example/project", PR: 40, Host: "node",
		Worktree: workerCwd, Branch: "wk/job", Head: headSHA, Result: "removed"})
	if err := os.MkdirAll(filepath.Dir(s.reapLog("example/project")), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(s.reapLog("example/project"), append(row, '\n'), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
		t.Fatal(err)
	}
	if n := len(hub.ops("worktree.remove")); n != 1 {
		t.Fatalf("removes: %d", n)
	}
}

// guardFake is a hub host whose inspected identity a test controls.
type guardFake struct {
	reap.Ops
	head    string
	removes int
}

func (f *guardFake) AllPanes(context.Context) ([]reap.Pane, error) { return nil, nil }
func (f *guardFake) Inspect(_ context.Context, path string) (*reap.Worktree, error) {
	return &reap.Worktree{Path: path, Common: workerCommon, Branch: "wk/job", Head: f.head, Repo: "example/project"}, nil
}
func (f *guardFake) WorktreeRemoveDisposable(context.Context, string, string, string, []string, []string, []string, bool) (reap.WorktreeRemoveResult, error) {
	f.removes++
	return reap.WorktreeRemoveResult{Outcome: "removed"}, nil
}

// The candidate tuple is revalidated immediately before the guarded removal:
// a checkout whose head moved on is kept.
func TestWorkerWorktreeIdentityRevalidatedBeforeRemoval(t *testing.T) {
	f := &guardFake{head: "moved"}
	w := &workerPass{s: &Service{Config: repoConfig(t.TempDir())}, r: testRepo, acting: true}
	hs := &reapHost{host: reap.Host{Name: "node", Machine: "node-a"}, ops: f, viaHub: true, trees: map[string]*reap.Worktree{}}
	cand := workerCand{path: workerCwd, branch: "wk/job", head: headSHA, common: workerCommon}
	rec := &reapReceipt{Action: "remove-worktree", Repo: "example/project", Host: "node", Worktree: cand.path, Branch: cand.branch}
	var errs []error
	if got := w.remove(context.Background(), hs, cand, rec, &errs); got.Result != "skipped" || got.Reason != "worktree-changed" {
		t.Fatalf("%v %v", got, errs)
	}
	if f.removes != 0 {
		t.Fatal("removal dispatched for a changed checkout")
	}
	f.head = headSHA
	if got := w.remove(context.Background(), hs, cand, rec, &errs); got.Result != "removed" {
		t.Fatalf("%v %v", got, errs)
	}
	if f.removes != 1 {
		t.Fatalf("removes %d", f.removes)
	}
}

// The older merged-author path never removes a wk/ checkout: the worker pass
// owns it, in whole-repo and PR-scoped passes alike.
func TestNoExecRemovalForWorkerWorktree(t *testing.T) {
	for _, pr := range []int{0, 12} {
		r := &scriptRunner{outs: panegoneWorktreeOuts("/repo")}
		s := svc(t, &workerBranchGH{}, r)
		seedWorktreeReceipt(t, s, "example/project", "/repo.wt")
		if err := s.Reap(context.Background(), testRepo, pr, Options{}); err != nil {
			t.Fatalf("pr %d: %v", pr, err)
		}
		if r.called("worktree\x00remove") || r.called("branch\x00-d") {
			t.Fatalf("pr %d removed a wk/ checkout: %q", pr, r.calls)
		}
	}
}

// workerBranchGH is a merged pull on the worktree's own wk/ branch, so the
// older path is offered the checkout the worker pass owns.
type workerBranchGH struct{ reapGH }

func (workerBranchGH) MergedPulls(context.Context, string, string, time.Time) ([]github.Pull, error) {
	p := mergedPull
	p.Head.Ref = "wk/x"
	return []github.Pull{p}, nil
}

func (workerBranchGH) Pull(context.Context, string, int) (github.Pull, error) {
	p := mergedPull
	p.Head.Ref = "wk/x"
	return p, nil
}

// The older merged-author path checks processes before its next removal.
func TestMergedPathProcessCheck(t *testing.T) {
	orig := mergedProcessEvidence
	t.Cleanup(func() { mergedProcessEvidence = orig })
	mergedProcessEvidence = func(context.Context, *Service) (procEvidence, error) {
		return procEvidence{cwds: []string{"/repo.wt/sub"}}, nil
	}
	outs := panegoneWorktreeOuts("/repo")
	keyBranch := key("git", "-C", "/repo.wt", "branch", "--show-current")
	outs[keyBranch] = "feat/x\n"
	outs[key("git", "-C", "/repo", "merge-base", "--is-ancestor", "feat/x", "origin/main")] = ""
	outs[key("git", "-C", "/repo", "branch", "-d", "feat/x")] = ""
	delete(outs, key("git", "-C", "/repo", "worktree", "remove", "/repo.wt"))
	r := &scriptRunner{outs: outs}
	s := svc(t, &featGH{}, r)
	if err := s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
		t.Fatal(err)
	}
	if r.called("worktree\x00remove") {
		t.Fatal("removed a checkout a process holds")
	}
	var saw bool
	for _, row := range reapLogRows(t, s, "example/project") {
		if row["reason"] == "process-in-use" {
			saw = true
		}
	}
	if !saw {
		t.Fatal("process-in-use not recorded")
	}
}

// featGH is the merged pull on a non-worker branch the older path cleans.
type featGH struct{ reapGH }

func (featGH) MergedPulls(context.Context, string, string, time.Time) ([]github.Pull, error) {
	p := mergedPull
	p.Head.Ref = "feat/x"
	return []github.Pull{p}, nil
}

type handoverGH struct {
	*workerGH
	refs         []github.Ref
	commits      map[string]github.Commit
	pull         []github.Commit
	lists, reads int
	pullCalls    int
	failRead     bool
	err          error
}

func (g *handoverGH) HandoverRefs(context.Context, string) ([]github.Ref, error) {
	g.lists++
	return g.refs, g.err
}
func (g *handoverGH) Commit(ctx context.Context, repo, sha string) (github.Commit, error) {
	if v, ok := g.commits[sha]; ok {
		g.reads++
		if g.failRead {
			return github.Commit{}, fmt.Errorf("duplicate read of %s", sha)
		}
		return v, nil
	}
	return g.workerGH.Commit(ctx, repo, sha)
}
func (g *handoverGH) PullCommits(context.Context, string, int) ([]github.Commit, error) {
	g.pullCalls++
	return g.pull, nil
}

func (g *handoverGH) add(job, sha string, second int64) {
	v := github.Commit{SHA: sha, Parents: []github.Ref{{SHA: headSHA}}}
	v.Commit.Committer.Date = time.Unix(second, 0)
	v.Commit.Message = "panewire hand-over snapshot of " + job
	g.commits[sha] = v
	g.refs = append(g.refs, github.Ref{Ref: "refs/panewire/handover/" + job + "/" + sha, SHA: sha})
}

// hkJobRecord decodes a job record of the shape hk returns (handoffkeep
// docs/jobs.md): host, state, task and the checkout's origin, branch and head,
// and no directory.
func hkJobRecord(t *testing.T, state, branch string) integrations.JobRecord {
	t.Helper()
	var job integrations.JobRecord
	body := fmt.Sprintf(`{"job_id":"first","task_id":3074,"host":"node-a","state":%q,
		"worktree":{"origin":"git@github.com:example/project.git","branch":%q,"head":%q}}`, state, branch, headSHA)
	if err := json.Unmarshal([]byte(body), &job); err != nil {
		t.Fatal(err)
	}
	return job
}

func handoverFix(t *testing.T) (*Service, *fakeReapHub, *handoverGH) {
	t.Helper()
	useInProcessHub(t)
	s, h, gh := expendableFixture(t, workerPR(40, true, "abc123"))
	s.Config.Reap.HandoverCheckouts = true
	g := &handoverGH{workerGH: gh, commits: map[string]github.Commit{}}
	g.add("first", "snap1", 1)
	s.GH = g
	s.Sink.(*jobSink).recs["first"] = hkJobRecord(t, "lost", "wk/job")
	h.removeOutcome = "dirty"
	h.onRemove = func(args map[string]any) {
		if v, ok := args["snapshot"].(map[string]any); ok {
			h.removeOutcome = "removed"
			h.removeExtra = map[string]any{"snapshot": v["commit"]}
		}
	}
	return s, h, g
}

func TestReapHandoverRequestsAndRecord(t *testing.T) {
	for _, released := range []bool{false, true} {
		t.Run(fmt.Sprint("released=", released), func(t *testing.T) {
			s, h, g := handoverFix(t)
			ref := g.refs[0].Ref
			if released {
				g.refs = nil
				// Another checkout kept its ref at the very same parent.
				g.add("foreign", "elsewhere", 2)
				s.Sink.(*jobSink).recs["foreign"] = hkJobRecord(t, "completed", "wk/elsewhere")
				g.pull = []github.Commit{g.commits["snap1"]}
				ref = "refs/pull/40/head"
			}
			saved := map[string]any{"path": "notes", "sha256": "digest", "attachment": "a"}
			files := []any{saved, map[string]any{"path": "more", "sha256": "digest2", "attachment": "b"}}
			h.onRemove = func(args map[string]any) {
				if args["snapshot"] != nil {
					h.removeOutcome = "removed"
					h.removeExtra = map[string]any{"snapshot": "snap1"}
					if !released {
						h.removeExtra["saved"] = files
						h.removeExtra["saved_total"] = 2
						h.removeExtra["saved_document"] = "handover-untracked/first/sha256/list"
					}
				}
			}
			rows := reapOnce(t, s, expendableRepo())
			ops := h.ops("worktree.remove")
			want := map[string]any{"commit": "snap1", "ref": ref, "job": "first", "task": float64(3074)}
			if len(ops) != 2 || ops[0]["disposable"] == nil || ops[0]["expendable"] == nil || ops[0]["snapshot"] != nil || len(ops[1]) != 5 || !reflect.DeepEqual(ops[1]["snapshot"], want) {
				t.Fatalf("requests %v rows %v", ops, rows)
			}
			for _, k := range []string{"cwd", "expect_head", "base", "regenerable"} {
				if !reflect.DeepEqual(ops[0][k], ops[1][k]) {
					t.Fatal(ops)
				}
			}
			if len(rows) != 2 || rows[0]["result"] != "would-remove" || rows[1]["result"] != "removed" {
				t.Fatal(rows)
			}
			for _, r := range rows {
				if r["snapshot"] != "snap1" || r["snapshot_ref"] != ref || r["job"] != "first" || r["task"] != "3074" {
					t.Fatal(r)
				}
			}
			if released {
				for _, field := range []string{"saved_files", "saved_total", "saved_document"} {
					if _, present := rows[1][field]; present {
						t.Fatal(rows)
					}
				}
			} else if !reflect.DeepEqual(rows[1]["saved_files"], files) || rows[1]["saved_total"] != float64(2) || rows[1]["saved_document"] != "handover-untracked/first/sha256/list" {
				t.Fatal(rows)
			}
		})
	}
}

// hk 11904: a record as hk returns it, with no directory, names its checkout by
// host, origin and branch.
func TestReapHandoverJobRecord(t *testing.T) {
	for _, tc := range []struct {
		name  string
		asked bool
		edit  func(*integrations.JobRecord)
	}{
		{"as hk returns it", true, func(*integrations.JobRecord) {}},
		{"origin in another case and form", true, func(j *integrations.JobRecord) { j.Worktree.Origin = "https://github.com/Example/Project" }},
		{"another host", false, func(j *integrations.JobRecord) { j.Host = "node-b" }},
		{"another origin", false, func(j *integrations.JobRecord) { j.Worktree.Origin = "git@github.com:example/other.git" }},
		{"no origin", false, func(j *integrations.JobRecord) { j.Worktree.Origin = "" }},
		{"another branch", false, func(j *integrations.JobRecord) { j.Worktree.Branch = new("wk/other") }},
		{"no branch", false, func(j *integrations.JobRecord) { j.Worktree.Branch = nil }},
		{"no worktree", false, func(j *integrations.JobRecord) { j.Worktree = nil }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, h, _ := handoverFix(t)
			jobs := s.Sink.(*jobSink).recs
			job := jobs["first"]
			if job.Cwd != "" {
				t.Fatal(job)
			}
			tc.edit(&job)
			jobs["first"] = job
			rows := reapOnce(t, s, testRepo)
			asked := slices.ContainsFunc(h.ops("worktree.remove"), func(a map[string]any) bool { return a["snapshot"] != nil })
			result := "skipped"
			if tc.asked {
				result = "removed"
			}
			if asked != tc.asked || rows[len(rows)-1]["result"] != result {
				t.Fatalf("asked %v rows %v", asked, rows)
			}
		})
	}
}

func TestReapHandoverKeeps(t *testing.T) {
	for _, tc := range []struct {
		name, reason string
		calls, lists int
	}{
		{"off", "dirty", 1, 0},
		{"guard unpushed", "unpushed", 2, 1},
		{"open", "open-pr", 0, 0},
		{"locked", "locked", 1, 0},
		{"no parent", "dirty", 1, 1},
		{"multiple parents", "dirty", 1, 1},
		{"missing", "dirty", 1, 1},
		{"host", "dirty", 1, 1},
		{"origin", "dirty", 1, 1},
		{"branch", "dirty", 1, 1},
		{"no worktree", "dirty", 1, 1},
		{"active", "snapshot-job-active:running", 1, 1},
		{"task", "snapshot-task-mismatch", 1, 1},
		{"absent", "snapshot-task-mismatch", 1, 1},
		{"hk", "snapshot-unread", 1, 1},
		{"github", "snapshot-unread", 1, 1},
		{"pane", "pane-in-use", 1, 1},
		{"old node", "dirty", 2, 1},
		{"unsaved", "untracked-unsaved", 2, 1},
		{"unavailable", "snapshot-unavailable", 2, 1},
		{"process", "process-in-use", 2, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, h, g := handoverFix(t)
			jobs := s.Sink.(*jobSink).recs
			job := jobs["first"]
			switch tc.name {
			case "guard unpushed":
				h.removeOutcome = "unpushed"
				h.removeUnknown = []string{"snapshot"}
			case "off":
				s.Config.Reap.HandoverCheckouts = false
			case "open":
				g.open = []github.Pull{workerPR(41, false, "")}
			case "locked":
				h.removeOutcome = "locked"
			case "no parent":
				g.commits["snap1"].Parents[0].SHA = "other"
			case "multiple parents":
				v := g.commits["snap1"]
				v.Parents = append(v.Parents, github.Ref{SHA: "other"})
				g.commits["snap1"] = v
			case "host":
				job.Host = "node-b"
			case "origin":
				job.Worktree.Origin = "git@github.com:example/other.git"
			case "branch":
				job.Worktree.Branch = new("wk/other")
			case "no worktree":
				job.Worktree = nil
			case "active":
				job.State = "running"
			case "task":
				job.TaskID = new(int64(8))
			case "absent":
				job.TaskID = nil
			case "hk":
				s.Sink = jobReadErrs{jobSink: s.Sink.(*jobSink), errs: map[string]error{"first": fmt.Errorf("hk unavailable")}}
			case "github":
				g.err = fmt.Errorf("ref read failed")
			case "pane":
				h.onRemove = func(map[string]any) { h.agents["panes"] = []any{map[string]any{"pane_id": "w3:p1", "cwd": workerCwd}} }
			case "old node":
				h.removeUnknown = []string{"snapshot"}
			case "unsaved", "unavailable", "process":
				h.onRemove = func(args map[string]any) {
					if args["snapshot"] != nil {
						h.removeOutcome = tc.reason
						h.removeExtra = map[string]any{"files": []string{"notes"}, "files_total": 1, "reason": "too_large"}
					}
				}
			}
			jobs["first"] = job
			if tc.name == "missing" {
				delete(jobs, "first")
			}
			// A released snapshot must not override a refusal for this checkout.
			switch tc.name {
			case "active", "task", "absent", "hk":
				g.add("other", "released", 3)
				g.refs = g.refs[:1]
				g.pull = []github.Commit{g.commits["released"]}
				other := jobs["first"]
				other.State = "completed"
				other.TaskID = new(int64(3074))
				jobs["other"] = other
			}
			rows := reapOnce(t, s, testRepo)
			calls := h.ops("worktree.remove")
			if len(rows) == 0 || rows[len(rows)-1]["reason"] != tc.reason || len(calls) != tc.calls || g.lists != tc.lists {
				t.Fatalf("rows %v calls %v lists %d", rows, calls, g.lists)
			}
			if len(calls) > 0 && calls[0]["snapshot"] != nil {
				t.Fatal(calls)
			}
			if tc.name == "github" && rows[0]["error"] == nil {
				t.Fatal(rows)
			}
			if tc.name == "unsaved" && (rows[1]["unsaved_reason"] != "too_large" || rows[1]["snapshot"] != "snap1" || rows[1]["files_total"] != float64(1) || toStrings(rows[1]["files"])[0] != "notes") {
				t.Fatal(rows)
			}
		})
	}
}

func TestReapHandoverUnpushed(t *testing.T) {
	for _, why := range []string{"", "reverted", "watch-pending", "unpushed"} {
		t.Run("keep="+why, func(t *testing.T) {
			s, h, g := handoverFix(t)
			g.closed[0].Head.SHA = "other"
			s.GH = &unpushedHandover{g}
			switch why {
			case "reverted":
				g.recovery = &github.Pull{Merged: true, MergedAt: rfc(time.Now().Add(-time.Minute)), MergeCommitSHA: "rev"}
			case "watch-pending":
				if e := os.Remove(filepath.Join(s.state(testRepo.Name), "last-green")); e != nil {
					t.Fatal(e)
				}
			case "unpushed":
				g.refs = nil
			}
			rows := reapOnce(t, s, testRepo)
			calls := h.ops("worktree.remove")
			if why == "" {
				if len(calls) != 1 || calls[0]["snapshot"] == nil || len(rows) != 2 || rows[1]["result"] != "removed" {
					t.Fatalf("%v %v", calls, rows)
				}
			} else if len(calls) != 0 || len(rows) != 1 || rows[0]["reason"] != why {
				t.Fatalf("%v %v", calls, rows)
			}
		})
	}
}

type unpushedHandover struct{ *handoverGH }

func (*unpushedHandover) Ancestor(_ context.Context, _, older, _ string) (bool, error) {
	return older != headSHA, nil
}
func (*unpushedHandover) Head(context.Context, string, string) (string, error) { return "other", nil }

func TestReapHandoverRetry(t *testing.T) {
	for _, last := range []string{"snapshot-mismatch", "snapshot-unavailable", "removed"} {
		t.Run(last, func(t *testing.T) {
			s, h, g := handoverFix(t)
			g.add("first", "snap4", 4)
			g.add("first", "snap2", 2)
			g.add("first", "snap3", 3)
			var tried []string
			h.onRemove = func(a map[string]any) {
				if v, ok := a["snapshot"].(map[string]any); ok {
					sha := v["commit"].(string)
					tried = append(tried, sha)
					h.removeOutcome = "snapshot-mismatch"
					if len(tried) == 2 {
						h.removeOutcome = last
					}
					h.removeExtra = map[string]any{"snapshot": sha, "files": []string{sha + ".txt"}, "files_total": 1}
				}
			}
			rows := reapOnce(t, s, testRepo)
			want := []string{"snap4", "snap3"}
			if last == "snapshot-mismatch" {
				want = append(want, "snap2")
			}
			for i, sha := range want[:len(want)-1] {
				if len(rows) <= 2*i+1 {
					t.Fatal(rows)
				}
				row := rows[2*i+1]
				if row["snapshot"] != sha || row["reason"] != "snapshot-mismatch" || !reflect.DeepEqual(row["files"], []any{sha + ".txt"}) {
					t.Fatalf("missing refusal for %s: %v", sha, rows)
				}
			}
			if !reflect.DeepEqual(want, tried) || rows[len(rows)-1]["snapshot"] != want[len(want)-1] {
				t.Fatalf("%v %v", tried, rows)
			}
		})
	}
}

func TestReapHandoverLostAnswer(t *testing.T) {
	s, h, _ := handoverFix(t)
	h.onRemove = func(a map[string]any) {
		if a["snapshot"] != nil {
			h.removeErr = "timeout"
		}
	}
	err := s.Reap(context.Background(), testRepo, 0, Options{})
	rows := workerLogRows(t, s)
	if err == nil || len(rows) != 2 || rows[0]["result"] != "would-remove" || rows[0]["snapshot"] != "snap1" || rows[1]["result"] != "error" || rows[1]["error"] == nil {
		t.Fatalf("%v %v", err, rows)
	}
}

func TestReapHandoverTwoPasses(t *testing.T) {
	useInProcessHub(t)
	f := newShareFix(t)
	f.s.Config.Reap.HandoverCheckouts = true
	g := &handoverGH{workerGH: f.gh, commits: map[string]github.Commit{}}
	f.s.GH = g
	for i := 1; i <= 3; i++ {
		name := fmt.Sprint("job", i)
		f.add("node", name, "completed")
		f.merged(40+i, name, headSHA, mergedPull.MergeCommitSHA)
		f.asHKRecord(name)
		g.add(name, fmt.Sprint("snap", i), int64(i))
	}
	f.hub.removeOutcome = "dirty"
	f.hub.removeUnknown = []string{"snapshot"}
	for pass := 1; pass <= 2; pass++ {
		rows, errs := f.run(context.Background(), f.scan(t), false)
		if len(errs) != 0 || len(rows) != 6 || g.lists != pass || g.reads != 3 || len(f.hub.ops("worktree.remove")) != 6*pass {
			t.Fatalf("pass %d lists %d reads %d rows %v errors %v", pass, g.lists, g.reads, rows, errs)
		}
	}
}

func TestReapHandoverShadow(t *testing.T) {
	s, h, g := handoverFix(t)
	s.Config.Reap.Act = false
	rows := reapOnce(t, s, testRepo)
	if g.lists != 0 || len(h.ops("worktree.remove")) != 0 || len(rows) != 1 || rows[0]["result"] != "would-remove" {
		t.Fatal(rows)
	}
}

func TestReapHandoverRetryRefreshesJob(t *testing.T) {
	for _, tc := range []struct{ change, reason string }{
		{"restart", "snapshot-job-active:running"},
		{"host", "dirty"},
		{"branch", "dirty"},
		{"task", "snapshot-task-mismatch"},
		{"missing", "dirty"},
		{"read", "snapshot-unread"},
	} {
		t.Run(tc.change, func(t *testing.T) {
			s, h, g := handoverFix(t)
			g.add("first", "snap2", 2)
			sink := s.Sink.(*jobSink)
			failures := map[string]error{}
			s.Sink = jobReadErrs{jobSink: sink, errs: failures}
			h.onRemove = func(args map[string]any) {
				if args["snapshot"] == nil {
					return
				}
				h.removeOutcome = "snapshot-mismatch"
				job := sink.recs["first"]
				switch tc.change {
				case "restart":
					job.State = "running"
				case "host":
					job.Host = "node-b"
				case "branch":
					job.Worktree = &integrations.JobWorktree{Origin: job.Worktree.Origin, Branch: new("wk/other")}
				case "task":
					job.TaskID = new(int64(8))
				case "read":
					failures["first"] = fmt.Errorf("job read failed")
				}
				sink.recs["first"] = job
				if tc.change == "missing" {
					delete(sink.recs, "first")
				}
			}
			rows := reapOnce(t, s, testRepo)
			if calls := h.ops("worktree.remove"); len(calls) != 2 || len(rows) != 3 || rows[2]["reason"] != tc.reason || rows[2]["snapshot"] != "snap1" {
				t.Fatalf("requests %v rows %v", calls, rows)
			}
		})
	}
}

type restartAtRevert struct {
	*unpushedHandover
	restart func()
}

func (g *restartAtRevert) WatchRevert(context.Context, string, int, string) (*github.Pull, error) {
	g.restart()
	return nil, nil
}

func TestReapHandoverFirstRequestRefreshesJob(t *testing.T) {
	s, h, g := handoverFix(t)
	g.closed[0].Head.SHA = "other"
	s.GH = &restartAtRevert{&unpushedHandover{g}, func() {
		jobs := s.Sink.(*jobSink).recs
		job := jobs["first"]
		job.State = "running"
		jobs["first"] = job
	}}
	rows := reapOnce(t, s, testRepo)
	if calls := h.ops("worktree.remove"); len(calls) != 0 || len(rows) != 1 || rows[0]["reason"] != "snapshot-job-active:running" {
		t.Fatalf("requests %v rows %v", calls, rows)
	}
}

func TestReapHandoverHeadReadOnce(t *testing.T) {
	s, h, g := handoverFix(t)
	pr := &g.closed[0]
	msg := pr.Body
	pr.Body = ""
	pr.Head.SHA = "snap1"
	v := g.commits["snap1"]
	v.Commit.Message += "\n\n" + msg
	g.commits["snap1"] = v
	g.pull = []github.Commit{v}
	s.GH = &unpushedHandover{g}
	rows := reapOnce(t, s, testRepo)
	if g.reads != 1 || len(h.ops("worktree.remove")) != 1 || len(rows) != 2 || rows[1]["result"] != "removed" {
		t.Fatalf("commit reads %d rows %v", g.reads, rows)
	}
}

func TestReapHandoverMixedHistory(t *testing.T) {
	s, h, g := handoverFix(t)
	g.add("first", "snap2", 2)
	g.add("first", "snap3", 3)
	g.add("first", "snap4", 4)
	// The third snapshot exists on both routes. Prefer its retained ref.
	g.refs = []github.Ref{g.refs[0], g.refs[2]}
	for _, sha := range []string{"snap2", "snap3", "snap4"} {
		g.pull = append(g.pull, g.commits[sha])
	}
	h.onRemove = func(a map[string]any) {
		if a["snapshot"] != nil {
			h.removeOutcome = "snapshot-mismatch"
		}
	}
	rows := reapOnce(t, s, testRepo)
	calls := h.ops("worktree.remove")
	if len(calls) != 4 {
		t.Fatalf("calls %v rows %v", calls, rows)
	}
	for i, sha := range []string{"snap4", "snap3", "snap2"} {
		ref := "refs/pull/40/head"
		if sha == "snap3" {
			ref = g.refs[1].Ref
		}
		v := calls[i+1]["snapshot"].(map[string]any)
		if v["commit"] != sha || v["ref"] != ref {
			t.Fatalf("calls %v", calls)
		}
	}
}

func TestReapHandoverReleasedHead(t *testing.T) {
	for _, empty := range []bool{false, true} {
		t.Run(fmt.Sprint("empty=", empty), func(t *testing.T) {
			s, h, g := handoverFix(t)
			g.refs = nil
			pr := &g.closed[0]
			pr.Head.SHA = "snap1"
			v := g.commits["snap1"]
			v.Commit.Message += "\n\n" + pr.Body
			g.pull = []github.Commit{v}
			if empty {
				pr.Body = ""
				g.failRead = true
			}
			rows := reapOnce(t, s, testRepo)
			ops := h.ops("worktree.remove")
			want := map[string]any{"commit": "snap1", "ref": "refs/pull/40/head", "job": "first", "task": float64(3074)}
			if len(rows) != 2 || rows[1]["result"] != "removed" || len(ops) != 2 || !reflect.DeepEqual(ops[1]["snapshot"], want) || g.reads != 0 {
				t.Fatalf("reads %d requests %v rows %v", g.reads, ops, rows)
			}
		})
	}
}

func TestReapHandoverPullCacheLifetime(t *testing.T) {
	s, _, g := handoverFix(t)
	cacheSize := func() int {
		reapHeadMu.Lock()
		defer reapHeadMu.Unlock()
		return len(reapHeadCommits)
	}
	// Warm the ordinary PR head and retained ref once. No snapshot fits.
	ref := g.commits["snap1"]
	ref.Parents = []github.Ref{{SHA: "other"}}
	g.commits["snap1"] = ref
	var want int
	for pass := range 3 {
		g.closed[0].Number = 40 + pass
		g.pull = nil
		for i := range github.PullCommitsLimit {
			v := ref
			v.SHA = fmt.Sprintf("%d-%d", pass, i)
			g.pull = append(g.pull, v)
		}
		rows := reapOnce(t, s, testRepo)
		if len(rows) != pass+1 || rows[pass]["reason"] != "dirty" || g.pullCalls != pass+1 {
			t.Fatalf("pass %d: pull calls %d rows %v", pass, g.pullCalls, rows)
		}
		if pass == 0 {
			want = cacheSize()
		} else if got := cacheSize(); got != want {
			t.Errorf("pass %d: process cache has %d entries, want %d", pass, got, want)
		}
	}
}

func TestReapHandoverSharesPullAcrossCheckouts(t *testing.T) {
	useInProcessHub(t)
	f := newShareFix(t)
	f.s.Config.Reap.HandoverCheckouts = true
	f.add("node", "job", "completed")
	f.add("second", "job", "completed")
	f.asHKRecord("job")
	f.merged(40, "job", headSHA, mergedPull.MergeCommitSHA)
	g := &handoverGH{workerGH: f.gh}
	f.s.GH = g
	f.hub.removeOutcome = "dirty"
	rows, errs := f.stage(t, 5*time.Second)
	if len(errs) != 0 || len(rows) != 2 || rows[0].Reason != "dirty" || rows[1].Reason != "dirty" || g.pullCalls != 1 {
		t.Fatalf("pull calls %d, want 1 for two dirty checkouts, got %d rows, errors %v", g.pullCalls, len(rows), errs)
	}
}

func TestReapHandoverPullLimit(t *testing.T) {
	s, h, g := handoverFix(t)
	g.refs = nil
	for i := range github.PullCommitsLimit {
		v := g.commits["snap1"]
		v.SHA = fmt.Sprint(i)
		v.Parents = []github.Ref{{SHA: "other"}}
		g.pull = append(g.pull, v)
	}
	rows := reapOnce(t, s, testRepo)
	ops := h.ops("worktree.remove")
	if len(rows) != 1 || rows[0]["reason"] != "dirty" || len(ops) != 1 || ops[0]["snapshot"] != nil || g.reads != 0 {
		t.Fatalf("requests %v rows %v", ops, rows)
	}
}

func TestReapHandoverNodeLost(t *testing.T) {
	s, h, _ := handoverFix(t)
	h.onRemove = func(args map[string]any) {
		if args["snapshot"] != nil {
			h.removeErr = "node_lost"
			h.errStatus = map[string]int{"worktree.remove": 503}
		}
	}
	err := s.Reap(context.Background(), testRepo, 0, Options{})
	_, skips, kept := SplitReapRepoError(err)
	rows := workerLogRows(t, s)
	if !reflect.DeepEqual(skips, []HostSkip{{Host: "node", Reason: "node_lost"}}) || kept != nil || len(rows) != 2 || rows[1]["result"] != "error" {
		t.Fatalf("skips %v err %v rows %v", skips, err, rows)
	}
}
