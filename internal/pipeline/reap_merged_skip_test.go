package pipeline

import (
	"context"
	"encoding/json"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/mergewake/internal/github"
	"github.com/mgh3326/mergewake/internal/integrations"
)

// mergedStage is the telemetry name of the merged-PR stage of a pass.
const mergedStage = "merged PRs"

// stageCalls counts the calls the merged-PR stage made, told from the other
// stages by the stage the pass's telemetry has open.
type stageCalls struct {
	tel    *ReapTelemetry
	counts map[string]int
}

func (c *stageCalls) add(call string) {
	c.tel.mu.Lock()
	defer c.tel.mu.Unlock()
	if c.tel.open != nil && c.tel.open.name == mergedStage {
		c.counts[call]++
	}
}

// stageGH lists one merged PR and counts the merged-PR stage's GitHub reads.
type stageGH struct {
	*workerGH
	calls  *stageCalls
	listed []github.Pull
	// pulled names every PR Pull was asked for, in any stage.
	pulled []int
}

func (g *stageGH) MergedPulls(context.Context, string, string, time.Time) ([]github.Pull, error) {
	return g.listed, nil
}

func (g *stageGH) Pull(ctx context.Context, repo string, n int) (github.Pull, error) {
	g.calls.add("Pull")
	g.pulled = append(g.pulled, n)
	p, err := g.workerGH.Pull(ctx, repo, n)
	// GitHub's single-PR read carries the merge commit its list body lacks.
	p.MergeCommitSHA = "abc123"
	return p, err
}

func (g *stageGH) Ancestor(ctx context.Context, repo, older, newer string) (bool, error) {
	g.calls.add("Ancestor")
	return g.workerGH.Ancestor(ctx, repo, older, newer)
}

func (g *stageGH) WatchRevert(ctx context.Context, repo string, n int, sha string) (*github.Pull, error) {
	g.calls.add("WatchRevert")
	return g.workerGH.WatchRevert(ctx, repo, n, sha)
}

func (g *stageGH) Commit(ctx context.Context, repo, sha string) (github.Commit, error) {
	g.calls.add("Commit")
	return g.workerGH.Commit(ctx, repo, sha)
}

// stageSink counts the merged-PR stage's hk reads.
type stageSink struct {
	*jobSink
	calls *stageCalls
}

func (s *stageSink) TaskJob(ctx context.Context, task string) (string, string, error) {
	s.calls.add("TaskJob")
	return s.jobSink.TaskJob(ctx, task)
}

func (s *stageSink) Job(ctx context.Context, id string) (integrations.JobRecord, error) {
	s.calls.add("Job")
	return s.jobSink.Job(ctx, id)
}

type mergedStageFixture struct {
	s     *Service
	hub   *fakeReapHub
	gh    *stageGH
	calls *stageCalls
	out   *strings.Builder
	ctx   context.Context
}

// newMergedStageFixture is one hub host whose worktree of merged PR 40, on
// branch, is named by an agent pane, an earlier reap row and the job record of
// the PR's task. The pane closes after the host scan read it, so nothing uses
// the worktree at removal. The PR's head is past the worktree's, its list body has no merge
// commit and main's green head is past the merge: the merged-PR stage needs
// every one of its GitHub reads to decide the worktree.
func newMergedStageFixture(t *testing.T, branch string) *mergedStageFixture {
	t.Helper()
	p := workerPR(40, true, "")
	p.Head.Ref, p.Head.SHA = branch, "bbbb2222"
	s, hub, gh := workerFixture(t, p)
	out := &strings.Builder{}
	s.Out = out
	hub.agents["agents"] = []any{map[string]any{"pane_id": "w1:p1", "agent": "claude", "cwd": workerCwd}}
	hub.branches[workerCwd] = branch
	hub.lists[workerCommon] = []map[string]any{listedRow("/work/project", "main"), listedRow(workerCwd, branch)}
	sink := s.Sink.(*jobSink)
	sink.jobs["3074"] = "job"
	sink.recs["job"] = integrations.JobRecord{State: "completed", Host: "node-a", Cwd: workerCwd, Label: "job",
		Worktree: &integrations.JobWorktree{Origin: "git@github.com:example/project.git", Branch: new(branch)}}
	greenHead(t, s, testRepo, "later-green")

	ctx, tel := WithReapTelemetry(context.Background())
	calls := &stageCalls{tel: tel, counts: map[string]int{}}
	// The hub answers a node command on its own goroutine, holding its lock,
	// while the pass waits in the stage that sent it. The pane is gone from the
	// node once the host scan has inspected it.
	hub.onInspect = func() {
		hub.agents["agents"] = []any{}
		calls.add("inspect")
	}
	stage := &stageGH{workerGH: gh, calls: calls, listed: []github.Pull{p}}
	s.GH = stage
	s.Sink = &stageSink{jobSink: sink, calls: calls}
	return &mergedStageFixture{s: s, hub: hub, gh: stage, calls: calls, out: out, ctx: ctx}
}

// pendingRow is an earlier pass's row of PR 40's worktree on branch.
func pendingRow(branch string) reapReceipt {
	return reapReceipt{Action: "remove-worktree", PR: 40, Host: "node", Worktree: workerCwd, Branch: branch, Result: "skipped", Reason: "watch-pending"}
}

// newRows are the rows written after the seeded ones, one line of
// action|pr|host|result|reason|source each.
func newRows(t *testing.T, s *Service, seeded int) []string {
	t.Helper()
	var out []string
	for _, r := range reapLogRows(t, s, testRepo.Name)[seeded:] {
		field := func(k string) string {
			v, ok := r[k]
			if !ok {
				return ""
			}
			b, err := json.Marshal(v)
			if err != nil {
				t.Fatal(err)
			}
			return strings.Trim(string(b), `"`)
		}
		out = append(out, strings.Join([]string{field("action"), field("pr"), field("host"), field("result"), field("reason"), field("source")}, "|"))
	}
	return out
}

// printedSummary is the reap line of a pass: the value of its audit record.
func printedSummary(t *testing.T, out *strings.Builder) map[string]any {
	t.Helper()
	for line := range strings.Lines(out.String()) {
		var rec struct {
			Command string         `json:"command"`
			Value   map[string]any `json:"value"`
		}
		if json.Unmarshal([]byte(line), &rec) == nil && rec.Command == "reap" {
			return rec.Value
		}
	}
	t.Fatalf("no reap line in %q", out.String())
	return nil
}

// A whole-repo pass reads nothing for a merged wk/ PR in the merged-PR stage and
// writes no row there; the worker-worktree stage still removes the worktree.
func TestReapMergedStageSkipsWorkerBranchPR(t *testing.T) {
	f := newMergedStageFixture(t, "wk/job")
	seedReapRows(t, f.s, testRepo.Name, pendingRow("wk/job"))
	if err := f.s.Reap(f.ctx, testRepo, 0, Options{}); err != nil {
		t.Fatal(err)
	}
	if len(f.calls.counts) != 0 {
		t.Errorf("merged-PR stage calls = %v, want none", f.calls.counts)
	}
	want := []string{"remove-worktree|40|node|removed||" + workerSource}
	if got := newRows(t, f.s, 1); !slices.Equal(got, want) {
		t.Errorf("rows = %q, want %q", got, want)
	}
	removes := f.hub.ops("worktree.remove")
	if len(removes) != 1 || removes[0]["cwd"] != workerCwd {
		t.Errorf("removes = %#v, want the worker stage's one of %s", removes, workerCwd)
	}
	summary := printedSummary(t, f.out)
	worktrees, misses := jobReach(t, summary)
	if summary["prs_scanned"] != float64(1) || summary["job_records"].(map[string]any)["prs"] != float64(0) || worktrees != 0 || len(misses) != 0 {
		t.Errorf("reap line = %v, want prs_scanned 1 and empty job_records", summary)
	}
}

// The merged-PR stage handles a PR on any other branch as before: the same
// reads, rows and removal.
func TestReapMergedStageKeepsOtherBranchPR(t *testing.T) {
	f := newMergedStageFixture(t, "feat/job")
	seedReapRows(t, f.s, testRepo.Name, pendingRow("feat/job"))
	if err := f.s.Reap(f.ctx, testRepo, 0, Options{}); err != nil {
		t.Fatal(err)
	}
	// Ancestor is asked for the worktree's head and for the watch verdict.
	want := map[string]int{"TaskJob": 1, "Job": 1, "Ancestor": 2, "Pull": 1, "WatchRevert": 1, "inspect": 1}
	if !maps.Equal(f.calls.counts, want) {
		t.Errorf("merged-PR stage calls = %v, want %v", f.calls.counts, want)
	}
	rows := []string{"remove-worktree|40|node|removed||pane", "delete-branch|40|node|deleted||"}
	if got := newRows(t, f.s, 1); !slices.Equal(got, rows) {
		t.Errorf("rows = %q, want %q", got, rows)
	}
	removes := f.hub.ops("worktree.remove")
	if len(removes) != 1 || removes[0]["cwd"] != workerCwd {
		t.Errorf("removes = %#v, want one of %s", removes, workerCwd)
	}
	summary := printedSummary(t, f.out)
	worktrees, misses := jobReach(t, summary)
	if summary["prs_scanned"] != float64(1) || summary["job_records"].(map[string]any)["prs"] != float64(1) || worktrees != 1 || len(misses) != 0 {
		t.Errorf("reap line = %v", summary)
	}
}

// A --pr run of a merged wk/ PR is a question a person asked: the merged-PR
// stage reads and writes its rows for it as before.
func TestReapSinglePRKeepsWorkerBranchRows(t *testing.T) {
	f := newMergedStageFixture(t, "wk/job")
	seedReapRows(t, f.s, testRepo.Name, reapReceipt{Action: "close-pane", PR: 40, Host: "node", Worktree: workerCwd, Branch: "wk/job", Result: "closed"})
	if err := os.Remove(filepath.Join(f.s.state(testRepo.Name), "last-green")); err != nil {
		t.Fatal(err)
	}
	if err := f.s.Reap(f.ctx, testRepo, 40, Options{}); err != nil {
		t.Fatal(err)
	}
	want := []string{"remove-worktree|40||skipped|watch-pending|"}
	if got := newRows(t, f.s, 1); !slices.Equal(got, want) {
		t.Errorf("rows = %q, want %q", got, want)
	}
	if f.calls.counts["WatchRevert"] != 1 {
		t.Errorf("merged-PR stage calls = %v, want the revert check", f.calls.counts)
	}
}

// A PR past the listing horizon is not fetched once any row names it on a wk/
// branch: nothing would use the answer. A PR no row names so is fetched, and
// the branch its head turns out to be on is recorded (hk 10933).
func TestReapRefetchIgnoresWorkerBranchRemovalRows(t *testing.T) {
	closed := reapReceipt{Action: "close-pane", PR: 40, Host: "node", Worktree: workerCwd, Branch: "wk/job", Result: "closed"}
	for _, tc := range []struct {
		name  string
		rows  []reapReceipt
		fetch bool
		// checks counts the check-pr rows: the attempt's stamp and, the head
		// being a wk/ branch, the row that records it.
		checks int
	}{
		{name: "worker branch", rows: []reapReceipt{pendingRow("wk/job")}},
		{name: "other branch", rows: []reapReceipt{pendingRow("feat/job")}, fetch: true, checks: 2},
		{name: "another reason", rows: []reapReceipt{pendingRow("wk/job"), closed}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newMergedStageFixture(t, "wk/job")
			f.gh.listed = nil
			// A host with no pane and no listed clone: only the rows name PR 40.
			f.hub.agents["agents"], f.hub.lists = []any{}, map[string][]map[string]any{}
			seedReapRows(t, f.s, testRepo.Name, tc.rows...)
			if err := f.s.Reap(f.ctx, testRepo, 0, Options{}); err != nil {
				t.Fatal(err)
			}
			var checks int
			for _, row := range reapLogRows(t, f.s, testRepo.Name) {
				if row["action"] == "check-pr" && row["pr"] == float64(40) {
					checks++
				}
			}
			var fetched []int
			if tc.fetch {
				fetched = []int{40}
			}
			if !slices.Equal(f.gh.pulled, fetched) || checks != tc.checks {
				t.Fatalf("pulled %v with %d check-pr rows, want %v with %d", f.gh.pulled, checks, fetched, tc.checks)
			}
		})
	}
}

// A wk/ worktree the merged-PR stage meets through another PR's row is left
// alone: it is not removed and the stage writes no row for it.
func TestReapMergedStageLeavesWorkerWorktreeOfAnotherPR(t *testing.T) {
	f := newMergedStageFixture(t, "wk/job")
	f.gh.listed = []github.Pull{mergedPull}
	f.gh.closed = nil
	f.hub.agents["agents"] = []any{}
	f.s.Sink.(*stageSink).recs = map[string]integrations.JobRecord{}
	greenHead(t, f.s, testRepo, mergedPull.MergeCommitSHA)
	seedReapRows(t, f.s, testRepo.Name, reapReceipt{Action: "close-pane", PR: mergedPull.Number, Host: "node", Worktree: workerCwd, Branch: "feat/x", Result: "closed"})
	if err := f.s.Reap(f.ctx, testRepo, 0, Options{}); err != nil {
		t.Fatal(err)
	}
	if f.calls.counts["inspect"] != 1 {
		t.Fatalf("merged-PR stage calls = %v, want it to meet the worktree", f.calls.counts)
	}
	if removes := f.hub.ops("worktree.remove"); len(removes) != 0 {
		t.Fatalf("removed: %#v", removes)
	}
	// The worker stage's own row keeps it; there is no other.
	want := []string{"remove-worktree|0|node|skipped|job-unknown|" + workerSource}
	if got := newRows(t, f.s, 1); !slices.Equal(got, want) {
		t.Fatalf("rows = %q, want %q", got, want)
	}
}
