package pipeline

import (
	"context"
	"fmt"
	"maps"
	"testing"
	"time"

	"github.com/mgh3326/mergewake/internal/github"
)

// sinceGH is workerGH with the incremental read. It answers that read as
// GitHub does: the closed PRs updated at or after since.
type sinceGH struct {
	*workerGH
	// sinces is the cutoff of each incremental read, in order.
	sinces []time.Time
	// reply, when set, answers the incremental read itself.
	reply func(context.Context) ([]github.Pull, error)
	// onFull, when set, runs at the start of each full read.
	onFull func()
}

func (g *sinceGH) ClosedPullsUpdatedSince(ctx context.Context, _ string, since time.Time) ([]github.Pull, error) {
	g.sinces = append(g.sinces, since)
	if g.reply != nil {
		return g.reply(ctx)
	}
	var out []github.Pull
	for _, p := range g.closed {
		if at, e := time.Parse(time.RFC3339, p.UpdatedAt); e == nil && !at.Before(since) {
			out = append(out, p)
		}
	}
	return out, nil
}

func (g *sinceGH) AllClosedPulls(ctx context.Context, repo string) ([]github.Pull, error) {
	if g.onFull != nil {
		g.onFull()
	}
	return g.workerGH.AllClosedPulls(ctx, repo)
}

// incremental gives the fixture's GitHub client the incremental read.
func (f *shareFix) incremental() *sinceGH {
	g := &sinceGH{workerGH: f.gh}
	f.s.GH = g
	return g
}

// closedPR adds a closed PR of wk/<job>: merged under mergeSHA, or unmerged
// when that is empty.
func (f *shareFix) closedPR(number int, job, mergeSHA string) *github.Pull {
	p := workerPR(number, mergeSHA != "", mergeSHA)
	p.Head.Ref = "wk/" + job
	f.gh.closed = append(f.gh.closed, p)
	return &f.gh.closed[len(f.gh.closed)-1]
}

// notGreen leaves the merge commit sha without a watch verdict.
func (f *shareFix) notGreen(sha string) {
	if f.gh.notAncestor == nil {
		f.gh.notAncestor = map[[2]string]bool{}
	}
	f.gh.notAncestor[[2]string{sha, mergedPull.MergeCommitSHA}] = true
}

// verdicts runs the durable stage and returns each candidate's result, reason
// and PR, by path.
func (f *shareFix) verdicts(t *testing.T, acting bool) map[string]string {
	t.Helper()
	got := map[string]string{}
	errs := f.s.reapWorkerWorktrees(context.Background(), testRepo, f.scan(t), newPassJobRecords(f.s.Sink.(reapJobs)), acting, true,
		func(r reapReceipt) error {
			got[r.Worktree] = fmt.Sprintf("%s|%s|%d", r.Result, r.Reason, r.PR)
			return nil
		})
	if len(errs) != 0 {
		t.Fatal(errs)
	}
	return got
}

// The second pass over one state directory reads only what changed, and judges
// every candidate as the first pass, a full read, did.
func TestWorkerClosedSecondPassReadsIncrementally(t *testing.T) {
	f := newShareFix(t)
	g := f.incremental()
	merged := f.add("node", "a1", "claimed")
	f.closedPR(41, "a1", mergedPull.MergeCommitSHA)
	pending := f.add("node", "a2", "claimed")
	f.closedPR(42, "a2", "m42")
	f.notGreen("m42")
	live := f.add("node", "a3", "claimed")
	f.closedPR(43, "a3", "")
	none := f.add("node", "a4", "claimed")
	bound := f.add("second", "b1", "claimed")
	f.closedPR(44, "b1", "").Body = "Mergewake-Task: 9\n"
	f.sink.jobs["9"] = "old"
	want := map[string]string{
		merged:  "would-remove||41",
		pending: "skipped|watch-pending|42",
		live:    "skipped|job-active:claimed|43",
		none:    "skipped|job-active:claimed|0",
		bound:   "skipped|job-conflict|44",
	}

	f.at(1)
	first := f.verdicts(t, false)
	if f.gh.closedCalls != 1 || !maps.Equal(first, want) {
		t.Fatalf("first pass: %d full reads, verdicts %v, want one and %v", f.gh.closedCalls, first, want)
	}
	// Six hours on, every judgment of the first pass is due again.
	f.at(7)
	second := f.verdicts(t, false)
	if f.gh.closedCalls != 1 {
		t.Fatalf("%d full reads after two passes, want the first pass's only", f.gh.closedCalls)
	}
	if len(g.sinces) != 1 {
		t.Fatalf("incremental reads %v, want one", g.sinces)
	}
	if !maps.Equal(second, first) {
		t.Fatalf("second pass %v, want the full read's %v", second, first)
	}
	if f.gh.openCalls != 2 {
		t.Fatalf("%d open reads, want one a pass", f.gh.openCalls)
	}
}
