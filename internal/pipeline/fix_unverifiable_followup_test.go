package pipeline

import (
	"context"
	"fmt"
	"regexp"
	"strings"
	"testing"

	"github.com/mgh3326/mergewake/internal/github"
)

// The BLOCKED notice budgets each unverifiable note with its thread entry, so
// a notice with many such threads keeps a bounded list, names the omitted
// count, and never comes out empty while threads exist.
func TestNotifyBlockedNoticeBudgetsUnverifiableNotes(t *testing.T) {
	var holds []holdingThread
	for i := 1; i <= 15; i++ {
		id := fmt.Sprintf("%010d", 4757230340+i)
		holds = append(holds, holdingThread{
			Ref:        "https://github.com/example/project/pull/7#discussion_r" + id,
			Author:     "review-bot",
			Severity:   "high",
			Location:   "internal/pipeline/notify.go:974",
			Posted:     strings.Repeat("d", 40),
			Discussion: id,
			Gone:       true,
		})
	}
	got := holdingNotice(gateVerdict{Holds: holds}, shaA, findingsLaneText)
	if got == "" {
		t.Fatal("BLOCKED notice is empty for 15 holding threads")
	}
	if len(got) > findingsLaneText {
		t.Fatalf("notice is %d bytes, over the %d-byte room:\n%s", len(got), findingsLaneText, got)
	}
	m := regexp.MustCompile(`; and (\d+) more`).FindStringSubmatch(got)
	if m == nil {
		t.Fatalf("notice has no omitted-count marker:\n%s", got)
	}
	var omitted int
	if _, e := fmt.Sscan(m[1], &omitted); e != nil || omitted <= 0 || omitted >= len(holds) {
		t.Fatalf("omitted count %q is not a bounded partial list:\n%s", m[1], got)
	}
	// Every listed thread carries its own note, and no note is left unlisted.
	if listed, notes := len(holds)-omitted, strings.Count(got, "answer with dismiss and evidence"); notes != listed {
		t.Fatalf("%d notes for %d listed threads:\n%s", notes, listed, got)
	}
}

// In counted mode the hold is the raw unresolved count, and the unverifiable
// diagnosis (a thread and its posted head) is only shown on the graded and
// fast-lane routes. The counted route keeps its reasons as they were before.
func TestGateCountedModeDoesNotFlagUnverifiableFix(t *testing.T) {
	const high = "<!-- mergewake-severity:high -->\nthe finding"
	posted := strings.Repeat("d", 40)
	fix := strings.Repeat("f", 40)
	s, g, _, _, r := setup(t)
	g.enabled = true
	markReviewed(g)
	g.trees = map[string]string{posted: "t-posted", fix: "t-fix", shaA: "t-fix"}
	g.pullCommits = []github.Commit{commitWithTree(fix, "t-fix"), commitWithTree(shaA, "t-fix")}
	g.notAncestor = map[[2]string]bool{{posted, shaA}: true, {posted, fix}: true}
	th := gateThread("review-bot", high, false, [2]string{"dev", "Fixed in " + fix + "."})
	th.Comments[0].CommitSHA, th.Comments[0].OriginalCommitSHA = posted, posted
	th.Comments[0].URL = "https://github.com/example/project/pull/7#discussion_r4242"
	g.feedback.Threads = []github.ReviewThread{th}
	g.findings = 1
	p, e := s.Policy(context.Background(), r, shaB)
	if e != nil {
		t.Fatal(e)
	}
	v, e := s.mergeGate(context.Background(), r, g.pull, p, shaB)
	if e != nil {
		t.Fatal(e)
	}
	if got, want := reasons(v), "threads_open:1"; got != want {
		t.Errorf("reasons=%q want %q", got, want)
	}
	for _, f := range v.Status.Findings {
		if f.FixUnverifiable {
			t.Errorf("finding %s marked fix_unverifiable on the counted route", f.ID)
		}
	}
}

// PullCommits stops at 250 commits. When the PR's list is that long and holds
// no commit with the posted tree, the absence is not established: the rebuilt
// equivalent may sit past the cut. No fix_unverifiable mark then.
func TestGateDoesNotMarkAFixWhenThePRCommitListIsCapped(t *testing.T) {
	const high = "<!-- mergewake-severity:high -->\nthe finding"
	posted := strings.Repeat("d", 40)
	fix := strings.Repeat("f", 40)
	s, g, _, _, r := setup(t)
	g.enabled = true
	g.policyExtra = gradedPolicy
	markReviewed(g)
	g.trees = map[string]string{posted: "t-posted", fix: "t-fix", shaA: "t-fix"}
	// The GitHub list is cut at 250 commits; none of them carries the posted tree.
	for i := 0; i < 250; i++ {
		g.pullCommits = append(g.pullCommits, commitWithTree(fmt.Sprintf("%040d", i+1), fmt.Sprintf("t-other-%d", i)))
	}
	g.notAncestor = map[[2]string]bool{{posted, shaA}: true, {posted, fix}: true}
	th := gateThread("review-bot", high, false, [2]string{"dev", "Fixed in " + fix + "."})
	th.Comments[0].CommitSHA, th.Comments[0].OriginalCommitSHA = posted, posted
	th.Comments[0].URL = "https://github.com/example/project/pull/7#discussion_r4242"
	g.feedback.Threads = []github.ReviewThread{th}
	g.findings = 1
	p, e := s.Policy(context.Background(), r, shaB)
	if e != nil {
		t.Fatal(e)
	}
	v, e := s.mergeGate(context.Background(), r, g.pull, p, shaB)
	if e != nil {
		t.Fatal(e)
	}
	if got, want := reasons(v), "blocking_findings:1"; got != want {
		t.Errorf("reasons=%q want %q", got, want)
	}
	for _, f := range v.Status.Findings {
		if f.FixUnverifiable {
			t.Errorf("finding %s marked fix_unverifiable though the commit list is capped", f.ID)
		}
	}
}
