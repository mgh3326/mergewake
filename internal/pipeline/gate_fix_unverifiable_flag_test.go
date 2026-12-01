package pipeline

import (
	"context"
	"strings"
	"testing"

	"github.com/mgh3326/mergewake/internal/github"
)

// The mark lands on the holding thread the BLOCKED text reads and on the
// snapshot finding pr-status prints, and only on the thread whose posted head
// left the PR.
func TestFixUnverifiableMarksOnlyTheGoneThread(t *testing.T) {
	const high = "<!-- mergewake-severity:high -->\nthe finding"
	gone := strings.Repeat("d", 40)
	fix := strings.Repeat("f", 40)
	s, g, _, _, r := setup(t)
	g.enabled = true
	g.policyExtra = gradedPolicy
	markReviewed(g)
	g.trees = map[string]string{gone: "t-gone", fix: "t-fix", shaA: "t-fix"}
	g.pullCommits = []github.Commit{commitWithTree(fix, "t-fix"), commitWithTree(shaA, "t-fix")}
	g.notAncestor = map[[2]string]bool{{gone, shaA}: true, {gone, fix}: true, {shaB, fix}: true}
	goneThread := gateThread("review-bot", high, false, [2]string{"dev", "Fixed in " + fix + "."})
	goneThread.ID = "T_gone"
	goneThread.Path, goneThread.Line = "tool/a.go", 3
	goneThread.Comments[0].CommitSHA, goneThread.Comments[0].OriginalCommitSHA = gone, gone
	goneThread.Comments[0].URL = "https://github.com/example/project/pull/7#discussion_r4242"
	keptThread := gateThread("review-bot", high, false, [2]string{"dev", "Fixed in " + fix + "."})
	keptThread.ID = "T_kept"
	keptThread.Path, keptThread.Line = "tool/b.go", 5
	keptThread.Comments[0].URL = "https://github.com/example/project/pull/7#discussion_r4243"
	g.feedback.Threads = []github.ReviewThread{goneThread, keptThread}
	g.findings = 2
	p, e := s.Policy(context.Background(), r, shaB)
	if e != nil {
		t.Fatal(e)
	}
	v, e := s.mergeGate(context.Background(), r, g.pull, p, shaB)
	if e != nil {
		t.Fatal(e)
	}
	if got, want := reasons(v), "blocking_findings:2;fix_unverifiable:1"; got != want {
		t.Fatalf("reasons=%q want %q", got, want)
	}
	if len(v.Holds) != 2 || !v.Holds[0].Gone || v.Holds[1].Gone {
		t.Fatalf("holds %+v: only the gone thread is marked", v.Holds)
	}
	if v.Holds[0].Discussion != "4242" {
		t.Fatalf("discussion id %q, want 4242", v.Holds[0].Discussion)
	}
	marked := map[string]bool{}
	for _, f := range v.Status.Findings {
		marked[f.ID] = f.FixUnverifiable
	}
	if !marked["T_gone"] || marked["T_kept"] {
		t.Fatalf("snapshot findings marks %v: only T_gone is marked", marked)
	}
}

// A finding whose notice has no discussion link names the thread by its URL,
// and the posted head by its first seven characters.
func TestUnverifiableNoteFallsBackToTheThreadRef(t *testing.T) {
	h := holdingThread{Ref: "https://example.test/pull/7", Posted: strings.Repeat("a", 40), Gone: true}
	want := "https://example.test/pull/7: the head it was posted on (aaaaaaa) is no longer in this PR's history (rebase?), so a fixed line cannot be verified; answer with dismiss and evidence"
	if got := unverifiableNote(h); got != want {
		t.Fatalf("note\n%s\nwant\n%s", got, want)
	}
}
