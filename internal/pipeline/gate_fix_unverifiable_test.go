package pipeline

import (
	"context"
	"strings"
	"testing"

	"github.com/mgh3326/mergewake/internal/github"
)

// A rebase can drop the head a finding was posted on. A `Fixed in <sha>` reply
// then cannot be checked against that head, so it never clears the finding. The
// verdict says so: fix_unverifiable:<n> beside blocking_findings, and the BLOCKED
// text names the thread and the posted head so the author answers with a
// dismissal and its evidence.
func TestGateFlagsAFixThatCannotBeVerifiedAfterARebase(t *testing.T) {
	const high = "<!-- mergewake-severity:high -->\nthe finding"
	posted := strings.Repeat("d", 40)
	fix := strings.Repeat("f", 40)
	s, g, _, _, r := setup(t)
	g.enabled = true
	g.policyExtra = gradedPolicy
	markReviewed(g)
	// The PR head shaA holds the fix but not the posted head: the rebase
	// rewrote the history, and no commit of the PR carries the posted tree.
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
	if got, want := reasons(v), "blocking_findings:1;fix_unverifiable:1"; got != want {
		t.Errorf("reasons=%q want %q", got, want)
	}
	notice := "r4242: the head it was posted on (" + posted[:7] + ") is no longer in this PR's history (rebase?), so a fixed line cannot be verified; answer with dismiss and evidence"
	if got := holdingNotice(v, shaA, 2000); !strings.Contains(got, notice) {
		t.Errorf("BLOCKED text lacks the unverifiable note:\n%s", got)
	}
}

// Each control keeps the mark off: the posted head is still in the PR's
// history, or it has a rebuilt equivalent among the PR's commits. Either way the
// fix claim is checked as before, and the finding still blocks.
func TestGateDoesNotFlagAFixWhilePostedHeadIsKept(t *testing.T) {
	const high = "<!-- mergewake-severity:high -->\nthe finding"
	fix := strings.Repeat("f", 40)
	rebuilt := strings.Repeat("e", 40)
	posted := strings.Repeat("d", 40)
	for _, tt := range []struct {
		name   string
		posted string
		tweak  func(*fakeGH)
	}{
		{"the posted head is still in the PR's history", shaB, func(g *fakeGH) {
			g.notAncestor = map[[2]string]bool{{fix, shaA}: true}
		}},
		{"the posted head has a rebuilt equivalent in the PR", posted, func(g *fakeGH) {
			g.trees = map[string]string{posted: "t-p", rebuilt: "t-p", fix: "t-fix", shaA: "t-fix"}
			g.pullCommits = []github.Commit{commitWithTree(rebuilt, "t-p"), commitWithTree(fix, "t-fix"), commitWithTree(shaA, "t-fix")}
			g.notAncestor = map[[2]string]bool{{posted, shaA}: true, {posted, fix}: true, {rebuilt, fix}: true}
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s, g, _, _, r := setup(t)
			g.enabled = true
			g.policyExtra = gradedPolicy
			markReviewed(g)
			th := gateThread("review-bot", high, false, [2]string{"dev", "Fixed in " + fix + "."})
			th.Comments[0].CommitSHA, th.Comments[0].OriginalCommitSHA = tt.posted, tt.posted
			g.feedback.Threads = []github.ReviewThread{th}
			g.findings = 1
			tt.tweak(g)
			p, e := s.Policy(context.Background(), r, shaB)
			if e != nil {
				t.Fatal(e)
			}
			v, e := s.mergeGate(context.Background(), r, g.pull, p, shaB)
			if e != nil {
				t.Fatal(e)
			}
			if got := reasons(v); got != "blocking_findings:1" {
				t.Fatalf("reasons=%q want blocking_findings:1", got)
			}
		})
	}
}

// commitWithTree is a commit of the PR with the given tree, as the fake lists it.
func commitWithTree(sha, tree string) github.Commit {
	c := github.Commit{SHA: sha}
	c.Commit.Tree.SHA = tree
	return c
}
