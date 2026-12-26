package pipeline

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/mgh3326/mergewake/internal/github"
)

// pushedGH is a worker fixture's GitHub where a2's checkout head is in neither
// the merged PR's head nor the base: ancestry answers no for that head and yes
// for everything else, such as the watch verdict's merge commit. head answers
// the branch-head reads, which are counted.
type pushedGH struct {
	*workerGH
	ancestor func(older, newer string) (bool, error)
	head     func(ctx context.Context) (string, error)
	reads    []string
	cached   int
}

func (g *pushedGH) Ancestor(_ context.Context, _ string, older, newer string) (bool, error) {
	if g.ancestor != nil {
		return g.ancestor(older, newer)
	}
	return older != headSHA, nil
}

func (g *pushedGH) Head(ctx context.Context, _, branch string) (string, error) {
	g.reads = append(g.reads, branch)
	if !github.IsFresh(ctx) {
		g.cached++
	}
	return g.head(ctx)
}

// pushedFix is a kept candidate a1 and then a2, whose merged PR's head is not
// the checkout's head.
func pushedFix(t *testing.T, prHead string) (*shareFix, *pushedGH) {
	t.Helper()
	f := newShareFix(t)
	f.add("node", "a1", "claimed")
	f.add("node", "a2", "completed")
	f.merged(42, "a2", prHead, "merge42")
	greenHead(t, f.s, testRepo, "later-green")
	gh := &pushedGH{workerGH: f.gh, head: func(context.Context) (string, error) { return headSHA, nil }}
	f.s.GH = gh
	return f, gh
}

// A commit pushed to the branch after the merge is on GitHub: the branch's head
// is the checkout's head, so the worktree goes through the node's guarded
// removal.
func TestWorkerHeadPushedAfterMergeIsRemoved(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		useInProcessHub(t)
		f, _ := pushedFix(t, "prhead")
		rows, errs := f.stage(t, 5*time.Second)
		if len(errs) != 0 || len(rows) != 2 || rows[1].Result != "removed" {
			t.Fatalf("rows %+v, errors %v, want a2 removed", rows, errs)
		}
		removes := f.hub.ops("worktree.remove")
		if len(removes) != 1 || removes[0]["cwd"] != "/work/a2.wt" || removes[0]["expect_head"] != headSHA {
			t.Fatalf("removes: %#v", removes)
		}
	})
}

// Each answer of the branch-head read.
func TestWorkerHeadBranchReadAnswers(t *testing.T) {
	down := &github.APIError{Code: 502}
	for _, tc := range []struct {
		name string
		head func(context.Context) (string, error)
		// reason is a2's row, "" when it is removed; cut wants no row.
		reason string
		errs   int
		cut    bool
	}{
		{name: "the checkout's head",
			head: func(context.Context) (string, error) { return headSHA, nil }},
		{name: "another commit",
			head: func(context.Context) (string, error) { return "another", nil }, reason: "unpushed"},
		{name: "no such branch",
			head:   func(context.Context) (string, error) { return "", &github.APIError{Code: 404} },
			reason: "unpushed"},
		{name: "the read failed",
			head:   func(context.Context) (string, error) { return "", down },
			reason: "branch-head-unread", errs: 1},
		{name: "the budget cut the read",
			head: func(ctx context.Context) (string, error) {
				<-ctx.Done()
				return "", ctx.Err()
			},
			errs: 1, cut: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				useInProcessHub(t)
				f, gh := pushedFix(t, "prhead")
				gh.head = tc.head
				rows, errs := f.stage(t, 600*time.Millisecond)
				if len(errs) != tc.errs {
					t.Fatalf("errors %v, want %d", errs, tc.errs)
				}
				if !slices.Equal(gh.reads, []string{"wk/a2"}) || gh.cached != 0 {
					t.Fatalf("branch-head reads %v (%d through the caches), want one of wk/a2 past them", gh.reads, gh.cached)
				}
				var want []string
				if !tc.cut && tc.reason == "" {
					want = []string{"/work/a2.wt"}
				}
				if got := f.removed(); !slices.Equal(got, want) {
					t.Fatalf("removals asked %v, want %v", got, want)
				}
				if tc.cut {
					if len(rows) != 1 || rows[0].Job != "a1" {
						t.Fatalf("rows %+v, want a1's only", rows)
					}
					if err := ReapNonBudgetErrors(errors.Join(errs...)); err != nil {
						t.Fatalf("a read cut by the budget counted as a failure: %v", err)
					}
					if got := f.cursorEntries(t)["node"]; got != "/work/a2.wt" {
						t.Fatalf("cursor %q, want /work/a2.wt", got)
					}
					return
				}
				if len(rows) != 2 || rows[1].Job != "a2" || rows[1].Reason != tc.reason {
					t.Fatalf("rows %+v, want a2 with reason %q", rows, tc.reason)
				}
				if tc.errs > 0 && !errors.Is(errors.Join(errs...), down) {
					t.Fatalf("errors %v, want the failed read", errs)
				}
			})
		})
	}
}

// The branch holding the head answers only "on GitHub": the checks after it
// still decide.
func TestWorkerHeadOnBranchKeepsTheLaterChecks(t *testing.T) {
	for _, tc := range []struct {
		want  string
		setup func(*testing.T, *shareFix)
	}{
		{"watch-pending", func(t *testing.T, f *shareFix) {
			if err := os.Remove(filepath.Join(f.s.state(testRepo.Name), "last-green")); err != nil {
				t.Fatal(err)
			}
		}},
		{"recovery-open", func(_ *testing.T, f *shareFix) { f.gh.recovery = &github.Pull{Number: 99, State: "open"} }},
		// The pass's inventory holds no open PR; the read before the removal does.
		{"open-pr", func(_ *testing.T, f *shareFix) {
			f.gh.openByCall = [][]github.Pull{nil}
			f.gh.open = []github.Pull{openedPR(50, "a2")}
		}},
	} {
		t.Run(tc.want, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				useInProcessHub(t)
				f, gh := pushedFix(t, "prhead")
				tc.setup(t, f)
				rows, errs := f.stage(t, 5*time.Second)
				if len(errs) != 0 || len(rows) != 2 || rows[1].Reason != tc.want {
					t.Fatalf("rows %+v, errors %v, want a2 %s", rows, errs, tc.want)
				}
				if len(gh.reads) != 1 {
					t.Fatalf("branch-head reads %v, want one", gh.reads)
				}
				if got := f.removed(); len(got) != 0 {
					t.Fatalf("removed %v", got)
				}
			})
		})
	}
}

// The branch head is read only once both ancestry questions have answered no.
func TestWorkerHeadBranchReadOnlyAfterBothAncestryNos(t *testing.T) {
	down := errors.New("github down")
	// ancestry answers the questions about the checkout's head by what they
	// compare with, and yes to the rest.
	ancestry := func(prHead, base func() (bool, error)) func(string, string) (bool, error) {
		return func(older, newer string) (bool, error) {
			switch {
			case older != headSHA:
				return true, nil
			case newer == "prhead":
				return prHead()
			}
			return base()
		}
	}
	yes := func() (bool, error) { return true, nil }
	no := func() (bool, error) { return false, nil }
	fail := func() (bool, error) { return false, down }
	for _, tc := range []struct {
		name, prHead string
		ancestor     func(string, string) (bool, error)
		reads        int
	}{
		{"the PR's head", headSHA, ancestry(no, no), 0},
		{"an ancestor of the PR's head", "prhead", ancestry(yes, no), 0},
		{"in the base", "prhead", ancestry(no, yes), 0},
		{"the PR head read failed", "prhead", ancestry(fail, no), 0},
		{"the base read failed", "prhead", ancestry(no, fail), 0},
		{"neither holds it", "prhead", ancestry(no, no), 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				useInProcessHub(t)
				f, gh := pushedFix(t, tc.prHead)
				gh.ancestor = tc.ancestor
				rows, _ := f.stage(t, 5*time.Second)
				if len(rows) != 2 || rows[1].Job != "a2" {
					t.Fatalf("rows %+v, want a2 judged", rows)
				}
				if len(gh.reads) != tc.reads {
					t.Fatalf("branch-head reads %v, want %d", gh.reads, tc.reads)
				}
			})
		})
	}
}
