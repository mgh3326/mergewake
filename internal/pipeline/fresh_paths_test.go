package pipeline

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/mgh3326/mergewake/internal/config"
	"github.com/mgh3326/mergewake/internal/github"
	"github.com/mgh3326/mergewake/internal/policy"
)

const freshPathsPolicy = "merge:\n  fresh_paths: [\"alembic/versions/**\"]\n"

// shaC is the base head after the first PR merged; shaD is the second PR's
// head, cut before that merge, so it lacks shaC. shaA, shaB are from setup.

var alembicChange = []policy.File{{Path: "alembic/versions/0002_add.py", Kind: "added"}}

// updateRecorder records each UpdateBranch call as "<pr>@<head>".
type updateRecorder struct {
	*mergeRecorder
	updates   []string
	updateErr error
}

func (u *updateRecorder) UpdateBranch(_ context.Context, _ string, n int, head string) error {
	u.updates = append(u.updates, fmt.Sprintf("%d@%s", n, head))
	return u.updateErr
}

// baseMovesOnRead moves the base the first time the gate reads the change
// list. Land reads the base for its gate before that read, so the base moves
// between the gate and the merge lock, which mergePinned reads again.
type baseMovesOnRead struct {
	*updateRecorder
	newBase string
	moved   bool
}

func (b *baseMovesOnRead) Files(ctx context.Context, repo string, n int) ([]policy.File, error) {
	if !b.moved {
		b.moved = true
		b.fakeGH.head = b.newBase
	}
	return b.updateRecorder.Files(ctx, repo, n)
}

// freshPathSetup is a reviewed, green PR at shaA on a base at shaB whose
// policy carries extra and whose change list is files.
func freshPathSetup(t *testing.T, extra string, files []policy.File) (*Service, *updateRecorder, config.Repo) {
	t.Helper()
	s, g, _, r := notifySetup(t)
	g.enabled = true
	g.policyExtra = extra
	g.files = files
	u := &updateRecorder{mergeRecorder: &mergeRecorder{fakeGH: g}}
	s.GH = u
	return s, u, r
}

// secondPR moves the base to shaC and points the PR at shaD, which lacks it.
func secondPR(u *updateRecorder) {
	u.head = shaC
	u.pull.Head.SHA = shaD
	u.notAncestor = map[[2]string]bool{{shaC, shaD}: true}
	markReviewed(u.fakeGH)
}

// (1) Two PRs touch the fresh path. The first merges; the second, whose head
// lacks the merged base, is held and gets an update-branch, not a merge.
func TestFreshPathHoldsStaleHeadAndUpdatesBranch(t *testing.T) {
	s, u, r := freshPathSetup(t, freshPathsPolicy, alembicChange)
	if e := s.Land(context.Background(), r, 7, Options{}); e != nil {
		t.Fatal(e)
	}
	if u.mergeCount != 1 {
		t.Fatalf("first PR merges=%d, want 1", u.mergeCount)
	}
	secondPR(u)
	if e := s.Land(context.Background(), r, 7, Options{}); e != nil {
		t.Fatal(e)
	}
	if u.mergeCount != 1 {
		t.Fatalf("second PR merged on a stale head: merges=%d", u.mergeCount)
	}
	if want := []string{"7@" + shaD}; fmt.Sprint(u.updates) != fmt.Sprint(want) {
		t.Fatalf("updates=%v, want %v", u.updates, want)
	}
	if v := gateAt(t, s, u.fakeGH, shaC); v.State != "blocked" || reasons(v) != "base_stale_fresh_path:alembic/versions/**" {
		t.Fatalf("gate: %+v", v)
	}
}

// (2) With the key unset, the same second PR merges on its stale head, as it
// does today, and no branch is updated.
func TestFreshPathUnsetKeyMergesStaleHead(t *testing.T) {
	s, u, r := freshPathSetup(t, "", alembicChange)
	if e := s.Land(context.Background(), r, 7, Options{}); e != nil {
		t.Fatal(e)
	}
	secondPR(u)
	if e := s.Land(context.Background(), r, 7, Options{}); e != nil {
		t.Fatal(e)
	}
	if u.mergeCount != 2 || len(u.updates) != 0 {
		t.Fatalf("merges=%d updates=%v, want 2 and none", u.mergeCount, u.updates)
	}
	if v := gateAt(t, s, u.fakeGH, shaC); v.State != "ready" || reasons(v) != "" {
		t.Fatalf("gate: %+v", v)
	}
}

// (3) A PR that does not touch the glob merges on a stale base, as today.
func TestFreshPathNonMatchingChangeMergesStaleHead(t *testing.T) {
	docs := []policy.File{{Path: "docs/notes.md", Kind: "modified"}}
	s, u, r := freshPathSetup(t, freshPathsPolicy, docs)
	if e := s.Land(context.Background(), r, 7, Options{}); e != nil {
		t.Fatal(e)
	}
	secondPR(u)
	if e := s.Land(context.Background(), r, 7, Options{}); e != nil {
		t.Fatal(e)
	}
	if u.mergeCount != 2 || len(u.updates) != 0 {
		t.Fatalf("merges=%d updates=%v, want 2 and none", u.mergeCount, u.updates)
	}
}

// A renamed-away fresh path counts: the rename's previous path is matched too.
func TestFreshPathMatchesRenameSource(t *testing.T) {
	moved := []policy.File{{Path: "db/0002_add.py", Previous: "alembic/versions/0002_add.py", Kind: "renamed"}}
	s, u, r := freshPathSetup(t, freshPathsPolicy, moved)
	if e := s.Land(context.Background(), r, 7, Options{}); e != nil {
		t.Fatal(e)
	}
	secondPR(u)
	if e := s.Land(context.Background(), r, 7, Options{}); e != nil {
		t.Fatal(e)
	}
	if u.mergeCount != 1 || len(u.updates) != 1 {
		t.Fatalf("merges=%d updates=%v, want 1 merge and one update", u.mergeCount, u.updates)
	}
}

// (4) The base moves between the gate and the merge lock. The gate read the
// old base and passed; mergePinned reads the base under the lock and holds the
// PR, and Land updates its branch once the lock is released.
func TestFreshPathBaseMovedBeforeLockHoldsPR(t *testing.T) {
	s, u, r := freshPathSetup(t, freshPathsPolicy, alembicChange)
	secondPR(u)
	u.head = ""
	u.notAncestor = map[[2]string]bool{{shaC, shaD}: true}
	if v := gateAt(t, s, u.fakeGH, shaB); v.State != "ready" || reasons(v) != "" {
		t.Fatalf("gate at the old base: %+v", v)
	}
	// Installed after the check above, so the base moves on Land's own gate read.
	s.GH = &baseMovesOnRead{updateRecorder: u, newBase: shaC}
	if e := s.Land(context.Background(), r, 7, Options{Observed: true}); e != nil {
		t.Fatal(e)
	}
	if u.mergeCount != 0 {
		t.Fatalf("merged a head the moved base does not contain: merges=%d", u.mergeCount)
	}
	if want := []string{"7@" + shaD}; fmt.Sprint(u.updates) != fmt.Sprint(want) {
		t.Fatalf("updates=%v, want %v", u.updates, want)
	}
}

// mergePinned alone refuses the merge when the base it reads under the lock
// does not contain the head, and names the glob.
func TestMergePinnedHoldsFreshPathUnderLock(t *testing.T) {
	s, u, r := freshPathSetup(t, freshPathsPolicy, alembicChange)
	secondPR(u)
	err := s.mergePinned(context.Background(), r, u.pull)
	var stale *freshPathStaleError
	if !errors.As(err, &stale) || stale.glob != "alembic/versions/**" {
		t.Fatalf("mergePinned: %v, want a fresh-path hold", err)
	}
	if u.mergeCount != 0 {
		t.Fatalf("merges=%d", u.mergeCount)
	}
}

// A dry run reports the hold and touches no branch.
func TestFreshPathDryRunUpdatesNothing(t *testing.T) {
	s, u, r := freshPathSetup(t, freshPathsPolicy, alembicChange)
	secondPR(u)
	if e := s.Land(context.Background(), r, 7, Options{DryRun: true}); e != nil {
		t.Fatal(e)
	}
	if len(u.updates) != 0 || u.mergeCount != 0 {
		t.Fatalf("updates=%v merges=%d, want none", u.updates, u.mergeCount)
	}
}

// A refused update is audited, and the hold still stands: Land returns nil.
func TestFreshPathRefusedUpdateStillHolds(t *testing.T) {
	s, u, r := freshPathSetup(t, freshPathsPolicy, alembicChange)
	u.updateErr = &github.APIError{Code: 422}
	secondPR(u)
	if e := s.Land(context.Background(), r, 7, Options{}); e != nil {
		t.Fatalf("Land: %v, want the refused update audited, not returned", e)
	}
	if u.mergeCount != 0 || len(u.updates) != 1 {
		t.Fatalf("merges=%d updates=%v", u.mergeCount, u.updates)
	}
}

// passMemoHead answers Head the way the pass memo does: a read under a context
// that does not ask for fresh evidence returns the value the pass first read
// (memo), and only a fresh read returns the base as it now is.
type passMemoHead struct {
	*updateRecorder
	memo string
}

func (p *passMemoHead) Head(ctx context.Context, repo, branch string) (string, error) {
	if !github.IsFresh(ctx) {
		return p.memo, nil
	}
	return p.updateRecorder.Head(ctx, repo, branch)
}

// The lock-time base read asks for fresh evidence itself. Land marks its
// context fresh today, but a caller that passes a plain pass context must not
// get the pre-gate base from the memo, or a base moved past the head would
// merge.
func TestFreshPathLockReadIgnoresPassMemo(t *testing.T) {
	s, u, r := freshPathSetup(t, freshPathsPolicy, alembicChange)
	secondPR(u)
	s.GH = &passMemoHead{updateRecorder: u, memo: shaB}
	err := s.mergePinned(context.Background(), r, u.pull)
	var stale *freshPathStaleError
	if !errors.As(err, &stale) {
		t.Fatalf("mergePinned: %v, want a fresh-path hold on the moved base", err)
	}
	if u.mergeCount != 0 {
		t.Fatalf("merged on the memoized base: merges=%d", u.mergeCount)
	}
}

// A permanently refused update is not re-issued on the same head: the second
// pass holds the PR with the refused reason and sends no second update-branch.
func TestFreshPathRefusedUpdateNotRetriedOnSameHead(t *testing.T) {
	s, u, r := freshPathSetup(t, freshPathsPolicy, alembicChange)
	if e := s.Land(context.Background(), r, 7, Options{}); e != nil {
		t.Fatal(e)
	}
	u.updateErr = &github.APIError{Code: 403}
	secondPR(u)
	for pass := 1; pass <= 2; pass++ {
		if e := s.Land(context.Background(), r, 7, Options{}); e != nil {
			t.Fatalf("pass %d: %v", pass, e)
		}
	}
	if want := []string{"7@" + shaD}; fmt.Sprint(u.updates) != fmt.Sprint(want) {
		t.Fatalf("updates=%v, want %v: a refused head must not be retried", u.updates, want)
	}
	if u.mergeCount != 1 {
		t.Fatalf("merges=%d, want 1", u.mergeCount)
	}
	if v := gateAt(t, s, u.fakeGH, shaC); v.State != "blocked" || reasons(v) != "base_stale_fresh_path:alembic/versions/**;fresh_path_update_refused" {
		t.Fatalf("gate: %+v", v)
	}
}

// A head that moved after a refusal is a new head: its update is attempted.
func TestFreshPathRefusedUpdateRetriedOnNewHead(t *testing.T) {
	s, u, r := freshPathSetup(t, freshPathsPolicy, alembicChange)
	if e := s.Land(context.Background(), r, 7, Options{}); e != nil {
		t.Fatal(e)
	}
	u.updateErr = &github.APIError{Code: 403}
	secondPR(u)
	if e := s.Land(context.Background(), r, 7, Options{}); e != nil {
		t.Fatal(e)
	}
	newHead := strings.Repeat("e", 40)
	u.pull.Head.SHA = newHead
	u.notAncestor = map[[2]string]bool{{shaC, newHead}: true}
	markReviewed(u.fakeGH)
	if e := s.Land(context.Background(), r, 7, Options{}); e != nil {
		t.Fatal(e)
	}
	if want := []string{"7@" + shaD, "7@" + newHead}; fmt.Sprint(u.updates) != fmt.Sprint(want) {
		t.Fatalf("updates=%v, want %v", u.updates, want)
	}
}

// exhaustedBudgetUpdateErr is the error a real client returns when GitHub
// refuses an update with its primary rate budget spent: a 403 with
// X-RateLimit-Remaining 0, and neither Retry-After nor a secondary-limit body.
func exhaustedBudgetUpdateErr(t *testing.T) error {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("X-RateLimit-Remaining", "0")
		w.WriteHeader(http.StatusForbidden)
		fmt.Fprint(w, `{"message":"API rate limit exceeded"}`)
	}))
	t.Cleanup(srv.Close)
	c := github.New("placeholder")
	c.BaseURL = srv.URL
	c.HTTP = srv.Client()
	err := c.UpdateBranch(context.Background(), "example/project", 7, shaD)
	if err == nil {
		t.Fatal("UpdateBranch: want the 403 refusal")
	}
	return err
}

// A spent primary budget refuses the update with a 403 too, but that is a
// wait, not a refusal: the next pass sends the same head's update again.
func TestFreshPathBudgetExhaustedUpdateRetriedOnSameHead(t *testing.T) {
	s, u, r := freshPathSetup(t, freshPathsPolicy, alembicChange)
	if e := s.Land(context.Background(), r, 7, Options{}); e != nil {
		t.Fatal(e)
	}
	u.updateErr = exhaustedBudgetUpdateErr(t)
	secondPR(u)
	if e := s.Land(context.Background(), r, 7, Options{}); e != nil {
		t.Fatalf("pass 1: %v", e)
	}
	u.updateErr = nil
	if e := s.Land(context.Background(), r, 7, Options{}); e != nil {
		t.Fatalf("pass 2: %v", e)
	}
	if want := []string{"7@" + shaD, "7@" + shaD}; fmt.Sprint(u.updates) != fmt.Sprint(want) {
		t.Fatalf("updates=%v, want %v: a budget wait is not a refusal", u.updates, want)
	}
}

// A transient failure is not a refusal: the same head's update is retried.
func TestFreshPathTransientUpdateFailureRetried(t *testing.T) {
	s, u, r := freshPathSetup(t, freshPathsPolicy, alembicChange)
	if e := s.Land(context.Background(), r, 7, Options{}); e != nil {
		t.Fatal(e)
	}
	u.updateErr = &github.APIError{Code: 500}
	secondPR(u)
	for pass := 1; pass <= 2; pass++ {
		if e := s.Land(context.Background(), r, 7, Options{}); e != nil {
			t.Fatalf("pass %d: %v", pass, e)
		}
	}
	if want := []string{"7@" + shaD, "7@" + shaD}; fmt.Sprint(u.updates) != fmt.Sprint(want) {
		t.Fatalf("updates=%v, want %v", u.updates, want)
	}
}
