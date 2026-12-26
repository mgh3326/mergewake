package pipeline

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/mergewake/internal/github"
)

// refetchPR is past the listing horizon: no listing names it, so only a row of
// the log can lead reap to it.
const refetchPR = 40

// horizonGH lists nothing and answers Pull for one merged PR on head, or with
// an error when head is empty. asked holds every Pull, in order.
type horizonGH struct {
	reapGH
	head  string
	asked []int
}

func (g *horizonGH) MergedPulls(context.Context, string, string, time.Time) ([]github.Pull, error) {
	return nil, nil
}

func (g *horizonGH) Pull(_ context.Context, _ string, n int) (github.Pull, error) {
	g.asked = append(g.asked, n)
	if g.head == "" {
		return github.Pull{}, fmt.Errorf("fetch %d failed", n)
	}
	return refetchPull(g.head), nil
}

func refetchPull(head string) github.Pull {
	p := github.Pull{Number: refetchPR, State: "closed", Merged: true, MergedAt: rfc(time.Now().Add(-30 * 24 * time.Hour)),
		Head: github.Ref{Ref: head, SHA: headSHA}, Base: github.Ref{Ref: "main"}, MergeCommitSHA: mergedPull.MergeCommitSHA}
	p.Head.Repo.FullName = "example/project"
	return p
}

// hostlessPendingRow is the merged-PR stage's PR-level row as it was written
// before it carried a branch.
func hostlessPendingRow(at time.Time) reapReceipt {
	return reapReceipt{Time: at, Action: "remove-worktree", Repo: testRepo.Name, PR: refetchPR, Result: "skipped", Reason: "watch-pending"}
}

// refetchFixture is a service whose log holds rows and whose clock the caller
// moves.
func refetchFixture(t *testing.T, head string, rows ...reapReceipt) (*Service, *horizonGH, *time.Time) {
	t.Helper()
	gh := &horizonGH{head: head}
	s := svc(t, gh, &scriptRunner{outs: worktreeOuts("/repo")})
	clock := time.Now().UTC()
	s.Now = func() time.Time { return clock }
	seedReapRows(t, s, testRepo.Name, rows...)
	return s, gh, &clock
}

// checkRows are the log's check-pr rows of refetchPR, split into the stamps of
// an attempt and the rows that record a branch.
func checkRows(t *testing.T, s *Service) (stamps int, branches []string) {
	t.Helper()
	for _, row := range reapLogRows(t, s, testRepo.Name) {
		if row["action"] != "check-pr" || row["pr"] != float64(refetchPR) {
			continue
		}
		if b, ok := row["branch"].(string); ok {
			branches = append(branches, b)
		} else {
			stamps++
		}
	}
	return stamps, branches
}

// A PR whose rows do not say its branch is fetched once; the row that fetch
// writes keeps every later pass from fetching it, a dry run's included.
func TestReapRefetchLearnsWorkerBranchFromOneFetch(t *testing.T) {
	for name, opts := range map[string]Options{"acting mode": {}, "dry run": {DryRun: true}} {
		t.Run(name, func(t *testing.T) {
			s, gh, clock := refetchFixture(t, "wk/x", hostlessPendingRow(time.Now().Add(-25*time.Hour).UTC()))
			for pass := range 3 {
				if pass > 0 {
					*clock = clock.Add(25 * time.Hour)
				}
				if err := s.Reap(context.Background(), testRepo, 0, opts); err != nil {
					t.Fatal(err)
				}
			}
			if !slices.Equal(gh.asked, []int{refetchPR}) {
				t.Fatalf("Pull calls over three passes = %v, want one", gh.asked)
			}
			stamps, branches := checkRows(t, s)
			if stamps != 1 || !slices.Equal(branches, []string{"wk/x"}) {
				t.Fatalf("check-pr rows: %d stamps, branches %q, want 1 stamp and one wk/x", stamps, branches)
			}
		})
	}
}

// One row that names the worker branch keeps the PR from being fetched at all,
// whichever of its rows would ask, whatever that row's action.
func TestReapRefetchSkipsPRTheLogKnowsAsWorkers(t *testing.T) {
	old := time.Now().Add(-25 * time.Hour).UTC()
	for name, other := range map[string]reapReceipt{
		"remove-worktree": {Time: old, Action: "remove-worktree", Repo: testRepo.Name, PR: refetchPR, Host: "local", Worktree: "/kept.wt", Branch: "wk/x", Result: "skipped", Reason: "dirty"},
		"reviewer-cleanup": {Time: old, Action: "reviewer-cleanup", Repo: testRepo.Name, PR: refetchPR, Host: "local", Label: "rv-40",
			Worktree: "/work/rv-40" + reviewerCheckoutSuffix, Branch: "wk/x", Result: "removed", Reason: "pane gone"},
		// Legacy sweep rows stay out of the replay, yet their branch counts.
		"legacy-sweep": {Time: old, Action: legacyAction, Repo: testRepo.Name, PR: refetchPR, Host: "local", Worktree: "/legacy.wt", Branch: "wk/x", Result: "kept", Reason: "open-pr"},
	} {
		t.Run(name, func(t *testing.T) {
			s, gh, clock := refetchFixture(t, "wk/x", hostlessPendingRow(old), other)
			for pass := range 3 {
				if pass > 0 {
					*clock = clock.Add(25 * time.Hour)
				}
				if err := s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
					t.Fatal(err)
				}
			}
			if len(gh.asked) != 0 {
				t.Errorf("Pull calls = %v, want none", gh.asked)
			}
			if stamps, branches := checkRows(t, s); stamps != 0 || len(branches) != 0 {
				t.Errorf("check-pr rows: %d stamps, branches %q, want none", stamps, branches)
			}
		})
	}
}

// A PR on another branch, and one that cannot be fetched, are fetched once a
// day as before: not inside the day, again after it, and no row records a
// branch for them.
func TestReapRefetchKeepsDailyFetchOfOtherPRs(t *testing.T) {
	for name, tc := range map[string]struct {
		head  string
		fails bool
	}{
		"other branch": {head: "feat/x"},
		"fetch fails":  {fails: true},
	} {
		t.Run(name, func(t *testing.T) {
			s, gh, clock := refetchFixture(t, tc.head, hostlessPendingRow(time.Now().Add(-25*time.Hour).UTC()))
			var got []int
			for _, step := range []time.Duration{0, time.Hour, 24 * time.Hour, time.Hour, 24 * time.Hour} {
				*clock = clock.Add(step)
				err := s.Reap(context.Background(), testRepo, 0, Options{})
				if err != nil && !(tc.fails && strings.Contains(err.Error(), "fetch 40 failed")) {
					t.Fatal(err)
				}
				got = append(got, len(gh.asked))
			}
			if want := []int{1, 1, 2, 2, 3}; !slices.Equal(got, want) {
				t.Errorf("Pull calls after each pass = %v, want %v", got, want)
			}
			if stamps, branches := checkRows(t, s); stamps != 3 || len(branches) != 0 {
				t.Errorf("check-pr rows: %d stamps, branches %q, want 3 stamps and no branch", stamps, branches)
			}
		})
	}
}

// listedGH lists one merged PR whose single-PR read has no merge commit either,
// and cannot check for a revert.
type listedGH struct {
	fakeGH
	p github.Pull
}

func (g listedGH) MergedPulls(context.Context, string, string, time.Time) ([]github.Pull, error) {
	return []github.Pull{g.p}, nil
}

func (g listedGH) Pull(context.Context, string, int) (github.Pull, error) { return g.p, nil }

// watchedGH is listedGH with a revert check that answers recovery.
type watchedGH struct {
	listedGH
	recovery *github.Pull
}

func (g watchedGH) WatchRevert(context.Context, string, int, string) (*github.Pull, error) {
	return g.recovery, nil
}

// Each PR-level row of the merged-PR stage names the PR's branch, and a repeat
// of its outcome still appends nothing.
func TestReapMergedStagePRRowsCarryTheBranch(t *testing.T) {
	merged := refetchPull("feat/x")
	merged.MergedAt = rfc(time.Now().Add(-time.Hour))
	unresolved := merged
	unresolved.MergeCommitSHA = ""
	// No watch verdict on main covers the PR's merge commit.
	listed := func(p github.Pull) listedGH {
		return listedGH{fakeGH: fakeGH{notAncestor: map[[2]string]bool{{merged.MergeCommitSHA, "unrelated-green"}: true}}, p: p}
	}
	for _, tc := range []struct {
		reason string
		gh     GitHub
	}{
		{"merge-commit-unknown", &watchedGH{listedGH: listed(unresolved)}},
		{"revert-check-unavailable", &[]listedGH{listed(merged)}[0]},
		{"reverted", &watchedGH{listedGH: listed(merged), recovery: &github.Pull{Number: 99, State: "closed", MergedAt: rfc(time.Now())}}},
		{"recovery-open", &watchedGH{listedGH: listed(merged), recovery: &github.Pull{Number: 99, State: "open"}}},
		{"watch-pending", &watchedGH{listedGH: listed(merged)}},
	} {
		t.Run(tc.reason, func(t *testing.T) {
			s := svc(t, tc.gh, &scriptRunner{outs: worktreeOuts("/repo")})
			greenHead(t, s, testRepo, "unrelated-green")
			seedReapRows(t, s, testRepo.Name, reapReceipt{Action: "close-pane", Repo: testRepo.Name, PR: refetchPR, Host: "local", Worktree: "/repo.wt", Result: "closed"})
			want := []string{tc.reason + "|feat/x"}
			for pass := range 2 {
				if err := s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
					t.Fatal(err)
				}
				var got []string
				for _, row := range reapLogRows(t, s, testRepo.Name) {
					if row["action"] == "remove-worktree" {
						got = append(got, fmt.Sprintf("%v|%v", row["reason"], row["branch"]))
					}
				}
				if !slices.Equal(got, want) {
					t.Fatalf("pass %d: remove-worktree rows = %q, want %q", pass+1, got, want)
				}
			}
		})
	}
}

// A --pr run fetches a PR the log knows as a worker's, and writes the rows it
// wrote before; they now name the branch.
func TestReapSinglePRStillFetchesKnownWorkerPR(t *testing.T) {
	f := newMergedStageFixture(t, "wk/job")
	seeded := reapReceipt{Action: "close-pane", PR: refetchPR, Host: "node", Worktree: workerCwd, Branch: "wk/job", Result: "closed"}
	seedReapRows(t, f.s, testRepo.Name, seeded)
	if err := os.Remove(filepath.Join(f.s.state(testRepo.Name), "last-green")); err != nil {
		t.Fatal(err)
	}
	if err := f.s.Reap(f.ctx, testRepo, refetchPR, Options{}); err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(f.gh.pulled, refetchPR) {
		t.Fatalf("--pr did not fetch PR %d: %v", refetchPR, f.gh.pulled)
	}
	var got []map[string]any
	for _, row := range reapLogRows(t, f.s, testRepo.Name)[1:] {
		delete(row, "time")
		got = append(got, row)
	}
	var want map[string]any
	if err := json.Unmarshal([]byte(`{"action":"remove-worktree","repo":"example/project","pr":40,"host":"","result":"skipped","reason":"watch-pending","branch":"wk/job"}`), &want); err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || !maps.Equal(got[0], want) {
		t.Fatalf("rows = %v, want %v", got, want)
	}
}
