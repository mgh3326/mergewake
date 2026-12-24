package pipeline

import (
	"context"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/mgh3326/mergewake/internal/config"
	"github.com/mgh3326/mergewake/internal/github"
	"github.com/mgh3326/mergewake/internal/reap"
)

var orphanPushedHead = strings.Repeat("c", 40)

// orphanPushedGH answers only the commit's pull list; any other GitHub call
// panics.
type orphanPushedGH struct {
	GitHub
	mu    sync.Mutex
	pulls []github.Pull
	err   error
	asked []string
	// wait makes a read last until the budget ends; late answers it anyway.
	wait, late bool
	// cut, when set, ends the stage with the budget as the wait begins.
	cut context.CancelCauseFunc
}

func (g *orphanPushedGH) PRsForCommit(ctx context.Context, repo, sha string) ([]github.Pull, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.asked = append(g.asked, repo+" "+sha)
	if g.wait {
		if g.cut != nil {
			g.cut(ErrReapRepoBudget)
		}
		<-ctx.Done()
		if !g.late {
			return nil, ctx.Err()
		}
	}
	return g.pulls, g.err
}

func orphanPull(state, base string, merged bool) github.Pull {
	p := github.Pull{State: state, Base: github.Ref{Ref: base}}
	if merged {
		at := "2026-01-01T00:00:00Z"
		p.MergedAt = &at
	}
	return p
}

func mergedOrphanGH() *orphanPushedGH {
	return &orphanPushedGH{pulls: []github.Pull{orphanPull("closed", "main", true)}}
}

// detachedOrphanHubNode is a clean, old, detached checkout whose head is
// neither in the base branch nor at an upstream tip.
func detachedOrphanHubNode() *orphanHubNode {
	n := cleanOrphanHubNode(orphanHubRoot)
	n.list[1]["detached"], n.list[1]["branch"] = true, ""
	n.tree["branch"], n.tree["head"] = "", orphanPushedHead
	n.evidence["merged"] = false
	return n
}

func TestOrphanWorktreeMergedPRHubWouldRemove(t *testing.T) {
	for _, acting := range []bool{false, true} {
		f := newOrphanHubFixture(t, map[string]*orphanHubNode{"node": detachedOrphanHubNode()})
		gh := mergedOrphanGH()
		f.s.GH = gh
		rows, errs := f.sweep(context.Background(), acting, true)
		if len(errs) != 0 || len(rows) != 1 || rows[0].Result != "would-remove" || rows[0].Reason != "" {
			t.Fatalf("acting=%v rows=%+v errors=%v, want would-remove", acting, rows, errs)
		}
		// The fixture's node refuses any other operation, so these are all.
		f.assertCalls(t, "node worktree.list", "node worktree.inspect", "panes")
		if len(gh.asked) != 1 || gh.asked[0] != testRepo.Name+" "+orphanPushedHead {
			t.Fatalf("asked = %v", gh.asked)
		}
	}
}

func TestOrphanWorktreeHubStillNotPushed(t *testing.T) {
	for _, tc := range []struct {
		name   string
		gh     *orphanPushedGH
		change func(*orphanHubNode)
		asked  int
	}{
		{name: "no PR", gh: &orphanPushedGH{}, asked: 1},
		{name: "closed unmerged PR", asked: 1, gh: &orphanPushedGH{pulls: []github.Pull{orphanPull("closed", "main", false)}}},
		{name: "merged into another branch", asked: 1, gh: &orphanPushedGH{pulls: []github.Pull{orphanPull("closed", "release", true)}}},
		{name: "merged beside open", asked: 1, gh: &orphanPushedGH{pulls: []github.Pull{orphanPull("closed", "main", true), orphanPull("open", "release", false)}}},
		{name: "commit unknown to GitHub", asked: 1, gh: &orphanPushedGH{err: &github.APIError{Code: http.StatusUnprocessableEntity}}},
		{name: "abbreviated head", gh: mergedOrphanGH(), change: func(n *orphanHubNode) { n.tree["head"] = "cccccccc" }},
		{name: "not a hex head", gh: mergedOrphanGH(), change: func(n *orphanHubNode) { n.tree["head"] = strings.Repeat("z", 40) }},
		{name: "on a branch", gh: mergedOrphanGH(), change: func(n *orphanHubNode) {
			n.list[1]["detached"], n.list[1]["branch"], n.tree["branch"] = false, "feat/x", "feat/x"
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			n := detachedOrphanHubNode()
			if tc.change != nil {
				tc.change(n)
			}
			f := newOrphanHubFixture(t, map[string]*orphanHubNode{"node": n})
			f.s.GH = tc.gh
			rows, errs := f.sweep(context.Background(), false, false)
			if len(errs) != 0 || len(rows) != 1 || rows[0].Result != "kept" || rows[0].Reason != "commits-not-proven-pushed" || len(tc.gh.asked) != tc.asked {
				t.Fatalf("rows=%+v errors=%v asked=%v", rows, errs, tc.gh.asked)
			}
		})
	}
}

func TestOrphanWorktreeHubOtherKeepAsksNoGitHub(t *testing.T) {
	for name, change := range map[string]func(*orphanHubNode){
		"younger than the minimum age": func(n *orphanHubNode) { n.evidence["touched_at"] = orphanHubNow.Add(-time.Hour).Unix() },
		"process in it":                func(n *orphanHubNode) { n.evidence["process_in_use"] = true },
	} {
		t.Run(name, func(t *testing.T) {
			n := detachedOrphanHubNode()
			change(n)
			f := newOrphanHubFixture(t, map[string]*orphanHubNode{"node": n})
			gh := mergedOrphanGH()
			f.s.GH = gh
			rows, errs := f.sweep(context.Background(), false, false)
			if len(errs) != 0 || len(rows) != 1 || rows[0].Reason != "commits-not-proven-pushed" || len(gh.asked) != 0 {
				t.Fatalf("rows=%+v errors=%v asked=%v", rows, errs, gh.asked)
			}
		})
	}
}

// The panes are read before GitHub when only the push proof keeps the checkout.
func TestOrphanWorktreeHubPanesBeforePushedCheck(t *testing.T) {
	for _, tc := range []struct {
		name, reason  string
		change        func(*orphanHubNode)
		asked, errors int
	}{
		{name: "pane in it", reason: "commits-not-proven-pushed", change: func(n *orphanHubNode) { n.panes = []reap.Pane{{ID: "p1", Cwd: orphanHubPath}} }},
		{name: "unreadable pane list", reason: "pane-scan-failed", errors: 1, change: func(n *orphanHubNode) { n.panesOK = false }},
		{name: "no pane", asked: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			n := detachedOrphanHubNode()
			if tc.change != nil {
				tc.change(n)
			}
			f := newOrphanHubFixture(t, map[string]*orphanHubNode{"node": n})
			gh := mergedOrphanGH()
			f.s.GH = gh
			rows, errs := f.sweep(context.Background(), false, false)
			result := "kept"
			if tc.reason == "" {
				result = "would-remove"
			}
			if len(rows) != 1 || rows[0].Result != result || rows[0].Reason != tc.reason || len(errs) != tc.errors || len(gh.asked) != tc.asked {
				t.Fatalf("rows=%+v errors=%v asked=%v", rows, errs, gh.asked)
			}
			f.assertCalls(t, "node worktree.list", "node worktree.inspect", "panes")
		})
	}
}

// A remembered proof keeps the order of a proven candidate: a pane in the
// checkout is the reason it is kept.
func TestOrphanWorktreeHubRememberedProofPaneInUse(t *testing.T) {
	n := detachedOrphanHubNode()
	n.panes = []reap.Pane{{ID: "p1", Cwd: orphanHubPath}}
	f := newOrphanHubFixture(t, map[string]*orphanHubNode{"node": n})
	gh := mergedOrphanGH()
	f.s.GH = gh
	if proven, err := f.s.orphanCommitMerged(context.Background(), testRepo, orphanPushedHead); err != nil || !proven {
		t.Fatalf("proven=%v err=%v", proven, err)
	}
	rows, errs := f.sweep(context.Background(), false, false)
	if len(errs) != 0 || len(rows) != 1 || rows[0].Reason != "pane-in-use" || len(gh.asked) != 1 {
		t.Fatalf("rows=%+v errors=%v asked=%v, want pane-in-use", rows, errs, gh.asked)
	}
}

// A failed read keeps both candidates, reports one error for the pass and is
// asked again on the next pass.
func TestOrphanWorktreeHubPushedCheckUnread(t *testing.T) {
	f := newOrphanHubFixture(t, map[string]*orphanHubNode{"a": detachedOrphanHubNode(), "b": detachedOrphanHubNode()})
	gh := &orphanPushedGH{err: &github.APIError{Code: http.StatusBadGateway}}
	f.s.GH = gh
	for pass := 1; pass <= 2; pass++ {
		rows, errs := f.sweep(context.Background(), true, true)
		if len(errs) != 1 || !strings.Contains(errs[0].Error(), "pushed check") || len(rows) != 2 {
			t.Fatalf("pass %d: rows=%+v errors=%v", pass, rows, errs)
		}
		for _, row := range rows {
			if row.Result != "kept" || row.Reason != "pushed-check-unread" {
				t.Fatalf("pass %d: row=%+v", pass, row)
			}
		}
		if len(gh.asked) != 2*pass {
			t.Fatalf("pass %d: asked = %v", pass, gh.asked)
		}
	}
}

func TestOrphanWorktreeHubPushedCheckBudgetCut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		useInProcessHub(t)
		// late: the read still answers after the budget ended.
		for _, late := range []bool{false, true} {
			n := detachedOrphanHubNode()
			n.list = append(n.list, map[string]any{"path": "/work/later", "branch": "feat/y"})
			f := newOrphanHubFixture(t, map[string]*orphanHubNode{"a": n})
			f.s.Config.Reap.OrphanWorktrees.PerHost = 1
			gh := mergedOrphanGH()
			gh.wait, gh.late = true, late
			f.s.GH = gh
			prior := orphanWorktreeCursor{Hosts: map[string]string{"a": "/work/aaa"}}
			if err := f.s.saveOrphanWorktreeCursor(testRepo.Name, prior); err != nil {
				t.Fatal(err)
			}
			rows, errs := f.sweep(orphanShare(t, time.Second), false, true)
			if len(rows) != 0 || len(errs) != 1 || !errors.Is(errs[0], ErrReapRepoBudget) {
				t.Fatalf("late=%v rows=%+v errors=%v, want only a budget cut", late, rows, errs)
			}
			cursor, err := f.s.orphanWorktreeCursor(testRepo.Name)
			if err != nil || cursor.Hosts["a"] != prior.Hosts["a"] || cursor.NextHost != "a" {
				t.Fatalf("late=%v cursor=%+v err=%v, want the candidate still ahead", late, cursor, err)
			}
			gh.wait = false
			rows, errs = f.sweep(context.Background(), false, true)
			if len(errs) != 0 || len(rows) != 1 || rows[0].Worktree != orphanHubPath || rows[0].Result != "would-remove" {
				t.Fatalf("late=%v rows=%+v errors=%v, want the candidate first", late, rows, errs)
			}
		}
	})
}

func TestOrphanWorktreeHubPushedCutRotatesHosts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		useInProcessHub(t)
		nodes := map[string]*orphanHubNode{
			"a": detachedOrphanHubNode(),
			"b": cleanOrphanHubNode(orphanHubRoot),
			"c": cleanOrphanHubNode(orphanHubRoot),
		}
		f := newOrphanHubFixture(t, nodes)
		gh := mergedOrphanGH()
		gh.wait = true
		f.s.GH = gh
		for pass := 1; pass <= 4; pass++ {
			rows, errs := f.sweep(orphanShare(t, 300*time.Millisecond), false, true)
			if len(errs) != 1 || !errors.Is(errs[0], ErrReapRepoBudget) {
				t.Fatalf("pass %d: errors=%v, want pushed-check budget cut", pass, errs)
			}
			cursor, err := f.s.orphanWorktreeCursor(testRepo.Name)
			if err != nil || cursor.Hosts["a"] != "" {
				t.Fatalf("pass %d: cursor=%+v err=%v, want a's candidate unchanged", pass, cursor, err)
			}
			if pass == 1 && cursor.NextHost != "b" {
				t.Fatalf("pass %d: next host = %q, want b after a started this pass", pass, cursor.NextHost)
			}
			if pass == 2 && (len(rows) != 2 || rows[0].Host != "b" || rows[1].Host != "c") {
				t.Fatalf("pass %d: rows=%+v, want rows for b and c before a is cut", pass, rows)
			}
		}
	})
}

// orphanShare is a stage context whose budget share ends after d.
func orphanShare(t *testing.T, d time.Duration) context.Context {
	t.Helper()
	passDeadline := time.Now().Add(time.Minute)
	parent := context.WithValue(context.Background(), reapBudgetKey{}, reapBudget{deadline: passDeadline, passDeadline: passDeadline})
	ctx, cancel := reapStageUntil(parent, time.Now().Add(d))
	t.Cleanup(cancel)
	return ctx
}

func TestOrphanWorktreePushedMemory(t *testing.T) {
	for _, tc := range []struct {
		name  string
		gh    *orphanPushedGH
		steps []time.Duration // clock offset of each pass
		asked []int           // reads made after each pass
	}{
		{"proof is kept", mergedOrphanGH(), []time.Duration{0, 48 * time.Hour}, []int{1, 1}},
		{"no stands for a day", &orphanPushedGH{}, []time.Duration{0, 24*time.Hour - time.Second, 24 * time.Hour, 25 * time.Hour}, []int{1, 1, 2, 2}},
		{"unknown commit stands for a day", &orphanPushedGH{err: &github.APIError{Code: http.StatusUnprocessableEntity}}, []time.Duration{0, time.Hour}, []int{1, 1}},
		{"failed read is asked again", &orphanPushedGH{err: errors.New("read")}, []time.Duration{0, time.Second}, []int{1, 2}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newOrphanHubFixture(t, map[string]*orphanHubNode{"node": detachedOrphanHubNode()})
			f.s.GH = tc.gh
			var offset time.Duration
			f.s.Now = func() time.Time { return orphanHubNow.Add(offset) }
			for i, step := range tc.steps {
				offset = step
				f.sweep(context.Background(), false, false)
				if len(tc.gh.asked) != tc.asked[i] {
					t.Fatalf("pass %d: asked = %v, want %d reads", i+1, tc.gh.asked, tc.asked[i])
				}
			}
		})
	}
}

// commitDetached gives the checkout at path a commit no remote ref has, as a
// squash-merged PR head is, and returns it.
func commitDetached(t *testing.T, path, name string) string {
	t.Helper()
	if err := os.WriteFile(filepath.Join(path, name), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	gitRunAt(t, path, "add", name)
	gitRunAt(t, path, "commit", "-m", name)
	return strings.TrimSpace(string(mustRunGit(t, path, "rev-parse", "HEAD")))
}

func TestOrphanWorktreeMergedPRLocal(t *testing.T) {
	for _, tc := range []struct {
		acting bool
		result string
	}{{false, "would-remove"}, {true, "removed"}} {
		f := newOrphanFixture(t, "", false)
		head := commitDetached(t, f.path, "reviewed")
		f.age(t, 30*24*time.Hour)
		gh := mergedOrphanGH()
		f.s.GH = gh
		rows, _, errs := runOrphanFixture(f, tc.acting)
		if len(errs) != 0 || len(rows) != 1 || rows[0].Result != tc.result || rows[0].Reason != "" {
			t.Fatalf("acting=%v rows=%+v errors=%v, want %s", tc.acting, rows, errs, tc.result)
		}
		if _, err := os.Stat(f.path); os.IsNotExist(err) != tc.acting {
			t.Fatalf("acting=%v stat err=%v", tc.acting, err)
		}
		if len(gh.asked) != 1 || gh.asked[0] != testRepo.Name+" "+head {
			t.Fatalf("acting=%v asked = %v", tc.acting, gh.asked)
		}
	}
}

func TestOrphanWorktreeMergedPRLocalHeadMoves(t *testing.T) {
	f := newOrphanFixture(t, "", false)
	commitDetached(t, f.path, "reviewed")
	f.age(t, 30*24*time.Hour)
	f.s.GH = mergedOrphanGH()
	// The process scan runs between the two inspects.
	previous := mergedProcessEvidence
	mergedProcessEvidence = func(context.Context, *Service) (procEvidence, error) {
		commitDetached(t, f.path, "later")
		f.age(t, 30*24*time.Hour)
		return procEvidence{}, nil
	}
	defer func() { mergedProcessEvidence = previous }()
	rows, _, errs := runOrphanFixture(f, true)
	if len(errs) != 0 || len(rows) != 1 || rows[0].Result != "kept" || rows[0].Reason != "worktree-changed" {
		t.Fatalf("rows=%+v errors=%v, want worktree-changed", rows, errs)
	}
	if _, err := os.Stat(f.path); err != nil {
		t.Fatalf("moved checkout removed: %v", err)
	}
}

func TestOrphanWorktreeLocalBranchAsksNoGitHub(t *testing.T) {
	f := newOrphanFixture(t, "feat/x", false)
	commitDetached(t, f.path, "local")
	f.age(t, 30*24*time.Hour)
	gh := mergedOrphanGH()
	f.s.GH = gh
	rows, _, errs := runOrphanFixture(f, true)
	if len(errs) != 0 || len(rows) != 1 || rows[0].Reason != "commits-not-proven-pushed" || len(gh.asked) != 0 {
		t.Fatalf("rows=%+v errors=%v asked=%v", rows, errs, gh.asked)
	}
}

func TestOrphanWorktreeLocalPushedCheckUnread(t *testing.T) {
	f := newOrphanFixture(t, "", false)
	second := filepath.Join(f.root, "candidate-2")
	gitRunAt(t, f.main, "worktree", "add", "--detach", second, "origin/main")
	commitDetached(t, f.path, "one")
	commitDetached(t, second, "two")
	f.age(t, 30*24*time.Hour)
	f.s.GH = &orphanPushedGH{err: errors.New("read")}
	rows, _, errs := runOrphanFixture(f, true)
	if len(errs) != 1 || len(rows) != 2 || rows[0].Reason != "pushed-check-unread" || rows[1].Reason != "pushed-check-unread" || rows[0].Result != "kept" || rows[1].Result != "kept" {
		t.Fatalf("rows=%+v errors=%v", rows, errs)
	}
	for _, path := range []string{f.path, second} {
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("unread checkout removed: %v", err)
		}
	}
}

// The daemon's own host marks its cursor before the inspect, so a cut read has
// to take the mark back.
func TestOrphanWorktreeLocalPushedCheckBudgetCut(t *testing.T) {
	f := newOrphanFixture(t, "", false)
	second := filepath.Join(f.root, "candidate-2")
	gitRunAt(t, f.main, "worktree", "add", "--detach", second, "origin/main")
	commitDetached(t, second, "two")
	gh := mergedOrphanGH()
	gh.wait = true
	f.s.GH = gh
	sweep := func(ctx context.Context) (rows []reapReceipt, errs []error) {
		repo := config.Repo{Name: testRepo.Name, Branch: "main"}
		errs = f.s.reapOrphanWorktrees(ctx, repo, []*reapHost{f.hs}, false, true, func(r reapReceipt) { rows = append(rows, r) })
		return rows, errs
	}
	ctx, cut := cutStage(t)
	gh.cut = cut
	rows, errs := sweep(ctx)
	if len(rows) != 1 || filepath.Base(rows[0].Worktree) != "candidate" || len(errs) != 1 || !errors.Is(errs[0], ErrReapRepoBudget) {
		t.Fatalf("rows=%+v errors=%v, want the first candidate and a budget cut", rows, errs)
	}
	gh.wait = false
	rows, errs = sweep(context.Background())
	if len(errs) != 0 || len(rows) != 2 || filepath.Base(rows[0].Worktree) != "candidate-2" {
		t.Fatalf("rows=%+v errors=%v, want candidate-2 first", rows, errs)
	}
}
