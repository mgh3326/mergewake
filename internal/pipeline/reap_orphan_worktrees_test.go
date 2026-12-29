package pipeline

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/mergewake/internal/config"
	"github.com/mgh3326/mergewake/internal/integrations"
	"github.com/mgh3326/mergewake/internal/reap"
)

type orphanTestOps struct {
	reap.Exec
	panes []reap.Pane
}

type orphanDiscoveryRunner struct {
	integrations.Exec
	testFileChecks int
}

type cutOrphanReadRunner struct {
	integrations.Exec
	cancel context.CancelCauseFunc
	read   string
	cutAt  int
	calls  int
	done   bool
}

func (r *cutOrphanReadRunner) Run(ctx context.Context, command string, args []string, input, dir string) ([]byte, error) {
	match := false
	switch r.read {
	case "inspect":
		match = command == "git" && slices.Contains(args, "--absolute-git-dir")
	case "status":
		match = command == "git" && slices.Contains(args, "status") && slices.Contains(args, "--porcelain")
	case "age":
		match = command == "tail" && slices.Contains(args, "-n")
	}
	if match && !r.done {
		r.calls++
		if r.cutAt == 0 {
			r.cutAt = 1
		}
		if r.calls == r.cutAt {
			r.done = true
			r.cancel(ErrReapRepoBudget)
			return nil, context.Canceled
		}
	}
	return r.Exec.Run(ctx, command, args, input, dir)
}

type failedOrphanReadRunner struct {
	integrations.Exec
	read string
}

func (r failedOrphanReadRunner) Run(ctx context.Context, command string, args []string, input, dir string) ([]byte, error) {
	match := false
	switch r.read {
	case "inspect":
		match = command == "git" && slices.Contains(args, "--absolute-git-dir")
	case "status":
		match = command == "git" && slices.Contains(args, "status") && slices.Contains(args, "--porcelain")
	case "age":
		match = command == "tail" && slices.Contains(args, "-n")
	}
	if match {
		return nil, errors.New("synthetic read failure")
	}
	return r.Exec.Run(ctx, command, args, input, dir)
}

type modifiedThenBudgetRunner struct{ integrations.Exec }

func (r modifiedThenBudgetRunner) Run(ctx context.Context, command string, args []string, input, dir string) ([]byte, error) {
	if command == "git" && slices.Contains(args, "status") && slices.Contains(args, "--porcelain") {
		out, err := r.Exec.Run(ctx, command, args, input, dir)
		if err == nil {
			if cancel, ok := ctx.Value(orphanTestCancelKey{}).(context.CancelCauseFunc); ok {
				cancel(ErrReapRepoBudget)
			}
		}
		return out, err
	}
	return r.Exec.Run(ctx, command, args, input, dir)
}

type orphanTestCancelKey struct{}

func (r *orphanDiscoveryRunner) Run(ctx context.Context, command string, args []string, input, dir string) ([]byte, error) {
	if command == "test" && len(args) > 0 && args[0] == "-f" {
		r.testFileChecks++
	}
	return r.Exec.Run(ctx, command, args, input, dir)
}

func (o orphanTestOps) Panes(context.Context) ([]reap.Pane, error)    { return o.panes, nil }
func (o orphanTestOps) AllPanes(context.Context) ([]reap.Pane, error) { return o.panes, nil }

type orphanFixture struct {
	s    *Service
	hs   *reapHost
	main string
	path string
	root string
}

func newOrphanFixture(t *testing.T, branch string, pane bool) orphanFixture {
	t.Helper()
	root := t.TempDir()
	remote := filepath.Join(root, "origin.git")
	main := filepath.Join(root, "project")
	path := filepath.Join(root, "candidate")
	gitRun(t, "init", "--bare", remote)
	gitRun(t, "clone", remote, main)
	gitRunAt(t, main, "config", "user.email", "test@example.invalid")
	gitRunAt(t, main, "config", "user.name", "Test")
	if err := os.WriteFile(filepath.Join(main, "README.md"), []byte("base\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	gitRunAt(t, main, "add", "README.md")
	gitRunAt(t, main, "commit", "-m", "base")
	gitRunAt(t, main, "branch", "-M", "main")
	gitRunAt(t, main, "push", "-u", "origin", "main")
	gitRunAt(t, main, "remote", "set-url", "origin", "https://github.com/example/project.git")
	args := []string{"worktree", "add", "--detach", path, "origin/main"}
	if branch != "" {
		args = []string{"worktree", "add", "-b", branch, path, "origin/main"}
	}
	gitRunAt(t, main, args...)
	host := reap.Host{Name: "local", WorkRoot: root}
	ex := reap.Exec{Runner: integrations.Exec{}, Host: host}
	ops := orphanTestOps{Exec: ex}
	if pane {
		ops.panes = []reap.Pane{{ID: "p1", Cwd: path}}
	}
	cfg := config.Config{
		StateDir: filepath.Join(root, "state"), Repos: []config.Repo{{Name: "example/project", Branch: "main"}},
		Hosts: []reap.Host{host}, Reap: config.Reap{Act: true, Regenerable: config.DefaultReapRegenerable, OrphanWorktrees: config.OrphanWorktrees{Enabled: true}},
	}
	s := &Service{Config: cfg, Runner: integrations.Exec{}, Out: &bytes.Buffer{}, Now: func() time.Time { return time.Now() }}
	hs := &reapHost{host: host, ops: ops, exec: ex, trees: map[string]*reap.Worktree{}}
	return orphanFixture{s: s, hs: hs, main: main, path: path, root: root}
}

func gitRun(t *testing.T, args ...string)               { t.Helper(); runGit(t, "", args...) }
func gitRunAt(t *testing.T, dir string, args ...string) { t.Helper(); runGit(t, dir, args...) }
func runGit(t *testing.T, dir string, args ...string) {
	t.Helper()
	c := exec.Command("git", args...)
	c.Dir = dir
	if out, err := c.CombinedOutput(); err != nil {
		t.Fatalf("git %v: %v\n%s", args, err, out)
	}
}

// age makes the checkout look unused for age: every reflog entry carries that
// time, and so do the four paths' mtimes.
func (f orphanFixture) age(t *testing.T, age time.Duration) {
	t.Helper()
	stamp := time.Now().Add(-age)
	reflog := f.gitPath(t, "logs", "HEAD")
	b, err := os.ReadFile(reflog)
	if err != nil {
		t.Fatal(err)
	}
	b = reflogEntryTime.ReplaceAll(b, fmt.Appendf(nil, "> %d $1", stamp.Unix()))
	if err := os.WriteFile(reflog, b, 0o600); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{f.gitPath(t, "index"), f.gitPath(t, "HEAD"), reflog, f.path} {
		if err := os.Chtimes(path, stamp, stamp); err != nil {
			t.Fatal(err)
		}
	}
}

var reflogEntryTime = regexp.MustCompile(`> \d+ ([+-]\d{4})`)

// gitPath is a path inside the linked worktree's gitdir.
func (f orphanFixture) gitPath(t *testing.T, elem ...string) string {
	t.Helper()
	gitdir := strings.TrimSpace(string(mustRunGit(t, f.path, "rev-parse", "--absolute-git-dir")))
	return filepath.Join(append([]string{gitdir}, elem...)...)
}

func mustRunGit(t *testing.T, dir string, args ...string) []byte {
	t.Helper()
	c := exec.Command("git", args...)
	c.Dir = dir
	b, err := c.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v: %v\n%s", args, err, b)
	}
	return b
}

func runOrphanFixture(f orphanFixture, act bool) ([]reapReceipt, string, []error) {
	var rows []reapReceipt
	var errs []error
	var output bytes.Buffer
	f.s.Out = &output
	errs = append(errs, f.s.reapOrphanWorktrees(context.Background(), testRepo, []*reapHost{f.hs}, act, true, orphanDetached{}, func(r reapReceipt) {
		rows = append(rows, r)
		if err := f.s.reapNote(r, false); err != nil {
			errs = append(errs, err)
		}
		if r.Result == "error" {
			errs = append(errs, fmt.Errorf("%s %s %s: %s", r.Host, r.Action, r.Worktree, r.Reason))
		}
	})...)
	return rows, output.String(), errs
}

func TestOrphanWorktreeKeepsWhenAnySafetyConditionFails(t *testing.T) {
	tests := []struct {
		name  string
		setup func(*testing.T, orphanFixture)
		want  string
	}{
		{"modified", func(t *testing.T, f orphanFixture) {
			if e := os.WriteFile(filepath.Join(f.path, "change"), []byte("x"), 0o600); e != nil {
				t.Fatal(e)
			}
		}, "modified-file"},
		{"unpushed", func(t *testing.T, f orphanFixture) {
			gitRunAt(t, f.path, "config", "user.email", "test@example.invalid")
			gitRunAt(t, f.path, "config", "user.name", "Test")
			if e := os.WriteFile(filepath.Join(f.path, "change"), []byte("x"), 0o600); e != nil {
				t.Fatal(e)
			}
			gitRunAt(t, f.path, "add", "change")
			gitRunAt(t, f.path, "commit", "-m", "local")
		}, "commits-not-proven-pushed"},
		{"young", func(t *testing.T, f orphanFixture) { f.age(t, time.Hour) }, "younger-than-min-age-or-age-unknown"},
		{"pane-in-use", func(t *testing.T, f orphanFixture) {
			f.age(t, 30*24*time.Hour)
			ops := f.hs.ops.(orphanTestOps)
			ops.panes = []reap.Pane{{ID: "p1", Cwd: f.path}}
			f.hs.ops = ops
		}, "pane-in-use"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newOrphanFixture(t, "", false)
			if tc.name != "young" && tc.name != "pane-in-use" {
				f.age(t, 30*24*time.Hour)
			}
			tc.setup(t, f)
			rows, _, errs := runOrphanFixture(f, false)
			if len(errs) != 0 {
				t.Fatalf("errors: %v", errs)
			}
			if len(rows) != 1 || rows[0].Result != "kept" || rows[0].Reason != tc.want {
				t.Fatalf("rows = %#v, want kept %q", rows, tc.want)
			}
		})
	}
}

func TestOrphanWorktreeDisabledDoesNoListing(t *testing.T) {
	f := newOrphanFixture(t, "", false)
	f.s.Config.Reap.OrphanWorktrees.Enabled = false
	if err := f.s.reapOrphanWorktrees(context.Background(), testRepo, []*reapHost{f.hs}, true, true, orphanDetached{}, func(reapReceipt) {}); len(err) != 0 {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(f.s.Config.StateDir, testRepo.Name, "orphan-worktree-cursor.json")); !os.IsNotExist(err) {
		t.Fatalf("disabled stage touched cursor: %v", err)
	}
}

func TestOrphanWorktreeStatusPinsUntrackedMode(t *testing.T) {
	f := newOrphanFixture(t, "", false)
	gitRunAt(t, f.path, "config", "status.showUntrackedFiles", "no")
	if err := os.WriteFile(filepath.Join(f.path, "notes"), []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	if clean, reason, err := orphanWorktreeClean(context.Background(), f.hs.exec, f.path, nil); clean || reason != "modified-file" || err != nil {
		t.Fatalf("clean=%v reason=%q err=%v", clean, reason, err)
	}
}

func TestOrphanWorktreeLocalUpstreamIsNotPushed(t *testing.T) {
	f := newOrphanFixture(t, "review/local", false)
	gitRunAt(t, f.main, "branch", "local-upstream", "HEAD")
	gitRunAt(t, f.path, "config", "branch.review/local.remote", ".")
	gitRunAt(t, f.path, "config", "branch.review/local.merge", "refs/heads/local-upstream")
	wt, err := f.hs.exec.Inspect(context.Background(), f.path)
	if err != nil {
		t.Fatal(err)
	}
	if pushed, err := orphanWorktreePushed(context.Background(), f.hs.exec, f.path, wt.Head, wt.Branch, "nonexistent"); err != nil || pushed {
		t.Fatalf("pushed=%v err=%v", pushed, err)
	}
}

func TestOrphanWorktreeCursorWraps(t *testing.T) {
	visits := []orphanWorktreeVisit{{host: "a", entry: reap.Entry{Path: "/a/1"}}, {host: "a", entry: reap.Entry{Path: "/a/2"}}, {host: "b", entry: reap.Entry{Path: "/b/1"}}}
	got := resumeOrphanWorktreeVisits(visits, orphanWorktreeCursor{Host: "a", Path: "/a/2"})
	if len(got) != 3 || got[0].entry.Path != "/b/1" || got[1].entry.Path != "/a/1" || got[2].entry.Path != "/a/2" {
		t.Fatalf("visits=%+v", got)
	}
}

func TestOrphanWorktreePerHostCursorDoesNotStarveCandidate(t *testing.T) {
	// A2 must follow A1 on the next pass even though host B also has work.
	a := newOrphanFixture(t, "", false)
	b := newOrphanFixture(t, "", false)
	a.hs.host.Name, b.hs.host.Name = "a", "b"
	a.hs.host.WorkRoot, b.hs.host.WorkRoot = a.root, b.root
	a.s.Config.Hosts = []reap.Host{a.hs.host, b.hs.host}
	a.s.Config.Reap.OrphanWorktrees.PerHost = 1
	second := filepath.Join(a.root, "candidate-2")
	gitRunAt(t, a.main, "worktree", "add", "--detach", second, "origin/main")
	var seen []string
	for pass := 0; pass < 2; pass++ {
		if errs := a.s.reapOrphanWorktrees(context.Background(), testRepo, []*reapHost{a.hs, b.hs}, false, true, orphanDetached{}, func(r reapReceipt) { seen = append(seen, filepath.Base(r.Worktree)) }); len(errs) != 0 {
			t.Fatal(errs)
		}
	}
	if len(seen) < 3 || seen[0] != "candidate" || seen[1] != "candidate" || seen[2] != "candidate-2" {
		t.Fatalf("visited candidates across passes = %v; want A1 then A2 inspected on pass two", seen)
	}
}

func addOrphanCandidates(t *testing.T, f orphanFixture, prefix string, count int) {
	t.Helper()
	for i := 1; i <= count; i++ {
		path := filepath.Join(f.root, fmt.Sprintf("%s%02d", prefix, i))
		gitRunAt(t, f.main, "worktree", "add", "--detach", path, "origin/main")
	}
}

func TestOrphanWorktreePerHostRotationReachesTail(t *testing.T) {
	a, b := newOrphanFixture(t, "", false), newOrphanFixture(t, "", false)
	a.hs.host.Name, b.hs.host.Name = "a", "b"
	a.hs.host.WorkRoot, b.hs.host.WorkRoot = a.root, b.root
	a.s.Config.Hosts = []reap.Host{a.hs.host, b.hs.host}
	a.s.Config.Reap.OrphanWorktrees.PerHost = 20
	addOrphanCandidates(t, a, "a", 50)
	addOrphanCandidates(t, b, "b", 5)
	var reachedTail bool
	for pass := 0; pass < 3; pass++ {
		var rows []reapReceipt
		if errs := a.s.reapOrphanWorktrees(context.Background(), testRepo, []*reapHost{a.hs, b.hs}, false, true, orphanDetached{}, func(r reapReceipt) { rows = append(rows, r) }); len(errs) != 0 {
			t.Fatal(errs)
		}
		if pass == 2 {
			seen := map[string]bool{}
			for _, row := range rows {
				seen[filepath.Base(row.Worktree)] = true
			}
			reachedTail = seen["a41"] && seen["a50"]
		}
	}
	if !reachedTail {
		t.Fatal("third pass did not reach a41-a50")
	}
}

func TestOrphanWorktreeLegacyCursorIsTreatedAsEmpty(t *testing.T) {
	f := newOrphanFixture(t, "", false)
	second := filepath.Join(f.root, "candidate-2")
	gitRunAt(t, f.main, "worktree", "add", "--detach", second, "origin/main")
	resolvedCandidate, err := filepath.EvalSymlinks(f.path)
	if err != nil {
		t.Fatal(err)
	}
	path := f.s.orphanWorktreeCursorPath(testRepo.Name)
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	legacy, err := json.Marshal(orphanWorktreeCursor{Host: "local", Path: resolvedCandidate})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, legacy, 0o600); err != nil {
		t.Fatal(err)
	}
	rows, _, errs := runOrphanFixture(f, false)
	if len(errs) != 0 || len(rows) != 2 || filepath.Base(rows[0].Worktree) != filepath.Base(f.path) {
		t.Fatalf("legacy cursor should start empty: rows=%+v errors=%v", rows, errs)
	}
}

func TestOrphanWorktreeCorruptCursorContinues(t *testing.T) {
	f := newOrphanFixture(t, "", false)
	path := f.s.orphanWorktreeCursorPath(testRepo.Name)
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("{"), 0o600); err != nil {
		t.Fatal(err)
	}
	var rows []reapReceipt
	errs := f.s.reapOrphanWorktrees(context.Background(), testRepo, []*reapHost{f.hs}, false, true, orphanDetached{}, func(r reapReceipt) { rows = append(rows, r) })
	if len(errs) != 0 || len(rows) != 2 || rows[0].Result != "error" || filepath.Base(rows[1].Worktree) != filepath.Base(f.path) {
		t.Fatalf("corrupt cursor prevented scan: rows=%+v errors=%v", rows, errs)
	}
}

func TestOrphanWorktreeKeptOwnedAndLockedDoNotUseVisitSlots(t *testing.T) {
	f := newOrphanFixture(t, "wk/owned", false)
	locked := filepath.Join(f.root, "locked")
	regular := filepath.Join(f.root, "regular")
	gitRunAt(t, f.main, "worktree", "add", "--detach", locked, "origin/main")
	gitRunAt(t, f.main, "worktree", "lock", locked)
	gitRunAt(t, f.main, "worktree", "add", "--detach", regular, "origin/main")
	f.s.Config.Reap.OrphanWorktrees.PerHost = 1
	var rows []reapReceipt
	errs := f.s.reapOrphanWorktrees(context.Background(), testRepo, []*reapHost{f.hs}, false, true, orphanDetached{}, func(r reapReceipt) { rows = append(rows, r) })
	seen := map[string]bool{}
	for _, row := range rows {
		seen[filepath.Base(row.Worktree)] = true
	}
	if len(errs) != 0 || !seen["candidate"] || !seen["locked"] || !seen["regular"] {
		t.Fatalf("kept rows used visit slots: rows=%+v errors=%v", rows, errs)
	}
}

func TestOrphanWorktreeDiscoveryDoesNotSpendBudgetOnMarkerChecks(t *testing.T) {
	f := newOrphanFixture(t, "", false)
	runner := &orphanDiscoveryRunner{}
	f.hs.exec.Runner = runner
	var rows []reapReceipt
	if errs := f.s.reapOrphanWorktrees(context.Background(), testRepo, []*reapHost{f.hs}, false, true, orphanDetached{}, func(r reapReceipt) { rows = append(rows, r) }); len(errs) != 0 {
		t.Fatal(errs)
	}
	if runner.testFileChecks != 0 || len(rows) != 1 {
		t.Fatalf("discovery test -f checks=%d inspected rows=%d", runner.testFileChecks, len(rows))
	}
}

// orphanPassSafetyLimit bounds a pass in real time only so that a hang fails
// the test. No test relies on it to end a pass: the slow listing does that.
const orphanPassSafetyLimit = 30 * time.Second

// slowOrphanListRunner holds a host's worktree listing until its pass ends.
// The listing reports that it was reached by ending the pass (reached), so
// the pass's end is an event in the test, not a clock.
type slowOrphanListRunner struct {
	integrations.Exec
	calls   int
	reached context.CancelFunc
}

func (r *slowOrphanListRunner) Run(ctx context.Context, command string, args []string, input, dir string) ([]byte, error) {
	if command == "git" && len(args) >= 4 && args[len(args)-3] == "worktree" && args[len(args)-2] == "list" {
		r.calls++
		r.reached()
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return r.Exec.Run(ctx, command, args, input, dir)
}

// orphanPassContext is one pass's context. The pass ends when slow's listing is
// reached; the returned cancel ends it earlier.
func orphanPassContext(slow *slowOrphanListRunner) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithTimeout(context.Background(), orphanPassSafetyLimit)
	slow.reached = cancel
	return context.WithValue(ctx, reapBudgetKey{}, reapBudget{deadline: time.Now().Add(orphanPassSafetyLimit), passDeadline: time.Now().Add(orphanPassSafetyLimit)}), cancel
}

func TestOrphanWorktreeInspectsBeforeSlowLaterHostListing(t *testing.T) {
	a := newOrphanFixture(t, "wk/a", false)
	b := newOrphanFixture(t, "", false)
	a.hs.host.Name, b.hs.host.Name = "a", "b"
	a.hs.host.WorkRoot, b.hs.host.WorkRoot = a.root, b.root
	a.s.Config.Hosts = []reap.Host{a.hs.host, b.hs.host}
	slow := &slowOrphanListRunner{}
	b.hs.exec.Runner = slow
	for pass := 0; pass < 2; pass++ {
		ctx, cancel := orphanPassContext(slow)
		var rows []reapReceipt
		_ = a.s.reapOrphanWorktrees(ctx, testRepo, []*reapHost{a.hs, b.hs}, false, false, orphanDetached{}, func(r reapReceipt) { rows = append(rows, r) })
		cancel()
		if slow.calls != pass+1 || len(rows) != 1 || rows[0].Host != "a" {
			t.Fatalf("pass %d: later listing calls=%d, inspected rows=%+v", pass+1, slow.calls, rows)
		}
	}
}

func TestOrphanWorktreeDiscoveryRotatesPastSlowFirstHost(t *testing.T) {
	a := newOrphanFixture(t, "wk/a", false)
	b := newOrphanFixture(t, "wk/b", false)
	a.hs.host.Name, b.hs.host.Name = "a", "b"
	a.hs.host.WorkRoot, b.hs.host.WorkRoot = a.root, b.root
	a.s.Config.Hosts = []reap.Host{a.hs.host, b.hs.host}
	slow := &slowOrphanListRunner{}
	a.hs.exec.Runner = slow
	var laterHostInspected bool
	for pass := 0; pass < 2; pass++ {
		ctx, cancel := orphanPassContext(slow)
		var rows []reapReceipt
		_ = a.s.reapOrphanWorktrees(ctx, testRepo, []*reapHost{a.hs, b.hs}, false, true, orphanDetached{}, func(r reapReceipt) { rows = append(rows, r) })
		cancel()
		if pass == 0 && len(rows) != 0 {
			t.Fatalf("pass one unexpectedly inspected rows: %+v", rows)
		}
		if pass == 1 && len(rows) == 1 && rows[0].Host == "b" {
			laterHostInspected = true
		}
	}
	if slow.calls != 2 || !laterHostInspected {
		t.Fatalf("slow listings=%d, later host inspected=%v", slow.calls, laterHostInspected)
	}
}

func TestOrphanWorktreeDryRunDoesNotWriteCursor(t *testing.T) {
	f := newOrphanFixture(t, "", false)
	path := f.s.orphanWorktreeCursorPath(testRepo.Name)
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	original := []byte(`{"hosts":{"local":"/stable"},"next_host":"local"}`)
	if err := os.WriteFile(path, original, 0o600); err != nil {
		t.Fatal(err)
	}
	errs := f.s.reapOrphanWorktrees(context.Background(), testRepo, []*reapHost{f.hs}, false, false, orphanDetached{}, func(reapReceipt) {})
	if len(errs) != 0 {
		t.Fatal(errs)
	}
	got, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(got, original) {
		t.Fatalf("dry run changed cursor bytes: got=%q err=%v", got, err)
	}
}

func TestReapOrphanWorktreeDryRunDoesNotWriteCursor(t *testing.T) {
	runner := &scriptRunner{outs: worktreeOuts("/repo")}
	s := svc(t, &reapGH{}, runner)
	s.Config.Reap.OrphanWorktrees.Enabled = true
	if err := s.Reap(context.Background(), testRepo, 0, Options{DryRun: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(s.orphanWorktreeCursorPath(testRepo.Name)); !os.IsNotExist(err) {
		t.Fatalf("dry-run reap wrote cursor: %v", err)
	}
}

func TestOrphanWorktreeBudgetBeforeVisitDoesNotAdvanceCursor(t *testing.T) {
	f := newOrphanFixture(t, "", false)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if errs := f.s.reapOrphanWorktrees(ctx, testRepo, []*reapHost{f.hs}, false, true, orphanDetached{}, func(reapReceipt) {}); len(errs) == 0 {
		t.Fatal("expected budget stop")
	}
	if _, err := os.Stat(f.s.orphanWorktreeCursorPath(testRepo.Name)); !os.IsNotExist(err) {
		t.Fatalf("unvisited candidate advanced cursor: %v", err)
	}
}

func TestOrphanWorktreeReadBudgetCutsRestoreCursorAndRetry(t *testing.T) {
	for _, read := range []string{"inspect", "status", "age", "process"} {
		t.Run(read, func(t *testing.T) {
			f := newOrphanFixture(t, "", false)
			if read == "process" {
				f.age(t, 30*24*time.Hour)
			}
			prior := orphanWorktreeCursor{Hosts: map[string]string{"local": filepath.Join(f.root, "zzzz")}, NextHost: "local"}
			if err := f.s.saveOrphanWorktreeCursor(testRepo.Name, prior); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancelCause(context.Background())
			defer cancel(nil)
			var previousProcessEvidence func(context.Context, *Service) (procEvidence, error)
			if read == "process" {
				previousProcessEvidence = mergedProcessEvidence
				// Restored even when a later assertion stops this subtest.
				t.Cleanup(func() { mergedProcessEvidence = previousProcessEvidence })
				mergedProcessEvidence = func(context.Context, *Service) (procEvidence, error) {
					cancel(ErrReapRepoBudget)
					return procEvidence{}, context.Canceled
				}
			} else {
				f.hs.exec.Runner = &cutOrphanReadRunner{cancel: cancel, read: read}
			}
			var rows []reapReceipt
			errs := f.s.reapOrphanWorktrees(ctx, testRepo, []*reapHost{f.hs}, read == "process", true, orphanDetached{}, func(r reapReceipt) { rows = append(rows, r) })
			if len(rows) != 0 || len(errs) != 1 || !errors.Is(errs[0], ErrReapRepoBudget) {
				t.Fatalf("cut %s: rows=%+v errors=%v, want no row and one budget error", read, rows, errs)
			}
			got, err := f.s.orphanWorktreeCursor(testRepo.Name)
			if err != nil || !reflect.DeepEqual(got, prior) {
				t.Fatalf("cut %s changed cursor: got=%+v err=%v, want %+v", read, got, err, prior)
			}

			if read == "process" {
				mergedProcessEvidence = previousProcessEvidence
			}
			f.hs.exec.Runner = integrations.Exec{}
			var retried []reapReceipt
			if errs := f.s.reapOrphanWorktrees(context.Background(), testRepo, []*reapHost{f.hs}, false, true, orphanDetached{}, func(r reapReceipt) { retried = append(retried, r) }); len(errs) != 0 {
				t.Fatal(errs)
			}
			if len(retried) == 0 || filepath.Base(retried[0].Worktree) != filepath.Base(f.path) {
				t.Fatalf("candidate was not judged first after cut: rows=%+v", retried)
			}
		})
	}
}

func TestOrphanWorktreeReadFailuresWithBudgetRemainKeepRows(t *testing.T) {
	for _, read := range []string{"inspect", "status", "age", "process"} {
		t.Run(read, func(t *testing.T) {
			f := newOrphanFixture(t, "", false)
			if read == "age" || read == "process" {
				f.age(t, 30*24*time.Hour)
			}
			want := map[string]string{
				"inspect": "worktree-identity-unknown",
				"status":  "status-unreadable",
				"age":     "younger-than-min-age-or-age-unknown",
				"process": "process-scan-unavailable",
			}[read]
			previous := mergedProcessEvidence
			if read == "process" {
				mergedProcessEvidence = func(context.Context, *Service) (procEvidence, error) {
					return procEvidence{}, errors.New("synthetic process read failure")
				}
				defer func() { mergedProcessEvidence = previous }()
			} else {
				f.hs.exec.Runner = failedOrphanReadRunner{read: read}
			}
			var rows []reapReceipt
			errs := f.s.reapOrphanWorktrees(context.Background(), testRepo, []*reapHost{f.hs}, read == "process", true, orphanDetached{}, func(r reapReceipt) { rows = append(rows, r) })
			if len(errs) != 0 || len(rows) != 1 || rows[0].Result != "kept" || rows[0].Reason != want {
				t.Fatalf("failed %s read: rows=%+v errors=%v, want kept %q", read, rows, errs, want)
			}
		})
	}
}

func TestOrphanWorktreeModifiedEvidenceWinsOverBudgetEndingAfterStatus(t *testing.T) {
	f := newOrphanFixture(t, "", false)
	if err := os.WriteFile(filepath.Join(f.path, "modified"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	f.hs.exec.Runner = modifiedThenBudgetRunner{}
	ctx = context.WithValue(ctx, orphanTestCancelKey{}, context.CancelCauseFunc(cancel))
	var rows []reapReceipt
	errs := f.s.reapOrphanWorktrees(ctx, testRepo, []*reapHost{f.hs}, false, true, orphanDetached{}, func(r reapReceipt) { rows = append(rows, r) })
	if len(errs) != 0 || len(rows) != 1 || rows[0].Result != "kept" || rows[0].Reason != "modified-file" {
		t.Fatalf("rows=%+v errors=%v, want modified-file evidence row", rows, errs)
	}
}

func TestOrphanWorktreeActingRepeatedStatusCutLeavesCheckoutAndCursor(t *testing.T) {
	f := newOrphanFixture(t, "", false)
	f.age(t, 30*24*time.Hour)
	prior := orphanWorktreeCursor{Hosts: map[string]string{"local": filepath.Join(f.root, "zzzz")}, NextHost: "local"}
	if err := f.s.saveOrphanWorktreeCursor(testRepo.Name, prior); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	runner := &cutOrphanReadRunner{cancel: cancel, read: "status", cutAt: 2}
	f.hs.exec.Runner = runner
	previous := mergedProcessEvidence
	mergedProcessEvidence = func(context.Context, *Service) (procEvidence, error) { return procEvidence{}, nil }
	defer func() { mergedProcessEvidence = previous }()
	var rows []reapReceipt
	errs := f.s.reapOrphanWorktrees(ctx, testRepo, []*reapHost{f.hs}, true, true, orphanDetached{}, func(r reapReceipt) { rows = append(rows, r) })
	if len(rows) != 0 || len(errs) != 1 || !errors.Is(errs[0], ErrReapRepoBudget) {
		t.Fatalf("rows=%+v errors=%v, want one budget error and no row", rows, errs)
	}
	if _, err := os.Stat(f.path); err != nil {
		t.Fatalf("cut repeated check removed checkout: %v", err)
	}
	got, err := f.s.orphanWorktreeCursor(testRepo.Name)
	if err != nil || !reflect.DeepEqual(got, prior) {
		t.Fatalf("cursor=%+v err=%v, want %+v", got, err, prior)
	}
}

// The process scan on Linux takes no context, so it can read nobody and finish
// clean after the stage budget ended. That clean read proves nothing about the
// checkout: the candidate gets no row and its cursor entry stays where it was.
func TestOrphanWorktreeLateCleanScanCutsShadowCandidate(t *testing.T) {
	f := newOrphanFixture(t, "", false)
	f.age(t, 30*24*time.Hour)
	prior := orphanWorktreeCursor{Hosts: map[string]string{"local": filepath.Join(f.root, "zzzz")}, NextHost: "local"}
	if err := f.s.saveOrphanWorktreeCursor(testRepo.Name, prior); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	previous := mergedProcessEvidence
	mergedProcessEvidence = func(context.Context, *Service) (procEvidence, error) {
		cancel(ErrReapRepoBudget)
		return procEvidence{}, nil
	}
	t.Cleanup(func() { mergedProcessEvidence = previous })
	var rows []reapReceipt
	errs := f.s.reapOrphanWorktrees(ctx, testRepo, []*reapHost{f.hs}, false, true, orphanDetached{}, func(r reapReceipt) { rows = append(rows, r) })
	if len(rows) != 0 || len(errs) != 1 || !errors.Is(errs[0], ErrReapRepoBudget) {
		t.Fatalf("rows=%+v errors=%v, want no row and one budget error", rows, errs)
	}
	got, err := f.s.orphanWorktreeCursor(testRepo.Name)
	if err != nil || !reflect.DeepEqual(got, prior) {
		t.Fatalf("cursor=%+v err=%v, want %+v", got, err, prior)
	}

	mergedProcessEvidence = previous
	var retried []reapReceipt
	if errs := f.s.reapOrphanWorktrees(context.Background(), testRepo, []*reapHost{f.hs}, false, true, orphanDetached{}, func(r reapReceipt) { retried = append(retried, r) }); len(errs) != 0 {
		t.Fatal(errs)
	}
	if len(retried) != 1 || retried[0].Result != "would-remove" || filepath.Base(retried[0].Worktree) != filepath.Base(f.path) {
		t.Fatalf("next pass with budget: rows=%+v, want would-remove for the candidate", retried)
	}
}

// Acting mode: the first scan is clean and the budget ends during the second,
// the clean read right before RemoveWorktree. The checkout must survive, and the
// next pass with budget removes it.
func TestOrphanWorktreeLateCleanRecheckCutsBeforeRemoval(t *testing.T) {
	f := newOrphanFixture(t, "", false)
	f.age(t, 30*24*time.Hour)
	prior := orphanWorktreeCursor{Hosts: map[string]string{"local": filepath.Join(f.root, "zzzz")}, NextHost: "local"}
	if err := f.s.saveOrphanWorktreeCursor(testRepo.Name, prior); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	previous := mergedProcessEvidence
	scans := 0
	mergedProcessEvidence = func(context.Context, *Service) (procEvidence, error) {
		scans++
		if scans == 2 {
			cancel(ErrReapRepoBudget)
		}
		return procEvidence{}, nil
	}
	t.Cleanup(func() { mergedProcessEvidence = previous })
	var rows []reapReceipt
	// As in the daemon, the removal runs under the mutation parent, which the
	// stage budget does not cancel; only the stage's own reads stop.
	errs := f.s.reapOrphanWorktrees(reap.WithMutationParent(ctx, context.Background()), testRepo, []*reapHost{f.hs}, true, true, orphanDetached{}, func(r reapReceipt) { rows = append(rows, r) })
	if scans != 2 {
		t.Fatalf("process scans=%d, want the recheck to run", scans)
	}
	if len(rows) != 0 || len(errs) != 1 || !errors.Is(errs[0], ErrReapRepoBudget) {
		t.Fatalf("rows=%+v errors=%v, want no row and one budget error", rows, errs)
	}
	if _, err := os.Stat(f.path); err != nil {
		t.Fatalf("cut recheck removed checkout: %v", err)
	}
	got, err := f.s.orphanWorktreeCursor(testRepo.Name)
	if err != nil || !reflect.DeepEqual(got, prior) {
		t.Fatalf("cursor=%+v err=%v, want %+v", got, err, prior)
	}

	mergedProcessEvidence = previous
	var retried []reapReceipt
	if errs := f.s.reapOrphanWorktrees(context.Background(), testRepo, []*reapHost{f.hs}, true, true, orphanDetached{}, func(r reapReceipt) { retried = append(retried, r) }); len(errs) != 0 {
		t.Fatal(errs)
	}
	if len(retried) != 1 || retried[0].Result != "removed" {
		t.Fatalf("next pass with budget: rows=%+v, want removed", retried)
	}
	if _, err := os.Stat(f.path); !os.IsNotExist(err) {
		t.Fatalf("worktree still exists after pass with budget, stat err=%v", err)
	}
}

// A scan that found a holder keeps its row and reason even when the budget ended
// during that scan: a holder is evidence, not a read the budget cut short.
func TestOrphanWorktreeLateHolderScanKeepsRow(t *testing.T) {
	f := newOrphanFixture(t, "", false)
	f.age(t, 30*24*time.Hour)
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	previous := mergedProcessEvidence
	mergedProcessEvidence = func(context.Context, *Service) (procEvidence, error) {
		cancel(ErrReapRepoBudget)
		return procEvidence{cwds: []string{f.path}}, nil
	}
	t.Cleanup(func() { mergedProcessEvidence = previous })
	var rows []reapReceipt
	errs := f.s.reapOrphanWorktrees(ctx, testRepo, []*reapHost{f.hs}, true, true, orphanDetached{}, func(r reapReceipt) { rows = append(rows, r) })
	if len(errs) != 0 {
		t.Fatalf("errors=%v, want none: the holder row is the stage's result", errs)
	}
	if len(rows) != 1 || rows[0].Result != "kept" || rows[0].Reason != "process-in-use" {
		t.Fatalf("rows=%+v, want process-in-use keep", rows)
	}
	if _, err := os.Stat(f.path); err != nil {
		t.Fatalf("worktree removed while process used it: %v", err)
	}
}

func TestOrphanWorktreeKindIncludesWorkerWithoutPR(t *testing.T) {
	if got := orphanWorktreeKind(reap.Entry{Path: "/work/wk/job", Branch: "wk/job"}); got != "worker-owned" {
		t.Fatalf("kind=%q", got)
	}
}

func TestOrphanWorktreeSummaryUsesWorkerOwnedKind(t *testing.T) {
	f := newOrphanFixture(t, "wk/job", false)
	_, output, errs := runOrphanFixture(f, false)
	if len(errs) != 0 || !strings.Contains(output, `"kind":"worker-owned"`) {
		t.Fatalf("summary output does not use worker-owned: %s errors=%v", output, errs)
	}
}

func TestOrphanWorktreeLockedEntryIsKept(t *testing.T) {
	f := newOrphanFixture(t, "", false)
	gitRunAt(t, f.main, "worktree", "lock", f.path)
	f.age(t, 30*24*time.Hour)
	rows, _, errs := runOrphanFixture(f, false)
	if len(errs) != 0 || len(rows) != 1 || rows[0].Result != "kept" || rows[0].Reason != "locked" {
		t.Fatalf("rows=%+v errs=%v", rows, errs)
	}
}

type orphanFailRemoveRunner struct{ integrations.Exec }

func (r orphanFailRemoveRunner) Run(ctx context.Context, command string, args []string, input, dir string) ([]byte, error) {
	if command == "git" && len(args) >= 4 && args[len(args)-3] == "worktree" && args[len(args)-2] == "remove" {
		return nil, fmt.Errorf("simulated removal failure")
	}
	return r.Exec.Run(ctx, command, args, input, dir)
}

func TestOrphanWorktreeRemovalErrorIsReported(t *testing.T) {
	f := newOrphanFixture(t, "", false)
	f.age(t, 30*24*time.Hour)
	f.hs.exec.Runner = orphanFailRemoveRunner{}
	rows, _, errs := runOrphanFixture(f, true)
	if len(errs) != 1 || len(rows) != 1 || rows[0].Result != "error" || !strings.Contains(rows[0].Reason, "simulated removal failure") {
		t.Fatalf("rows=%+v errs=%v", rows, errs)
	}
}

func TestOrphanWorktreeReviewerLabelPathIsOwned(t *testing.T) {
	f := newOrphanFixture(t, "", false)
	checkouts := filepath.Join(f.root, "reviewer-checkouts")
	if err := os.MkdirAll(checkouts, 0o700); err != nil {
		t.Fatal(err)
	}
	f.s.Config.Review.Panewire.Checkouts = checkouts
	if err := os.MkdirAll(filepath.Join(f.s.Config.StateDir, "example", "project", "reviewer-jobs"), 0o700); err != nil {
		t.Fatal(err)
	}
	label := "candidate"
	record := filepath.Join(f.s.Config.StateDir, "example", "project", "reviewer-jobs", "job.json")
	if err := os.WriteFile(record, []byte(`{"label":"`+label+`"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	owned, err := f.s.orphanReviewerPaths()
	if err != nil || !owned[filepath.Join(f.root, label+reviewerCheckoutSuffix)] || !owned[filepath.Join(checkouts, label)] {
		t.Fatalf("owned=%v err=%v", owned, err)
	}
}

func TestOrphanWorktreeShareKeepsQuarterForFollowingStage(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	ctx = context.WithValue(ctx, reapBudgetKey{}, reapBudget{deadline: time.Now().Add(4 * time.Second), passDeadline: time.Now().Add(4 * time.Second)})
	child, childCancel := reapStageShare(ctx, 1, 4)
	defer childCancel()
	parentDeadline, _ := ctx.Deadline()
	childDeadline, _ := child.Deadline()
	if childDeadline.After(parentDeadline) || time.Until(childDeadline) > 2*time.Second {
		t.Fatalf("child deadline %v parent %v", childDeadline, parentDeadline)
	}
}

func TestOrphanWorktreeShadowWritesRowsAndCountsWithoutRemoving(t *testing.T) {
	f := newOrphanFixture(t, "", false)
	f.age(t, 30*24*time.Hour)
	rows, out, errs := runOrphanFixture(f, false)
	if len(errs) != 0 {
		t.Fatalf("errors: %v", errs)
	}
	if len(rows) != 1 || rows[0].Result != "would-remove" || rows[0].Kind != "detached" {
		t.Fatalf("rows = %#v", rows)
	}
	if _, err := os.Stat(f.path); err != nil {
		t.Fatalf("shadow removed worktree: %v", err)
	}
	logged, err := os.ReadFile(f.s.reapLog(testRepo.Name))
	if err != nil || !bytes.Contains(logged, []byte(`"action":"orphan-worktree"`)) || !bytes.Contains(logged, []byte(`"result":"would-remove"`)) {
		t.Fatalf("shadow receipt not written: %s (%v)", logged, err)
	}
	if !strings.Contains(out, `"action":"orphan-worktree-count"`) || !strings.Contains(out, `"kind":"detached"`) || !strings.Contains(out, `"count":1`) {
		t.Fatalf("missing host/kind count: %s", out)
	}
}

func TestOrphanWorktreeSkipsWorkerAndReviewerOwned(t *testing.T) {
	f := newOrphanFixture(t, "wk/job-1", false)
	f.age(t, 30*24*time.Hour)
	rows, _, errs := runOrphanFixture(f, false)
	if len(errs) != 0 || len(rows) != 1 || rows[0].Kind != "worker-owned" || rows[0].Result != "kept" {
		t.Fatalf("worker-owned: rows=%#v errors=%v", rows, errs)
	}

	f = newOrphanFixture(t, "review/test", false)
	f.age(t, 30*24*time.Hour)
	if err := os.MkdirAll(f.s.state(testRepo.Name), 0o700); err != nil {
		t.Fatal(err)
	}
	b, _ := json.Marshal(reapReceipt{Action: "reviewer-cleanup", Repo: testRepo.Name, Worktree: f.path})
	if err := os.WriteFile(f.s.reapLog(testRepo.Name), append(b, '\n'), 0o600); err != nil {
		t.Fatal(err)
	}
	rows, _, errs = runOrphanFixture(f, false)
	if len(errs) != 0 || len(rows) != 0 {
		t.Fatalf("reviewer-owned: rows=%#v errors=%v", rows, errs)
	}
}

func TestOrphanWorktreeActRemovesQualifyingWorktree(t *testing.T) {
	f := newOrphanFixture(t, "", false)
	f.age(t, 30*24*time.Hour)
	rows, _, errs := runOrphanFixture(f, true)
	if len(errs) != 0 {
		t.Fatalf("errors: %v", errs)
	}
	if len(rows) != 1 || rows[0].Result != "removed" {
		t.Fatalf("rows = %#v", rows)
	}
	if _, err := os.Stat(f.path); !os.IsNotExist(err) {
		t.Fatalf("worktree still exists, stat err=%v", err)
	}
}

func TestOrphanWorktreesMissingCloneIsAbsence(t *testing.T) {
	root := t.TempDir()
	host := reap.Host{Name: "local", WorkRoot: root}
	ex := reap.Exec{Runner: integrations.Exec{}, Host: host}
	cfg := config.Config{
		StateDir: filepath.Join(root, "state"), Repos: []config.Repo{{Name: "example/project", Branch: "main"}},
		Hosts: []reap.Host{host}, Reap: config.Reap{Regenerable: config.DefaultReapRegenerable, OrphanWorktrees: config.OrphanWorktrees{Enabled: true}},
	}
	s := &Service{Config: cfg, Runner: integrations.Exec{}, Out: &bytes.Buffer{}}
	hs := &reapHost{host: host, ops: orphanTestOps{Exec: ex}, exec: ex, trees: map[string]*reap.Worktree{}}
	var rows []reapReceipt
	errs := s.reapOrphanWorktrees(context.Background(), testRepo, []*reapHost{hs}, false, true, orphanDetached{}, func(r reapReceipt) { rows = append(rows, r) })
	if len(errs) != 0 || len(rows) != 0 {
		t.Fatalf("missing clone: rows=%#v errors=%v", rows, errs)
	}
}

func TestOrphanWorktreeKeepsWhenProcessUsesCheckout(t *testing.T) {
	f := newOrphanFixture(t, "", false)
	f.age(t, 30*24*time.Hour)
	previous := mergedProcessEvidence
	mergedProcessEvidence = func(context.Context, *Service) (procEvidence, error) {
		return procEvidence{cwds: []string{f.path}}, nil
	}
	defer func() { mergedProcessEvidence = previous }()
	rows, _, errs := runOrphanFixture(f, true)
	if len(errs) != 0 {
		t.Fatalf("errors: %v", errs)
	}
	if len(rows) != 1 || rows[0].Result != "kept" || rows[0].Reason != "process-in-use" {
		t.Fatalf("rows = %#v, want process-in-use keep", rows)
	}
	if _, err := os.Stat(f.path); err != nil {
		t.Fatalf("worktree removed while process used it: %v", err)
	}
}

func TestOrphanWorktreeGitGCDoesNotRestartAge(t *testing.T) {
	f := newOrphanFixture(t, "", false)
	// A global gc.reflogExpire=never would make gc leave the reflogs alone.
	gitRunAt(t, f.main, "config", "gc.reflogExpire", "90.days")
	f.age(t, 30*24*time.Hour)
	before, _, errs := runOrphanFixture(f, false)
	if len(errs) != 0 || len(before) != 1 || before[0].Result != "would-remove" {
		t.Fatalf("before gc: rows=%#v errors=%v", before, errs)
	}
	reflog := f.gitPath(t, "logs", "HEAD")
	gitRunAt(t, f.main, "gc", "--quiet")
	info, err := os.Stat(reflog)
	if err != nil {
		t.Fatal(err)
	}
	if time.Since(info.ModTime()) > time.Hour {
		t.Fatalf("gc did not rewrite the linked worktree's logs/HEAD (mtime %s): the test proves nothing", info.ModTime())
	}
	after, _, errs := runOrphanFixture(f, false)
	if len(errs) != 0 || !reflect.DeepEqual(after, before) {
		t.Fatalf("after gc: rows=%#v errors=%v, want %#v", after, errs, before)
	}
}

func TestOrphanWorktreeYoungReflogEntryKeeps(t *testing.T) {
	f := newOrphanFixture(t, "", false)
	f.age(t, 30*24*time.Hour)
	reflog := f.gitPath(t, "logs", "HEAD")
	info, err := os.Stat(reflog)
	if err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(reflog)
	if err != nil {
		t.Fatal(err)
	}
	b = reflogEntryTime.ReplaceAll(b, fmt.Appendf(nil, "> %d $1", time.Now().Add(-time.Hour).Unix()))
	if err := os.WriteFile(reflog, b, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(reflog, info.ModTime(), info.ModTime()); err != nil {
		t.Fatal(err)
	}
	rows, _, errs := runOrphanFixture(f, false)
	if len(errs) != 0 || len(rows) != 1 || rows[0].Result != "kept" || rows[0].Reason != "younger-than-min-age-or-age-unknown" {
		t.Fatalf("rows=%#v errors=%v", rows, errs)
	}
}

func TestOrphanWorktreeReflogLastEntryTime(t *testing.T) {
	const ids = "1111111111111111111111111111111111111111 2222222222222222222222222222222222222222 "
	const old = 1700000000
	future := time.Now().Add(24 * time.Hour).Unix()
	tests := []struct {
		name    string
		content string
		missing bool
		want    int64 // 0 is no time
		wantErr bool
	}{
		{name: "normal", content: ids + "Test <t@example.invalid> 1700000000 +0900\tcheckout: moving\n", want: old},
		{name: "message with spaces and digits", content: ids + "Test <t@example.invalid> 1700000000 -0700\tcommit: fix 1800000000 +0000 and > 5\n", want: old},
		{name: "no message", content: ids + "Test <t@example.invalid> 1700000000 +0000\n", want: old},
		{name: "name with spaces", content: ids + "A Longer Name 2 <t@example.invalid> 1700000000 +0000\treset: moving\n", want: old},
		{name: "only the last entry counts", content: ids + fmt.Sprintf("Test <t@example.invalid> %d +0000\ta\n", future) + ids + "Test <t@example.invalid> 1700000000 +0000\tb\n", want: old},
		{name: "future", content: ids + fmt.Sprintf("Test <t@example.invalid> %d +0000\ta\n", future), want: future},
		{name: "empty file"},
		{name: "missing file", missing: true, wantErr: true},
		{name: "line without a time", content: ids + "Test <t@example.invalid>\tcheckout: moving\n", wantErr: true},
		{name: "cut inside the ident", content: ids + "Agent 5 <t@example.invalid>", wantErr: true},
		{name: "time beyond time.Unix", content: ids + "Test <t@example.invalid> 9223372036854775807 +0000\n", wantErr: true},
		{name: "blank last line", content: ids + "Test <t@example.invalid> 1700000000 +0000\n\n", wantErr: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newOrphanFixture(t, "", false)
			f.age(t, 30*24*time.Hour)
			reflog := f.gitPath(t, "logs", "HEAD")
			if tc.missing {
				if err := os.Remove(reflog); err != nil {
					t.Fatal(err)
				}
			} else if err := os.WriteFile(reflog, []byte(tc.content), 0o600); err != nil {
				t.Fatal(err)
			}
			got, err := orphanReflogTime(context.Background(), f.hs.exec, reflog)
			want := time.Time{}
			if tc.want != 0 {
				want = time.Unix(tc.want, 0)
			}
			if (err != nil) != tc.wantErr || !got.Equal(want) {
				t.Fatalf("time=%v err=%v, want %v err=%v", got, err, want, tc.wantErr)
			}
			result, reason := "would-remove", ""
			if tc.wantErr || tc.want == future {
				result, reason = "kept", "younger-than-min-age-or-age-unknown"
			}
			rows, _, errs := runOrphanFixture(f, false)
			if len(errs) != 0 || len(rows) != 1 || rows[0].Result != result || rows[0].Reason != reason {
				t.Fatalf("rows=%#v errors=%v, want %s %q", rows, errs, result, reason)
			}
		})
	}
}

func TestOrphanWorktreeOneYoungMtimeKeeps(t *testing.T) {
	for _, name := range []string{"index", "HEAD", "root"} {
		t.Run(name, func(t *testing.T) {
			f := newOrphanFixture(t, "", false)
			f.age(t, 30*24*time.Hour)
			path := f.path
			if name != "root" {
				path = f.gitPath(t, name)
			}
			stamp := time.Now().Add(-time.Hour)
			if err := os.Chtimes(path, stamp, stamp); err != nil {
				t.Fatal(err)
			}
			rows, _, errs := runOrphanFixture(f, false)
			if len(errs) != 0 || len(rows) != 1 || rows[0].Result != "kept" || rows[0].Reason != "younger-than-min-age-or-age-unknown" {
				t.Fatalf("rows=%#v errors=%v", rows, errs)
			}
		})
	}
}
