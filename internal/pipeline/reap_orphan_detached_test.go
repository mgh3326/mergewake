package pipeline

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/mgh3326/mergewake/internal/config"
	"github.com/mgh3326/mergewake/internal/integrations"
	"github.com/mgh3326/mergewake/internal/reap"
)

const orphanHead = "0123456789abcdef0123456789abcdef01234567"

// orphanJobs is the hk job read: recs by name, a read error for a name in errs,
// and no record for every other name. read lists the names asked.
type orphanJobs struct {
	recs map[string]string // job → state
	errs map[string]error
	read []string
	hang bool // every read waits for its context to end
}

func (j *orphanJobs) TaskJob(context.Context, string) (string, string, error) { return "", "", nil }

func (j *orphanJobs) Job(ctx context.Context, id string) (integrations.JobRecord, error) {
	j.read = append(j.read, id)
	if j.hang {
		<-ctx.Done()
		return integrations.JobRecord{}, ctx.Err()
	}
	if err := j.errs[id]; err != nil {
		return integrations.JobRecord{}, err
	}
	if state, ok := j.recs[id]; ok {
		return integrations.JobRecord{State: state}, nil
	}
	return integrations.JobRecord{}, integrations.ErrJobNotFound
}

// detachOrphan turns a node's first candidate into a detached checkout at
// orphanHead.
func detachOrphan(n *orphanHubNode) *orphanHubNode {
	n.list[1]["detached"], n.list[1]["branch"] = true, ""
	n.tree["branch"], n.tree["head"] = "", orphanHead
	return n
}

// moveOrphan renames the node's first candidate directory.
func moveOrphan(n *orphanHubNode, name string) {
	path := n.root + "/" + name
	n.list[1]["path"], n.inspectPath, n.tree["path"] = path, path, path
}

// detachedFixture is one node whose candidate is detached, with
// act_detached on and act off.
func detachedFixture(t *testing.T, change ...func(*orphanHubNode)) (*orphanHubFixture, *orphanHubNode) {
	t.Helper()
	n := detachOrphan(cleanOrphanHubNode(orphanHubRoot))
	for _, c := range change {
		c(n)
	}
	f := newOrphanHubFixture(t, map[string]*orphanHubNode{"node": n})
	f.s.Config.Reap.OrphanWorktrees = config.OrphanWorktrees{Enabled: true, ActDetached: true}
	return f, n
}

// detachedSweep is one sweep of an acting pass, and what it may be told to do.
type detachedSweep struct {
	notActing, notDurable bool
	noReader              bool
	jobs                  reapJobs
	recordErr             error
}

// run sweeps once. rows holds every row in the order written; the row before a
// removal is also put in f.calls, where its place among the hub calls shows.
func (d detachedSweep) run(ctx context.Context, f *orphanHubFixture) (rows []reapReceipt, errs []error) {
	det := orphanDetached{passActing: !d.notActing, record: func(r reapReceipt) error {
		f.mu.Lock()
		f.calls = append(f.calls, "row "+r.Result+" "+r.Head)
		f.mu.Unlock()
		if d.recordErr != nil {
			return d.recordErr
		}
		rows = append(rows, r)
		return nil
	}}
	if !d.noReader {
		jobs := d.jobs
		if jobs == nil {
			jobs = &orphanJobs{}
		}
		det.records = newPassJobRecords(jobs)
	}
	acting := !d.notActing && f.s.Config.Reap.OrphanWorktrees.Act
	errs = f.s.reapOrphanWorktrees(ctx, testRepo, f.hosts, acting, !d.notDurable, det, func(r reapReceipt) { rows = append(rows, r) })
	return rows, errs
}

func rowVerdicts(rows []reapReceipt) []string {
	var out []string
	for _, r := range rows {
		out = append(out, r.Result+"|"+r.Reason+"|"+r.Head)
	}
	return out
}

func assertVerdicts(t *testing.T, rows []reapReceipt, want ...string) {
	t.Helper()
	if got := rowVerdicts(rows); !slices.Equal(got, want) {
		t.Fatalf("rows = %q, want %q", got, want)
	}
}

func TestOrphanDetachedRemoval(t *testing.T) {
	for _, tc := range []struct {
		minAge  string
		seconds float64
	}{{"", 14 * 24 * 3600}, {"2d", 2 * 24 * 3600}, {"36h", 36 * 3600}} {
		t.Run("min_age "+tc.minAge, func(t *testing.T) {
			f, n := detachedFixture(t)
			f.s.Config.Reap.OrphanWorktrees.MinAge = tc.minAge
			rows, errs := detachedSweep{}.run(context.Background(), f)
			if len(errs) != 0 {
				t.Fatal(errs)
			}
			assertVerdicts(t, rows, "would-remove||"+orphanHead, "removed||"+orphanHead)
			f.assertCalls(t, "node worktree.list", "node worktree.inspect", "panes", "row would-remove "+orphanHead, "node worktree.remove")
			want := []map[string]any{{"cwd": orphanHubPath, "expect_head": orphanHead, "base": "main",
				"regenerable": []any{"cache/"}, "detached": true, "untouched_s": tc.seconds}}
			if !reflect.DeepEqual(n.removeArgs, want) {
				t.Fatalf("remove args = %v, want %v", n.removeArgs, want)
			}
			// The summary counts the checkout once.
			out := f.s.Out.(fmt.Stringer).String()
			if !strings.Contains(out, `{"action":"orphan-worktree-count","count":1,"host":"node","kind":"detached","repo":"example/project"}`) {
				t.Fatalf("counts = %s", out)
			}
		})
	}
}

func TestOrphanDetachedRemovalNotAsked(t *testing.T) {
	type notAsked struct {
		name, verdict string
		change        func(*orphanHubNode)
		config        func(*config.OrphanWorktrees)
		sweep         detachedSweep
		gh            GitHub
		wantError     bool
	}
	would := "would-remove||" + orphanHead
	cases := []notAsked{
		{name: "named branch", verdict: would, change: func(n *orphanHubNode) {
			n.list[1]["detached"], n.list[1]["branch"], n.tree["branch"] = false, "feat/x", "feat/x"
		}},
		{name: "setting off", verdict: would, config: func(o *config.OrphanWorktrees) { o.ActDetached = false }},
		{name: "act alone", verdict: would, config: func(o *config.OrphanWorktrees) { o.ActDetached, o.Act = false, true }},
		{name: "pass not acting", verdict: would, sweep: detachedSweep{notActing: true}},
		{name: "pass writes no rows", verdict: would, sweep: detachedSweep{notDurable: true}},
		{name: "upstream head matches", verdict: "kept|commits-not-proven-pushed|", change: func(n *orphanHubNode) {
			n.evidence["merged"], n.evidence["upstream"], n.evidence["upstream_head"] = false, "refs/remotes/origin/feat/x", orphanHead
		}},
		{name: "GitHub lists no merged PR", verdict: "kept|commits-not-proven-pushed|", gh: &orphanPushedGH{},
			change: func(n *orphanHubNode) { n.evidence["merged"] = false }},
		{name: "GitHub cannot be read", verdict: "kept|pushed-check-unread|", gh: &orphanPushedGH{err: errors.New("GitHub 502")},
			change: func(n *orphanHubNode) { n.evidence["merged"] = false }, wantError: true},
	}
	for _, v := range orphanHubVerdicts() {
		// The cases with no reason pass every guard, and a detached checkout
		// has no upstream to match.
		if v.reason == "" {
			continue
		}
		cases = append(cases, notAsked{name: v.name, verdict: "kept|" + v.reason + "|", change: v.change, wantError: v.wantError})
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var change []func(*orphanHubNode)
			if tc.change != nil {
				change = append(change, tc.change)
			}
			f, n := detachedFixture(t, change...)
			if tc.config != nil {
				tc.config(&f.s.Config.Reap.OrphanWorktrees)
			}
			if tc.gh != nil {
				f.s.GH = tc.gh
			}
			rows, errs := tc.sweep.run(context.Background(), f)
			assertVerdicts(t, rows, tc.verdict)
			if (len(errs) != 0) != tc.wantError {
				t.Fatalf("errors = %v", errs)
			}
			if len(n.removeArgs) != 0 {
				t.Fatalf("removal asked: %v", n.removeArgs)
			}
		})
	}
}

// A detached checkout whose PR landed by squash is removed on GitHub's proof.
func TestOrphanDetachedRemovalOnGitHubProof(t *testing.T) {
	f, n := detachedFixture(t, func(n *orphanHubNode) { n.evidence["merged"] = false })
	f.s.GH = mergedOrphanGH()
	rows, errs := detachedSweep{}.run(context.Background(), f)
	if len(errs) != 0 || len(n.removeArgs) != 1 {
		t.Fatalf("errors=%v removes=%v", errs, n.removeArgs)
	}
	assertVerdicts(t, rows, "would-remove||"+orphanHead, "removed||"+orphanHead)
}

func TestOrphanDetachedJobCheck(t *testing.T) {
	failed := errors.New("handoffkeep HTTP 502")
	for _, tc := range []struct {
		name, dir string
		sweep     detachedSweep
		reason    string // "" means removed
	}{
		{name: "base name", dir: "candidate", sweep: detachedSweep{jobs: &orphanJobs{recs: map[string]string{"candidate": "spawned"}}}, reason: "job-active:spawned"},
		{name: "without -checkout", dir: "mw-job-checkout", sweep: detachedSweep{jobs: &orphanJobs{recs: map[string]string{"mw-job": "claimed"}}}, reason: "job-active:claimed"},
		{name: "without the repository", dir: "project.mw-job", sweep: detachedSweep{jobs: &orphanJobs{recs: map[string]string{"mw-job": "spawned"}}}, reason: "job-active:spawned"},
		{name: "without both", dir: "project.mw-job-checkout", sweep: detachedSweep{jobs: &orphanJobs{recs: map[string]string{"mw-job": ""}}}, reason: "job-active:unknown"},
		{name: "a finished name beside a live one", dir: "project.mw-job", sweep: detachedSweep{jobs: &orphanJobs{recs: map[string]string{"project.mw-job": "completed", "mw-job": "spawned"}}}, reason: "job-active:spawned"},
		{name: "read fails", dir: "candidate", sweep: detachedSweep{jobs: &orphanJobs{errs: map[string]error{"candidate": failed}}}, reason: "job-unreadable"},
		{name: "one name of two fails to read", dir: "mw-job-checkout", sweep: detachedSweep{jobs: &orphanJobs{errs: map[string]error{"mw-job": failed}}}, reason: "job-unreadable"},
		{name: "no job reader", dir: "candidate", sweep: detachedSweep{noReader: true}, reason: "job-unreadable"},
		{name: "name hk does not know", dir: "candidate", sweep: detachedSweep{jobs: &orphanJobs{}}},
		{name: "completed", dir: "candidate", sweep: detachedSweep{jobs: &orphanJobs{recs: map[string]string{"candidate": "completed"}}}},
		{name: "abandoned", dir: "candidate", sweep: detachedSweep{jobs: &orphanJobs{recs: map[string]string{"candidate": "abandoned"}}}},
		{name: "escalated", dir: "candidate", sweep: detachedSweep{jobs: &orphanJobs{recs: map[string]string{"candidate": "escalated"}}}},
		{name: "lost", dir: "candidate", sweep: detachedSweep{jobs: &orphanJobs{recs: map[string]string{"candidate": "lost"}}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, n := detachedFixture(t, func(n *orphanHubNode) { moveOrphan(n, tc.dir) })
			rows, errs := tc.sweep.run(context.Background(), f)
			if len(errs) != 0 {
				t.Fatal(errs)
			}
			if tc.reason == "" {
				assertVerdicts(t, rows, "would-remove||"+orphanHead, "removed||"+orphanHead)
				return
			}
			assertVerdicts(t, rows, "kept|"+tc.reason+"|"+orphanHead)
			if len(n.removeArgs) != 0 {
				t.Fatalf("removal asked: %v", n.removeArgs)
			}
		})
	}
}

func TestOrphanJobNames(t *testing.T) {
	for path, want := range map[string][]string{
		"/work/mw-job":                    {"mw-job"},
		"/work/mw-job-checkout":           {"mw-job-checkout", "mw-job"},
		"/work/project.mw-job":            {"project.mw-job", "mw-job"},
		"/work/project.mw-job-checkout":   {"project.mw-job-checkout", "project.mw-job", "mw-job-checkout", "mw-job"},
		"/work/other.mw-job":              {"other.mw-job"},
		"/work/project.-checkout":         {"project.-checkout", "project."},
		"/work/mw-job-checkout-checkout":  {"mw-job-checkout-checkout", "mw-job-checkout"},
		"/work/_scratch":                  nil,
		"/work/fix+retry":                 nil,
		"/work/project._scratch-checkout": {"project._scratch-checkout", "project._scratch"},
	} {
		if got := orphanJobNames(testRepo.Name, path); !slices.Equal(got, want) {
			t.Errorf("%s: names = %q, want %q", path, got, want)
		}
	}
}

// handoffkeepOrphanJobs behaves like Handoffkeep.Job at the name boundary: an
// id outside ValidJobRecordID is an error, not ErrJobNotFound.
type handoffkeepOrphanJobs struct{ *orphanJobs }

func (j handoffkeepOrphanJobs) Job(ctx context.Context, id string) (integrations.JobRecord, error) {
	if !integrations.ValidJobRecordID(id) {
		return integrations.JobRecord{}, errors.New("job ID invalid")
	}
	return j.orphanJobs.Job(ctx, id)
}

// A directory hk cannot even name is not a job record and never keeps its
// checkout; valid names still keep it when live or unreadable.
func TestOrphanDetachedJobNamesHKCannotHold(t *testing.T) {
	failed := errors.New("handoffkeep HTTP 502")
	for _, tc := range []struct {
		name, dir string
		jobs      *orphanJobs
		verdict   string
	}{
		{name: "leading underscore", dir: "_scratch", verdict: "removed"},
		{name: "plus", dir: "fix+retry", verdict: "removed"},
		{name: "live job", dir: "candidate", jobs: &orphanJobs{recs: map[string]string{"candidate": "spawned"}}, verdict: "kept|job-active:spawned"},
		{name: "valid name unreadable", dir: "candidate", jobs: &orphanJobs{errs: map[string]error{"candidate": failed}}, verdict: "kept|job-unreadable"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, n := detachedFixture(t, func(n *orphanHubNode) { moveOrphan(n, tc.dir) })
			jobs := tc.jobs
			if jobs == nil {
				jobs = &orphanJobs{}
			}
			rows, errs := detachedSweep{jobs: handoffkeepOrphanJobs{jobs}}.run(context.Background(), f)
			if len(errs) != 0 {
				t.Fatal(errs)
			}
			if tc.verdict == "removed" {
				assertVerdicts(t, rows, "would-remove||"+orphanHead, "removed||"+orphanHead)
			} else {
				assertVerdicts(t, rows, tc.verdict+"|"+orphanHead)
				if len(n.removeArgs) != 0 {
					t.Fatalf("removal asked: %v", n.removeArgs)
				}
			}
		})
	}
}

// A record the pass read earlier is read again: a job can start after it.
func TestOrphanDetachedReadsJobFresh(t *testing.T) {
	f, n := detachedFixture(t)
	jobs := &orphanJobs{recs: map[string]string{"candidate": "completed"}}
	records := newPassJobRecords(jobs)
	if _, err := records.job(context.Background(), "candidate"); err != nil {
		t.Fatal(err)
	}
	jobs.recs["candidate"] = "spawned"
	var rows []reapReceipt
	note := func(r reapReceipt) { rows = append(rows, r) }
	det := orphanDetached{passActing: true, records: records, record: func(r reapReceipt) error { note(r); return nil }}
	if errs := f.s.reapOrphanWorktrees(context.Background(), testRepo, f.hosts, false, true, det, note); len(errs) != 0 {
		t.Fatal(errs)
	}
	assertVerdicts(t, rows, "kept|job-active:spawned|"+orphanHead)
	if len(n.removeArgs) != 0 {
		t.Fatalf("removal asked: %v", n.removeArgs)
	}
}

func TestOrphanDetachedRefusedArgument(t *testing.T) {
	for _, code := range []string{"invalid_args", "invalid_request"} {
		t.Run(code, func(t *testing.T) {
			f, n := detachedFixture(t, func(n *orphanHubNode) { n.removeError = code })
			rows, errs := detachedSweep{}.run(context.Background(), f)
			if len(errs) != 0 || len(n.removeArgs) != 1 || n.removeArgs[0]["untouched_s"] == nil {
				t.Fatalf("errors=%v removes=%v, want one call with untouched_s", errs, n.removeArgs)
			}
			assertVerdicts(t, rows, "would-remove||"+orphanHead, "kept|host-removal-unavailable|"+orphanHead)
		})
	}
}

func TestOrphanDetachedNodeOutcomes(t *testing.T) {
	outcomes := map[string]string{
		"removed": "removed|",
		// The four outcomes of untouched_s.
		"too-recent": "kept|too-recent", "touched-unknown": "kept|touched-unknown",
		"process-in-use": "kept|process-in-use", "process-scan-incomplete": "kept|process-scan-incomplete",
		"outside-work-root": "kept|outside-work-root", "not_detached": "kept|not_detached",
		"worktree-gone": "kept|worktree-gone", "worktree-changed": "kept|worktree-changed",
		"unregistered": "kept|unregistered", "locked": "kept|locked", "dirty": "kept|dirty",
		"status-check-failed": "kept|status-check-failed", "pane-in-use": "kept|pane-in-use",
		"pane-scan-failed": "kept|pane-scan-failed", "busy": "kept|busy", "git-failed": "kept|git-failed",
		"git_too_old":   "kept|git_too_old",
		"ignored-files": "kept|ignored-files:" + filesSig([]string{"local.env"}),
		"new-outcome":   "kept|cleanup-unknown:new-outcome",
	}
	for outcome, want := range outcomes {
		t.Run(outcome, func(t *testing.T) {
			f, _ := detachedFixture(t, func(n *orphanHubNode) {
				n.removeAnswer = map[string]any{"outcome": outcome}
				if outcome == "ignored-files" {
					n.removeAnswer["files"], n.removeAnswer["detail"] = []string{"local.env"}, "why"
				}
			})
			rows, errs := detachedSweep{}.run(context.Background(), f)
			if len(errs) != 0 {
				t.Fatal(errs)
			}
			assertVerdicts(t, rows, "would-remove||"+orphanHead, want+"|"+orphanHead)
			if outcome == "ignored-files" && (!slices.Equal(rows[1].Files, []string{"local.env"}) || rows[1].Error != "why") {
				t.Fatalf("row = %+v", rows[1])
			}
		})
	}
}

// A failed call is one kept row with its error and one error for the host,
// which the stage then leaves for the next one.
func TestOrphanDetachedFailedCall(t *testing.T) {
	bad := detachOrphan(cleanOrphanHubNode(orphanHubRoot))
	bad.removeError = "herdr_failed"
	bad.list = append(bad.list, map[string]any{"path": "/work/later", "detached": true})
	bad.also = []string{"/work/later"}
	f := newOrphanHubFixture(t, map[string]*orphanHubNode{"a": bad, "b": detachOrphan(cleanOrphanHubNode(orphanHubRoot))})
	f.s.Config.Reap.OrphanWorktrees = config.OrphanWorktrees{Enabled: true, ActDetached: true}
	rows, errs := detachedSweep{}.run(context.Background(), f)
	if len(errs) != 1 || !strings.Contains(errs[0].Error(), "a orphan worktrees removal") {
		t.Fatalf("errors = %v, want one removal error on a", errs)
	}
	assertVerdicts(t, rows, "would-remove||"+orphanHead, "kept|guard-error|"+orphanHead,
		"would-remove||"+orphanHead, "removed||"+orphanHead)
	if rows[1].Host != "a" || !strings.Contains(rows[1].Error, "herdr_failed") || rows[3].Host != "b" || len(bad.removeArgs) != 1 {
		t.Fatalf("rows=%+v removes on a=%v", rows, bad.removeArgs)
	}
}

func TestOrphanDetachedUnwrittenRowRemovesNothing(t *testing.T) {
	f, n := detachedFixture(t)
	full := errors.New("no space left on device")
	rows, errs := detachedSweep{recordErr: full}.run(context.Background(), f)
	if len(rows) != 0 || len(errs) != 1 || !errors.Is(errs[0], full) {
		t.Fatalf("rows=%+v errors=%v, want only the write error", rows, errs)
	}
	if len(n.removeArgs) != 0 {
		t.Fatalf("removal asked: %v", n.removeArgs)
	}
}

// A candidate whose job read the stage budget cut gets no row and no removal.
func TestOrphanDetachedJobReadCut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		useInProcessHub(t)
		f, n := detachedFixture(t)
		ctx := orphanShare(t, time.Second)
		rows, errs := detachedSweep{jobs: &orphanJobs{hang: true}}.run(ctx, f)
		if len(rows) != 0 || len(errs) != 1 || !errors.Is(errs[0], ErrReapRepoBudget) || len(n.removeArgs) != 0 {
			t.Fatalf("rows=%+v errors=%v removes=%v, want only a budget cut", rows, errs, n.removeArgs)
		}
	})
}

// A removal call the stage budget cut leaves the row that holds the commit, no
// final row, and the candidate first in line.
func TestOrphanDetachedRemovalCut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		useInProcessHub(t)
		f, n := detachedFixture(t, func(n *orphanHubNode) {
			n.list = append(n.list, map[string]any{"path": "/work/later", "branch": "feat/y"})
			n.also = []string{"/work/later"}
		})
		f.s.Config.Reap.OrphanWorktrees.PerHost = 1
		prior := orphanWorktreeCursor{Hosts: map[string]string{"node": "/work/aaa"}}
		if err := f.s.saveOrphanWorktreeCursor(testRepo.Name, prior); err != nil {
			t.Fatal(err)
		}
		n.beforeRemove = func(r *http.Request) { <-r.Context().Done() }
		rows, errs := detachedSweep{}.run(orphanShare(t, time.Second), f)
		if len(errs) != 1 || !errors.Is(errs[0], ErrReapRepoBudget) {
			t.Fatalf("errors = %v, want only a budget cut", errs)
		}
		assertVerdicts(t, rows, "would-remove||"+orphanHead)
		cursor, err := f.s.orphanWorktreeCursor(testRepo.Name)
		if err != nil || cursor.Hosts["node"] != "/work/aaa" {
			t.Fatalf("cursor=%+v err=%v, want the cut candidate still first", cursor, err)
		}
		f.mu.Lock()
		n.beforeRemove = nil
		f.mu.Unlock()
		rows, errs = detachedSweep{}.run(context.Background(), f)
		if len(errs) != 0 {
			t.Fatal(errs)
		}
		assertVerdicts(t, rows, "would-remove||"+orphanHead, "removed||"+orphanHead)
		if rows[1].Worktree != orphanHubPath {
			t.Fatalf("second pass took %s first", rows[1].Worktree)
		}
	})
}

// With a pass budget, the removal runs on the mutation context: an answer that
// arrives after the stage share ended is still recorded, and a failed one is a
// cut.
func TestOrphanDetachedRemovalOutlastsStage(t *testing.T) {
	for _, tc := range []struct {
		name, nodeError string
		verdicts        []string
	}{
		{"answered", "", []string{"would-remove||" + orphanHead, "removed||" + orphanHead}},
		{"failed", "node_timeout", []string{"would-remove||" + orphanHead}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				useInProcessHub(t)
				stage := orphanShare(t, time.Second)
				f, _ := detachedFixture(t, func(n *orphanHubNode) {
					n.removeError = tc.nodeError
					// The node answers only once the stage share has ended.
					n.beforeRemove = func(*http.Request) { <-stage.Done() }
				})
				ctx := reap.WithMutationParent(stage, context.Background())
				rows, errs := detachedSweep{}.run(ctx, f)
				assertVerdicts(t, rows, tc.verdicts...)
				if tc.nodeError != "" && (len(errs) != 1 || !errors.Is(errs[0], ErrReapRepoBudget)) {
					t.Fatalf("errors = %v, want a budget cut", errs)
				}
			})
		})
	}
}

// detachedPass is a whole reap pass over one detached checkout on a hub host.
func detachedPass(t *testing.T) (*Service, *fakeReapHub) {
	t.Helper()
	s, hub, _ := workerFixture(t)
	s.Out = &bytes.Buffer{}
	const path = "/work/project.mw-job-checkout"
	hub.wtHead = orphanHead
	hub.wtPaths = nil
	hub.detached = map[string]bool{path: true}
	hub.commons = map[string]string{path: workerCommon}
	row := listedRow(path, "")
	row["detached"], row["head"] = true, orphanHead
	hub.lists = map[string][]map[string]any{workerCommon: {listedRow("/work/project", "main"), row}}
	hub.evidence = map[string]map[string]any{path: {"merged": true, "process_in_use": false, "touched_at": 1}}
	s.Config.Reap.OrphanWorktrees = config.OrphanWorktrees{Enabled: true, ActDetached: true}
	return s, hub
}

// orphanLog is the stage's rows in the receipt file, as result|reason|head.
func orphanLog(t *testing.T, s *Service) []string {
	t.Helper()
	var out []string
	for _, row := range reapLogRows(t, s, testRepo.Name) {
		if row["action"] == orphanWorktreeAction {
			reason, _ := row["reason"].(string)
			head, _ := row["head"].(string)
			out = append(out, fmt.Sprintf("%s|%s|%s", row["result"], reason, head))
		}
	}
	return out
}

func TestOrphanDetachedReapPass(t *testing.T) {
	for _, tc := range []struct {
		name    string
		config  func(*config.Config)
		options Options
		removes int
	}{
		{name: "acting", removes: 1},
		{name: "act alone", config: func(c *config.Config) {
			c.Reap.OrphanWorktrees.ActDetached, c.Reap.OrphanWorktrees.Act = false, true
		}},
		{name: "reap.act off", config: func(c *config.Config) { c.Reap.Act = false }},
		{name: "shadow", options: Options{Shadow: true}},
		{name: "dry run", options: Options{DryRun: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, hub := detachedPass(t)
			if tc.config != nil {
				tc.config(&s.Config)
			}
			if err := s.Reap(context.Background(), testRepo, 0, tc.options); err != nil {
				t.Fatal(err)
			}
			removes := hub.ops("worktree.remove")
			if len(removes) != tc.removes {
				t.Fatalf("removes = %v, want %d", removes, tc.removes)
			}
			if tc.removes == 0 {
				return
			}
			if removes[0]["detached"] != true || removes[0]["untouched_s"] != float64(14*24*3600) || removes[0]["expect_head"] != orphanHead {
				t.Fatalf("remove args = %v", removes[0])
			}
			want := []string{"would-remove||" + orphanHead, "removed||" + orphanHead}
			if got := orphanLog(t, s); !slices.Equal(got, want) {
				t.Fatalf("log = %q, want %q", got, want)
			}
			// The pass counts the checkout once, by its final row.
			summary := reapSummary(t, s.Out.(*bytes.Buffer))
			if summary["planned"] != float64(0) || summary["removed"] != float64(1) || summary["skipped"] != float64(0) {
				t.Fatalf("summary = %v", summary)
			}
		})
	}
}

// The row before a removal is appended even when the file already ends on the
// same would-remove for the path.
func TestOrphanDetachedRowRepeats(t *testing.T) {
	s, hub := detachedPass(t)
	s.Config.Reap.OrphanWorktrees.ActDetached = false
	pass := func() {
		t.Helper()
		if err := s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
			t.Fatal(err)
		}
	}
	would := "would-remove||" + orphanHead
	pass()
	pass()
	if got := orphanLog(t, s); !slices.Equal(got, []string{would}) {
		t.Fatalf("log = %q, want the repeat dropped", got)
	}
	s.Config.Reap.OrphanWorktrees.ActDetached = true
	pass()
	want := []string{would, would, "removed||" + orphanHead}
	if got := orphanLog(t, s); !slices.Equal(got, want) || len(hub.ops("worktree.remove")) != 1 {
		t.Fatalf("log = %q, want %q", got, want)
	}
}

// A receipt file that cannot be appended to stops the removal itself.
func TestOrphanDetachedUnwritableReceipts(t *testing.T) {
	s, hub := detachedPass(t)
	if err := os.MkdirAll(s.state(testRepo.Name), 0o700); err != nil {
		t.Fatal(err)
	}
	seed, err := json.Marshal(reapReceipt{Action: orphanWorktreeAction, Repo: testRepo.Name, Result: "kept"})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(s.reapLog(testRepo.Name), append(seed, '\n'), 0o400); err != nil {
		t.Fatal(err)
	}
	if err := s.Reap(context.Background(), testRepo, 0, Options{}); err == nil || !strings.Contains(err.Error(), "row before removing") {
		t.Fatalf("err = %v, want the write failure", err)
	}
	if removes := hub.ops("worktree.remove"); len(removes) != 0 {
		t.Fatalf("removed without a row: %v", removes)
	}
}
