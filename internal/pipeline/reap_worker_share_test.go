package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/mgh3326/mergewake/internal/github"
	"github.com/mgh3326/mergewake/internal/integrations"
	"github.com/mgh3326/mergewake/internal/reap"
)

// shareFix is two hub hosts, "node" (node-a, work root /work) and "second"
// (node-b, work root /b), each with a clone of the repository that add puts
// worker worktrees in.
type shareFix struct {
	s    *Service
	hub  *fakeReapHub
	gh   *workerGH
	sink *jobSink
	out  *strings.Builder
}

var shareHosts = map[string]struct{ machine, root string }{
	"node":   {"node-a", "/work"},
	"second": {"node-b", "/b"},
}

func newShareFix(t *testing.T) *shareFix {
	t.Helper()
	hub := newFakeReapHub()
	hub.agents["agents"], hub.agents["panes"] = []any{}, []any{}
	hub.moreNodes = []any{map[string]any{"machine_id": "node-b", "state": "connected",
		"agents": []any{}, "panes": []any{}, "panes_ok": true}}
	hub.wtHead = headSHA
	hub.wtPaths, hub.branches, hub.commons = map[string]bool{}, map[string]string{}, map[string]string{}
	hub.lists = map[string][]map[string]any{}
	for _, h := range shareHosts {
		main := h.root + "/project"
		hub.lists[main+"/.git"] = []map[string]any{listedRow(main, "main")}
	}
	s, out := hubSvc(t, hub, &scriptRunner{}, reap.Host{Name: "second", SSH: "ops@second.example", Machine: "node-b"})
	for i := range s.Config.Hosts {
		s.Config.Hosts[i].WorkRoot = shareHosts[s.Config.Hosts[i].Name].root
	}
	gh := &workerGH{}
	sink := &jobSink{jobs: map[string]string{}, recs: map[string]integrations.JobRecord{}}
	s.GH, s.Sink = gh, sink
	return &shareFix{s: s, hub: hub, gh: gh, sink: sink, out: out}
}

// add lists a worktree on wk/<job> on host, with the job in state.
func (f *shareFix) add(host, job, state string) string {
	h := shareHosts[host]
	path, common := h.root+"/"+job+".wt", h.root+"/project/.git"
	f.hub.wtPaths[path], f.hub.branches[path], f.hub.commons[path] = true, "wk/"+job, common
	f.hub.lists[common] = append(f.hub.lists[common], listedRow(path, "wk/"+job))
	f.sink.recs[job] = integrations.JobRecord{State: state, Host: h.machine, Cwd: path, Label: job}
	return path
}

// asHKRecord gives job's record the shape hk returns: its task and its
// checkout's origin and branch, and no directory.
func (f *shareFix) asHKRecord(job string) {
	rec := f.sink.recs[job]
	rec.Cwd, rec.TaskID = "", new(int64(3074))
	rec.Worktree = &integrations.JobWorktree{Origin: "git@github.com:example/project.git", Branch: new("wk/" + job)}
	f.sink.recs[job] = rec
}

// merged adds the job's merged PR, which the fixture's green main covers.
func (f *shareFix) merged(number int, job, headOfPR, mergeSHA string) {
	p := workerPR(number, true, mergeSHA)
	p.Head.Ref, p.Head.SHA = "wk/"+job, headOfPR
	f.gh.closed = append(f.gh.closed, p)
}

func (f *shareFix) removed() []string {
	var out []string
	for _, a := range f.hub.ops("worktree.remove") {
		out = append(out, a["cwd"].(string))
	}
	return out
}

// summary is the last worker-worktrees line printed for host, nil when none.
func (f *shareFix) summary(t *testing.T, host string) map[string]any {
	t.Helper()
	var found map[string]any
	for _, line := range strings.Split(f.out.String(), "\n") {
		var v map[string]any
		if json.Unmarshal([]byte(line), &v) == nil && v["action"] == "worker-worktrees" && v["host"] == host {
			found = v
		}
	}
	return found
}

// scan scans every host of the fixture, outside any stage budget.
func (f *shareFix) scan(t *testing.T) []*reapHost {
	t.Helper()
	hub, err := f.s.reapHub()
	if err != nil {
		t.Fatal(err)
	}
	var hosts []*reapHost
	for _, h := range f.s.Config.Hosts {
		hs, errs := f.s.reapScanHost(context.Background(), hub, h)
		if len(errs) != 0 {
			t.Fatalf("scan %s: %v", h.Name, errs)
		}
		hosts = append(hosts, hs)
	}
	return hosts
}

// run is the worker stage alone over hosts, on ctx.
func (f *shareFix) run(ctx context.Context, hosts []*reapHost, durable bool) ([]reapReceipt, []error) {
	var rows []reapReceipt
	errs := f.s.reapWorkerWorktrees(ctx, testRepo, hosts, newPassJobRecords(f.s.Sink.(reapJobs)), true, durable,
		func(r reapReceipt) error { rows = append(rows, r); return nil })
	return rows, errs
}

// stage scans, then runs the worker stage with budget of repo budget, none when
// zero, so a slow scan takes nothing from the hosts' shares.
func (f *shareFix) stage(t *testing.T, budget time.Duration) ([]reapReceipt, []error) {
	t.Helper()
	hosts := f.scan(t)
	ctx := context.Background()
	if budget > 0 {
		ctx = budgetCtx(t, budget)
	}
	return f.run(ctx, hosts, true)
}

// budgetCtx is a stage context with d of repo budget.
func budgetCtx(t *testing.T, d time.Duration) context.Context {
	t.Helper()
	deadline := time.Now().Add(d)
	ctx, cancel := context.WithDeadlineCause(context.Background(), deadline, ErrReapRepoBudget)
	t.Cleanup(cancel)
	return context.WithValue(ctx, reapBudgetKey{}, reapBudget{deadline: deadline})
}

// cursorEntries reads the worker cursor file's per-host entries.
func (f *shareFix) cursorEntries(t *testing.T) map[string]string {
	t.Helper()
	var v struct {
		Hosts map[string]string `json:"hosts"`
	}
	b, err := os.ReadFile(f.s.workerCursorPath(testRepo.Name))
	if os.IsNotExist(err) {
		return nil
	}
	if err == nil {
		err = json.Unmarshal(b, &v)
	}
	if err != nil {
		t.Fatal(err)
	}
	return v.Hosts
}

func (f *shareFix) writeCursor(t *testing.T, raw string) {
	t.Helper()
	if err := os.MkdirAll(f.s.state(testRepo.Name), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(f.s.workerCursorPath(testRepo.Name), []byte(raw), 0o600); err != nil {
		t.Fatal(err)
	}
}

// A host whose listing never answers uses its own share of the stage only: the
// next host is listed and its removable worktree goes in the same pass.
func TestWorkerShareHungListingDoesNotStopTheNextHost(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		useInProcessHub(t)
		f := newShareFix(t)
		f.add("node", "a1", "completed")
		f.merged(41, "a1", headSHA, mergedPull.MergeCommitSHA)
		want := f.add("second", "b1", "completed")
		f.merged(42, "b1", headSHA, mergedPull.MergeCommitSHA)
		f.hub.hangList = map[string]string{"node-a": ""}
		f.s.Config.Reap.RepoBudget = "1500ms"

		err := f.s.Reap(context.Background(), testRepo, 0, Options{})
		if ReapNonBudgetErrors(err) != nil {
			t.Fatalf("a listing the share cut counted as a failure: %v", err)
		}
		if got := f.removed(); !slices.Equal(got, []string{want}) {
			t.Fatalf("removed %v, want %s", got, want)
		}
	})
}

// A listing cut after its first page still judges that page, says so in the
// summary, and clears the host's cursor entry once the page is judged through.
func TestWorkerSharePartialListingIsJudged(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		useInProcessHub(t)
		f := newShareFix(t)
		want := f.add("node", "a1", "completed")
		f.merged(41, "a1", headSHA, mergedPull.MergeCommitSHA)
		f.add("node", "a2", "completed")
		f.merged(42, "a2", headSHA, mergedPull.MergeCommitSHA)
		f.hub.listPage = 2 // the main checkout and a1
		f.hub.hangList = map[string]string{"node-a": "2"}
		f.s.Config.Reap.RepoBudget = "1500ms"
		f.writeCursor(t, `{"host":"node","path":"/work/a1.wt"}`)

		err := f.s.Reap(context.Background(), testRepo, 0, Options{})
		if ReapNonBudgetErrors(err) != nil {
			t.Fatalf("a listing the share cut counted as a failure: %v", err)
		}
		if got := f.removed(); !slices.Equal(got, []string{want}) {
			t.Fatalf("removed %v, want %s", got, want)
		}
		line := f.summary(t, "node")
		if line["listing"] != "partial" || line["listed"] != float64(2) || line["candidates"] != float64(1) {
			t.Fatalf("summary %v, want listing partial, listed 2, candidates 1", line)
		}
		if other := f.summary(t, "second"); other == nil || other["listing"] != nil || other["listed"] != float64(1) {
			t.Fatalf("second host summary %v, want a full listing of one row", other)
		}
		if got := f.cursorEntries(t); len(got) != 0 {
			t.Fatalf("cursor %v, want the judged host's entry cleared", got)
		}
	})
}

// A listing that failed, rather than being cut, keeps the host's cursor entry.
func TestWorkerShareFailedListingKeepsCursor(t *testing.T) {
	f := newShareFix(t)
	f.add("node", "a1", "claimed")
	f.hub.listErr = map[string]string{"/work/project/.git": "worktree_unavailable"}
	f.writeCursor(t, `{"hosts":{"node":"/work/a1.wt"}}`)

	_, errs := f.stage(t, 0)
	if len(errs) != 1 {
		t.Fatalf("errors %v, want the listing failure", errs)
	}
	if got, want := f.cursorEntries(t), map[string]string{"node": "/work/a1.wt"}; !maps.Equal(got, want) {
		t.Fatalf("cursor %v, want %v", got, want)
	}
}

// The PR inventories are read only once a host has a candidate, and once.
func TestWorkerShareInventoriesReadOncePerPass(t *testing.T) {
	t.Run("no candidate", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			useInProcessHub(t)
			f := newShareFix(t)
			if _, errs := f.stage(t, 5*time.Second); len(errs) != 0 {
				t.Fatal(errs)
			}
			if f.gh.closedCalls != 0 || f.gh.openCalls != 0 {
				t.Fatalf("closed reads %d, open reads %d, want none", f.gh.closedCalls, f.gh.openCalls)
			}
			for host := range shareHosts {
				if f.summary(t, host) == nil {
					t.Fatalf("no summary for %s: %s", host, f.out)
				}
			}
		})
	})
	t.Run("candidates on two hosts", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			useInProcessHub(t)
			f := newShareFix(t)
			f.add("node", "a1", "claimed")
			f.add("second", "b1", "claimed")
			rows, errs := f.stage(t, 5*time.Second)
			if len(errs) != 0 || len(rows) != 2 {
				t.Fatalf("rows %v, errors %v", rows, errs)
			}
			if f.gh.closedCalls != 1 || f.gh.openCalls != 1 {
				t.Fatalf("closed reads %d, open reads %d, want one of each", f.gh.closedCalls, f.gh.openCalls)
			}
		})
	})
	t.Run("failed read judges nothing", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			useInProcessHub(t)
			f := newShareFix(t)
			f.add("node", "a1", "claimed")
			f.add("second", "b1", "claimed")
			f.gh.closedErr = map[string]error{testRepo.Name: errors.New("listing down")}
			f.writeCursor(t, `{"hosts":{"node":"/work/a1.wt","second":"/b/b1.wt"}}`)
			rows, errs := f.stage(t, 5*time.Second)
			if len(errs) != 1 || len(rows) != 0 || f.gh.closedCalls != 1 {
				t.Fatalf("rows %v, errors %v, closed reads %d", rows, errs, f.gh.closedCalls)
			}
			if got := f.cursorEntries(t); len(got) != 2 {
				t.Fatalf("cursor %v, want both entries kept", got)
			}
		})
	})
}

// deadlineProbe records the deadline each job read and inventory read ran on.
type deadlineProbe struct {
	*jobSink
	*workerGH
	slow      time.Duration
	job       map[string]time.Time
	bounded   map[string]bool
	inventory time.Time
}

func (p *deadlineProbe) Job(ctx context.Context, id string) (integrations.JobRecord, error) {
	p.job[id], p.bounded[id] = ctx.Deadline()
	return p.jobSink.Job(ctx, id)
}

func (p *deadlineProbe) AllClosedPulls(ctx context.Context, repo string) ([]github.Pull, error) {
	p.inventory, _ = ctx.Deadline()
	time.Sleep(p.slow)
	return p.workerGH.AllClosedPulls(ctx, repo)
}

// Each host's share is the stage time left over the hosts left, so what the
// first does not use passes to the second. The inventories run on the stage
// deadline, and the host that waited for them does not pay.
func TestWorkerShareDividesTheStage(t *testing.T) {
	probe := func(t *testing.T, budget, slow time.Duration) (*deadlineProbe, time.Time, time.Time) {
		f := newShareFix(t)
		f.add("node", "a1", "claimed")
		f.add("second", "b1", "claimed")
		p := &deadlineProbe{jobSink: f.sink, workerGH: f.gh, slow: slow, job: map[string]time.Time{}, bounded: map[string]bool{}}
		f.s.Sink, f.s.GH = p, p
		hosts := f.scan(t)
		start := time.Now()
		ctx := context.Background()
		if budget > 0 {
			ctx = budgetCtx(t, budget)
		}
		stage, _ := ctx.Deadline()
		if _, errs := f.run(ctx, hosts, true); len(errs) != 0 {
			t.Fatal(errs)
		}
		return p, start, stage
	}
	t.Run("with a deadline", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			useInProcessHub(t)
			const budget, slow = 4 * time.Second, 80 * time.Millisecond
			p, start, stage := probe(t, budget, slow)
			if !p.inventory.Equal(stage) {
				t.Fatalf("inventory deadline %s, want the stage's %s", p.inventory.Sub(start), budget)
			}
			if got := p.job["a1"].Sub(start); got < budget/2+slow || got >= budget/2+slow+500*time.Millisecond {
				t.Fatalf("first host deadline %s after the start, want half the stage plus the inventory read", got)
			}
			if got := stage.Sub(p.job["b1"]); got < 0 || got > 500*time.Millisecond {
				t.Fatalf("last host ends %s before the stage, want the whole time left", got)
			}
		})
	})
	t.Run("a skipped host takes no share", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			useInProcessHub(t)
			f := newShareFix(t)
			f.add("node", "a1", "claimed")
			p := &deadlineProbe{jobSink: f.sink, workerGH: f.gh, job: map[string]time.Time{}, bounded: map[string]bool{}}
			f.s.Sink, f.s.GH = p, p
			hub, err := f.s.reapHub()
			if err != nil {
				t.Fatal(err)
			}
			listed, _ := f.s.reapScanHost(context.Background(), hub, f.s.Config.Hosts[0])
			skipped, _ := f.s.reapScanHost(context.Background(), hub, f.s.Config.Hosts[1])
			skipped.failed = true
			ctx := budgetCtx(t, 4*time.Second)
			stage, _ := ctx.Deadline()
			f.s.reapWorkerWorktrees(ctx, testRepo, []*reapHost{listed, skipped}, newPassJobRecords(p), true, true, func(reapReceipt) error { return nil })
			if got := stage.Sub(p.job["a1"]); got < 0 || got > 500*time.Millisecond {
				t.Fatalf("the only listed host ends %s before the stage, want the whole time left", got)
			}
		})
	})
	t.Run("without one", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			useInProcessHub(t)
			p, _, _ := probe(t, 0, 0)
			if p.bounded["a1"] || p.bounded["b1"] {
				t.Fatalf("a stage with no deadline bounded a host: %v", p.job)
			}
		})
	})
}

// stallJobs answers a host's first job read at once and holds the second until
// the host's share ends, so a pass judges exactly two candidates of each host.
type stallJobs struct {
	*jobSink
	mu    sync.Mutex
	seen  map[string]int
	order []string
}

func (s *stallJobs) Job(ctx context.Context, id string) (integrations.JobRecord, error) {
	rec, err := s.jobSink.Job(ctx, id)
	s.mu.Lock()
	s.order = append(s.order, id)
	s.seen[rec.Host]++
	n := s.seen[rec.Host]
	s.mu.Unlock()
	if n == 2 {
		<-ctx.Done()
	}
	return rec, err
}

func (s *stallJobs) pass() []string {
	got := s.order
	s.order, s.seen = nil, map[string]int{}
	return got
}

// stallFix is four live workers on each host, so every pass is cut while
// judging each of them.
func stallFix(t *testing.T) (*shareFix, *stallJobs) {
	t.Helper()
	f := newShareFix(t)
	for i := 1; i <= 4; i++ {
		f.add("node", fmt.Sprintf("a%d", i), "claimed")
		f.add("second", fmt.Sprintf("b%d", i), "claimed")
	}
	jobs := &stallJobs{jobSink: f.sink, seen: map[string]int{}}
	f.s.Sink = jobs
	return f, jobs
}

// Two hosts cut while judging each resume at their own candidate. The second
// pass is late enough that the first pass's judgments are due again.
func TestWorkerShareCursorIsPerHost(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		useInProcessHub(t)
		f, jobs := stallFix(t)
		for i, want := range []struct {
			read   []string
			cursor map[string]string
		}{
			{[]string{"a1", "a2", "b1", "b2"}, map[string]string{"node": "/work/a3.wt", "second": "/b/b3.wt"}},
			{[]string{"a3", "a4", "b3", "b4"}, map[string]string{"node": "/work/a1.wt", "second": "/b/b1.wt"}},
		} {
			if i > 0 {
				time.Sleep(workerRetryAge)
			}
			_, errs := f.stage(t, 600*time.Millisecond)
			if err := ReapNonBudgetErrors(errors.Join(errs...)); err != nil {
				t.Fatal(err)
			}
			if got := jobs.pass(); !slices.Equal(got, want.read) {
				t.Fatalf("pass %d read %v, want %v", i+1, got, want.read)
			}
			if got := f.cursorEntries(t); !maps.Equal(got, want.cursor) {
				t.Fatalf("pass %d cursor %v, want %v", i+1, got, want.cursor)
			}
		}
	})
}

// The one-entry cursor written before this change resumes the host it names.
func TestWorkerShareReadsTheOneEntryCursor(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		useInProcessHub(t)
		f, jobs := stallFix(t)
		f.writeCursor(t, `{"host":"second","path":"/b/b3.wt"}`)
		_, errs := f.stage(t, 600*time.Millisecond)
		if err := ReapNonBudgetErrors(errors.Join(errs...)); err != nil {
			t.Fatal(err)
		}
		if got, want := jobs.pass(), []string{"a1", "a2", "b3", "b4"}; !slices.Equal(got, want) {
			t.Fatalf("read %v, want %v", got, want)
		}
	})
}

// A dry run is cut like any pass and writes no cursor.
func TestWorkerShareDryRunWritesNoCursor(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		useInProcessHub(t)
		f, jobs := stallFix(t)
		hosts := f.scan(t)
		f.run(budgetCtx(t, 600*time.Millisecond), hosts, false)
		if got := jobs.pass(); len(got) != 4 {
			t.Fatalf("read %v, want both hosts cut after two", got)
		}
		if _, err := os.Stat(f.s.workerCursorPath(testRepo.Name)); !os.IsNotExist(err) {
			t.Fatalf("a dry run wrote the cursor: %v", err)
		}
	})
}

// A skipped host keeps its entry while the host judged through drops its own.
func TestWorkerShareSkippedHostKeepsItsEntry(t *testing.T) {
	f := newShareFix(t)
	f.add("node", "a1", "claimed")
	f.add("second", "b1", "claimed")
	f.writeCursor(t, `{"hosts":{"node":"/work/a1.wt","second":"/b/b1.wt"}}`)
	hub, err := f.s.reapHub()
	if err != nil {
		t.Fatal(err)
	}
	listed, _ := f.s.reapScanHost(context.Background(), hub, f.s.Config.Hosts[0])
	// A host that failed mid-pass still holds its hub operations: it is not
	// listed all the same.
	skipped, _ := f.s.reapScanHost(context.Background(), hub, f.s.Config.Hosts[1])
	skipped.failed = true
	errs := f.s.reapWorkerWorktrees(context.Background(), testRepo, []*reapHost{listed, skipped},
		newPassJobRecords(f.sink), true, true, func(reapReceipt) error { return nil })
	if len(errs) != 0 {
		t.Fatal(errs)
	}
	if got, want := f.cursorEntries(t), map[string]string{"second": "/b/b1.wt"}; !maps.Equal(got, want) {
		t.Fatalf("cursor %v, want %v", got, want)
	}
	for _, l := range f.hub.ops("worktree.list") {
		if l["common"] == "/b/project/.git" {
			t.Fatalf("the skipped host was listed: %v", l)
		}
	}
}

// ancestryGH answers the ancestry reads with fn.
type ancestryGH struct {
	*workerGH
	fn func(ctx context.Context, older, newer string) (bool, error)
}

func (g *ancestryGH) Ancestor(ctx context.Context, _ string, older, newer string) (bool, error) {
	return g.fn(ctx, older, newer)
}

// unreadFix is a kept candidate a1 and then a2, whose merged PR makes the pass
// read GitHub ancestry: for the watch verdict when the PR head is a2's own, and
// for a2's own head when it is not.
func unreadFix(t *testing.T, prHead string, fn func(context.Context, string, string) (bool, error)) *shareFix {
	t.Helper()
	f := newShareFix(t)
	f.add("node", "a1", "claimed")
	f.add("node", "a2", "completed")
	f.merged(42, "a2", prHead, "merge42")
	greenHead(t, f.s, testRepo, "later-green")
	f.s.GH = &ancestryGH{workerGH: f.gh, fn: fn}
	return f
}

// A watch-verdict or ancestry read that failed records what could not be read,
// never watch-pending or unpushed.
func TestWorkerShareFailedReadIsNotASafetyReason(t *testing.T) {
	down := errors.New("github down")
	for _, tc := range []struct {
		name, prHead, want string
		fn                 func(context.Context, string, string) (bool, error)
	}{
		{"watch verdict", headSHA, "verdict-unread", func(context.Context, string, string) (bool, error) { return false, down }},
		{"ancestry of the PR head", "prhead", "ancestry-unread", func(_ context.Context, _, newer string) (bool, error) {
			if newer == "prhead" {
				return false, down
			}
			return false, nil
		}},
		{"ancestry of the PR head, base holds it", "prhead", "ancestry-unread", func(_ context.Context, _, newer string) (bool, error) {
			if newer == "prhead" {
				return false, down
			}
			return true, nil
		}},
		{"ancestry of the base", "prhead", "ancestry-unread", func(_ context.Context, _, newer string) (bool, error) {
			if newer == testRepo.Branch {
				return false, down
			}
			return false, nil
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				useInProcessHub(t)
				f := unreadFix(t, tc.prHead, tc.fn)
				rows, errs := f.stage(t, 5*time.Second)
				if len(rows) != 2 || rows[1].Result != "skipped" || rows[1].Reason != tc.want {
					t.Fatalf("rows %+v, want a2 skipped %s", rows, tc.want)
				}
				if err := errors.Join(errs...); !errors.Is(err, down) {
					t.Fatalf("errors %v, want the failed read", err)
				}
				if got := f.removed(); len(got) != 0 {
					t.Fatalf("removed %v", got)
				}
			})
		})
	}
}

// A head that neither the PR head nor the base contains is local work: it stays.
func TestWorkerShareLocalWorkStaysUnpushed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		useInProcessHub(t)
		f := unreadFix(t, "prhead", func(context.Context, string, string) (bool, error) { return false, nil })
		rows, errs := f.stage(t, 5*time.Second)
		if len(errs) != 0 || len(rows) != 2 || rows[1].Reason != "unpushed" {
			t.Fatalf("rows %+v, errors %v, want a2 unpushed", rows, errs)
		}
		if got := f.removed(); len(got) != 0 {
			t.Fatalf("removed %v", got)
		}
	})
}

// A read the budget cut records no row, and the cursor stays at its candidate.
func TestWorkerShareCutReadRecordsNothing(t *testing.T) {
	cut := func(ctx context.Context, _, _ string) (bool, error) {
		<-ctx.Done()
		return false, ctx.Err()
	}
	for _, tc := range []struct{ name, prHead string }{{"watch verdict", headSHA}, {"ancestry", "prhead"}} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				useInProcessHub(t)
				f := unreadFix(t, tc.prHead, cut)
				rows, errs := f.stage(t, 600*time.Millisecond)
				if len(rows) != 1 || rows[0].Job != "a1" {
					t.Fatalf("rows %+v, want a1's only", rows)
				}
				if err := ReapNonBudgetErrors(errors.Join(errs...)); err != nil {
					t.Fatalf("a read cut by the budget counted as a failure: %v", err)
				}
				// a2 is where the next pass starts.
				var v struct {
					Hosts map[string]string `json:"hosts"`
					Path  string            `json:"path"`
				}
				b, err := os.ReadFile(f.s.workerCursorPath(testRepo.Name))
				if err != nil || json.Unmarshal(b, &v) != nil || v.Hosts["node"] != "/work/a2.wt" {
					t.Fatalf("cursor %s (%v), want node at /work/a2.wt", b, err)
				}
			})
		})
	}
	// A cut answer is not cached: the next host has its own share and asks again.
	t.Run("later host reads again", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			useInProcessHub(t)
			f := newShareFix(t)
			f.add("node", "a1", "completed")
			f.merged(41, "a1", headSHA, "merge41")
			want := f.add("second", "b1", "completed")
			f.merged(42, "b1", headSHA, "merge41")
			greenHead(t, f.s, testRepo, "later-green")
			asked := 0
			f.s.GH = &ancestryGH{workerGH: f.gh, fn: func(ctx context.Context, older, newer string) (bool, error) {
				if asked++; asked == 1 {
					return cut(ctx, older, newer)
				}
				return true, nil
			}}
			_, errs := f.stage(t, 600*time.Millisecond)
			if err := ReapNonBudgetErrors(errors.Join(errs...)); err != nil {
				t.Fatal(err)
			}
			if got := f.removed(); !slices.Equal(got, []string{want}) {
				t.Fatalf("removed %v, want %s", got, want)
			}
		})
	})
}

// slowRemovalPass is one stage of stage budget over both hosts, in which
// node-a's guarded removal is not answered until hold after the start. The
// removal keeps its own bound, as in the daemon.
func (f *shareFix) slowRemovalPass(t *testing.T, stage, hold time.Duration) {
	t.Helper()
	hosts := f.scan(t)
	until, cancel := context.WithTimeout(context.Background(), hold)
	t.Cleanup(cancel)
	f.hub.holdRemove = map[string]<-chan struct{}{"node-a": until.Done()}
	_, errs := f.run(reap.WithMutationParent(budgetCtx(t, stage), context.Background()), hosts, true)
	if err := ReapNonBudgetErrors(errors.Join(errs...)); err != nil {
		t.Fatal(err)
	}
}

// cursorFirst is the host the cursor file says the next pass starts with.
func (f *shareFix) cursorFirst(t *testing.T) string {
	t.Helper()
	var v struct {
		First string `json:"first"`
	}
	b, err := os.ReadFile(f.s.workerCursorPath(testRepo.Name))
	if os.IsNotExist(err) {
		return ""
	}
	if err == nil {
		err = json.Unmarshal(b, &v)
	}
	if err != nil {
		t.Fatal(err)
	}
	return v.First
}

// slowRemovalFix has one removable worktree on each host.
func slowRemovalFix(t *testing.T) (f *shareFix, first, second string) {
	t.Helper()
	f = newShareFix(t)
	first = f.add("node", "a1", "completed")
	f.merged(41, "a1", headSHA, mergedPull.MergeCommitSHA)
	second = f.add("second", "b1", "completed")
	f.merged(42, "b1", headSHA, mergedPull.MergeCommitSHA)
	return f, first, second
}

// A removal that outlasts the whole stage leaves the next host unlisted, so the
// next pass starts with that host.
func TestWorkerShareSlowRemovalDoesNotStarveTheNextHost(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		useInProcessHub(t)
		f, a, b := slowRemovalFix(t)
		f.slowRemovalPass(t, 600*time.Millisecond, 700*time.Millisecond)
		if got := f.removed(); !slices.Equal(got, []string{a}) {
			t.Fatalf("first pass removed %v, want %s alone", got, a)
		}
		f.slowRemovalPass(t, 600*time.Millisecond, 700*time.Millisecond)
		if got := f.removed(); !slices.Equal(got, []string{a, b, a}) {
			t.Fatalf("two passes removed %v, want %s first in the second", got, b)
		}
		// The slow host went last, so nobody lost a turn: the order is back.
		if got := f.cursorFirst(t); got != "" {
			t.Fatalf("next pass starts with %q, want the configured order", got)
		}
	})
}

// A removal that outlasts its host's share but not the stage leaves the next
// host less than its share, so the next pass starts with that host too.
func TestWorkerShareRemovalPastItsShareMovesTheNextPassStart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		useInProcessHub(t)
		f, a, b := slowRemovalFix(t)
		f.slowRemovalPass(t, 1200*time.Millisecond, 700*time.Millisecond)
		if got := f.removed(); !slices.Equal(got, []string{a, b}) {
			t.Fatalf("first pass removed %v, want %s then %s", got, a, b)
		}
		if got := f.cursorFirst(t); got != "second" {
			t.Errorf("next pass starts with %q, want second", got)
		}
		f.hub.holdRemove = nil
		if _, errs := f.stage(t, 5*time.Second); len(errs) != 0 {
			t.Fatal(errs)
		}
		if got := f.removed()[2:]; !slices.Equal(got, []string{b, a}) {
			t.Fatalf("second pass removed %v, want %s then %s", got, b, a)
		}
		if got := f.cursorFirst(t); got != "" {
			t.Fatalf("next pass starts with %q, want the configured order", got)
		}
	})
}

// cutReads blocks the reads it is told to until the budget ends them.
type cutReads struct {
	*jobSink
	*workerGH
	read     string
	recovery map[int]*github.Pull
}

func (c *cutReads) cut(ctx context.Context, read string) error {
	if c.read != read {
		return nil
	}
	<-ctx.Done()
	return ctx.Err()
}

func (c *cutReads) Job(ctx context.Context, id string) (integrations.JobRecord, error) {
	if id == "a2" {
		if err := c.cut(ctx, "job record"); err != nil {
			return integrations.JobRecord{}, err
		}
	}
	return c.jobSink.Job(ctx, id)
}

func (c *cutReads) TaskJob(ctx context.Context, task string) (string, string, error) {
	if err := c.cut(ctx, "job binding"); err != nil {
		return "", "", err
	}
	return c.jobSink.TaskJob(ctx, task)
}

func (c *cutReads) Pull(ctx context.Context, repo string, n int) (github.Pull, error) {
	if err := c.cut(ctx, "merge commit"); err != nil {
		return github.Pull{}, err
	}
	return c.workerGH.Pull(ctx, repo, n)
}

func (c *cutReads) WatchRevert(ctx context.Context, _ string, n int, _ string) (*github.Pull, error) {
	if err := c.cut(ctx, "revert check"); err != nil {
		return nil, err
	}
	return c.recovery[n], nil
}

func (c *cutReads) OpenPullsByHead(ctx context.Context, repo, branch string) ([]github.Pull, error) {
	if branch == "wk/a2" {
		if err := c.cut(ctx, "open PR check"); err != nil {
			return nil, err
		}
	}
	return c.workerGH.OpenPullsByHead(ctx, repo, branch)
}

// cutAt runs a stage whose share ends inside a2's judgment and checks that a2
// got no row and is where the next pass starts.
func cutAt(t *testing.T, f *shareFix) []reapReceipt {
	t.Helper()
	rows, errs := f.stage(t, 600*time.Millisecond)
	for _, r := range rows {
		if r.Job == "a2" {
			t.Fatalf("a2 got a row from a cut read: %s %s", r.Result, r.Reason)
		}
	}
	if err := ReapNonBudgetErrors(errors.Join(errs...)); err != nil {
		t.Fatalf("a read cut by the budget counted as a failure: %v", err)
	}
	if got := f.cursorEntries(t)["node"]; got != "/work/a2.wt" {
		t.Fatalf("cursor %q, want /work/a2.wt", got)
	}
	return rows
}

// Every read a judgment needs, not the verdict alone, records nothing when the
// budget cuts it, and the next pass starts at its candidate.
func TestWorkerShareAnyCutReadKeepsTheCandidate(t *testing.T) {
	for _, tc := range []struct {
		read, state string
		setup       func(*shareFix)
	}{
		{"job record", "completed", func(*shareFix) {}},
		{"job binding", "completed", func(f *shareFix) {
			p := workerPR(42, false, "")
			p.Head.Ref = "wk/a2"
			f.gh.closed = append(f.gh.closed, p)
		}},
		{"merge commit", "completed", func(f *shareFix) { f.merged(42, "a2", headSHA, "") }},
		{"revert check", "completed", func(f *shareFix) { f.merged(42, "a2", headSHA, mergedPull.MergeCommitSHA) }},
		{"open PR check", "completed", func(f *shareFix) { f.merged(42, "a2", headSHA, mergedPull.MergeCommitSHA) }},
		{"worktree inspect", "completed", func(f *shareFix) {
			f.merged(42, "a2", headSHA, mergedPull.MergeCommitSHA)
			f.hub.hangInspect = "/work/a2.wt"
		}},
	} {
		t.Run(tc.read, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				useInProcessHub(t)
				f := newShareFix(t)
				f.add("node", "a1", "claimed")
				f.add("node", "a2", tc.state)
				tc.setup(f)
				c := &cutReads{jobSink: f.sink, workerGH: f.gh, read: tc.read}
				f.s.Sink, f.s.GH = c, c
				cutAt(t, f)
			})
		})
	}
}

// A cut comparison with the PR head is not answered by a cached comparison with
// the base: two branches can share a checkout commit.
func TestWorkerShareCutAncestryIgnoresCachedBaseAnswer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		useInProcessHub(t)
		f := newShareFix(t)
		f.add("node", "a1", "completed")
		f.merged(41, "a1", "prhead1", mergedPull.MergeCommitSHA)
		f.add("node", "a2", "completed")
		f.merged(42, "a2", "prhead2", mergedPull.MergeCommitSHA)
		gh := &cutReads{jobSink: f.sink, workerGH: f.gh, recovery: map[int]*github.Pull{42: {Number: 99, State: "open"}}}
		f.s.GH = &ancestryOver{cutReads: gh, fn: func(ctx context.Context, _, newer string) (bool, error) {
			switch newer {
			case "prhead1":
				return false, nil
			case "prhead2":
				<-ctx.Done()
				return false, ctx.Err()
			}
			return true, nil
		}}
		if rows := cutAt(t, f); len(rows) != 1 || rows[0].Result != "removed" {
			t.Fatalf("rows %+v, want a1 removed through the base comparison", rows)
		}
	})
}

// ancestryOver answers the ancestry reads of a cutReads with fn.
type ancestryOver struct {
	*cutReads
	fn func(ctx context.Context, older, newer string) (bool, error)
}

func (g *ancestryOver) Ancestor(ctx context.Context, _ string, older, newer string) (bool, error) {
	return g.fn(ctx, older, newer)
}

// cutPanes is a guardFake whose pane list read ends with its context.
type cutPanes struct{ *guardFake }

func (cutPanes) AllPanes(ctx context.Context) ([]reap.Pane, error) { return nil, ctx.Err() }

// The pane list read before a removal is a read like the others.
func TestWorkerShareCutPaneListRecordsNothing(t *testing.T) {
	f := &guardFake{head: headSHA}
	w := &workerPass{s: &Service{Config: repoConfig(t.TempDir())}, r: testRepo, acting: true}
	hs := &reapHost{host: reap.Host{Name: "node", Machine: "node-a"}, ops: cutPanes{f}, viaHub: true, trees: map[string]*reap.Worktree{}}
	ctx, cancel := context.WithCancelCause(context.Background())
	cancel(ErrReapRepoBudget)
	cand := workerCand{path: workerCwd, branch: "wk/job", head: headSHA, common: workerCommon}
	var errs []error
	if rec := w.remove(ctx, hs, cand, &reapReceipt{}, &errs); rec != nil || f.removes != 0 {
		t.Fatalf("row %+v, removals %d, want neither", rec, f.removes)
	}
	if err := errors.Join(errs...); !errors.Is(err, ErrReapRepoBudget) {
		t.Fatalf("errors %v, want the cut", err)
	}
}

// openedPR is a PR opened from the job's branch.
func openedPR(number int, job string) github.Pull {
	p := workerPR(number, false, "")
	p.State, p.Head.Ref = "open", "wk/"+job
	return p
}

// A PR opened after the pass read its inventory still keeps the checkout, on the
// merged path and on the unmerged one. The inventories are still read once, and
// only a candidate about to go is asked about.
func TestWorkerShareOpenPRAfterInventoryKeepsCheckout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		useInProcessHub(t)
		f := newShareFix(t)
		want := f.add("node", "a1", "completed")
		f.merged(41, "a1", headSHA, mergedPull.MergeCommitSHA)
		f.add("second", "b1", "completed")
		f.merged(42, "b1", headSHA, mergedPull.MergeCommitSHA)
		f.add("second", "b2", "completed")
		f.add("second", "b3", "claimed")
		// The inventory saw no open PR; GitHub holds two by the time of the removal.
		f.gh.openByCall = [][]github.Pull{nil}
		f.gh.open = []github.Pull{openedPR(50, "b1"), openedPR(51, "b2")}

		rows, errs := f.stage(t, 5*time.Second)
		if len(errs) != 0 {
			t.Fatal(errs)
		}
		if got := f.removed(); !slices.Equal(got, []string{want}) {
			t.Fatalf("removed %v, want %s alone", got, want)
		}
		reasons := map[string]string{}
		for _, r := range rows {
			reasons[r.Job] = r.Result + " " + r.Reason
		}
		if reasons["b1"] != "skipped open-pr" || reasons["b2"] != "skipped open-pr" {
			t.Fatalf("rows %v, want b1 and b2 skipped open-pr", reasons)
		}
		if f.gh.closedCalls != 1 || f.gh.openCalls != 1 {
			t.Fatalf("closed reads %d, open reads %d, want one of each", f.gh.closedCalls, f.gh.openCalls)
		}
		if want := []string{"wk/a1", "wk/b1", "wk/b2"}; !slices.Equal(f.gh.headCalls, want) || f.gh.headCached != 0 {
			t.Fatalf("head reads %v (%d from a cache), want %v past it", f.gh.headCalls, f.gh.headCached, want)
		}
	})
}

// noHeadGH is a client with no head query: the two methods of one name at one
// depth leave neither in its method set.
type noHeadGH struct {
	*workerGH
	hideHeadQuery
}

type hideHeadQuery struct{}

func (hideHeadQuery) OpenPullsByHead() {}

// A checkout whose open PRs cannot be read is not removed.
func TestWorkerShareUnreadOpenPRKeepsCheckout(t *testing.T) {
	down := errors.New("github down")
	for _, tc := range []struct {
		name string
		want error
		set  func(*shareFix)
	}{
		{"failed read", down, func(f *shareFix) { f.gh.headErr = down }},
		{"no way to read", nil, func(f *shareFix) { f.s.GH = noHeadGH{workerGH: f.gh} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				useInProcessHub(t)
				f := newShareFix(t)
				f.add("node", "a1", "completed")
				f.merged(41, "a1", headSHA, mergedPull.MergeCommitSHA)
				tc.set(f)
				rows, errs := f.stage(t, 5*time.Second)
				if len(rows) != 1 || rows[0].Result != "skipped" || rows[0].Reason != "open-pr-unread" || len(f.removed()) != 0 {
					t.Fatalf("rows %+v, removed %v, want a1 skipped open-pr-unread", rows, f.removed())
				}
				if err := errors.Join(errs...); !errors.Is(err, tc.want) {
					t.Fatalf("errors %v, want %v", err, tc.want)
				}
			})
		})
	}
}

// lateRemoval runs the worker stage under a 600 ms repo budget while node-a's
// guarded removal is held 700 ms, so the budget ends first and node-a then
// answers.
func (f *shareFix) lateRemoval(t *testing.T) ([]reapReceipt, []error) {
	t.Helper()
	hosts := f.scan(t)
	until, cancel := context.WithTimeout(context.Background(), 700*time.Millisecond)
	t.Cleanup(cancel)
	f.hub.holdRemove = map[string]<-chan struct{}{"node-a": until.Done()}
	return f.run(reap.WithMutationParent(budgetCtx(t, 600*time.Millisecond), context.Background()), hosts, true)
}

// A late node answer to a guarded removal is the node's own answer. A node_lost
// answer is node-a's host skip with that reason, the row is the guard error,
// and the budget stop the pass reports is a separate error that names no host.
func TestWorkerLateRemovalNodeLostIsItsOwnAnswer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		useInProcessHub(t)
		f, a, _ := slowRemovalFix(t)
		f.hub.removeNodeErr = map[string]string{"node-a": "node_lost"}
		rows, errs := f.lateRemoval(t)
		for _, r := range rows {
			if r.Worktree == a {
				t.Logf("row: %s %s %s", r.Result, r.Reason, r.Error)
			}
		}
		if got := f.removed(); !slices.Equal(got, []string{a}) {
			t.Fatalf("removed %v, want the late removal of %s alone", got, a)
		}
		skips, rest := SplitReapHostSkips(errors.Join(errs...))
		if !slices.Equal(skips, []HostSkip{{Host: "node", Reason: "node_lost"}}) {
			t.Fatalf("host skips %v, want node's node_lost; errs %v", skips, errs)
		}
		for _, err := range errs {
			if errors.Is(err, ErrReapRepoBudget) && strings.Contains(err.Error(), "node_lost") {
				t.Fatalf("node-a's answer is reported as the budget stop: %v", err)
			}
		}
		if !errors.Is(rest, ErrReapRepoBudget) {
			t.Fatalf("the pass's budget stop is not its own error: rest %v", rest)
		}
		var guard bool
		for _, r := range rows {
			if r.Worktree == a && r.Reason == "guard-error" && r.Result == "skipped" {
				guard = true
			}
		}
		if !guard {
			t.Fatalf("no guard-error row for %s", a)
		}
	})
}

// The same late removal, when node-a's error is not a host skip, keeps the
// node's cause and is not reported as the budget stop.
func TestWorkerLateRemovalOtherErrorKeepsItsCause(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		useInProcessHub(t)
		f, _, _ := slowRemovalFix(t)
		f.hub.removeNodeErr = map[string]string{"node-a": "node_busy"}
		_, errs := f.lateRemoval(t)
		skips, _ := SplitReapHostSkips(errors.Join(errs...))
		if len(skips) != 0 {
			t.Fatalf("a non-skip answer became host skips %v", skips)
		}
		var kept bool
		for _, err := range errs {
			if strings.Contains(err.Error(), "node_busy") && !errors.Is(err, ErrReapRepoBudget) {
				kept = true
			}
		}
		if !kept {
			t.Fatalf("node-a's node_busy cause is not kept as its own error: %v", errs)
		}
	})
}

// The same late removal that the node answers as a success is removed, as it
// was before: the budget ending first does not change a success.
func TestWorkerLateRemovalSuccessIsRemoved(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		useInProcessHub(t)
		f, a, _ := slowRemovalFix(t)
		rows, errs := f.lateRemoval(t)
		if got := f.removed(); !slices.Equal(got, []string{a}) {
			t.Fatalf("removed %v, want the late removal of %s", got, a)
		}
		for _, r := range rows {
			if r.Worktree == a && r.Result == "removed" {
				return
			}
		}
		t.Fatalf("no removed row for %s: rows %v, errs %v", a, rows, errs)
	})
}

// Slow repository-wide reads get the stage deadline. A checkout-specific PR
// read waits for the first host's share to end.
type handoverBudgetGH struct {
	*handoverGH
	stage      time.Time
	deadline   time.Time
	delay      time.Duration
	beforeList func()
	block      bool
}

func (g *handoverBudgetGH) HandoverRefs(ctx context.Context, repo string) ([]github.Ref, error) {
	g.deadline, _ = ctx.Deadline()
	if g.block {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	if g.beforeList != nil {
		g.beforeList()
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-time.After(g.delay):
	}
	return g.handoverGH.HandoverRefs(ctx, repo)
}

func (g *handoverBudgetGH) PullCommits(ctx context.Context, _ string, n int) ([]github.Commit, error) {
	if n == 41 && g.delay < time.Second {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	if n == 41 {
		return []github.Commit{g.commits["node-snap"]}, nil
	}
	return []github.Commit{g.commits["second-snap"]}, nil
}

func TestReapHandoverHostBudget(t *testing.T) {
	for _, mode := range []string{"inventory", "dirty", "unpushed", "late-clean", "late-dirty"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				useInProcessHub(t)
				f := newShareFix(t)
				f.s.Config.Reap.HandoverCheckouts = true
				gh := &handoverBudgetGH{handoverGH: &handoverGH{workerGH: f.gh, commits: map[string]github.Commit{}}}
				gh.delay = 100 * time.Millisecond
				if mode == "late-clean" {
					gh.block = true
				}
				if mode == "late-dirty" {
					gh.delay = 0
					gh.beforeList = func() {
						if ops := f.hub.ops("worktree.remove"); len(ops) != 2 || ops[1]["cwd"] != "/b/second-job.wt" || ops[1]["snapshot"] != nil {
							t.Fatalf("expected second host to start listing after ordinary removal, got %v", ops)
						}
					}
				}
				if mode == "inventory" {
					gh.delay = 3200 * time.Millisecond
				}
				f.s.GH = gh
				if mode == "unpushed" {
					f.s.GH = &localBudgetGH{gh}
				}
				for i, host := range []string{"node", "second"} {
					name := host + "-job"
					f.add(host, name, "completed")
					prHead := headSHA
					if mode == "unpushed" {
						prHead = "other"
					}
					f.merged(41+i, name, prHead, mergedPull.MergeCommitSHA)
					f.asHKRecord(name)
					gh.add(name, host+"-snap", int64(i))
				}
				gh.refs = nil
				f.hub.removeOutcome = "dirty"
				f.hub.onRemove = func(args map[string]any) {
					if args["snapshot"] == nil {
						if mode == "late-clean" && args["cwd"] == "/b/second-job.wt" {
							f.hub.removeOutcome = "removed"
							return
						}
						f.hub.removeOutcome = "dirty"
					} else {
						f.hub.removeOutcome = "removed"
						f.hub.removeExtra = map[string]any{"snapshot": args["snapshot"].(map[string]any)["commit"]}
					}
				}
				if mode == "inventory" {
					for pass := 1; pass <= 2; pass++ {
						hosts := f.scan(t)
						ctx := budgetCtx(t, 4*time.Second)
						gh.stage, _ = ctx.Deadline()
						rows, errs := f.run(ctx, hosts, false)
						if len(errs) != 0 || len(rows) != 4 || rows[1].Host != "node" || rows[1].Result != "removed" || rows[3].Host != "second" || rows[3].Result != "removed" || gh.lists != pass || !gh.deadline.Equal(gh.stage) {
							t.Fatalf("pass %d lists %d rows %v errors %v", pass, gh.lists, rows, errs)
						}
					}
					return
				}
				hosts := f.scan(t)
				ctx := budgetCtx(t, 4*time.Second)
				gh.stage, _ = ctx.Deadline()
				if mode == "late-clean" || mode == "late-dirty" {
					until, cancel := context.WithTimeout(context.Background(), 2100*time.Millisecond)
					defer cancel()
					f.hub.holdRemove = map[string]<-chan struct{}{"node-a": until.Done()}
					ctx = reap.WithMutationParent(ctx, context.Background())
				}
				rows, errs := f.run(ctx, hosts, true)
				if mode == "late-clean" {
					if !gh.deadline.IsZero() || !errors.Is(errors.Join(errs...), ErrReapRepoBudget) || len(rows) != 1 || rows[0].Host != "second" || rows[0].Result != "removed" || rows[0].Snapshot != "" || f.cursorEntries(t)["node"] != "/work/node-job.wt" {
						t.Fatalf("listing %v errors %v rows %v cursor %v", gh.deadline, errs, rows, f.cursorEntries(t))
					}
					return
				}
				if !gh.deadline.Equal(gh.stage) || gh.lists != 1 || !errors.Is(errors.Join(errs...), ErrReapRepoBudget) || len(rows) != 2 || rows[1].Host != "second" || rows[1].Result != "removed" || rows[1].Snapshot != "second-snap" || f.cursorEntries(t)["node"] != "/work/node-job.wt" {
					t.Fatalf("stage %v listing %v lists %d errors %v rows %v cursor %v", gh.stage, gh.deadline, gh.lists, errs, rows, f.cursorEntries(t))
				}
			})
		})
	}
}

type localBudgetGH struct{ *handoverBudgetGH }

func (*localBudgetGH) Ancestor(_ context.Context, _, older, _ string) (bool, error) {
	return older != headSHA, nil
}
func (*localBudgetGH) Head(context.Context, string, string) (string, error) { return "other", nil }

// cutPullGH answers PullCommits with fail on its first call, when set, and with
// the list after that.
type cutPullGH struct {
	*handoverGH
	fail  func(context.Context) error
	calls int
}

func (g *cutPullGH) PullCommits(ctx context.Context, _ string, _ int) ([]github.Commit, error) {
	g.calls++
	if g.calls == 1 && g.fail != nil {
		return nil, g.fail(ctx)
	}
	return g.pull, nil
}

// Two hosts hold a dirty checkout of one merged PR. A commit list read that the
// first host's budget cut, or that failed, is not kept: the second host reads it
// again with its own time and removes its checkout by the snapshot the list
// names. A successful list is read once per pass (hk 11895).
func TestWorkerShareFailedPullCommitsAreReadAgain(t *testing.T) {
	for _, tc := range []struct {
		name  string
		fail  func(context.Context) error
		calls int
	}{
		{"cut by the first host's budget", func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }, 2},
		{"cancelled", func(context.Context) error { return context.Canceled }, 2},
		{"failed", func(context.Context) error { return errors.New("502") }, 2},
		{"successful", nil, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				useInProcessHub(t)
				f := newShareFix(t)
				f.s.Config.Reap.HandoverCheckouts = true
				f.add("node", "job", "completed")
				want := f.add("second", "job", "completed")
				f.merged(40, "job", headSHA, mergedPull.MergeCommitSHA)
				f.asHKRecord("job")
				// The snapshot's ref is released, so only the PR list names it.
				g := &handoverGH{workerGH: f.gh, commits: map[string]github.Commit{}}
				g.add("job", "snap1", 1)
				g.refs, g.pull = nil, []github.Commit{g.commits["snap1"]}
				gh := &cutPullGH{handoverGH: g, fail: tc.fail}
				f.s.GH = gh
				f.hub.onRemove = func(args map[string]any) {
					f.hub.removeOutcome, f.hub.removeExtra = "dirty", nil
					if args["snapshot"] != nil {
						f.hub.removeOutcome, f.hub.removeExtra = "removed", map[string]any{"snapshot": "snap1"}
					}
				}
				rows, _ := f.stage(t, 10*time.Second)
				var removed []string
				for _, r := range rows {
					if r.Result == "removed" {
						removed = append(removed, r.Worktree)
					}
				}
				if gh.calls != tc.calls || !slices.Equal(removed, []string{want}) {
					t.Fatalf("calls %d removed %v rows %+v", gh.calls, removed, rows)
				}
			})
		})
	}
}

// Reading the hand-over inventory renews the host's context. The leftovers step
// after it runs on the renewed one, not on the context evaluate started with.
func TestWorkerShareLeftoversRunsAfterInventoryRead(t *testing.T) {
	useInProcessHub(t)
	f := newShareFix(t)
	f.s.Config.Reap.HandoverCheckouts, f.s.Config.Reap.LeftoverEdits = true, true
	path := f.add("node", "job", "completed")
	f.asHKRecord("job")
	f.merged(40, "job", headSHA, mergedPull.MergeCommitSHA)
	f.s.GH = &handoverGH{workerGH: f.gh, commits: map[string]github.Commit{}}
	leftoverNode(f.hub, savedLeftovers())
	rows, errs := f.stage(t, 5*time.Second)
	if len(errs) != 0 || len(leftoverRequests(f.hub)) != 1 || len(rows) != 2 || rows[1].Result != "removed" || rows[1].Worktree != path {
		t.Fatalf("rows %+v errors %v", rows, errs)
	}
}
