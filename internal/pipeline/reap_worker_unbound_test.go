package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/mergewake/internal/github"
	"github.com/mgh3326/mergewake/internal/integrations"
	"github.com/mgh3326/mergewake/internal/reap"
)

// unboundNow is the clock of the unbound-worker rule's tests.
var unboundNow = time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)

// unboundSetup is one fixture of the unbound-worker rule: a candidate main's
// job rule keeps, whose worktree the node reports idle for 100 hours.
type unboundSetup struct {
	s   *Service
	hub *fakeReapHub
	gh  *workerGH
	// jobs is the sink's records; jobErrs fails the read of one, and
	// taskErrs the read of a task's job.
	jobs     *jobSink
	jobErrs  map[string]error
	taskErrs map[string]error
}

type jobReadErrs struct {
	*jobSink
	errs, taskErrs map[string]error
}

func (s jobReadErrs) TaskJob(ctx context.Context, task string) (string, string, error) {
	if err := s.taskErrs[task]; err != nil {
		return "", "", err
	}
	return s.jobSink.TaskJob(ctx, task)
}

func (s jobReadErrs) Job(ctx context.Context, id string) (integrations.JobRecord, error) {
	if err := s.errs[id]; err != nil {
		return integrations.JobRecord{}, err
	}
	return s.jobSink.Job(ctx, id)
}

// unboundFixture leaves the key unset, so the 72h default is in force, and
// makes today's verdict why.
func unboundFixture(t *testing.T, why string) unboundSetup {
	t.Helper()
	var prs []github.Pull
	if why == "job-conflict" {
		prs = []github.Pull{workerPR(40, false, "")}
	}
	s, hub, gh := workerFixture(t, prs...)
	s.Config.Reap.WorkerUnboundAfter = ""
	s.Now = func() time.Time { return unboundNow }
	hub.evidence = map[string]map[string]any{workerCwd: idleEvidence(100 * time.Hour)}
	f := unboundSetup{s: s, hub: hub, gh: gh, jobs: s.Sink.(*jobSink), jobErrs: map[string]error{},
		taskErrs: map[string]error{}}
	switch why {
	case "job-conflict":
		// The PR's task is bound to a job with another id than the branch.
		f.jobs.jobs["3074"] = "old"
		f.job("old", "node-a", "completed")
		f.job("job", "node-a", "completed")
	case "job-elsewhere":
		f.job("job", "node-b", "completed")
	case "job-unknown":
	default:
		t.Fatalf("no fixture for %q", why)
	}
	s.Sink = jobReadErrs{f.jobs, f.jobErrs, f.taskErrs}
	return f
}

func (f unboundSetup) job(id, host, state string) {
	f.jobs.recs[id] = integrations.JobRecord{State: state, Host: host, Label: id}
}

func idleEvidence(idle time.Duration) map[string]any {
	return map[string]any{"locked": false, "process_in_use": false, "touched_at": unboundNow.Add(-idle).Unix()}
}

func (f unboundSetup) evidenceReads() (n int) {
	for _, args := range f.hub.ops("worktree.inspect") {
		if _, ok := args["evidence"]; ok {
			n++
		}
	}
	return n
}

// row runs one pass and returns the only worker row written so far.
func (f unboundSetup) row(t *testing.T) map[string]any {
	t.Helper()
	if err := f.s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
		t.Fatal(err)
	}
	rows := workerLogRows(t, f.s)
	if len(rows) != 1 {
		t.Fatalf("rows: %v", rows)
	}
	return rows[0]
}

// One case for each row of the decision table, and for the order between rows.
func TestWorkerUnboundDecisionTable(t *testing.T) {
	differs := func(field, value string) func(unboundSetup) {
		return func(f unboundSetup) {
			f.hub.evidenceWorktree = map[string]map[string]any{workerCwd: {field: value}}
		}
	}
	evidence := func(change map[string]any) func(unboundSetup) {
		return func(f unboundSetup) { maps.Copy(f.hub.evidence[workerCwd], change) }
	}
	down := errors.New("hk is down")
	for _, tc := range []struct {
		name, why string
		set       func(unboundSetup)
		// want is the row's reason; a removed row has result removed.
		want    string
		removed bool
		// reads is the number of evidence reads the pass makes.
		reads int
		// fails marks a pass that also reports an error.
		fails bool
	}{
		{name: "1 bound job live", why: "job-conflict", want: "job-active:working",
			set: func(f unboundSetup) { f.job("old", "node-a", "working") }},
		{name: "1 bound job live before an unreadable branch job", why: "job-conflict", want: "job-active:working",
			set: func(f unboundSetup) { f.job("old", "node-b", "working"); f.jobErrs["job"] = down }},
		{name: "2 branch job live behind a conflict", why: "job-conflict", want: "job-active:blocked",
			set: func(f unboundSetup) { f.job("job", "node-a", "blocked") }},
		{name: "2 branch job live on another host", why: "job-elsewhere", want: "job-active:working",
			set: func(f unboundSetup) { f.job("job", "node-b", "working") }},
		{name: "2 branch job live before an unreadable bound job", why: "job-conflict", want: "job-active:working",
			set: func(f unboundSetup) { f.job("job", "node-a", "working"); f.jobErrs["old"] = down }},
		{name: "3 bound job unreadable", why: "job-conflict", want: "job-unreadable",
			set: func(f unboundSetup) { f.jobErrs["old"] = down }},
		{name: "3 branch job unreadable", why: "job-conflict", want: "job-unreadable",
			set: func(f unboundSetup) { f.jobErrs["job"] = down }},
		{name: "4 neither job is in hk", why: "job-conflict", want: "unbound:job-conflict", removed: true, reads: 1,
			set: func(f unboundSetup) { delete(f.jobs.recs, "old"); delete(f.jobs.recs, "job") }},
		{name: "4 branch names no valid job", why: "job-unknown", want: "unbound:job-unknown", removed: true, reads: 1,
			set: func(f unboundSetup) {
				f.hub.branches[workerCwd] = "wk/group/job"
				f.hub.lists[workerCommon][1] = listedRow(workerCwd, "wk/group/job")
			}},
		{name: "5 PR opened since the inventory", why: "job-unknown", want: "open-pr",
			set: func(f unboundSetup) {
				f.gh.openByCall = [][]github.Pull{{}}
				f.gh.open = []github.Pull{openedPR(41, "job")}
			}},
		{name: "5 open PR read fails", why: "job-unknown", want: "open-pr-unread", fails: true,
			set: func(f unboundSetup) { f.gh.headErr = errors.New("github is down") }},
		{name: "6 node refuses the evidence argument", why: "job-unknown", want: "job-unknown:evidence-unavailable", reads: 1,
			set: func(f unboundSetup) { f.hub.evidenceErr = map[string]string{workerCwd: "invalid_args"} }},
		{name: "6 evidence read fails", why: "job-elsewhere", want: "job-elsewhere:evidence-unavailable", reads: 1, fails: true,
			set: func(f unboundSetup) { f.hub.evidenceErr = map[string]string{workerCwd: "internal"} }},
		{name: "6 no evidence in the answer", why: "job-conflict", want: "job-conflict:evidence-unavailable", reads: 1,
			set: func(f unboundSetup) { delete(f.hub.evidence, workerCwd) }},
		{name: "6 evidence error", why: "job-unknown", want: "job-unknown:evidence-timeout", reads: 1,
			set: evidence(map[string]any{"error": "timeout"})},
		{name: "7 path differs", why: "job-unknown", want: "worktree-changed", reads: 1,
			set: differs("path", "/work/project.other")},
		{name: "7 branch differs", why: "job-unknown", want: "worktree-changed", reads: 1,
			set: differs("branch", "wk/other")},
		{name: "7 head differs", why: "job-unknown", want: "worktree-changed", reads: 1,
			set: differs("head", "0000000000000000000000000000000000000000")},
		{name: "7 common dir differs", why: "job-unknown", want: "worktree-changed", reads: 1,
			set: differs("common", "/work/other/.git")},
		{name: "7 repository differs", why: "job-unknown", want: "worktree-changed", reads: 1,
			set: differs("origin_url", "git@github.com:example/other.git")},
		{name: "8 locked", why: "job-unknown", want: "locked", reads: 1,
			set: evidence(map[string]any{"locked": true, "process_in_use": nil})},
		{name: "9 no process scan", why: "job-unknown", want: "job-unknown:process-scan-unavailable", reads: 1,
			set: evidence(map[string]any{"process_in_use": nil})},
		{name: "10 process in use", why: "job-conflict", want: "job-conflict:process-in-use", reads: 1,
			set: evidence(map[string]any{"process_in_use": true, "touched_at": 0})},
		{name: "11 never touched", why: "job-unknown", want: "job-unknown:age-unknown", reads: 1,
			set: evidence(map[string]any{"touched_at": 0})},
		{name: "11 touched in the future", why: "job-unknown", want: "job-unknown:age-unknown", reads: 1,
			set: evidence(idleEvidence(-time.Second))},
		{name: "12 younger than the limit", why: "job-elsewhere", want: "job-elsewhere:too-young", reads: 1,
			set: evidence(idleEvidence(72*time.Hour - time.Second))},
		{name: "13 as old as the limit", why: "job-unknown", want: "unbound:job-unknown", removed: true, reads: 1,
			set: evidence(idleEvidence(72 * time.Hour))},
		{name: "13 conflict", why: "job-conflict", want: "unbound:job-conflict", removed: true, reads: 1},
		{name: "13 unknown", why: "job-unknown", want: "unbound:job-unknown", removed: true, reads: 1},
		{name: "13 elsewhere", why: "job-elsewhere", want: "unbound:job-elsewhere", removed: true, reads: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := unboundFixture(t, tc.why)
			if tc.set != nil {
				tc.set(f)
			}
			if err := f.s.Reap(context.Background(), testRepo, 0, Options{}); (err != nil) != tc.fails {
				t.Fatalf("pass error %v, want one: %t", err, tc.fails)
			}
			rows := workerLogRows(t, f.s)
			if len(rows) != 1 {
				t.Fatalf("rows: %v", rows)
			}
			result, removes := "skipped", 0
			if tc.removed {
				result, removes = "removed", 1
			}
			if rows[0]["result"] != result || rows[0]["reason"] != tc.want {
				t.Fatalf("row %v|%v, want %s|%s", rows[0]["result"], rows[0]["reason"], result, tc.want)
			}
			if n := len(f.hub.ops("worktree.remove")); n != removes {
				t.Fatalf("removals %d, want %d", n, removes)
			}
			if n := f.evidenceReads(); n != tc.reads {
				t.Fatalf("evidence reads %d, want %d", n, tc.reads)
			}
		})
	}
}

// The rule asks hk for the task's job at each judgment: what an earlier pass of
// the same Service read does not stand in for it.
func TestWorkerUnboundReadsTheTaskBindingAgain(t *testing.T) {
	for _, tc := range []struct {
		name, want string
		change     func(unboundSetup)
	}{
		{"bound again to a live job", "job-active:working", func(f unboundSetup) {
			f.jobs.jobs["3074"] = "new"
			f.job("new", "node-a", "working")
		}},
		{"no longer readable", "job-binding-error", func(f unboundSetup) {
			f.taskErrs["3074"] = errors.New("hk is down")
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := unboundFixture(t, "job-conflict")
			f.hub.evidence[workerCwd] = idleEvidence(71 * time.Hour)
			if row := f.row(t); row["reason"] != "job-conflict:too-young" {
				t.Fatalf("first pass: %v", row)
			}
			tc.change(f)
			f.s.Now = func() time.Time { return unboundNow.Add(workerDueAge) }
			if err := f.s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
				t.Fatal(err)
			}
			rows := workerLogRows(t, f.s)
			if len(rows) != 2 || rows[1]["result"] != "skipped" || rows[1]["reason"] != tc.want {
				t.Fatalf("rows: %v", rows)
			}
			if n := len(f.hub.ops("worktree.remove")); n != 0 {
				t.Fatalf("removals %d, want none", n)
			}
		})
	}
}

// A PR that names a task keeps its checkout while the task's job cannot be
// read, on a branch that names no job of its own too: a failed read, and a sink
// that reads none.
func TestWorkerUnboundUnreadBindingKeeps(t *testing.T) {
	for _, tc := range []struct {
		name    string
		disable func(unboundSetup)
	}{
		{"the task read fails", func(f unboundSetup) { f.taskErrs["3074"] = errors.New("hk is down") }},
		{"the sink reads no jobs", func(f unboundSetup) { f.s.Sink = integrations.Noop{} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := unboundFixture(t, "job-unknown")
			pr := workerPR(40, false, "")
			pr.Head.Ref = "wk/group/job"
			f.gh.closed = []github.Pull{pr}
			f.hub.branches[workerCwd] = pr.Head.Ref
			f.hub.lists[workerCommon][1] = listedRow(workerCwd, pr.Head.Ref)
			tc.disable(f)
			if row := f.row(t); row["result"] != "skipped" || row["reason"] != "job-binding-error" || row["pr"] != float64(40) {
				t.Fatalf("row: %v", row)
			}
			if f.evidenceReads() != 0 || len(f.hub.ops("worktree.remove")) != 0 {
				t.Fatalf("evidence reads %d, removals %v", f.evidenceReads(), f.hub.ops("worktree.remove"))
			}
		})
	}
}

// idleOps is a guardFake whose node reports the worktree on branch, idle.
type idleOps struct {
	*guardFake
	branch string
}

func (o idleOps) Inspect(_ context.Context, path string) (*reap.Worktree, error) {
	return &reap.Worktree{Path: path, Common: workerCommon, Branch: o.branch, Head: o.head, Repo: "example/project"}, nil
}

func (o idleOps) InspectWithEvidence(ctx context.Context, path, _ string) (*reap.Worktree, *reap.WorktreeEvidence, error) {
	wt, err := o.Inspect(ctx, path)
	inUse := false
	return wt, &reap.WorktreeEvidence{TouchedAt: unboundNow.Add(-100 * time.Hour).Unix(), ProcessInUse: &inUse}, err
}

// What an earlier judgment of the pass read of a job does not stand in for hk's
// answer now: a job can spawn, or a finished one start again, between two
// judgments that share the pass's records.
func TestWorkerUnboundReadsJobRecordsAgain(t *testing.T) {
	for _, tc := range []struct {
		// before is the job's state at the first judgment, "" when hk has none.
		name, before string
	}{
		{"spawned since a miss", ""},
		{"started again since it finished", "completed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			jobs := &jobSink{jobs: map[string]string{}, recs: map[string]integrations.JobRecord{}}
			if tc.before != "" {
				jobs.recs["next"] = integrations.JobRecord{State: tc.before, Host: "node-a"}
			}
			s := &Service{Config: repoConfig(t.TempDir()), GH: &workerGH{}, Sink: jobs}
			w := &workerPass{s: s, r: testRepo, records: newPassJobRecords(jobs), acting: true,
				now: unboundNow, unboundAfter: time.Hour}
			guard := &guardFake{head: headSHA}
			judge := func(branch string, p *github.Pull) *reapReceipt {
				hs := &reapHost{host: reap.Host{Name: "node", Machine: "node-a"}, ops: idleOps{guard, branch},
					viaHub: true, trees: map[string]*reap.Worktree{}}
				cand := workerCand{path: workerCwd, branch: branch, head: headSHA,
					job: strings.TrimPrefix(branch, "wk/"), common: workerCommon}
				var errs []error
				rec := w.evaluate(context.Background(), hs, cand, map[string]*github.Pull{branch: p}, nil, &errs)
				if rec == nil || len(errs) != 0 {
					t.Fatalf("%s: row %v, errors %v", branch, rec, errs)
				}
				return rec
			}
			// The first judgment reads the job while its branch still names it.
			if rec := judge("wk/next", nil); rec.Result != "removed" {
				t.Fatalf("first judgment: %+v", rec)
			}
			jobs.jobs["3074"] = "next"
			jobs.recs["next"] = integrations.JobRecord{State: "working", Host: "node-a"}
			pr := workerPR(40, false, "")
			pr.Head.Ref = "wk/group/job"
			removes := guard.removes
			if rec := judge(pr.Head.Ref, &pr); rec.Result != "skipped" || rec.Reason != "job-active:working" {
				t.Fatalf("second judgment: %+v", rec)
			}
			if guard.removes != removes {
				t.Fatal("a checkout of a live job was removed")
			}
		})
	}
}

// With the rule off every verdict is main's and the node is asked for no
// evidence.
func TestWorkerUnboundOffKeepsTodaysVerdicts(t *testing.T) {
	for _, off := range []string{"0", "off"} {
		for _, why := range []string{"job-conflict", "job-unknown", "job-elsewhere"} {
			t.Run(off+" "+why, func(t *testing.T) {
				f := unboundFixture(t, why)
				f.s.Config.Reap.WorkerUnboundAfter = off
				if row := f.row(t); row["result"] != "skipped" || row["reason"] != why {
					t.Fatalf("row: %v", row)
				}
				if f.evidenceReads() != 0 || len(f.hub.ops("worktree.remove")) != 0 {
					t.Fatalf("reads %d, removals %v", f.evidenceReads(), f.hub.ops("worktree.remove"))
				}
			})
		}
	}
}

// A too-young worktree is judged again, and goes once it has been untouched for
// the limit.
func TestWorkerUnboundTooYoungGoesLater(t *testing.T) {
	f := unboundFixture(t, "job-unknown")
	f.hub.evidence[workerCwd] = idleEvidence(71 * time.Hour)
	if row := f.row(t); row["result"] != "skipped" || row["reason"] != "job-unknown:too-young" {
		t.Fatalf("first pass: %v", row)
	}
	f.s.Now = func() time.Time { return unboundNow.Add(workerDueAge) }
	if err := f.s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
		t.Fatal(err)
	}
	rows := workerLogRows(t, f.s)
	if len(rows) != 2 || rows[1]["result"] != "removed" || rows[1]["reason"] != "unbound:job-unknown" {
		t.Fatalf("rows: %v", rows)
	}
	if removes := f.hub.ops("worktree.remove"); len(removes) != 1 || removes[0]["cwd"] != workerCwd {
		t.Fatalf("removals: %v", removes)
	}
}

// The node's guard still decides a candidate of the rule, and its refusal keeps
// its own reason.
func TestWorkerUnboundGuardRefusalKeepsItsReason(t *testing.T) {
	for _, tc := range []struct{ outcome, want string }{
		{"dirty", "dirty"},
		{"ignored-files", "ignored-files:"},
		{"unmerged-or-unpushed", "unpushed"},
		{"unpushed", "unpushed"},
	} {
		t.Run(tc.outcome, func(t *testing.T) {
			f := unboundFixture(t, "job-conflict")
			f.hub.removeOutcome = tc.outcome
			row := f.row(t)
			reason, _ := row["reason"].(string)
			if row["result"] != "skipped" || !strings.HasPrefix(reason, tc.want) || strings.Contains(reason, "unbound") {
				t.Fatalf("row: %v", row)
			}
			if n := len(f.hub.ops("worktree.remove")); n != 1 {
				t.Fatalf("removals %d, want the guard asked once", n)
			}
		})
	}
}

// workerLine is the pass's per-host count line.
func workerLine(t *testing.T, s *Service) (removed float64, kept map[string]any) {
	t.Helper()
	for line := range strings.Lines(s.Out.(*strings.Builder).String()) {
		var v map[string]any
		if json.Unmarshal([]byte(line), &v) == nil && v["action"] == "worker-worktrees" {
			return v["removed"].(float64), v["kept"].(map[string]any)
		}
	}
	t.Fatal("no worker-worktrees line")
	return 0, nil
}

// A row of the rule says why it went and what to fetch to rebuild it, and the
// count takes it as removed, never as kept. A pass that does not act reads the
// evidence too, so its would-remove row is true to the rule.
func TestWorkerUnboundRowNamesWhy(t *testing.T) {
	for _, tc := range []struct {
		result  string
		act     bool
		removes int
	}{
		{"removed", true, 1},
		{"would-remove", false, 0},
	} {
		t.Run(tc.result, func(t *testing.T) {
			f := unboundFixture(t, "job-conflict")
			f.s.Config.Reap.Act = tc.act
			row := f.row(t)
			if row["result"] != tc.result || row["reason"] != "unbound:job-conflict" {
				t.Fatalf("row: %v", row)
			}
			if row["branch"] != "wk/job" || row["head"] != headSHA || row["pr"] != float64(40) {
				t.Fatalf("row does not say what to fetch: %v", row)
			}
			if removed, kept := workerLine(t, f.s); removed != 1 || len(kept) != 0 {
				t.Fatalf("removed %v, kept %v", removed, kept)
			}
			if n := len(f.hub.ops("worktree.remove")); n != tc.removes || f.evidenceReads() != 1 {
				t.Fatalf("removals %d, evidence reads %d", n, f.evidenceReads())
			}
		})
	}
}

// A removed row stays terminal whatever it says in reason, so the path is not
// offered or given a gone row again.
func TestWorkerUnboundRemovedRowIsTerminal(t *testing.T) {
	row := reapReceipt{Action: "remove-worktree", Result: "removed", Reason: "unbound:job-conflict"}
	if !terminalWorktreeSig(reapRowSig(row)) {
		t.Fatalf("%q is not terminal", reapRowSig(row))
	}
	row.Result = "would-remove"
	if terminalWorktreeSig(reapRowSig(row)) {
		t.Fatalf("%q is terminal", reapRowSig(row))
	}
}

// cutEvidence is a guardFake whose evidence read ends with its context.
type cutEvidence struct{ *guardFake }

func (cutEvidence) InspectWithEvidence(ctx context.Context, _, _ string) (*reap.Worktree, *reap.WorktreeEvidence, error) {
	return nil, nil, ctx.Err()
}

// A read of the rule that the budget cuts records nothing: the bound job's
// record and the node evidence alike.
func TestWorkerUnboundBudgetCutRecordsNothing(t *testing.T) {
	for _, cutJob := range []bool{true, false} {
		ctx, cancel := context.WithCancelCause(context.Background())
		cancel(ErrReapRepoBudget)
		jobs := &jobSink{jobs: map[string]string{"3074": "old"}, recs: map[string]integrations.JobRecord{}}
		errs := map[string]error{}
		if cutJob {
			errs["old"] = ctx.Err()
		}
		sink := jobReadErrs{jobSink: jobs, errs: errs}
		s := &Service{Config: repoConfig(t.TempDir()), GH: &workerGH{}, Sink: sink}
		w := &workerPass{s: s, r: testRepo, records: newPassJobRecords(sink), acting: true,
			now: unboundNow, unboundAfter: time.Hour}
		guard := &guardFake{head: headSHA}
		hs := &reapHost{host: reap.Host{Name: "node", Machine: "node-a"}, ops: cutEvidence{guard}, viaHub: true,
			trees: map[string]*reap.Worktree{}}
		pr := workerPR(40, false, "")
		cand := workerCand{path: workerCwd, branch: "wk/job", head: headSHA, job: "job", common: workerCommon}
		var got []error
		rec := w.evaluate(ctx, hs, cand, map[string]*github.Pull{"wk/job": &pr}, nil, &got)
		if rec != nil || guard.removes != 0 {
			t.Fatalf("cut job %t: row %+v, removals %d, want neither", cutJob, rec, guard.removes)
		}
		if err := errors.Join(got...); !errors.Is(err, ErrReapRepoBudget) {
			t.Fatalf("cut job %t: errors %v, want the cut", cutJob, err)
		}
	}
}
