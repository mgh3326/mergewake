package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/handoffkeep/client"
	"github.com/mgh3326/mergewake/internal/github"
	"github.com/mgh3326/mergewake/internal/integrations"
)

// The rows of the kept-commits step's two tables (docs/config.md), each through
// a reap pass with the fake hub, GitHub and hk.

// hkSeat is a job record as handoffkeep's `GET /v1/jobs/{job}` answers it
// (docs/jobs.md): no cwd. Its checkout is of this repository on wk/job.
func hkSeat(t *testing.T, id, host, state, parent string) integrations.JobRecord {
	t.Helper()
	var rec integrations.JobRecord
	body := fmt.Sprintf(`{"job_id":%q,"task_id":3074,"host":%q,"state":%q,"parent_job":%q,"worktree":{"origin":"https://github.com/example/project.git","branch":"wk/job","head":%q}}`, id, host, state, parent, headSHA)
	if err := json.Unmarshal([]byte(body), &rec); err != nil {
		t.Fatal(err)
	}
	return rec
}

// listedJobs is jobSink with a task's job list, and reads that can fail.
type listedJobs struct {
	*jobSink
	list            []integrations.JobRecord // oldest claim first, as hk lists them
	listErr, bindEr error
	errs            map[string]error
	reads           []string
	lists           int
}

func (s *listedJobs) Job(ctx context.Context, id string) (integrations.JobRecord, error) {
	s.reads = append(s.reads, id)
	if err := s.errs[id]; err != nil {
		return integrations.JobRecord{}, err
	}
	return s.jobSink.Job(ctx, id)
}

func (s *listedJobs) TaskJob(ctx context.Context, task string) (string, string, error) {
	if s.bindEr != nil {
		return "", "", s.bindEr
	}
	return s.jobSink.TaskJob(ctx, task)
}

func (s *listedJobs) TaskJobs(context.Context, int64) ([]integrations.JobRecord, error) {
	s.lists++
	return s.list, s.listErr
}

// commitsFix is one worker checkout on this host whose work the job "finish", run
// on another host, finished. reap.keep_commits is on.
type commitsFix struct {
	s    *Service
	h    *fakeReapHub
	gh   *workerGH
	over *takenOverGH // the finishing PR of a branch that did not merge
	jobs *listedJobs
	told *fakeNotifier
	// ordinary is the node's answer to the ordinary removal, and kept to a
	// keep_commits request, given the name the node would give the commits.
	ordinary string
	kept     func(ref string) nodeAnswer
	// asked runs after each worktree.remove is answered for, before it is sent.
	asked func(args map[string]any)
}

// keptRemoved is the node's answer to a keep_commits request it served.
func keptRemoved(ref string) nodeAnswer {
	extra := maps.Clone(savedLeftovers().extra)
	extra["kept_ref"], extra["kept_commits"] = ref, 4
	return nodeAnswer{"removed", extra}
}

func newCommitsFix(t *testing.T, prs ...github.Pull) *commitsFix {
	t.Helper()
	useInProcessHub(t)
	s, h, gh := workerFixture(t, prs...)
	s.Config.Reap.LeftoverEdits, s.Config.Reap.KeepCommits = true, true
	f := &commitsFix{s: s, h: h, gh: gh, told: &fakeNotifier{}, kept: keptRemoved,
		jobs: &listedJobs{jobSink: s.Sink.(*jobSink), errs: map[string]error{}}}
	s.Sink, s.Notifier = f.jobs, f.told
	f.jobs.recs["finish"] = hkSeat(t, "finish", "node-b", "completed", "")
	f.jobs.recs["job"] = hkSeat(t, "job", "node-a", "completed", "")
	h.onRemove = f.answer
	return f
}

func (f *commitsFix) answer(args map[string]any) {
	l, _ := args["leftovers"].(map[string]any)
	f.h.removeExtra = nil
	switch {
	case l == nil:
		f.h.removeOutcome = f.ordinary
		if f.ordinary == "dirty" {
			f.h.removeExtra = map[string]any{"files": []string{"a.go"}, "files_total": 1}
		}
	case l["keep_commits"] != nil:
		job, _ := l["keep_commits"].(map[string]any)["job"].(string)
		head, _ := args["expect_head"].(string)
		a := f.kept(keptRefPrefix + job + "/" + head)
		f.h.removeOutcome, f.h.removeExtra = a.outcome, a.extra
	default:
		a := savedLeftovers()
		f.h.removeOutcome, f.h.removeExtra = a.outcome, a.extra
	}
	if f.asked != nil {
		f.asked(args)
	}
}

// keptMerged is a checkout whose PR #40 merged through the task's bound job
// "finish". from is where its `unpushed` comes from: the merged rule, before
// any request, or the node.
func keptMerged(t *testing.T, from string) *commitsFix {
	t.Helper()
	f := newCommitsFix(t, workerPR(40, true, "abc123"))
	f.jobs.jobs["3074"] = "finish"
	switch from {
	case "merged":
		f.gh.closed[0].Head.SHA = "pr-head"
		f.gh.notAncestor = map[[2]string]bool{{headSHA, "pr-head"}: true, {headSHA, "main"}: true}
	case "node":
		f.ordinary = "unpushed"
	default:
		t.Fatal(from)
	}
	return f
}

// keptTaken is a checkout with no PR, or one closed unmerged, whose task the job
// "finish" finished in PR #72. ordinary is the node's answer to the ordinary
// removal.
func keptTaken(t *testing.T, pr, ordinary string) *commitsFix {
	t.Helper()
	var prs []github.Pull
	if pr == "closed" {
		prs = append(prs, workerPR(40, false, ""))
	}
	f := newCommitsFix(t, prs...)
	f.ordinary = ordinary
	f.over = &takenOverGH{workerGH: f.gh, pull: workerPR(72, true, "merge72")}
	f.over.pull.Head.Ref = "wk/finish"
	f.s.GH = f.over
	f.jobs.tasks = map[string]client.Task{"3074": {Refs: client.TaskRefs{PR: "https://github.com/example/project/pull/72", JobID: "finish"}}}
	return f
}

// unbound makes the checkout one no job of this host owns, idle long enough for
// the unbound-worker rule, with node as the job the node knows.
func (f *commitsFix) unbound(t *testing.T, node string) {
	t.Helper()
	f.s.Config.Reap.WorkerUnboundAfter = ""
	f.s.Now = func() time.Time { return unboundNow }
	f.jobs.recs["job"] = hkSeat(t, "job", "node-b", "completed", "")
	evidence := idleEvidence(100 * time.Hour)
	if node != "" {
		evidence["job"] = node
	}
	f.h.evidence = map[string]map[string]any{workerCwd: evidence}
}

// nodeJob makes the node name job as the checkout's.
func (f *commitsFix) nodeJob(job any) {
	f.h.evidence = map[string]map[string]any{workerCwd: {"job": job}}
}

// pass runs one reap pass and returns the worker rows written so far.
func (f *commitsFix) pass(t *testing.T) []map[string]any {
	t.Helper()
	if err := f.s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
		t.Fatal(err)
	}
	return workerLogRows(t, f.s)
}

// keptRequests are the worktree.remove requests that carried `keep_commits`.
func keptRequests(h *fakeReapHub) []map[string]any {
	return slices.DeleteFunc(leftoverRequests(h), func(a map[string]any) bool {
		return a["leftovers"].(map[string]any)["keep_commits"] == nil
	})
}

// ended checks how the checkout was left: the jobs the keep_commits requests
// named, the number of plain `leftovers` requests, and the last row's reason,
// nil for a removed row.
func (f *commitsFix) ended(t *testing.T, rows []map[string]any, reason any, plain int, jobs ...string) {
	t.Helper()
	var named []string
	for _, a := range keptRequests(f.h) {
		named = append(named, a["leftovers"].(map[string]any)["keep_commits"].(map[string]any)["job"].(string))
	}
	if !slices.Equal(named, jobs) || len(leftoverRequests(f.h))-len(named) != plain {
		t.Fatalf("kept %v, want %v with %d plain; requests %v rows %v", named, jobs, plain, leftoverRequests(f.h), rows)
	}
	if len(rows) == 0 {
		t.Fatal("no rows")
	}
	last := rows[len(rows)-1]
	if last["reason"] != reason || (reason == nil) != (last["result"] == "removed") {
		t.Fatalf("last row %v, want reason %v", last, reason)
	}
}

// Row 1: the step is off without either key, and on a pass that does not act.
// A host the hub does not reach is row 1 of the leftovers table
// (TestLeftoverAsTodayWhenOff): no request at all goes to it.
func TestKeptCommitsOff(t *testing.T) {
	for _, from := range []string{"merged", "node"} {
		removes := map[string]int{"merged": 0, "node": 1}[from]
		for name, set := range map[string]func(*Service){
			"keep_commits off":   func(s *Service) { s.Config.Reap.KeepCommits = false },
			"leftover_edits off": func(s *Service) { s.Config.Reap.LeftoverEdits = false },
		} {
			t.Run(from+" "+name, func(t *testing.T) {
				f := keptMerged(t, from)
				set(f.s)
				rows := f.pass(t)
				f.ended(t, rows, "unpushed", 0)
				if len(f.h.ops("worktree.remove")) != removes || len(f.told.events) != 0 || len(f.jobs.reads) != 0 {
					t.Fatalf("requests %v reads %v", f.h.ops("worktree.remove"), f.jobs.reads)
				}
			})
		}
		t.Run(from+" not acting", func(t *testing.T) {
			f := keptMerged(t, from)
			f.s.Config.Reap.Act = false
			rows := f.pass(t)
			if len(rows) != 1 || len(f.h.ops("worktree.remove")) != 0 || len(f.jobs.reads) != 0 {
				t.Fatal(rows)
			}
		})
	}
	// Without the key a taken-over checkout's `unpushed` stays as it was, and
	// its `dirty` takes the plain leftovers step.
	for _, ordinary := range []string{"unpushed", "dirty"} {
		t.Run("taken over "+ordinary, func(t *testing.T) {
			f := keptTaken(t, "none", ordinary)
			f.s.Config.Reap.KeepCommits = false
			rows := f.pass(t)
			if ordinary == "dirty" {
				f.ended(t, rows, nil, 1)
				return
			}
			f.ended(t, rows, "unpushed", 0)
		})
	}
}

// Rows 2 and 10: the branch's own PR merged and the checkout would end as
// `unpushed`, from the merged rule or from the node: one keep_commits request.
func TestKeptCommitsMergedBranch(t *testing.T) {
	for _, from := range []string{"merged", "node"} {
		t.Run(from, func(t *testing.T) {
			f := keptMerged(t, from)
			rows := f.pass(t)
			f.ended(t, rows, nil, 0, "job")
			ops := f.h.ops("worktree.remove")
			if len(ops) != map[string]int{"merged": 1, "node": 2}[from] {
				t.Fatal(ops)
			}
		})
	}
	// The merged `dirty` step stays as it is: no keep_commits there.
	t.Run("dirty", func(t *testing.T) {
		f := keptMerged(t, "node")
		f.ordinary = "dirty"
		rows := f.pass(t)
		f.ended(t, rows, nil, 1)
	})
}

// commitsAfterSnapshot is a merged checkout with a hand-over snapshot the node
// answers with answer. from is where its `unpushed` comes from.
func commitsAfterSnapshot(t *testing.T, from, answer string) *commitsFix {
	t.Helper()
	s, h, g := handoverFix(t)
	s.Config.Reap.LeftoverEdits, s.Config.Reap.KeepCommits = true, true
	f := &commitsFix{s: s, h: h, kept: keptRemoved, told: &fakeNotifier{},
		jobs: &listedJobs{jobSink: s.Sink.(*jobSink), errs: map[string]error{}}}
	s.Sink, s.Notifier = f.jobs, f.told
	f.jobs.jobs["3074"] = "finish"
	f.jobs.recs["finish"] = hkSeat(t, "finish", "node-b", "completed", "")
	f.jobs.recs["job"] = hkSeat(t, "job", "node-a", "completed", "")
	if from == "merged" {
		g.closed[0].Head.SHA = "pr-head"
		g.notAncestor = map[[2]string]bool{{headSHA, "pr-head"}: true, {headSHA, "main"}: true}
	} else {
		f.ordinary = "unpushed"
	}
	h.onRemove = func(args map[string]any) {
		if v, ok := args["snapshot"].(map[string]any); ok {
			h.removeOutcome, h.removeExtra = answer, map[string]any{"snapshot": v["commit"]}
			return
		}
		f.answer(args)
	}
	return f
}

// Row 2 after the snapshot step: a snapshot that proves nothing does not keep
// the commits' checkout, and one that stands for it removes it as before.
func TestKeptCommitsAfterSnapshotStep(t *testing.T) {
	for _, from := range []string{"merged", "node"} {
		t.Run(from+" removed", func(t *testing.T) {
			f := commitsAfterSnapshot(t, from, "removed")
			f.ended(t, f.pass(t), nil, 0)
		})
		for answer, reason := range map[string]string{
			"invalid_args": "unpushed", "snapshot-mismatch": "snapshot-mismatch",
			"snapshot-unavailable": "snapshot-unavailable", "untracked-unsaved": "untracked-unsaved",
		} {
			t.Run(from+" "+answer, func(t *testing.T) {
				f := commitsAfterSnapshot(t, from, answer)
				rows := f.pass(t)
				f.ended(t, rows, nil, 0, "job")
				// The snapshot request's rows are finished before the step's own.
				last := len(rows) - 1
				if rows[last-2]["reason"] != reason || rows[last-2]["snapshot"] != "snap1" || rows[last]["snapshot"] != nil {
					t.Fatal(rows)
				}
			})
			// Row 11: an older node leaves the row the snapshot step gave.
			t.Run(from+" "+answer+" older node", func(t *testing.T) {
				f := commitsAfterSnapshot(t, from, answer)
				f.kept = func(string) nodeAnswer { return nodeAnswer{outcome: "invalid_args"} }
				f.ended(t, f.pass(t), reason, 0, "job")
			})
		}
		// A snapshot job still live keeps the checkout as it did.
		t.Run(from+" snapshot job live", func(t *testing.T) {
			f := commitsAfterSnapshot(t, from, "removed")
			f.jobs.recs["first"] = hkJobRecord(t, "working", "wk/job")
			f.ended(t, f.pass(t), "snapshot-job-active:working", 0)
		})
	}
}

// Rows 3 and 10: no PR on the branch, or one closed unmerged, and the node's
// `unpushed` or `dirty`; takenOver proves the finishing job.
func TestKeptCommitsTakenOver(t *testing.T) {
	for _, pr := range []string{"none", "closed"} {
		for _, ordinary := range []string{"unpushed", "dirty"} {
			t.Run(pr+" "+ordinary, func(t *testing.T) {
				f := keptTaken(t, pr, ordinary)
				rows := f.pass(t)
				f.ended(t, rows, nil, 0, "job")
				last := rows[len(rows)-1]
				if last["taken_over_by"] != "finish" || last["taken_over_pull"] != float64(72) || last["task"] != "3074" {
					t.Fatal(last)
				}
				want := map[string]any{"task": float64(3074), "pull": float64(72), "keep_commits": map[string]any{"job": "job"}}
				if !reflect.DeepEqual(keptRequests(f.h)[0]["leftovers"], want) {
					t.Fatal(keptRequests(f.h))
				}
			})
		}
	}
	for _, ordinary := range []string{"unpushed", "dirty"} {
		t.Run("unbound "+ordinary, func(t *testing.T) {
			f := keptTaken(t, "none", ordinary)
			f.unbound(t, "job")
			f.ended(t, f.pass(t), nil, 0, "job")
		})
		// An evidence error with no job stops neither the proof nor, with
		// nothing proven, the plain step (below).
		t.Run("evidence error "+ordinary, func(t *testing.T) {
			f := keptTaken(t, "none", ordinary)
			f.h.evidence = map[string]map[string]any{workerCwd: {"error": "status-unreadable"}}
			f.ended(t, f.pass(t), nil, 0, "job")
		})
		// Nothing proven: the row is today's.
		t.Run("nothing found "+ordinary, func(t *testing.T) {
			f := keptTaken(t, "none", ordinary)
			f.jobs.tasks = nil
			f.ended(t, f.pass(t), ordinary, 0)
		})
	}
}

// Row 4: the cases that leave the checkout the row it had.
func TestKeptCommitsRowItHad(t *testing.T) {
	reverted := func(t *testing.T, f *commitsFix) {
		f.gh.recovery = &github.Pull{Number: 99, State: "closed", Merged: true,
			MergedAt: rfc(time.Now().Add(-time.Minute)), MergeCommitSHA: "rev99"}
		greenHead(t, f.s, testRepo, "rev99")
	}
	for name, set := range map[string]func(*testing.T, *commitsFix){
		"merged revert":  reverted,
		"no bound job":   func(_ *testing.T, f *commitsFix) { delete(f.jobs.jobs, "3074") },
		"invalid F":      func(_ *testing.T, f *commitsFix) { f.jobs.jobs["3074"] = "not/a job" },
		"no task":        func(_ *testing.T, f *commitsFix) { f.gh.closed[0].Body = "Work." },
		"unusable task":  func(_ *testing.T, f *commitsFix) { noTaskNumber(f) },
		"job unknown":    func(_ *testing.T, f *commitsFix) { delete(f.jobs.recs, "job") },
		"job is F":       func(_ *testing.T, f *commitsFix) { f.nodeJob("finish") },
		"no job records": func(_ *testing.T, f *commitsFix) { f.jobs.recs = map[string]integrations.JobRecord{} },
	} {
		for _, from := range []string{"merged", "node"} {
			t.Run(name+" "+from, func(t *testing.T) {
				f := keptMerged(t, from)
				if name == "no task" {
					f.gh.fixtureTask = false
				}
				set(t, f)
				f.ended(t, f.pass(t), "unpushed", 0)
			})
		}
	}
	// After a `dirty` the plain leftovers step goes on as it did.
	t.Run("job on another host after dirty", func(t *testing.T) {
		f := keptTaken(t, "closed", "dirty")
		f.unbound(t, "")
		rows := f.pass(t)
		f.ended(t, rows, nil, 1)
		if !reflect.DeepEqual(leftoverRequests(f.h)[0]["leftovers"], map[string]any{"task": float64(3074), "pull": float64(72)}) {
			t.Fatal(leftoverRequests(f.h))
		}
	})
	t.Run("job on another host after unpushed", func(t *testing.T) {
		f := keptTaken(t, "none", "unpushed")
		f.unbound(t, "")
		f.ended(t, f.pass(t), "unpushed", 0)
	})
}

func noTaskNumber(f *commitsFix) {
	const huge = "99999999999999999999999"
	f.gh.closed[0].Body = "Mergewake-Task: " + huge
	f.jobs.jobs[huge] = "finish"
}

// Row 5: a checkout job hk has no record of is as row 4.
func TestKeptCommitsNoRecord(t *testing.T) {
	for _, from := range []string{"merged", "node"} {
		t.Run(from, func(t *testing.T) {
			f := keptMerged(t, from)
			f.nodeJob("ghost")
			f.ended(t, f.pass(t), "unpushed", 0)
		})
	}
	for ordinary, want := range map[string]struct {
		reason any
		plain  int
	}{"unpushed": {"unpushed", 0}, "dirty": {nil, 1}} {
		t.Run("taken over "+ordinary, func(t *testing.T) {
			f := keptTaken(t, "none", ordinary)
			f.nodeJob("ghost")
			f.ended(t, f.pass(t), want.reason, want.plain)
		})
	}
}

// Row 6: a live checkout job, or a live F, keeps the checkout.
func TestKeptCommitsLiveJob(t *testing.T) {
	live := func(f *commitsFix, id string) {
		rec := f.jobs.recs[id]
		rec.State = "working"
		f.jobs.recs[id] = rec
	}
	for _, from := range []string{"merged", "node"} {
		for _, id := range []string{"job", "finish"} {
			t.Run(from+" "+id, func(t *testing.T) {
				f := keptMerged(t, from)
				live(f, id)
				f.ended(t, f.pass(t), "job-active:working", 0)
			})
		}
	}
	for _, ordinary := range []string{"unpushed", "dirty"} {
		t.Run("taken over F "+ordinary, func(t *testing.T) {
			f := keptTaken(t, "none", ordinary)
			live(f, "finish")
			f.ended(t, f.pass(t), "job-active:working", 0)
		})
		// A live job the node knows for the checkout, beside the branch's.
		t.Run("taken over node job "+ordinary, func(t *testing.T) {
			f := keptTaken(t, "none", ordinary)
			f.jobs.recs["later"] = hkSeat(t, "later", "node-a", "working", "")
			f.nodeJob("later")
			f.ended(t, f.pass(t), "job-active:working", 0)
		})
	}
}

// revertErrGH fails the recovery revert's read.
type revertErrGH struct{ *workerGH }

func (revertErrGH) WatchRevert(context.Context, string, int, string) (*github.Pull, error) {
	return nil, errors.New("unavailable")
}

// Row 7: a needed read that failed keeps the checkout as `taken-over-unread`.
func TestKeptCommitsUnread(t *testing.T) {
	down := errors.New("unavailable")
	onlyList := func(f *commitsFix) { delete(f.jobs.recs, "job") }
	for name, set := range map[string]func(*commitsFix){
		"bound job":  func(f *commitsFix) { f.jobs.bindEr = down },
		"F's record": func(f *commitsFix) { f.jobs.errs["finish"] = down },
		"job record": func(f *commitsFix) { f.jobs.errs["job"] = down },
		"task list":  func(f *commitsFix) { onlyList(f); f.jobs.listErr = down },
		"revert":     func(f *commitsFix) { f.s.GH = revertErrGH{f.gh} },
		"evidence":   func(f *commitsFix) { f.h.evidenceErr = map[string]string{workerCwd: "node_busy"} },
		"chain record": func(f *commitsFix) {
			onlyList(f)
			rec := f.jobs.recs["finish"]
			rec.ParentJob = "seat"
			f.jobs.recs["finish"], f.jobs.errs["seat"] = rec, down
		},
	} {
		t.Run(name, func(t *testing.T) {
			f := keptMerged(t, "merged")
			set(f)
			_ = f.s.Reap(context.Background(), testRepo, 0, Options{})
			rows := workerLogRows(t, f.s)
			f.ended(t, rows, "taken-over-unread", 0)
			if rows[len(rows)-1]["error"] == nil {
				t.Fatal(rows)
			}
		})
	}
	for _, ordinary := range []string{"unpushed", "dirty"} {
		for name, set := range map[string]func(*commitsFix){
			"F's record": func(f *commitsFix) { f.jobs.errs["finish"] = down },
			"task":       func(f *commitsFix) { f.jobs.taskEr = map[string]error{"3074": down} },
			"evidence":   func(f *commitsFix) { f.h.evidenceErr = map[string]string{workerCwd: "node_busy"} },
		} {
			t.Run("taken over "+ordinary+" "+name, func(t *testing.T) {
				f := keptTaken(t, "none", ordinary)
				set(f)
				_ = f.s.Reap(context.Background(), testRepo, 0, Options{})
				f.ended(t, workerLogRows(t, f.s), "taken-over-unread", 0)
			})
		}
	}
}

// Row 8: a read the budget cut leaves no row.
func TestKeptCommitsBudgetCut(t *testing.T) {
	for name, make := range map[string]func(*testing.T) *commitsFix{
		"merged":     func(t *testing.T) *commitsFix { return keptMerged(t, "merged") },
		"taken over": func(t *testing.T) *commitsFix { return keptTaken(t, "none", "unpushed") },
	} {
		t.Run(name, func(t *testing.T) {
			f := make(t)
			f.jobs.errs["finish"] = ErrReapRepoBudget
			_ = f.s.Reap(context.Background(), testRepo, 0, Options{})
			if rows := workerLogRows(t, f.s); len(rows) != 0 || len(leftoverRequests(f.h)) != 0 || !slices.Contains(f.jobs.reads, "finish") {
				t.Fatal(rows, f.jobs.reads)
			}
		})
	}
}

// Row 9: the checks of the leftovers step stand before the request.
func TestKeptCommitsBeforeTheRequest(t *testing.T) {
	for name, tc := range map[string]struct {
		reason string
		after  func(*commitsFix)
	}{
		"open PR": {"open-pr", func(f *commitsFix) { f.gh.open = []github.Pull{workerPR(41, false, "")} }},
		"pane": {"pane-in-use", func(f *commitsFix) {
			f.h.agents["panes"] = []any{map[string]any{"pane_id": "w3:p1", "cwd": workerCwd}}
		}},
		"moved": {"worktree-changed", func(f *commitsFix) { f.h.wtHead = "other" }},
		"record failed": {"leftovers-record-failed", func(f *commitsFix) {
			_ = os.RemoveAll(f.s.reapLog(testRepo.Name))
			_ = os.MkdirAll(f.s.reapLog(testRepo.Name), 0o700)
		}},
	} {
		for _, taken := range []bool{false, true} {
			t.Run(fmt.Sprint(name, " taken over=", taken), func(t *testing.T) {
				f := keptMerged(t, "node")
				if taken {
					f = keptTaken(t, "none", "unpushed")
				}
				var out strings.Builder
				f.s.Out = &out
				// The change lands as the node answers the ordinary removal.
				f.asked = func(args map[string]any) {
					if args["leftovers"] == nil {
						tc.after(f)
					}
				}
				_ = f.s.Reap(context.Background(), testRepo, 0, Options{})
				if len(leftoverRequests(f.h)) != 0 || !strings.Contains(out.String(), `"reason":"`+tc.reason+`"`) {
					t.Fatalf("requests %v output %s", leftoverRequests(f.h), out.String())
				}
			})
		}
	}
}

// Row 11: a node that predates keep_commits answers invalid_args.
func TestKeptCommitsOlderNode(t *testing.T) {
	for _, how := range []string{"outcome", "error"} {
		older := func(f *commitsFix) {
			if how == "outcome" {
				f.kept = func(string) nodeAnswer { return nodeAnswer{outcome: "invalid_args"} }
				return
			}
			f.asked = func(args map[string]any) {
				f.h.removeErr = ""
				if l, _ := args["leftovers"].(map[string]any); l["keep_commits"] != nil {
					f.h.removeErr = "invalid_args"
				}
			}
		}
		for _, from := range []string{"merged", "node"} {
			t.Run(how+" "+from, func(t *testing.T) {
				f := keptMerged(t, from)
				older(f)
				rows := f.pass(t)
				f.ended(t, rows, "unpushed", 0, "job")
				if rows[len(rows)-1]["task"] != nil || rows[len(rows)-1]["job"] != "job" {
					t.Fatal(rows)
				}
			})
		}
		t.Run(how+" taken over dirty", func(t *testing.T) {
			f := keptTaken(t, "none", "dirty")
			older(f)
			rows := f.pass(t)
			f.ended(t, rows, nil, 1, "job")
			last := rows[len(rows)-1]
			if last["job"] != "job" || last["taken_over_by"] != "finish" || last["taken_over_pull"] != float64(72) || last["kept_ref"] != nil {
				t.Fatal(last)
			}
			requests := leftoverRequests(f.h)
			if !reflect.DeepEqual(requests[1]["leftovers"], map[string]any{"task": float64(3074), "pull": float64(72)}) {
				t.Fatal(requests)
			}
		})
		t.Run(how+" taken over unpushed", func(t *testing.T) {
			f := keptTaken(t, "none", "unpushed")
			older(f)
			f.ended(t, f.pass(t), "unpushed", 0, "job")
		})
	}
	// A node that knows no `leftovers` at all leaves the `dirty` row.
	t.Run("older still, dirty", func(t *testing.T) {
		f := keptTaken(t, "none", "dirty")
		f.h.removeUnknown = []string{"leftovers"}
		rows := f.pass(t)
		f.ended(t, rows, "dirty", 1, "job")
	})
}

// Table 1: whose checkout it is, by each way, for a branch whose PR merged.
func TestKeptCommitsCheckoutJob(t *testing.T) {
	seat := func(t *testing.T, f *commitsFix, id, host, parent string) {
		f.jobs.recs[id] = hkSeat(t, id, host, "completed", parent)
	}
	// chain makes F's parent the first of ids, and each the next one's child.
	chain := func(t *testing.T, f *commitsFix, hosts map[string]string, ids ...string) {
		parent := ""
		for _, id := range slices.Backward(ids) {
			seat(t, f, id, hosts[id], parent)
			parent = id
		}
		rec := f.jobs.recs["finish"]
		rec.ParentJob = parent
		f.jobs.recs["finish"] = rec
	}
	list := func(t *testing.T, f *commitsFix, hosts map[string]string, ids ...string) {
		for _, id := range ids {
			f.jobs.list = append(f.jobs.list, hkSeat(t, id, hosts[id], "completed", ""))
			seat(t, f, id, hosts[id], "")
		}
	}
	noBranchJob := func(f *commitsFix) { delete(f.jobs.recs, "job") }
	here := map[string]string{"seat": "node-a", "first": "node-a", "older": "node-a", "newer": "node-a", "listed": "node-a", "mid": "node-b", "away": "node-b"}
	// long is a chain of n jobs of another host and then one of this host.
	long := func(t *testing.T, f *commitsFix, n int) {
		hosts := map[string]string{"here": "node-a"}
		var ids []string
		for i := range n {
			id := fmt.Sprint("p", i+1)
			ids, hosts[id] = append(ids, id), "node-b"
		}
		chain(t, f, hosts, append(ids, "here")...)
	}
	// longList is a task list whose only job of this host is followed by n
	// newer ones of another.
	longList := func(t *testing.T, f *commitsFix, n int) {
		hosts := map[string]string{"here": "node-a"}
		ids := []string{"here"}
		for i := range n {
			id := fmt.Sprint("p", i+1)
			ids, hosts[id] = append(ids, id), "node-b"
		}
		list(t, f, hosts, ids...)
	}
	for name, tc := range map[string]struct {
		set    func(*testing.T, *commitsFix)
		job    string
		reason string // for a checkout kept
	}{
		"way 1": {job: "node-job", set: func(t *testing.T, f *commitsFix) {
			// The record need name no host, repository or branch.
			rec := hkSeat(t, "node-job", "node-b", "completed", "")
			rec.Worktree = nil
			f.jobs.recs["node-job"] = rec
			f.nodeJob("node-job")
		}},
		"way 1 invalid name": {job: "job", set: func(_ *testing.T, f *commitsFix) { f.nodeJob("../job") }},
		"way 1 not a ref":    {job: "job", set: func(_ *testing.T, f *commitsFix) { f.nodeJob("a..b") }},
		"way 1 not a string": {job: "job", set: func(_ *testing.T, f *commitsFix) { f.nodeJob(7) }},
		"way 2":              {job: "job", set: func(*testing.T, *commitsFix) {}},
		// The node's git reads failed, as with any submodule: it named no job.
		"way 2 evidence error": {job: "job", set: func(_ *testing.T, f *commitsFix) {
			f.h.evidence = map[string]map[string]any{workerCwd: {"error": "status-unreadable"}}
		}},
		"way 2 machine name": {job: "job", set: func(t *testing.T, f *commitsFix) { seat(t, f, "job", "node", "") }},
		"way 2 other host":   {reason: "unpushed", set: func(t *testing.T, f *commitsFix) { seat(t, f, "job", "node-b", "") }},
		"way 2 other repository": {reason: "unpushed", set: func(_ *testing.T, f *commitsFix) {
			f.jobs.recs["job"].Worktree.Origin = "https://github.com/example/other.git"
		}},
		"way 2 other branch": {reason: "unpushed", set: func(_ *testing.T, f *commitsFix) {
			*f.jobs.recs["job"].Worktree.Branch = "wk/other"
		}},
		"way 3 parent": {job: "seat", set: func(t *testing.T, f *commitsFix) { noBranchJob(f); chain(t, f, here, "seat") }},
		"way 3 nearest in chain": {job: "first", set: func(t *testing.T, f *commitsFix) {
			noBranchJob(f)
			chain(t, f, here, "mid", "first", "seat")
			list(t, f, here, "listed")
		}},
		"way 3 newest listed": {job: "newer", set: func(t *testing.T, f *commitsFix) {
			noBranchJob(f)
			list(t, f, here, "older", "newer", "away")
		}},
		"way 3 list of others": {reason: "unpushed", set: func(t *testing.T, f *commitsFix) {
			noBranchJob(f)
			list(t, f, here, "away", "mid")
			other := hkSeat(t, "branch", "node-a", "completed", "")
			*other.Worktree.Branch = "wk/other"
			repo := hkSeat(t, "repo", "node-a", "completed", "")
			repo.Worktree.Origin = "https://github.com/example/other.git"
			f.jobs.list = append(f.jobs.list, other, repo, f.jobs.recs["finish"])
		}},
		"way 3 one still live": {reason: "job-active:working", set: func(t *testing.T, f *commitsFix) {
			noBranchJob(f)
			list(t, f, here, "older", "newer")
			f.jobs.list[0].State = "working"
		}},
		"way 3 parent cycle": {job: "seat", set: func(t *testing.T, f *commitsFix) {
			noBranchJob(f)
			chain(t, f, here, "seat")
			seat(t, f, "seat", "node-a", "finish")
		}},
		"F names this host and branch": {reason: "unpushed", set: func(t *testing.T, f *commitsFix) {
			seat(t, f, "finish", "node-a", "seat")
			seat(t, f, "seat", "node-a", "")
		}},
		"F on this host, another branch": {job: "job", set: func(t *testing.T, f *commitsFix) {
			seat(t, f, "finish", "node-a", "")
			*f.jobs.recs["finish"].Worktree.Branch = "wk/finish"
		}},
		"tenth record of the chain":  {job: "here", set: func(t *testing.T, f *commitsFix) { noBranchJob(f); long(t, f, 8) }},
		"eleventh of the chain":      {reason: "unpushed", set: func(t *testing.T, f *commitsFix) { noBranchJob(f); long(t, f, 9) }},
		"tenth record with the list": {job: "here", set: func(t *testing.T, f *commitsFix) { noBranchJob(f); longList(t, f, 8) }},
		"eleventh with the list":     {reason: "unpushed", set: func(t *testing.T, f *commitsFix) { noBranchJob(f); longList(t, f, 9) }},
	} {
		t.Run(name, func(t *testing.T) {
			f := keptMerged(t, "merged")
			tc.set(t, f)
			rows := f.pass(t)
			if tc.job == "" {
				f.ended(t, rows, tc.reason, 0)
				return
			}
			f.ended(t, rows, nil, 0, tc.job)
			if last := rows[len(rows)-1]; last["job"] != tc.job || last["taken_over_by"] != "finish" {
				t.Fatal(last)
			}
		})
	}
}

// With way 1 the taken-over links start at the node's job, whose record need
// name neither this host nor this branch.
func TestKeptCommitsTakenOverFromNodeJob(t *testing.T) {
	f := keptTaken(t, "none", "unpushed")
	// No job of the branch: only the unbound-worker rule lets the node be asked.
	f.unbound(t, "node-job")
	delete(f.jobs.recs, "job")
	rec := hkSeat(t, "node-job", "node-b", "completed", "")
	*rec.Worktree.Branch = "wk/elsewhere"
	f.jobs.recs["node-job"] = rec
	f.ended(t, f.pass(t), nil, 0, "node-job")
}

// Three seats on one branch, joined by parent_job only: the first ran in this
// checkout, the second and the third, which finished, elsewhere.
func TestKeptCommitsThreeSeats(t *testing.T) {
	for _, first := range []string{"job", "hk-3074-first"} {
		t.Run(first, func(t *testing.T) {
			f := keptMerged(t, "merged")
			f.jobs.jobs["3074"] = "third"
			f.jobs.recs = map[string]integrations.JobRecord{
				first:    hkSeat(t, first, "node-a", "lost", ""),
				"second": hkSeat(t, "second", "node-b", "lost", first),
				"third":  hkSeat(t, "third", "node-c", "completed", "second"),
			}
			rows := f.pass(t)
			f.ended(t, rows, nil, 0, first)
			last := rows[len(rows)-1]
			if last["job"] != first || last["taken_over_by"] != "third" || last["kept_ref"] != "refs/panewire/kept/"+first+"/"+headSHA {
				t.Fatal(last)
			}
		})
	}
}

// A checkout whose commits F made is never sent with keep_commits.
func TestKeptCommitsNeverFsOwn(t *testing.T) {
	// Way 1: the node names F.
	for _, from := range []string{"merged", "node"} {
		t.Run("way 1 merged "+from, func(t *testing.T) {
			f := keptMerged(t, from)
			f.jobs.recs["finish"] = hkSeat(t, "finish", "node-a", "completed", "")
			f.nodeJob("finish")
			f.ended(t, f.pass(t), "unpushed", 0)
		})
	}
	for ordinary, plain := range map[string]int{"unpushed": 0, "dirty": 1} {
		t.Run("way 1 taken over "+ordinary, func(t *testing.T) {
			f := keptTaken(t, "none", ordinary)
			f.jobs.recs["finish"] = hkSeat(t, "finish", "node-a", "completed", "")
			f.nodeJob("finish")
			rows := f.pass(t)
			if len(keptRequests(f.h)) != 0 || len(leftoverRequests(f.h)) != plain {
				t.Fatal(leftoverRequests(f.h), rows)
			}
		})
	}
	// Way 2: the branch's job is F, here or elsewhere.
	for _, host := range []string{"node-a", "node-b"} {
		t.Run("way 2 "+host, func(t *testing.T) {
			f := keptMerged(t, "merged")
			f.jobs.jobs["3074"] = "job"
			f.jobs.recs["job"] = hkSeat(t, "job", host, "completed", "")
			f.ended(t, f.pass(t), "unpushed", 0)
		})
	}
	// Way 3: F's record names this host and branch, beside an earlier seat.
	t.Run("way 3", func(t *testing.T) {
		f := keptMerged(t, "merged")
		delete(f.jobs.recs, "job")
		f.jobs.recs["finish"] = hkSeat(t, "finish", "node-a", "completed", "seat")
		f.jobs.recs["seat"] = hkSeat(t, "seat", "node-a", "completed", "")
		f.jobs.list = []integrations.JobRecord{f.jobs.recs["seat"]}
		f.ended(t, f.pass(t), "unpushed", 0)
		if f.jobs.lists != 0 || slices.Contains(f.jobs.reads, "seat") {
			t.Fatal(f.jobs.reads, f.jobs.lists)
		}
	})
}

// The request carries its own keys only.
func TestKeptCommitsRequest(t *testing.T) {
	f := keptMerged(t, "node")
	f.s.Config.Repos[0] = expendableRepo()
	if err := f.s.Reap(context.Background(), f.s.Config.Repos[0], 0, Options{}); err != nil {
		t.Fatal(err)
	}
	ops := f.h.ops("worktree.remove")
	if len(ops) != 2 {
		t.Fatal(ops)
	}
	if keys := slices.Sorted(maps.Keys(ops[1])); !slices.Equal(keys, []string{"base", "cwd", "expect_head", "leftovers", "regenerable"}) {
		t.Fatal(keys)
	}
	want := map[string]any{"task": float64(3074), "pull": float64(40), "keep_commits": map[string]any{"job": "job"}}
	if !reflect.DeepEqual(ops[1]["leftovers"], want) || ops[1]["cwd"] != workerCwd || ops[1]["expect_head"] != headSHA || ops[1]["base"] != "main" {
		t.Fatal(ops[1])
	}
}

// The rows hold the kept name, under the job sent whatever job the node names.
func TestKeptCommitsRows(t *testing.T) {
	ref := "refs/panewire/kept/job/" + headSHA
	f := keptMerged(t, "merged")
	f.kept = func(ref string) nodeAnswer {
		a := keptRemoved(ref)
		a.extra["job"] = "another"
		return a
	}
	rows := f.pass(t)
	if len(rows) != 2 || rows[0]["result"] != "would-remove" || rows[0]["kept_ref"] != nil {
		t.Fatal(rows)
	}
	for _, row := range rows {
		if row["job"] != "job" || row["taken_over_by"] != "finish" || row["task"] != "3074" || row["head"] != headSHA || row["pr"] != float64(40) {
			t.Fatal(row)
		}
	}
	got := rows[1]
	if got["result"] != "removed" || got["kept_ref"] != ref || got["kept_commits"] != float64(4) || got["leftovers_document"] != "leftovers/job/sha256/list" || got["taken_over_pull"] != nil {
		t.Fatal(got)
	}
}

func TestKeptCommitsUnsaved(t *testing.T) {
	for _, reason := range []string{"commits_unsaved", "credential_name", "secret_like_content", "filtered", "too_large"} {
		t.Run(reason, func(t *testing.T) {
			f := keptMerged(t, "merged")
			// The name is there once the push was proven.
			named := reason == "too_large"
			f.kept = func(ref string) nodeAnswer {
				extra := map[string]any{"reason": reason}
				if named {
					extra["kept_ref"], extra["kept_commits"] = ref, 2
				}
				return nodeAnswer{"leftovers-unsaved", extra}
			}
			rows := f.pass(t)
			f.ended(t, rows, "leftovers-unsaved:"+reason, 0, "job")
			last := rows[len(rows)-1]
			if (last["kept_ref"] == "refs/panewire/kept/job/"+headSHA) != named || (last["kept_commits"] == float64(2)) != named || last["job"] != "job" || last["taken_over_by"] != "finish" {
				t.Fatal(last)
			}
			if len(f.told.events) != 0 {
				t.Fatal(f.told.events)
			}
		})
	}
}

// A kept_ref that is not the one asked for, and kept commits with no name, are
// error rows that keep what the node said, bounded.
func TestKeptCommitsNameNotProven(t *testing.T) {
	secret := "ghp_" + strings.Repeat("a1", 12)
	for name, tc := range map[string]struct {
		outcome, sent, kept string
		count               int
	}{
		"another job":  {outcome: "removed", sent: "refs/panewire/kept/other/" + headSHA, kept: "refs/panewire/kept/other/" + headSHA, count: 1},
		"another head": {outcome: "removed", sent: "refs/panewire/kept/job/beef", kept: "refs/panewire/kept/job/beef", count: 1},
		"a branch":     {outcome: "leftovers-unsaved", sent: "refs/heads/main", kept: "refs/heads/main", count: 1},
		"a secret":     {outcome: "removed", sent: "refs/x/" + secret, kept: "refs/x/[redacted]"},
		"long":         {outcome: "removed", sent: strings.Repeat("ab/", 200), kept: cutReceiptText(strings.Repeat("ab/", 200))},
		"no name":      {outcome: "removed", count: 3},
	} {
		t.Run(name, func(t *testing.T) {
			f := keptMerged(t, "merged")
			f.kept = func(string) nodeAnswer {
				a := keptRemoved(tc.sent)
				a.outcome, a.extra["kept_commits"] = tc.outcome, tc.count
				return a
			}
			if err := f.s.Reap(context.Background(), testRepo, 0, Options{}); err == nil {
				t.Fatal("no error")
			}
			rows := workerLogRows(t, f.s)
			last := rows[len(rows)-1]
			var kept any
			if tc.kept != "" {
				kept = tc.kept
			}
			if last["result"] != "error" || last["reason"] != "guard-error" || last["error"] == nil || last["kept_ref"] != kept ||
				last["leftovers_document"] != "leftovers/job/sha256/list" || len(f.told.events) != 0 {
				t.Fatal(last)
			}
		})
	}
	// Nothing was kept and nothing was to keep.
	t.Run("pushed head", func(t *testing.T) {
		f := keptTaken(t, "none", "dirty")
		f.kept = func(string) nodeAnswer { return savedLeftovers() }
		rows := f.pass(t)
		f.ended(t, rows, nil, 0, "job")
		if last := rows[len(rows)-1]; last["kept_ref"] != nil || last["kept_commits"] != nil || len(f.told.events) != 0 {
			t.Fatal(last, f.told.events)
		}
	})
}

// When the answer is lost the row before the request names the jobs and head,
// which is all the kept name is made of.
func TestKeptCommitsAnswerLost(t *testing.T) {
	f := keptMerged(t, "merged")
	f.asked = func(map[string]any) { f.h.removeErr = "timeout" }
	if err := f.s.Reap(context.Background(), testRepo, 0, Options{}); err == nil {
		t.Fatal("no error")
	}
	rows := workerLogRows(t, f.s)
	if len(rows) != 2 || rows[0]["result"] != "would-remove" || rows[0]["job"] != "job" || rows[0]["taken_over_by"] != "finish" ||
		rows[0]["head"] != headSHA || rows[0]["task"] != "3074" || rows[1]["result"] != "error" || rows[1]["kept_ref"] != nil {
		t.Fatal(rows)
	}
}

// notices are the kept-commits events among what the notifier got.
func notices(n *fakeNotifier) []integrations.Event {
	var out []integrations.Event
	for _, e := range n.events {
		if strings.HasPrefix(e.ID, "mergewake-kept-commits-") {
			out = append(out, e)
		}
	}
	return out
}

// gone takes the removed checkout off the node's list, as the node does.
func (f *commitsFix) gone() { f.h.lists[workerCommon] = f.h.lists[workerCommon][:1] }

func TestKeptCommitsNotice(t *testing.T) {
	f := keptMerged(t, "merged")
	f.s.Config.Repos[0].Lane = "project-design"
	repo := f.s.Config.Repos[0]
	run := func() {
		if err := f.s.Reap(context.Background(), repo, 0, Options{}); err != nil {
			t.Fatal(err)
		}
	}
	run()
	f.gone()
	run()
	sent := notices(f.told)
	if len(sent) != 1 || sent[0].Type != "info" || sent[0].Lane != "project-design" {
		t.Fatal(sent)
	}
	for _, part := range []string{"host node,", workerCwd, "job job,", "job finish", "PR #40", "refs/panewire/kept/job/" + headSHA, "hk:doc/leftovers/job/sha256/list"} {
		if !strings.Contains(sent[0].Text, part) {
			t.Fatalf("no %q in %q", part, sent[0].Text)
		}
	}
	var rows []map[string]any
	for _, row := range reapLogRows(t, f.s, testRepo.Name) {
		if row["action"] == keptNoticeAction {
			rows = append(rows, row)
		}
	}
	if len(rows) != 1 || rows[0]["worktree"] != workerCwd || rows[0]["head"] != headSHA {
		t.Fatal(rows)
	}
}

// With no notifier (Noop or nil) no notice is sent and no kept-notice row is
// written; a later pass with a notifier sends it once.
func TestKeptCommitsNoticeNoNotifier(t *testing.T) {
	now := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name     string
		notifier integrations.Notifier
	}{
		{"noop", integrations.Noop{}},
		{"nil", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newCommitsFix(t)
			f.gone()
			f.s.Now = func() time.Time { return now }
			if err := f.s.appendReapReceipt(reapReceipt{
				Time: now.Add(-time.Hour), Action: "remove-worktree", Repo: testRepo.Name, Host: "node",
				Worktree: "/work/gone", Head: "beef", Result: "removed",
				KeptRef: "refs/panewire/kept/job/beef", Source: workerSource,
			}); err != nil {
				t.Fatal(err)
			}
			keptRows := func() int {
				n := 0
				for _, row := range reapLogRows(t, f.s, testRepo.Name) {
					if row["action"] == keptNoticeAction {
						n++
					}
				}
				return n
			}
			f.s.Notifier = tc.notifier
			if err := f.s.Reap(context.Background(), testRepo, 0, Options{}); err == nil || !strings.Contains(err.Error(), "notifier") {
				t.Fatalf("error %v, want no-notifier error", err)
			}
			if n := keptRows(); n != 0 {
				t.Fatalf("%d kept-notice rows without a notifier", n)
			}
			f.s.Notifier = f.told
			f.pass(t)
			if sent := notices(f.told); len(sent) != 1 || keptRows() != 1 {
				t.Fatalf("notifier pass: events %v rows %d", sent, keptRows())
			}
			f.pass(t)
			if sent := notices(f.told); len(sent) != 1 || keptRows() != 1 {
				t.Fatalf("repeat pass: events %v rows %d", sent, keptRows())
			}
		})
	}
}

// A send that failed is made good by the next pass, as the same event.
func TestKeptCommitsNoticeRetried(t *testing.T) {
	f := keptMerged(t, "merged")
	f.told.failLanes = map[string]error{"": errors.New("down")}
	lane := f.s.ownerLane(testRepo)
	f.told.failLanes = map[string]error{lane: errors.New("down")}
	if err := f.s.Reap(context.Background(), testRepo, 0, Options{}); err == nil || len(notices(f.told)) != 0 {
		t.Fatal(err, notices(f.told))
	}
	f.gone()
	f.told.failLanes = nil
	for range 2 {
		f.pass(t)
	}
	if sent := notices(f.told); len(sent) != 1 || !strings.Contains(sent[0].Text, workerCwd) {
		t.Fatal(sent)
	}
}

func TestKeptCommitsNoticeNotSent(t *testing.T) {
	removed := func(age time.Duration, f *commitsFix) reapReceipt {
		return reapReceipt{Time: f.s.now().Add(-age), Action: "remove-worktree", Repo: testRepo.Name, Host: "node",
			Worktree: "/work/gone", Head: "beef", Result: "removed", KeptRef: "refs/panewire/kept/job/beef", Source: workerSource}
	}
	now := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	for name, tc := range map[string]struct {
		row  func(*reapReceipt)
		age  time.Duration
		set  func(*Service)
		want int
	}{
		"within seven days": {age: 7*24*time.Hour - time.Minute, want: 1},
		"older":             {age: 7*24*time.Hour + time.Minute},
		"no kept name":      {age: time.Hour, row: func(v *reapReceipt) { v.KeptRef = "" }},
		"not removed":       {age: time.Hour, row: func(v *reapReceipt) { v.Result, v.Reason = "skipped", "leftovers-unsaved" }},
		"key off":           {age: time.Hour, set: func(s *Service) { s.Config.Reap.KeepCommits = false }},
		"leftovers off":     {age: time.Hour, set: func(s *Service) { s.Config.Reap.LeftoverEdits = false }},
		"not acting":        {age: time.Hour, set: func(s *Service) { s.Config.Reap.Act = false }},
	} {
		t.Run(name, func(t *testing.T) {
			f := newCommitsFix(t)
			f.gone()
			f.s.Now = func() time.Time { return now }
			v := removed(tc.age, f)
			if tc.row != nil {
				tc.row(&v)
			}
			if err := f.s.appendReapReceipt(v); err != nil {
				t.Fatal(err)
			}
			if tc.set != nil {
				tc.set(f.s)
			}
			f.pass(t)
			if len(notices(f.told)) != tc.want {
				t.Fatal(notices(f.told))
			}
		})
	}
}
