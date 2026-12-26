package pipeline

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/mgh3326/mergewake/internal/github"
	"github.com/mgh3326/mergewake/internal/integrations"
)

// nodeStage runs the durable stage over the "node" host alone, with budget of
// repo budget, none when zero. A budget cut is not a failure of the pass.
func (f *shareFix) nodeStage(t *testing.T, budget time.Duration) []reapReceipt {
	t.Helper()
	hosts := f.scan(t)[:1]
	ctx := context.Background()
	if budget > 0 {
		ctx = budgetCtx(t, budget)
	}
	rows, errs := f.run(ctx, hosts, true)
	if err := ReapNonBudgetErrors(errors.Join(errs...)); err != nil {
		t.Fatal(err)
	}
	return rows
}

// rowsOf is each row's job and result, in the order judged.
func rowsOf(rows []reapReceipt) []string {
	var out []string
	for _, r := range rows {
		out = append(out, strings.TrimSuffix(r.Job+" "+r.Result+" "+r.Reason, " "))
	}
	return out
}

// judgedOf is each row's job, in the order judged.
func judgedOf(rows []reapReceipt) []string {
	var out []string
	for _, r := range rows {
		out = append(out, r.Job)
	}
	return out
}

// A never-judged checkout goes before kept ones whose judgments are fresh, so a
// share that covers one judgment removes it.
func TestWorkerOrderNeverJudgedGoesFirst(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		useInProcessHub(t)
		f := newShareFix(t)
		for i := 1; i <= 5; i++ {
			f.add("node", fmt.Sprintf("a%d", i), "claimed")
		}
		if rows := f.nodeStage(t, 0); len(rows) != 5 {
			t.Fatalf("rows %v, want the five judged", rowsOf(rows))
		}
		late := f.add("node", "z6", "completed")
		f.s.Sink = pacedJobs{f.sink, 100 * time.Millisecond}

		rows := f.nodeStage(t, 150*time.Millisecond)
		if got := f.removed(); !slices.Equal(got, []string{late}) {
			t.Fatalf("removed %v, rows %v, want the never-judged %s", got, rowsOf(rows), late)
		}
	})
}

// Due checkouts go after those never judged, the oldest judgment first, and one
// with an open PR goes last.
func TestWorkerOrderClasses(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		useInProcessHub(t)
		f := newShareFix(t)
		for i := 1; i <= 6; i++ {
			f.add("node", fmt.Sprintf("a%d", i), "claimed")
		}
		f.gh.open = []github.Pull{openedPR(41, "a1")}
		entries := map[string]workerSeenEntry{}
		for job, age := range map[string]time.Duration{"a2": 2 * time.Hour, "a3": 3 * time.Hour, "a4": 2 * time.Hour, "a6": time.Minute} {
			entries["/work/"+job+".wt"] = workerSeenEntry{Branch: "wk/" + job, Reason: "job-active:claimed", JudgedAt: time.Now().Add(-age).UTC()}
		}
		writeKeptJSON(t, f.s.workerSeenPath(testRepo.Name), workerSeen{Hosts: map[string]workerSeenHost{"node": {Entries: entries}}})

		rows := f.nodeStage(t, 0)
		// a5 has no entry; a3 is older than a2 and a4, which tie and go by path.
		if got, want := judgedOf(rows), []string{"a5", "a3", "a2", "a4", "a1"}; !slices.Equal(got, want) {
			t.Fatalf("judged %v, want %v", got, want)
		}
		if got := f.summary(t, "node")["not_due"]; got != 1.0 {
			t.Fatalf("not_due %v, want 1", got)
		}
	})
}

// countedJobs records every hk read.
type countedJobs struct {
	*jobSink
	reads *[]string
}

func (c countedJobs) Job(ctx context.Context, id string) (integrations.JobRecord, error) {
	*c.reads = append(*c.reads, "job "+id)
	return c.jobSink.Job(ctx, id)
}

func (c countedJobs) TaskJob(ctx context.Context, task string) (string, string, error) {
	*c.reads = append(*c.reads, "task "+task)
	return c.jobSink.TaskJob(ctx, task)
}

// A kept checkout whose judgment is fresh costs no GitHub, hk or node call and
// writes no row; its record stands, and six hours later it is judged again.
func TestWorkerOrderFreshJudgmentIsNotRepeated(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		useInProcessHub(t)
		f := newShareFix(t)
		// a0 sorts first, so it is the checkout that proves the clone.
		f.add("node", "a0", "claimed")
		// The node's guard answers unpushed for u1, ancestry does for u2.
		guarded := f.add("node", "u1", "completed")
		ancestry := f.add("node", "u2", "claimed")
		f.merged(42, "u2", "elsewhere", mergedPull.MergeCommitSHA)
		f.hub.removeOutcome = "unpushed"
		var reads []string
		f.s.GH = &ancestryGH{f.gh, func(_ context.Context, older, newer string) (bool, error) {
			reads = append(reads, "ancestry "+newer)
			return false, nil
		}}
		f.s.Sink = countedJobs{f.sink, &reads}
		// pass runs the stage and returns its rows and the node commands it
		// sent after the scan.
		pass := func() (rows []reapReceipt, node []string) {
			t.Helper()
			hosts := f.scan(t)[:1]
			from := len(f.hub.commands)
			reads, f.gh.headCalls = nil, nil
			rows, errs := f.run(context.Background(), hosts, true)
			if len(errs) != 0 {
				t.Fatal(errs)
			}
			for _, c := range f.hub.commands[from:] {
				args, _ := c["args"].(map[string]any)
				cwd, _ := args["cwd"].(string)
				node = append(node, strings.TrimSpace(fmt.Sprintf("%s %s", c["op"], cwd)))
			}
			return rows, node
		}

		rows, node := pass()
		want := []string{"a0 skipped job-active:claimed", "u1 skipped unpushed", "u2 skipped unpushed"}
		if got := rowsOf(rows); !slices.Equal(got, want) {
			t.Fatalf("first pass rows %v, want %v", got, want)
		}
		if len(reads) == 0 || len(f.gh.headCalls) == 0 || !slices.Contains(node, "worktree.remove "+guarded) {
			t.Fatalf("first pass reads %v, head %v, node %v: the calls are not counted", reads, f.gh.headCalls, node)
		}
		before := f.seenFile(t).Hosts["node"].Entries

		time.Sleep(time.Minute)
		rows, node = pass()
		if len(rows) != 0 || len(reads) != 0 || len(f.gh.headCalls) != 0 {
			t.Fatalf("second pass rows %v, reads %v, head %v, want none", rowsOf(rows), reads, f.gh.headCalls)
		}
		for _, c := range node {
			if strings.Contains(c, guarded) || strings.Contains(c, ancestry) || strings.HasPrefix(c, "worktree.remove") {
				t.Fatalf("second pass node commands %v, want none about a checkout not due", node)
			}
		}
		after := f.seenFile(t).Hosts["node"].Entries
		for _, path := range []string{guarded, ancestry} {
			b, a := before[path], after[path]
			if a.Reason != "unpushed" || !a.JudgedAt.Equal(b.JudgedAt) || a.PR != b.PR || !a.LastSeen.After(b.LastSeen) {
				t.Fatalf("%s entry %+v, was %+v, want the judgment kept and last_seen moved", path, a, b)
			}
		}
		if line := f.summary(t, "node"); line["not_due"] != 3.0 || line["candidates"] != 3.0 || len(line["kept"].(map[string]any)) != 0 {
			t.Fatalf("summary %v, want not_due 3 and none kept", line)
		}

		time.Sleep(6*time.Hour - time.Minute)
		rows, _ = pass()
		if got := rowsOf(rows); !slices.Contains(got, "u1 skipped unpushed") || !slices.Contains(got, "u2 skipped unpushed") {
			t.Fatalf("six hours on, rows %v, want u1 and u2 judged again", got)
		}
		if got := f.summary(t, "node")["not_due"]; got != 0.0 {
			t.Fatalf("six hours on, not_due %v, want 0", got)
		}
	})
}

// A checkout judged with an open PR, or without one, whose PR has merged since
// is judged in the next pass, however fresh that judgment is.
func TestWorkerOrderMergedSinceIsJudgedAtOnce(t *testing.T) {
	f := newShareFix(t)
	opened := f.add("node", "a1", "claimed")
	without := f.add("node", "a2", "claimed")
	f.add("node", "a3", "claimed")
	f.gh.open = []github.Pull{openedPR(41, "a1")}
	want := []string{"a1 skipped open-pr", "a2 skipped job-active:claimed", "a3 skipped job-active:claimed"}
	if got := rowsOf(f.nodeStage(t, 0)); !slices.Equal(got, want) {
		t.Fatalf("first pass rows %v, want %v", got, want)
	}
	f.gh.open = nil
	f.merged(41, "a1", headSHA, mergedPull.MergeCommitSHA)
	f.merged(42, "a2", headSHA, mergedPull.MergeCommitSHA)

	want = []string{"a1 removed", "a2 removed"}
	if got := rowsOf(f.nodeStage(t, 0)); !slices.Equal(got, want) {
		t.Fatalf("second pass rows %v, want %v", got, want)
	}
	if got := f.removed(); !slices.Equal(got, []string{opened, without}) {
		t.Fatalf("removed %v", got)
	}
}

// A checkout kept for watch-pending is judged again after an hour and goes once
// main is healthy.
func TestWorkerOrderWatchPendingIsDueInAnHour(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		useInProcessHub(t)
		f := newShareFix(t)
		path := f.add("node", "a1", "claimed")
		f.merged(41, "a1", headSHA, "m41")
		f.notGreen("m41")
		if got := rowsOf(f.nodeStage(t, 0)); !slices.Equal(got, []string{"a1 skipped watch-pending"}) {
			t.Fatalf("rows %v, want watch-pending", got)
		}
		f.gh.notAncestor = nil

		time.Sleep(time.Hour - time.Second)
		if rows := f.nodeStage(t, 0); len(rows) != 0 || len(f.removed()) != 0 {
			t.Fatalf("within the hour: rows %v, removed %v, want neither", rowsOf(rows), f.removed())
		}
		time.Sleep(time.Second)
		f.nodeStage(t, 0)
		if got := f.removed(); !slices.Equal(got, []string{path}) {
			t.Fatalf("after an hour: removed %v, want %s", got, path)
		}
	})
}

// A pass with no record judges every candidate, one with an open PR included,
// in path order from the cursor; a dry run, which reads neither file, from the
// front.
func TestWorkerOrderWithoutARecord(t *testing.T) {
	fresh := map[string]workerSeenEntry{}
	for _, job := range []string{"a1", "a2", "a3"} {
		fresh["/work/"+job+".wt"] = workerSeenEntry{Branch: "wk/" + job, Reason: "dirty", JudgedAt: time.Now().UTC()}
	}
	usable := func(t *testing.T, path string) {
		writeKeptJSON(t, path, workerSeen{Hosts: map[string]workerSeenHost{"node": {Entries: fresh}}})
	}
	write := func(raw string) func(*testing.T, string) {
		return func(t *testing.T, path string) {
			if err := os.WriteFile(path, []byte(raw), 0o600); err != nil {
				t.Fatal(err)
			}
		}
	}
	// node's entries decode before the type error of second.
	partly := fmt.Sprintf(`{"hosts":{"node":{"entries":{"/work/a1.wt":{"branch":"wk/a1","reason":"dirty","judged_at":%q}}},"second":[]}}`,
		time.Now().UTC().Format(time.RFC3339))
	rotated := []string{"a2", "a3", "a1"}
	for _, tc := range []struct {
		name    string
		prepare func(*testing.T, string)
		durable bool
		want    []string
		errors  int
	}{
		// The control: a usable record does leave them out, all but the open
		// PR's.
		{"usable record", usable, true, []string{"a2"}, 0},
		{"dry run", usable, false, []string{"a1", "a2", "a3"}, 0},
		{"missing", func(*testing.T, string) {}, true, rotated, 0},
		{"not JSON", write("{not json"), true, rotated, 1},
		{"partly decodable", write(partly), true, rotated, 1},
		{"I/O error", func(t *testing.T, path string) {
			if err := os.Symlink(path, path); err != nil {
				t.Fatal(err)
			}
		}, true, rotated, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newShareFix(t)
			for _, job := range []string{"a1", "a2", "a3"} {
				f.add("node", job, "claimed")
			}
			// With a record it would go last.
			f.gh.open = []github.Pull{openedPR(42, "a2")}
			f.writeCursor(t, `{"hosts":{"node":"/work/a2.wt"}}`)
			tc.prepare(t, f.s.workerSeenPath(testRepo.Name))

			rows, errs := f.run(context.Background(), f.scan(t)[:1], tc.durable)
			if len(errs) != tc.errors || (tc.errors == 1 && !strings.Contains(errs[0].Error(), "worker worktrees: seen file")) {
				t.Fatalf("errors %v, want %d of the seen file", errs, tc.errors)
			}
			if got := judgedOf(rows); !slices.Equal(got, tc.want) {
				t.Fatalf("judged %v, want %v", got, tc.want)
			}
		})
	}
}

// A judgment the budget cut is the first of the host's next pass.
func TestWorkerOrderCutJudgmentIsFirstNext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		useInProcessHub(t)
		f := newShareFix(t)
		for _, job := range []string{"a2", "a3", "a4", "a5"} {
			f.add("node", job, "claimed")
		}
		f.s.Sink = pacedJobs{f.sink, 100 * time.Millisecond}
		if got := judgedOf(f.nodeStage(t, 250*time.Millisecond)); !slices.Equal(got, []string{"a2", "a3"}) {
			t.Fatalf("judged %v, want a2 and a3", got)
		}
		// Never judged as well, and ahead of a4 by path.
		f.add("node", "a1", "claimed")
		if got := judgedOf(f.nodeStage(t, 150*time.Millisecond)); !slices.Equal(got, []string{"a4"}) {
			t.Fatalf("judged %v, want the cut a4", got)
		}
	})
}

// A due candidate the budget cut does not stop those never judged in the next
// pass.
func TestWorkerOrderCutDueDoesNotStopTheFirst(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		useInProcessHub(t)
		f := newShareFix(t)
		entries := map[string]workerSeenEntry{}
		for job, age := range map[string]time.Duration{"a2": 2 * time.Hour, "a3": 2 * time.Hour, "a4": 3 * time.Hour} {
			f.add("node", job, "claimed")
			entries["/work/"+job+".wt"] = workerSeenEntry{Branch: "wk/" + job, Reason: "job-active:claimed", JudgedAt: time.Now().Add(-age).UTC()}
		}
		writeKeptJSON(t, f.s.workerSeenPath(testRepo.Name), workerSeen{Hosts: map[string]workerSeenHost{"node": {Entries: entries}}})
		f.s.Sink = pacedJobs{f.sink, 100 * time.Millisecond}
		if got := judgedOf(f.nodeStage(t, 250*time.Millisecond)); !slices.Equal(got, []string{"a4", "a2"}) {
			t.Fatalf("judged %v, want a4 and a2, the oldest first", got)
		}
		if got := f.cursorEntries(t)["node"]; got != "/work/a3.wt" {
			t.Fatalf("cursor %q, want the cut a3", got)
		}
		f.add("node", "a1", "claimed")
		f.add("node", "a5", "claimed")
		// The never-judged ones rotate to the cursor and both go before a3.
		if got := judgedOf(f.nodeStage(t, 250*time.Millisecond)); !slices.Equal(got, []string{"a5", "a1"}) {
			t.Fatalf("judged %v, want a5 and a1", got)
		}
		if got := judgedOf(f.nodeStage(t, 0)); !slices.Equal(got, []string{"a3"}) {
			t.Fatalf("judged %v, want a3", got)
		}
	})
}
