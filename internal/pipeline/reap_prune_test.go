package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/mgh3326/mergewake/internal/reap"
)

// pruneDay is a fixed UTC day for the registration prune tests.
var pruneDay = time.Date(2026, 12, 23, 10, 0, 0, 0, time.UTC)

// pruneClone is node-a's clone of the test repository: the common dir the stage
// asks the node to prune (WorkRoot /work, repository "project").
const pruneClone = "/work/project/.git"

// prune runs the registration stage alone over hosts, as a pass with acting and
// durable set, collecting the rows it writes.
func (f *shareFix) prune(ctx context.Context, hosts []*reapHost, acting, durable bool) ([]reapReceipt, []error) {
	var rows []reapReceipt
	errs := f.s.reapRegistrationPrune(ctx, testRepo, hosts, acting, durable,
		func(r reapReceipt) { rows = append(rows, r) })
	return rows, errs
}

// pruneCalls is the worktree.prune calls the hub answered for clone common.
func (f *shareFix) pruneCalls(common string) []map[string]any {
	var out []map[string]any
	for _, a := range f.hub.ops("worktree.prune") {
		if a["common"] == common {
			out = append(out, a)
		}
	}
	return out
}

// pruneRows is the stage's rows for host, as Result|Worktree|Reason strings.
func pruneRows(rows []reapReceipt, host string) []string {
	var out []string
	for _, r := range rows {
		if r.Action == pruneAction && r.Host == host {
			out = append(out, r.Result+"|"+r.Worktree+"|"+r.Reason)
		}
	}
	return out
}

func (f *shareFix) useDay(t time.Time) { f.s.Now = func() time.Time { return t } }

// Acceptance 1: an acting pass sends worktree.prune once per hub host with dry_run
// false and writes the pruned and kept rows; a shadow pass sends dry_run true and
// writes would-prune.
func TestRegistrationPruneActingAndShadowRows(t *testing.T) {
	f := newShareFix(t)
	f.useDay(pruneDay)
	f.hub.prune = map[string]any{"node-a": map[string]any{"outcome": "ok",
		"pruned": []string{"/work/gone.wt"}, "kept": []map[string]any{{"path": "/work/held.wt", "reason": "too-young"}}, "truncated": false}}
	hosts := f.scan(t)

	rows, errs := f.prune(context.Background(), hosts, true, true)
	if len(errs) != 0 {
		t.Fatalf("acting errs %v", errs)
	}
	if got := f.pruneCalls(pruneClone); len(got) != 1 || got[0]["dry_run"] != false || got[0]["older_than_s"] != float64(86400) {
		t.Fatalf("acting calls %#v, want one with dry_run false and older_than_s 86400", got)
	}
	if got := pruneRows(rows, "node"); !slices.Equal(got, []string{"pruned|/work/gone.wt|", "kept|/work/held.wt|too-young"}) {
		t.Fatalf("acting rows %v", got)
	}

	// A shadow pass on the next day: dry_run true, would-prune.
	f.useDay(pruneDay.Add(24 * time.Hour))
	rows, errs = f.prune(context.Background(), hosts, false, true)
	if len(errs) != 0 {
		t.Fatalf("shadow errs %v", errs)
	}
	calls := f.pruneCalls(pruneClone)
	if len(calls) != 2 || calls[1]["dry_run"] != true {
		t.Fatalf("shadow calls %#v, want a second call with dry_run true", calls)
	}
	if got := pruneRows(rows, "node"); !slices.Equal(got, []string{"would-prune|/work/gone.wt|", "kept|/work/held.wt|too-young"}) {
		t.Fatalf("shadow rows %v", got)
	}
}

// Acceptance 2: a second pass on the same UTC day sends nothing; the first pass
// on the next day sends again. After a shadow pass, an acting pass on the same day
// sends once.
func TestRegistrationPruneSendsOncePerDay(t *testing.T) {
	f := newShareFix(t)
	hosts := f.scan(t)

	f.useDay(pruneDay)
	f.prune(context.Background(), hosts, true, true)
	if n := len(f.pruneCalls(pruneClone)); n != 1 {
		t.Fatalf("first pass calls %d, want 1", n)
	}
	f.prune(context.Background(), hosts, true, true)
	f.prune(context.Background(), hosts, false, true)
	if n := len(f.pruneCalls(pruneClone)); n != 1 {
		t.Fatalf("same-day passes calls %d, want still 1", n)
	}

	f.useDay(pruneDay.Add(24 * time.Hour))
	f.prune(context.Background(), hosts, true, true)
	if n := len(f.pruneCalls(pruneClone)); n != 2 {
		t.Fatalf("next-day pass calls %d, want 2", n)
	}

	// A shadow pass that finished today, then an acting pass the same day.
	f.useDay(pruneDay.Add(48 * time.Hour))
	f.prune(context.Background(), hosts, false, true)
	if n := len(f.pruneCalls(pruneClone)); n != 3 {
		t.Fatalf("shadow pass calls %d, want 3", n)
	}
	f.prune(context.Background(), hosts, true, true)
	f.prune(context.Background(), hosts, true, true)
	got := f.pruneCalls(pruneClone)
	if len(got) != 4 || got[3]["dry_run"] != false {
		t.Fatalf("acting after shadow: calls %#v, want exactly one acting call", got)
	}
}

// Acceptance 3: each node answer of Do 5 with whether the next pass the same day
// calls again, and the rows and errors of Do 6. node-b always answers ok.
type pruneAnswerCase struct {
	name   string
	answer any
	code   string
	status int
	// rows are node-a's rows, as Result|Worktree|Reason.
	rows []string
	errs int
	// again is whether the next pass on the same day calls node-a again.
	again bool
}

var pruneAnswerCases = []pruneAnswerCase{
	{name: "ok", answer: map[string]any{"outcome": "ok", "pruned": []string{"/work/a.wt"},
		"kept": []map[string]any{{"path": "/work/b.wt", "reason": "too-young"}}, "truncated": false},
		rows: []string{"pruned|/work/a.wt|", "kept|/work/b.wt|too-young"}},
	{name: "ok-truncated", answer: map[string]any{"outcome": "ok", "pruned": []string{"/work/a.wt"}, "kept": []any{}, "truncated": true},
		rows: []string{"pruned|/work/a.wt|"}, again: true},
	{name: "busy", answer: map[string]any{"outcome": "busy", "retry_after_s": 30}, again: true},
	{name: "git-failed", answer: map[string]any{"outcome": "git-failed"},
		rows: []string{"skipped|" + pruneClone + "|git-failed"}, again: true},
	{name: "outside-work-root", answer: map[string]any{"outcome": "outside-work-root"},
		rows: []string{"skipped|" + pruneClone + "|outside-work-root"}},
	{name: "git_too_old", answer: map[string]any{"outcome": "git_too_old"},
		rows: []string{"skipped|" + pruneClone + "|git_too_old"}},
	{name: "invalid_args", code: "invalid_args"},
	{name: "unknown-command", code: "invalid_request", status: http.StatusBadRequest},
	{name: "transport-error", code: "node_lost", errs: 1, again: true},
}

func TestRegistrationPruneAnswersAndNextPass(t *testing.T) {
	for _, c := range pruneAnswerCases {
		t.Run(c.name, func(t *testing.T) {
			f := newShareFix(t)
			f.useDay(pruneDay)
			if c.answer != nil {
				f.hub.prune = map[string]any{"node-a": c.answer}
			}
			if c.code != "" {
				f.hub.pruneErr = map[string]string{"node-a": c.code}
			}
			if c.status != 0 {
				f.hub.errStatus = map[string]int{"worktree.prune": c.status}
			}
			hosts := f.scan(t)

			rows, errs := f.prune(context.Background(), hosts, true, true)
			if got := pruneRows(rows, "node"); !slices.Equal(got, c.rows) {
				t.Fatalf("rows %v, want %v", got, c.rows)
			}
			if len(errs) != c.errs {
				t.Fatalf("errs %v, want %d", errs, c.errs)
			}
			before := len(f.pruneCalls(pruneClone))
			f.prune(context.Background(), hosts, true, true)
			again := len(f.pruneCalls(pruneClone)) - before
			want := 0
			if c.again {
				want = 1
			}
			if again != want {
				t.Fatalf("second pass made %d node-a calls, want %d", again, want)
			}
		})
	}
}

// Acceptance 4: a transport error on the first host gives one error and the
// second host is still called; a host whose scan failed, an ssh host and a local
// host get no call.
func TestRegistrationPruneTransportErrorAndSkippedHosts(t *testing.T) {
	f := newShareFix(t)
	f.useDay(pruneDay)
	f.hub.pruneErr = map[string]string{"node-a": "node_lost"}
	hosts := f.scan(t)
	_, errs := f.prune(context.Background(), hosts, true, true)
	if len(errs) != 1 {
		t.Fatalf("errs %v, want one", errs)
	}
	if n := len(f.pruneCalls("/b/project/.git")); n != 1 {
		t.Fatalf("second host called %d times, want 1", n)
	}

	g := newShareFix(t)
	g.useDay(pruneDay)
	scanned := g.scan(t)
	local, failed := *scanned[0], *scanned[1]
	local.viaHub = false
	failed.failed = true
	rows, errs := g.prune(context.Background(), []*reapHost{&local, &failed}, true, true)
	if len(errs) != 0 || len(rows) != 0 || len(g.hub.ops("worktree.prune")) != 0 {
		t.Fatalf("skipped hosts: errs %v rows %v calls %v, want none", errs, rows, g.hub.ops("worktree.prune"))
	}
}

// Acceptance 5: a --dry-run pass leaves the state directory byte-identical, and
// reads no state: a damaged file gives no row and is not rewritten.
func TestRegistrationPruneDryRunLeavesStateDirectoryAlone(t *testing.T) {
	f := newShareFix(t)
	f.useDay(pruneDay)
	hosts := f.scan(t)
	f.prune(context.Background(), hosts, true, true)
	before, err := os.ReadFile(f.s.prunePath(testRepo.Name))
	if err != nil {
		t.Fatal(err)
	}

	// A dry run on the same day calls both hosts again, as dry runs do.
	rows, errs := f.prune(context.Background(), hosts, false, false)
	if len(errs) != 0 {
		t.Fatalf("dry-run errs %v", errs)
	}
	if n := len(f.pruneCalls(pruneClone)); n != 2 {
		t.Fatalf("dry-run calls %d, want 2", n)
	}
	if got := pruneRows(rows, "node"); len(got) != 0 {
		t.Fatalf("dry-run rows %v, want none (fake answers nothing)", got)
	}
	after, err := os.ReadFile(f.s.prunePath(testRepo.Name))
	if err != nil || string(after) != string(before) {
		t.Fatalf("state changed by a dry run: %q -> %q (%v)", before, after, err)
	}

	damaged := []byte("{not json")
	if err := os.WriteFile(f.s.prunePath(testRepo.Name), damaged, 0o600); err != nil {
		t.Fatal(err)
	}
	rows, _ = f.prune(context.Background(), hosts, false, false)
	if len(rows) != 0 {
		t.Fatalf("dry run read a damaged state: rows %v", rows)
	}
	if got, _ := os.ReadFile(f.s.prunePath(testRepo.Name)); string(got) != string(damaged) {
		t.Fatalf("dry run rewrote the damaged state file: %q", got)
	}
}

// Acceptance 6: a damaged state file is one error row, the calls are made, and
// the file is valid afterwards.
func TestRegistrationPruneDamagedStateFile(t *testing.T) {
	f := newShareFix(t)
	f.useDay(pruneDay)
	hosts := f.scan(t)
	if err := os.MkdirAll(filepath.Dir(f.s.prunePath(testRepo.Name)), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(f.s.prunePath(testRepo.Name), []byte("{not json"), 0o600); err != nil {
		t.Fatal(err)
	}

	var errRows []reapReceipt
	rows, errs := f.prune(context.Background(), hosts, true, true)
	for _, r := range rows {
		if r.Result == "error" {
			errRows = append(errRows, r)
		}
	}
	if len(errRows) != 1 || errRows[0].Reason != "state-unreadable" || errRows[0].Action != pruneAction {
		t.Fatalf("error rows %+v, want one state-unreadable row", errRows)
	}
	if len(errs) != 0 {
		t.Fatalf("errs %v, want none beside the row", errs)
	}
	if n := len(f.pruneCalls(pruneClone)); n != 1 {
		t.Fatalf("calls %d, want the call made", n)
	}
	var st pruneState
	b, err := os.ReadFile(f.s.prunePath(testRepo.Name))
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(b, &st); err != nil {
		t.Fatalf("state after the pass is not valid: %v: %q", err, b)
	}
	if d, ok := st.Hosts["node"]; !ok || d.Day != "2026-12-23" || d.DryRun {
		t.Fatalf("state %+v, want node finished today, not a dry run", st)
	}
	if got := f.pruneCalls(pruneClone); len(got) != 1 {
		t.Fatalf("calls %v", got)
	}
}

// Acceptance 7: a budget that ends while the prune call runs: the call still
// finishes and its rows are written; the budget then stops the next host.
func TestRegistrationPruneBudgetEndsDuringCall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		useInProcessHub(t)
		f := newShareFix(t)
		f.useDay(pruneDay)
		f.hub.prune = map[string]any{"node-a": map[string]any{"outcome": "ok", "pruned": []string{"/work/a.wt"}, "kept": []any{}, "truncated": false}}
		f.hub.onPrune = func(machine string) {
			if machine == "node-a" {
				time.Sleep(300 * time.Millisecond)
			}
		}
		hosts := f.scan(t)
		ctx := reap.WithMutationParent(budgetCtx(t, 150*time.Millisecond), context.Background())
		rows, errs := f.prune(ctx, hosts, true, true)

		if got := pruneRows(rows, "node"); !slices.Equal(got, []string{"pruned|/work/a.wt|"}) {
			t.Fatalf("rows %v, want the answered pruned row", got)
		}
		if len(errs) != 1 || !errors.Is(errs[0], ErrReapRepoBudget) {
			t.Fatalf("errs %v, want the one budget stop", errs)
		}
		if n := len(f.hub.ops("worktree.prune")); n != 1 {
			t.Fatalf("calls %d, want only node-a before the budget stopped", n)
		}
	})
}

// The stage is wired into a whole-repository pass: a shadow pass asks each hub
// host for a dry run, a --dry-run pass asks too but writes no state, and an
// acting pass asks for real removal.
func TestRegistrationPruneRunsOnWholeRepoPass(t *testing.T) {
	cases := []struct {
		name    string
		opts    Options
		act     bool
		dryRun  bool
		stateOK bool
	}{
		{name: "shadow", opts: Options{Shadow: true}, dryRun: true, stateOK: true},
		{name: "dry-run", opts: Options{DryRun: true}, dryRun: true},
		{name: "acting", opts: Options{}, act: true, stateOK: true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			hub := newFakeReapHub()
			s, _ := hubSvc(t, hub, &scriptRunner{})
			s.Config.Hosts[0].WorkRoot = "/work"
			s.Config.Reap.Act = c.act
			s.Now = func() time.Time { return pruneDay }
			if err := s.Reap(context.Background(), testRepo, 0, c.opts); err != nil {
				t.Fatal(err)
			}
			calls := hub.ops("worktree.prune")
			if len(calls) != 1 {
				t.Fatalf("worktree.prune calls %d, want 1: %#v", len(calls), calls)
			}
			if calls[0]["common"] != pruneClone || calls[0]["dry_run"] != c.dryRun || calls[0]["older_than_s"] != float64(86400) {
				t.Fatalf("args %#v, want common %s dry_run %v older_than_s 86400", calls[0], pruneClone, c.dryRun)
			}
			_, statErr := os.Stat(s.prunePath(testRepo.Name))
			if wrote := statErr == nil; wrote != c.stateOK {
				t.Fatalf("state written %v, want %v (stat %v)", wrote, c.stateOK, statErr)
			}
		})
	}
}

// slowNodeA makes node-a's prune call take 300 ms, so a 150 ms budget ends while
// it runs.
func slowNodeA(f *shareFix) {
	f.hub.onPrune = func(machine string) {
		if machine == "node-a" {
			time.Sleep(300 * time.Millisecond)
		}
	}
}

// Late answer, error class: a budget that ends while node-a's call runs does not
// change node-a's answer. A node_lost answer is one host error and the budget
// stop is the second error; node-a is not settled, so the next pass asks it again.
func TestRegistrationPruneLateNodeErrorIsItsOwnAnswer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		useInProcessHub(t)
		f := newShareFix(t)
		f.useDay(pruneDay)
		f.hub.pruneErr = map[string]string{"node-a": "node_lost"}
		slowNodeA(f)
		hosts := f.scan(t)
		ctx := reap.WithMutationParent(budgetCtx(t, 150*time.Millisecond), context.Background())
		_, errs := f.prune(ctx, hosts, true, true)
		// node-a's answer is the host skip of host "node" (machine node-a) with the
		// node's reason, and the budget stop is the second error.
		var skip *hostSkipError
		if len(errs) != 2 || !errors.As(errs[0], &skip) || skip.skip != (HostSkip{Host: "node", Reason: "node_lost"}) ||
			!strings.Contains(errs[0].Error(), "node-a") || !errors.Is(errs[1], ErrReapRepoBudget) {
			t.Fatalf("errs %v, want node-a's node_lost host skip then the budget stop", errs)
		}

		f.hub.onPrune = nil
		before := len(f.pruneCalls(pruneClone))
		f.prune(context.Background(), hosts, true, true)
		if n := len(f.pruneCalls(pruneClone)) - before; n != 1 {
			t.Fatalf("next pass made %d node-a calls, want 1", n)
		}
	})
}

// Late answer, settled class: invalid_args and an unknown command are settled for
// the day when they arrive after the budget ended. node-a gets no error, and the
// next pass does not ask it again.
func TestRegistrationPruneLateSettledAnswerIsNotAnError(t *testing.T) {
	cases := []struct {
		name   string
		code   string
		status int
	}{
		{name: "invalid_args", code: "invalid_args"},
		{name: "unknown-command", code: "invalid_request", status: http.StatusBadRequest},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				useInProcessHub(t)
				f := newShareFix(t)
				f.useDay(pruneDay)
				f.hub.pruneErr = map[string]string{"node-a": c.code}
				if c.status != 0 {
					f.hub.errStatus = map[string]int{"worktree.prune": c.status}
				}
				slowNodeA(f)
				hosts := f.scan(t)
				ctx := reap.WithMutationParent(budgetCtx(t, 150*time.Millisecond), context.Background())
				_, errs := f.prune(ctx, hosts, true, true)
				if len(errs) != 1 || !errors.Is(errs[0], ErrReapRepoBudget) {
					t.Fatalf("errs %v, want the budget stop only", errs)
				}

				f.hub.onPrune = nil
				before := len(f.pruneCalls(pruneClone))
				f.prune(context.Background(), hosts, true, true)
				if n := len(f.pruneCalls(pruneClone)) - before; n != 0 {
					t.Fatalf("next pass made %d node-a calls, want 0: settled for the day", n)
				}
			})
		})
	}
}

// pruneStateField reads one top-level key of the repository's prune state file.
func pruneStateField(t *testing.T, f *shareFix, key string) (any, bool) {
	t.Helper()
	b, err := os.ReadFile(f.s.prunePath(testRepo.Name))
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]any
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatalf("state is not valid JSON: %v: %q", err, b)
	}
	v, ok := m[key]
	return v, ok
}

// Resume: a pass the budget stops before a due host records that host as first.
// The next pass calls it before node-a, and a pass that reaches the end leaves no
// first in the state file.
func TestRegistrationPruneFirstHostResumesAfterBudgetStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		useInProcessHub(t)
		f := newShareFix(t)
		f.useDay(pruneDay)
		f.hub.pruneErr = map[string]string{"node-a": "node_lost"}
		slowNodeA(f)
		hosts := f.scan(t)
		ctx := reap.WithMutationParent(budgetCtx(t, 150*time.Millisecond), context.Background())
		f.prune(ctx, hosts, true, true)
		if v, ok := pruneStateField(t, f, "first"); !ok || v != "second" {
			t.Fatalf("after the budget stop first = %v (present %v), want second", v, ok)
		}

		f.hub.onPrune = nil
		f.hub.pruneErr = nil
		before := len(f.hub.ops("worktree.prune"))
		f.prune(context.Background(), hosts, true, true)
		got := f.hub.ops("worktree.prune")[before:]
		if len(got) != 2 || got[0]["common"] != "/b/project/.git" || got[1]["common"] != pruneClone {
			t.Fatalf("next pass calls %#v, want second host then node-a", got)
		}
		if v, ok := pruneStateField(t, f, "first"); ok {
			t.Fatalf("after a pass that reached the end first = %v, want absent", v)
		}
	})
}

// Rows: on whole-repository passes the real note writes every acting pruned row,
// on each day it happens, and an equal kept row or would-prune row only once.
func TestRegistrationPruneWholeRepoRowsAcrossDays(t *testing.T) {
	hub := newFakeReapHub()
	s, _ := hubSvc(t, hub, &scriptRunner{})
	s.Config.Hosts[0].WorkRoot = "/work"
	hub.prune = map[string]any{"node-a": map[string]any{"outcome": "ok",
		"pruned": []string{"/work/gone.wt"}, "kept": []map[string]any{{"path": "/work/held.wt", "reason": "too-young"}}, "truncated": false}}
	pass := func(day time.Time, act, shadow bool) {
		t.Helper()
		s.Now = func() time.Time { return day }
		s.Config.Reap.Act = act
		if err := s.Reap(context.Background(), testRepo, 0, Options{Shadow: shadow}); err != nil {
			t.Fatal(err)
		}
	}
	pass(pruneDay, true, false)
	pass(pruneDay.Add(24*time.Hour), true, false)
	pass(pruneDay.Add(48*time.Hour), false, true)
	pass(pruneDay.Add(72*time.Hour), false, true)

	raw, err := os.ReadFile(s.reapLog(testRepo.Name))
	if err != nil {
		t.Fatal(err)
	}
	counts := map[string]int{}
	for line := range slices.Values(strings.Split(strings.TrimSpace(string(raw)), "\n")) {
		var v reapReceipt
		if err := json.Unmarshal([]byte(line), &v); err != nil {
			t.Fatal(err)
		}
		if v.Action == pruneAction {
			counts[v.Result+" "+v.Worktree]++
		}
	}
	want := map[string]int{"pruned /work/gone.wt": 2, "kept /work/held.wt": 1, "would-prune /work/gone.wt": 1}
	if !maps.Equal(counts, want) {
		t.Fatalf("prune rows in reap.jsonl %v, want %v", counts, want)
	}
}
