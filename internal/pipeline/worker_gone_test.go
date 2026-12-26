package pipeline

import (
	"context"
	"encoding/json"
	"os"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/mgh3326/mergewake/internal/config"
)

// goneRowsOf is the worktree-gone rows among rows.
func goneRowsOf(rows []reapReceipt) []reapReceipt {
	var out []reapReceipt
	for _, r := range rows {
		if r.Reason == "worktree-gone" {
			out = append(out, r)
		}
	}
	return out
}

// goneLogRows is the worktree-gone rows of the fixture's reap log.
func goneLogRows(t *testing.T, f *shareFix) []map[string]any {
	t.Helper()
	var out []map[string]any
	for _, r := range reapLogRows(t, f.s, testRepo.Name) {
		if r["reason"] == "worktree-gone" {
			out = append(out, r)
		}
	}
	return out
}

// editSeen rewrites host node's entries of the seen file with change.
func (f *shareFix) editSeen(t *testing.T, change func(map[string]workerSeenEntry)) {
	t.Helper()
	v := f.seenFile(t)
	change(v.Hosts["node"].Entries)
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(f.s.workerSeenPath(testRepo.Name), b, 0o644); err != nil {
		t.Fatal(err)
	}
}

// relistRow lists row again in the clone common, beside what it lists.
func (f *shareFix) relistRow(common string, row map[string]any) {
	f.hub.lists[common] = append(f.hub.lists[common], row)
}

// lenientHosts scans every host, keeping one whose scan reported errors: a
// scan the case breaks on purpose is not a test failure.
func (f *shareFix) lenientHosts(t *testing.T) []*reapHost {
	t.Helper()
	hub, err := f.s.reapHub()
	if err != nil {
		t.Fatal(err)
	}
	var hosts []*reapHost
	for _, h := range f.s.Config.Hosts {
		hs, _ := f.s.reapScanHost(context.Background(), hub, h)
		hosts = append(hosts, hs)
	}
	return hosts
}

// Rule by rule: a checkout gets its gone row only when the listing proves it.
// Each case breaks one rule after the checkout left its listing; the control
// changes nothing and gets one row.
func TestWorkerGoneRowNeedsProof(t *testing.T) {
	const common = "/work/project/.git"
	reapErr := func(t *testing.T, f *shareFix, r reapReceipt) {
		t.Helper()
		if err := f.s.reapNote(r, false); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct {
		name string
		// setup runs after pass 1 and after the checkout left its listing.
		setup  func(t *testing.T, f *shareFix, gone string)
		budget time.Duration
		// dry runs pass 2 as a dry run.
		dry  bool
		want int
	}{
		{name: "control: whole listing, nothing else", setup: func(*testing.T, *shareFix, string) {}, want: 1},
		{name: "listing cut", budget: 600 * time.Millisecond, setup: func(t *testing.T, f *shareFix, _ string) {
			f.hub.listPage = 1 // the main checkout, then a page that never comes
			f.hub.hangList = map[string]string{"node-a": "1"}
		}},
		{name: "listing failed", setup: func(t *testing.T, f *shareFix, _ string) {
			f.hub.listErr = map[string]string{common: "worktree_unavailable"}
		}},
		{name: "pane scan incomplete", setup: func(t *testing.T, f *shareFix, _ string) {
			f.hub.agents["panes_ok"] = false
		}},
		{name: "path listed on another branch", setup: func(t *testing.T, f *shareFix, gone string) {
			f.hub.branches[gone] = "wk/other"
			f.relistRow(common, listedRow(gone, "wk/other"))
		}},
		{name: "path listed detached", setup: func(t *testing.T, f *shareFix, gone string) {
			row := listedRow(gone, "")
			row["detached"] = true
			f.relistRow(common, row)
		}},
		{name: "clone not listed this pass", setup: func(t *testing.T, f *shareFix, _ string) {
			f.editSeen(t, func(e map[string]workerSeenEntry) {
				for p, v := range e {
					v.Common = "/gone/project/.git"
					e[p] = v
				}
			})
		}},
		{name: "entry has no common", setup: func(t *testing.T, f *shareFix, _ string) {
			f.editSeen(t, func(e map[string]workerSeenEntry) {
				for p, v := range e {
					v.Common = ""
					e[p] = v
				}
			})
		}},
		{name: "newest row removed under another PR", setup: func(t *testing.T, f *shareFix, gone string) {
			reapErr(t, f, reapReceipt{Action: "remove-worktree", Repo: testRepo.Name, PR: 99, Host: "node",
				Worktree: gone, Cwd: gone, Branch: "wk/a1", Result: "removed"})
		}},
		{name: "newest row would-remove under another PR is not terminal", setup: func(t *testing.T, f *shareFix, gone string) {
			reapErr(t, f, reapReceipt{Action: "remove-worktree", Repo: testRepo.Name, PR: 99, Host: "node",
				Worktree: gone, Cwd: gone, Branch: "wk/a1", Result: "would-remove"})
		}, want: 1},
		{name: "dry run", dry: true, setup: func(*testing.T, *shareFix, string) {}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newShareFix(t)
			gone := f.add("node", "a1", "claimed")
			f.add("node", "a2", "claimed")
			f.at(1)
			if _, errs := f.stage(t, 0); len(errs) != 0 {
				t.Fatal(errs)
			}
			f.unlist(gone)
			tc.setup(t, f, gone)
			f.at(2)
			ctx := context.Background()
			if tc.budget > 0 {
				ctx = budgetCtx(t, tc.budget)
			}
			rows, _ := f.run(ctx, f.lenientHosts(t), !tc.dry)
			got := goneRowsOf(rows)
			if len(got) != tc.want {
				t.Fatalf("gone rows %+v, want %d", got, tc.want)
			}
			if tc.want == 1 {
				want := reapReceipt{Action: "remove-worktree", Repo: testRepo.Name, Host: "node", Cwd: gone,
					Worktree: gone, Branch: "wk/a1", Result: "skipped", Reason: "worktree-gone", Source: workerSource}
				if !reflect.DeepEqual(got[0], want) {
					t.Fatalf("row %+v, want %+v", got[0], want)
				}
			}
		})
	}
}

// A checkout deleted outside mergewake gets exactly one worktree-gone row, in
// the pass after it left the listing, and no more; the worker-worktrees count
// then holds it closed for its host.
func TestWorkerGoneRowIsWrittenOnce(t *testing.T) {
	f := newShareFix(t)
	gone := f.add("node", "a1", "claimed")
	f.add("node", "a2", "claimed")
	pass := func(n int) {
		t.Helper()
		f.at(n)
		if err := f.s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
			t.Fatal(err)
		}
	}
	day := seenNow(2).UTC().Format(reviewerSummaryDay)
	openOnDay := func() int {
		t.Helper()
		hosts, _, err := f.s.workerWorktreesForDay([]config.Repo{testRepo}, day)
		if err != nil {
			t.Fatal(err)
		}
		for _, h := range hosts {
			if h.Host == "node" {
				return h.Open
			}
		}
		t.Fatal("no node row in the day's worker worktree counts")
		return -1
	}

	pass(1)
	// Both checkouts are kept, so both are open.
	if got := openOnDay(); got != 2 {
		t.Fatalf("before the checkout goes, open %d, want 2", got)
	}
	f.unlist(gone)
	pass(2)
	rows := goneLogRows(t, f)
	if len(rows) != 1 {
		t.Fatalf("pass 2 gone rows %+v, want exactly one", rows)
	}
	for k, v := range map[string]any{"action": "remove-worktree", "repo": testRepo.Name, "host": "node",
		"worktree": gone, "cwd": gone, "branch": "wk/a1", "pr": 0.0, "result": "skipped",
		"reason": "worktree-gone", "source": workerSource} {
		if rows[0][k] != v {
			t.Errorf("row field %s = %v, want %v", k, rows[0][k], v)
		}
	}
	// The gone one is closed; the kept one stays open.
	if got := openOnDay(); got != 1 {
		t.Fatalf("after the gone row, open %d, want 1", got)
	}
	pass(3)
	if rows := goneLogRows(t, f); len(rows) != 1 {
		t.Fatalf("pass 3 wrote one more: %+v", rows)
	}
	if _, kept := f.seenFile(t).Hosts["node"].Entries[gone]; kept {
		t.Fatal("the gone entry stayed in the record")
	}
}

// A clone whose last wk/ worktree went is still listed, so the row is written;
// a shadow pass writes it too.
func TestWorkerGoneRowFromAShadowPass(t *testing.T) {
	f := newShareFix(t)
	f.s.Config.Reap.Act = false
	gone := f.add("node", "a1", "claimed")
	f.at(1)
	if err := f.s.Reap(context.Background(), testRepo, 0, Options{Shadow: true}); err != nil {
		t.Fatal(err)
	}
	// The clone's only wk/ worktree leaves: its listing keeps the main checkout.
	f.unlist(gone)
	f.at(2)
	if err := f.s.Reap(context.Background(), testRepo, 0, Options{Shadow: true}); err != nil {
		t.Fatal(err)
	}
	rows := goneLogRows(t, f)
	if len(rows) != 1 || rows[0]["worktree"] != gone || rows[0]["result"] != "skipped" {
		t.Fatalf("shadow pass rows %+v, want one worktree-gone row for %s", rows, gone)
	}
	if got := f.removed(); len(got) != 0 {
		t.Fatalf("shadow removed %v", got)
	}
}

// The gone rows add no call to the host or to GitHub: a pass that writes one
// makes the calls the same pass makes when the record names no clone, which
// writes none.
func TestWorkerGoneRowAddsNoCall(t *testing.T) {
	type calls struct {
		hub                []map[string]any
		closed, open, head int
		gone               int
	}
	run := func(t *testing.T, withCommon bool) calls {
		t.Helper()
		f := newShareFix(t)
		gone := f.add("node", "a1", "claimed")
		f.add("node", "a2", "claimed")
		f.at(1)
		if err := f.s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
			t.Fatal(err)
		}
		f.unlist(gone)
		if !withCommon {
			f.editSeen(t, func(e map[string]workerSeenEntry) {
				for p, v := range e {
					v.Common = ""
					e[p] = v
				}
			})
		}
		f.at(2)
		hub, closed, open, head := len(f.hub.commands), f.gh.closedCalls, f.gh.openCalls, len(f.gh.headCalls)
		if err := f.s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
			t.Fatal(err)
		}
		return calls{hub: slices.Clone(f.hub.commands[hub:]), closed: f.gh.closedCalls - closed,
			open: f.gh.openCalls - open, head: len(f.gh.headCalls) - head, gone: len(goneLogRows(t, f))}
	}
	with, without := run(t, true), run(t, false)
	if with.gone != 1 || without.gone != 0 {
		t.Fatalf("gone rows with the record's clone %d, without %d; want 1 and 0", with.gone, without.gone)
	}
	if !reflect.DeepEqual(with.hub, without.hub) {
		t.Fatalf("host calls differ:\nwith the gone row %v\nwithout %v", with.hub, without.hub)
	}
	if with.closed != without.closed || with.open != without.open || with.head != without.head {
		t.Fatalf("GitHub calls differ: with %+v, without %+v", with, without)
	}
}
