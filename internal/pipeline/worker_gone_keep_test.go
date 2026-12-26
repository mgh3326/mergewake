package pipeline

import (
	"bytes"
	"context"
	"errors"
	"io"
	"maps"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
)

// refuseGoneRow writes to w, except for the worktree-gone row of cwd: that
// row's write fails, and the rest of the pass writes as usual.
type refuseGoneRow struct {
	w   io.Writer
	cwd string
}

func (r refuseGoneRow) Write(p []byte) (int, error) {
	if bytes.Contains(p, []byte(`"reason":"worktree-gone"`)) && bytes.Contains(p, []byte(`"cwd":"`+r.cwd+`"`)) {
		return 0, errors.New("disk full")
	}
	return r.w.Write(p)
}

// gonePaths is the worktree of each worktree-gone row of rows, in order.
func gonePaths(rows []map[string]any) []string {
	var out []string
	for _, r := range rows {
		out = append(out, r["worktree"].(string))
	}
	return out
}

// A gone row whose write fails keeps its entry, so the next pass writes it
// once and the pass after that writes none; the rows of the other paths are
// written in the pass that fails.
func TestWorkerGoneRowKeptWhenWriteFails(t *testing.T) {
	f := newShareFix(t)
	a1 := f.add("node", "a1", "claimed")
	a2 := f.add("node", "a2", "claimed")
	f.at(1)
	if err := f.s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
		t.Fatal(err)
	}
	f.unlist(a1)
	f.unlist(a2)

	out := f.s.Out
	f.at(2)
	f.s.Out = refuseGoneRow{w: out, cwd: a1}
	err := f.s.Reap(context.Background(), testRepo, 0, Options{})
	f.s.Out = out
	if err == nil || strings.Count(err.Error(), "disk full") != 1 {
		t.Fatalf("pass 2 error %v, want one write error", err)
	}
	if got := gonePaths(goneLogRows(t, f)); !slices.Equal(got, []string{a2}) {
		t.Fatalf("pass 2 gone rows %v, want only %s", got, a2)
	}
	if _, kept := f.seenFile(t).Hosts["node"].Entries[a1]; !kept {
		t.Fatal("pass 2: the entry of the row that failed left the record")
	}

	f.at(3)
	if err := f.s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
		t.Fatal(err)
	}
	if got := gonePaths(goneLogRows(t, f)); !slices.Equal(got, []string{a2, a1}) {
		t.Fatalf("pass 3 gone rows %v, want %s once more", got, a1)
	}
	if _, kept := f.seenFile(t).Hosts["node"].Entries[a1]; kept {
		t.Fatal("pass 3: the entry stayed after its row was written")
	}

	f.at(4)
	if err := f.s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
		t.Fatal(err)
	}
	if rows := goneLogRows(t, f); len(rows) != 2 {
		t.Fatalf("pass 4 wrote one more: %v", gonePaths(rows))
	}
}

// A gone row needs reap.jsonl to be read: when it cannot be, the proof is not
// lost. The stage reports the read as an error, both entries stay, and the next
// pass that can read the file writes both rows, once. The stage runs alone here:
// the pass reads the log before its worker stage, so a whole pass would stop
// before it.
func TestWorkerGoneRowKeptWhenReceiptsUnreadable(t *testing.T) {
	f := newShareFix(t)
	a1 := f.add("node", "a1", "claimed")
	a2 := f.add("node", "a2", "claimed")
	f.at(1)
	if _, errs := f.stage(t, 0); len(errs) != 0 {
		t.Fatal(errs)
	}
	f.unlist(a1)
	f.unlist(a2)

	// A directory where the log is: its read fails.
	logPath := f.s.reapLog(testRepo.Name)
	if err := os.RemoveAll(logPath); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(logPath, 0o755); err != nil {
		t.Fatal(err)
	}
	f.at(2)
	rows, errs := f.stage(t, 0)
	if len(errs) != 1 || !strings.Contains(errs[0].Error(), "receipts") {
		t.Fatalf("pass 2 errors %v, want the receipts read", errs)
	}
	if got := goneRowsOf(rows); len(got) != 0 {
		t.Fatalf("pass 2 gone rows %+v, want none", got)
	}
	for _, p := range []string{a1, a2} {
		if _, kept := f.seenFile(t).Hosts["node"].Entries[p]; !kept {
			t.Fatalf("pass 2: the entry of %s left the record", p)
		}
	}

	if err := os.RemoveAll(logPath); err != nil {
		t.Fatal(err)
	}
	f.at(3)
	rows, errs = f.stage(t, 0)
	if len(errs) != 0 {
		t.Fatal(errs)
	}
	var got []string
	for _, r := range goneRowsOf(rows) {
		got = append(got, r.Worktree)
	}
	if !slices.Equal(got, []string{a1, a2}) {
		t.Fatalf("pass 3 gone rows %v, want both once", got)
	}
	f.at(4)
	if rows, _ := f.stage(t, 0); len(goneRowsOf(rows)) != 0 {
		t.Fatalf("pass 4 wrote more: %+v", goneRowsOf(rows))
	}
}

// The last wk/ worktree of a clone with no pane is deleted but still
// registered in pass 2: its registration answers nothing, so the clone is
// inconclusive and the path stays on record. Once the registration is gone
// (pass 3), the clone is listed, and pass 3 writes one gone row.
func TestWorkerGoneRowFromLastStaleRegistration(t *testing.T) {
	f := newShareFix(t)
	gone := f.add("node", "a1", "claimed")
	f.at(1)
	if err := f.s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
		t.Fatal(err)
	}

	// Deleted, but still registered: worktree.inspect answers nothing for it.
	delete(f.hub.wtPaths, gone)
	f.at(2)
	if err := f.s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
		t.Fatal(err)
	}
	if rows := goneLogRows(t, f); len(rows) != 0 {
		t.Fatalf("pass 2 gone rows %+v, want none while registered", rows)
	}
	if _, kept := f.seenFile(t).Hosts["node"].Entries[gone]; !kept {
		t.Fatal("pass 2: the still-registered checkout left the record")
	}

	f.unlist(gone)
	f.at(3)
	if err := f.s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
		t.Fatal(err)
	}
	if got := gonePaths(goneLogRows(t, f)); !slices.Equal(got, []string{gone}) {
		t.Fatalf("pass 3 gone rows %v, want %s once", got, gone)
	}
}

// A gone row for a merged checkout that an earlier pass kept carries the PR's
// number, which the earlier judgment recorded.
func TestWorkerGoneRowCarriesPR(t *testing.T) {
	f := newShareFix(t)
	gone := f.add("node", "a1", "completed")
	f.merged(41, "a1", headSHA, mergedPull.MergeCommitSHA)
	f.s.Config.Reap.WorktreeAfter = "100000h" // too young to go in pass 1
	f.at(1)
	if err := f.s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
		t.Fatal(err)
	}
	if got := f.seenFile(t).Hosts["node"].Entries[gone].PR; got != 41 {
		t.Fatalf("pass 1 recorded PR %d, want 41", got)
	}

	f.unlist(gone)
	f.s.Config.Reap.WorktreeAfter = "0"
	f.at(2)
	if err := f.s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
		t.Fatal(err)
	}
	rows := goneLogRows(t, f)
	if len(rows) != 1 || rows[0]["worktree"] != gone || rows[0]["pr"] != 41.0 {
		t.Fatalf("pass 2 gone rows %+v, want one for %s with pr 41", rows, gone)
	}
}

// A path a listing names on another branch, or detached, is not proven gone:
// its entry leaves the record with no gone row.
func TestWorkerGoneRowNotProvenWhenNamedElsewhere(t *testing.T) {
	const common = "/work/project/.git"
	for _, tc := range []struct {
		name   string
		relist func(f *shareFix, gone string)
	}{
		{name: "another branch", relist: func(f *shareFix, gone string) {
			f.hub.branches[gone] = "wk/other"
			f.relistRow(common, listedRow(gone, "wk/other"))
		}},
		{name: "detached", relist: func(f *shareFix, gone string) {
			row := listedRow(gone, "")
			row["detached"] = true
			f.relistRow(common, row)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newShareFix(t)
			gone := f.add("node", "a1", "claimed")
			f.add("node", "a2", "claimed")
			f.at(1)
			if err := f.s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
				t.Fatal(err)
			}
			f.unlist(gone)
			tc.relist(f, gone)
			f.at(2)
			if err := f.s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
				t.Fatal(err)
			}
			if rows := goneLogRows(t, f); len(rows) != 0 {
				t.Fatalf("gone rows %+v, want none", rows)
			}
			if e, ok := f.seenFile(t).Hosts["node"].Entries[gone]; ok && e.Branch == "wk/a1" {
				t.Fatalf("the entry on its own branch stayed: %+v", e)
			}
		})
	}
}

// A whole listing keeps an entry it names on the entry's own branch, and one
// whose gone row is owed, exactly as they were, last_seen too. An entry named on
// another branch, or by a detached row, is not kept.
func TestWorkerSeenKeepsNamedAndOwedEntries(t *testing.T) {
	t0, now := seenNow(0).UTC(), seenNow(1)
	e := workerSeenEntry{Branch: "wk/a", Reason: "claimed", FirstSeen: t0, LastSeen: t0, Common: "/c/.git"}
	prev := workerSeenHost{ListedAt: t0, Entries: map[string]workerSeenEntry{
		"/w/own.wt":   e,
		"/w/owed.wt":  e,
		"/w/other.wt": e,
		"/w/det.wt":   e,
		"/w/gone.wt":  e,
	}}
	sight := workerSighting{whole: true,
		named: map[string]map[string]bool{
			"/w/own.wt":   {"wk/a": true},
			"/w/other.wt": {"wk/b": true},
			"/w/det.wt":   {"": true},
		},
		kept: map[string]bool{"/w/owed.wt": true},
	}
	next := updateWorkerSeenHost(prev, sight, now)
	if got := slices.Sorted(maps.Keys(next.Entries)); !slices.Equal(got, []string{"/w/owed.wt", "/w/own.wt"}) {
		t.Fatalf("kept entries %v, want the owed and the own-branch one", got)
	}
	for _, p := range []string{"/w/own.wt", "/w/owed.wt"} {
		if !reflect.DeepEqual(next.Entries[p], e) {
			t.Errorf("%s changed to %+v, want %+v", p, next.Entries[p], e)
		}
	}
	if !next.ListedAt.Equal(now.UTC()) {
		t.Errorf("listed_at %v, want the whole listing's %v", next.ListedAt, now.UTC())
	}
}
