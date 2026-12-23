package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"maps"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/mergewake/internal/integrations"
	"github.com/mgh3326/mergewake/internal/reap"
)

// seenNow is each test pass's clock, one hour apart, in a zone the file must
// not keep.
func seenNow(pass int) time.Time {
	return time.Date(2026, 12, 23, 9+pass, 0, 0, 0, time.FixedZone("KST", 9*3600))
}

// One case per rule of hk 10121's table. Each gives the record of host "node"
// before a pass and the whole record after it.
func TestWorkerSeenRules(t *testing.T) {
	t0, t1, now := seenNow(0).UTC(), seenNow(1).UTC(), seenNow(2)
	at := now.UTC()
	const a, b = "/work/a.wt", "/work/b.wt"
	ca, cb := workerCand{path: a, branch: "wk/a"}, workerCand{path: b, branch: "wk/b"}
	old := workerSeenEntry{Branch: "wk/a", PR: 7, Reason: "dirty", FirstSeen: t0, LastSeen: t1, JudgedAt: t1}
	row := func(result, reason string, pr int) reapReceipt {
		return reapReceipt{Result: result, Reason: reason, PR: pr}
	}
	host := func(listed time.Time, entries map[string]workerSeenEntry) *workerSeenHost {
		return &workerSeenHost{ListedAt: listed, Entries: entries}
	}
	one := func(path string, e workerSeenEntry) map[string]workerSeenEntry {
		return map[string]workerSeenEntry{path: e}
	}
	sight := func(whole bool, judged map[string]reapReceipt, cands ...workerCand) *workerSighting {
		return &workerSighting{cands: cands, whole: whole, judged: judged}
	}
	for _, tc := range []struct {
		name string
		prev *workerSeenHost
		// sight is nil for a host the pass skipped or did not reach.
		sight      *workerSighting
		passHosts  []string
		configured []reap.Host
		// want is nil when the file must not hold the host.
		want *workerSeenHost
	}{
		{
			name: "rule 1 listed and judged skipped",
			prev: host(t1, one(a, old)),
			sight: sight(true, map[string]reapReceipt{
				a: row("skipped", "job-active:claimed", 0), b: row("skipped", "ignored-files:2-ab", 9),
			}, ca, cb),
			want: host(at, map[string]workerSeenEntry{
				a: {Branch: "wk/a", Reason: "job-active:claimed", FirstSeen: t0, LastSeen: at, JudgedAt: at},
				b: {Branch: "wk/b", PR: 9, Reason: "ignored-files:2-ab", FirstSeen: at, LastSeen: at, JudgedAt: at},
			}),
		},
		{
			name: "rule 2 removed or worktree-gone",
			prev: host(t1, map[string]workerSeenEntry{a: old, b: old}),
			// A partial listing, so only the rows can delete.
			sight: sight(false, map[string]reapReceipt{
				a: row("removed", "", 7), b: row("skipped", "worktree-gone", 7),
			}, ca, cb),
			want: host(t1, map[string]workerSeenEntry{}),
		},
		{
			name:  "rule 3 would-remove",
			prev:  host(t1, one(a, old)),
			sight: sight(true, map[string]reapReceipt{a: row("would-remove", "", 8)}, ca),
			want: host(at, one(a, workerSeenEntry{
				Branch: "wk/a", PR: 8, Reason: "would-remove", FirstSeen: t0, LastSeen: at, JudgedAt: at,
			})),
		},
		{
			name:  "rule 4 listed not judged",
			prev:  host(t1, one(a, old)),
			sight: sight(true, nil, ca, cb),
			want: host(at, map[string]workerSeenEntry{
				a: {Branch: "wk/a", PR: 7, Reason: "dirty", FirstSeen: t0, LastSeen: at, JudgedAt: t1},
				b: {Branch: "wk/b", Reason: "not-judged", FirstSeen: at, LastSeen: at},
			}),
		},
		{
			name:  "rule 5 not listed by a whole listing",
			prev:  host(t1, one(a, old)),
			sight: sight(true, nil),
			want:  host(at, map[string]workerSeenEntry{}),
		},
		{
			name: "rule 6 not listed by a partial or failed listing",
			prev: host(t1, one(a, old)),
			// The paths it did return still follow rules 1 to 4.
			sight: sight(false, nil, cb),
			want: host(t1, map[string]workerSeenEntry{
				a: old,
				b: {Branch: "wk/b", Reason: "not-judged", FirstSeen: at, LastSeen: at},
			}),
		},
		{
			name: "rule 6 host skipped or not reached",
			prev: host(t1, one(a, old)),
			want: host(t1, one(a, old)),
		},
		{
			name:  "rule 7 same path, other branch",
			prev:  host(t1, one(a, old)),
			sight: sight(false, nil, workerCand{path: a, branch: "wk/other"}),
			want: host(t1, one(a, workerSeenEntry{
				Branch: "wk/other", Reason: "not-judged", FirstSeen: at, LastSeen: at,
			})),
		},
		{
			name:  "rule 8 same path and branch keeps first_seen",
			prev:  host(t1, one(a, old)),
			sight: sight(true, map[string]reapReceipt{a: row("skipped", "open-pr", 11)}, ca),
			want: host(at, one(a, workerSeenEntry{
				Branch: "wk/a", PR: 11, Reason: "open-pr", FirstSeen: t0, LastSeen: at, JudgedAt: at,
			})),
		},
		{
			name:       "rule 9 host neither in the pass nor configured",
			prev:       host(t1, one(a, old)),
			passHosts:  []string{"second"},
			configured: []reap.Host{{Name: "second"}},
		},
		{
			name:       "rule 9 host only configured stays",
			prev:       host(t1, one(a, old)),
			passHosts:  []string{"second"},
			configured: []reap.Host{{Name: "node"}},
			want:       host(t1, one(a, old)),
		},
		{
			name:      "rule 9 host only in the pass stays",
			prev:      host(t1, one(a, old)),
			passHosts: []string{"node"},
			want:      host(t1, one(a, old)),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			prev := workerSeen{Hosts: map[string]workerSeenHost{}}
			if tc.prev != nil {
				prev.Hosts["node"] = workerSeenHost{ListedAt: tc.prev.ListedAt, Entries: maps.Clone(tc.prev.Entries)}
			}
			sights := map[string]*workerSighting{}
			if tc.sight != nil {
				sights["node"] = tc.sight
			}
			passHosts := tc.passHosts
			if passHosts == nil {
				passHosts = []string{"node"}
			}
			got, ok := updateWorkerSeen(prev, sights, passHosts, tc.configured, now).Hosts["node"]
			switch {
			case tc.want == nil:
				if ok {
					t.Fatalf("host kept: %+v", got)
				}
			case !ok || !reflect.DeepEqual(got, *tc.want):
				t.Fatalf("host %+v (present %v), want %+v", got, ok, *tc.want)
			}
		})
	}
}

// seenFile reads the seen file of the fixture's repository.
func (f *shareFix) seenFile(t *testing.T) workerSeen {
	t.Helper()
	var v workerSeen
	b, err := os.ReadFile(f.s.workerSeenPath(testRepo.Name))
	if err == nil {
		err = json.Unmarshal(b, &v)
	}
	if err != nil {
		t.Fatal(err)
	}
	return v
}

// at sets the pass clock.
func (f *shareFix) at(pass int) time.Time {
	now := seenNow(pass)
	f.s.Now = func() time.Time { return now }
	return now.UTC()
}

// unlist drops path from every clone's listing.
func (f *shareFix) unlist(path string) {
	for common, rows := range f.hub.lists {
		f.hub.lists[common] = slices.DeleteFunc(rows, func(r map[string]any) bool { return r["path"] == path })
	}
}

// Only a whole listing drops the entry of a checkout it no longer names.
func TestWorkerSeenGoneCheckout(t *testing.T) {
	for _, tc := range []struct {
		name   string
		cut    func(*shareFix)
		budget time.Duration
		whole  bool
	}{
		{name: "whole listing", cut: func(*shareFix) {}, whole: true},
		{name: "partial listing", budget: 600 * time.Millisecond, cut: func(f *shareFix) {
			f.hub.listPage = 1 // the main checkout, then a page that never comes
			f.hub.hangList = map[string]string{"node-a": "1"}
		}},
		{name: "failed listing", cut: func(f *shareFix) {
			f.hub.listErr = map[string]string{"/work/project/.git": "worktree_unavailable"}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newShareFix(t)
			gone := f.add("node", "a1", "claimed")
			f.add("node", "a2", "claimed")
			first := f.at(1)
			if _, errs := f.stage(t, 0); len(errs) != 0 {
				t.Fatal(errs)
			}
			want := workerSeenEntry{Branch: "wk/a1", Reason: "job-active:claimed",
				FirstSeen: first, LastSeen: first, JudgedAt: first}
			if got := f.seenFile(t).Hosts["node"]; got.Entries[gone] != want || !got.ListedAt.Equal(first) {
				t.Fatalf("pass 1 record %+v, want %+v", got, want)
			}

			f.unlist(gone)
			tc.cut(f)
			second := f.at(2)
			_, errs := f.stage(t, tc.budget)
			got := f.seenFile(t).Hosts["node"]
			entry, kept := got.Entries[gone]
			if tc.whole {
				if len(errs) != 0 || kept || !got.ListedAt.Equal(second) {
					t.Fatalf("record %+v, errors %v, want the entry gone and listed_at %s", got, errs, second)
				}
				return
			}
			if len(errs) != 1 {
				t.Fatalf("errors %v, want the listing's", errs)
			}
			if !kept || entry != want || !got.ListedAt.Equal(first) {
				t.Fatalf("record %+v, want the entry unchanged and listed_at %s", got, first)
			}
		})
	}
}

// slowFirstJob answers id's job only once the caller's time has ended, so the
// stage is cut between that candidate and the next.
type slowFirstJob struct {
	*jobSink
	id string
}

func (s slowFirstJob) Job(ctx context.Context, id string) (integrations.JobRecord, error) {
	rec, err := s.jobSink.Job(ctx, id)
	if id == s.id {
		<-ctx.Done()
	}
	return rec, err
}

// A candidate the budget did not reach is recorded as not judged, the file is
// written although the budget ended the stage, and the later judgment keeps the
// first pass's first_seen.
func TestWorkerSeenCutCandidate(t *testing.T) {
	f := newShareFix(t)
	judged := f.add("second", "b1", "claimed")
	cut := f.add("second", "b2", "claimed")
	f.s.Sink = slowFirstJob{f.sink, "b1"}
	first := f.at(1)
	rows, errs := f.stage(t, 600*time.Millisecond)
	if err := ReapNonBudgetErrors(errors.Join(errs...)); err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || rows[0].Worktree != judged {
		t.Fatalf("rows %+v, want b1's only", rows)
	}
	if got, want := f.seenFile(t).Hosts["second"].Entries[cut], (workerSeenEntry{Branch: "wk/b2",
		Reason: "not-judged", FirstSeen: first, LastSeen: first}); got != want {
		t.Fatalf("cut entry %+v, want %+v", got, want)
	}
	var raw struct {
		Hosts map[string]struct {
			Entries map[string]map[string]any `json:"entries"`
		} `json:"hosts"`
	}
	b, err := os.ReadFile(f.s.workerSeenPath(testRepo.Name))
	if err == nil {
		err = json.Unmarshal(b, &raw)
	}
	if err != nil {
		t.Fatal(err)
	}
	keys := slices.Sorted(maps.Keys(raw.Hosts["second"].Entries[cut]))
	if want := []string{"branch", "first_seen", "last_seen", "reason"}; !slices.Equal(keys, want) {
		t.Fatalf("cut entry keys %v, want %v", keys, want)
	}

	f.s.Sink = f.sink
	later := f.at(2)
	if _, errs := f.stage(t, 0); len(errs) != 0 {
		t.Fatal(errs)
	}
	if got, want := f.seenFile(t).Hosts["second"].Entries[cut], (workerSeenEntry{Branch: "wk/b2",
		Reason: "job-active:claimed", FirstSeen: first, LastSeen: later, JudgedAt: later}); got != want {
		t.Fatalf("judged entry %+v, want %+v", got, want)
	}
}

// The candidates a pass lists without judging, past the removal cap and with no
// PR inventory, are recorded all the same.
func TestWorkerSeenUnjudgedListing(t *testing.T) {
	for _, tc := range []struct {
		name string
		set  func(*shareFix)
		// want is the unjudged path.
		want string
	}{
		{"removal cap", func(f *shareFix) { f.s.Config.Reap.WorktreeDrain.PerHost = 1 }, "/work/a2.wt"},
		{"no PR inventory", func(f *shareFix) {
			f.gh.closedErr = map[string]error{testRepo.Name: errors.New("listing down")}
		}, "/work/a1.wt"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newShareFix(t)
			f.add("node", "a1", "completed")
			f.merged(41, "a1", headSHA, mergedPull.MergeCommitSHA)
			f.add("node", "a2", "completed")
			f.merged(42, "a2", headSHA, mergedPull.MergeCommitSHA)
			tc.set(f)
			now := f.at(1)
			f.stage(t, 0)
			got := f.seenFile(t).Hosts["node"].Entries[tc.want]
			if got.Reason != "not-judged" || !got.JudgedAt.IsZero() || !got.FirstSeen.Equal(now) {
				t.Fatalf("entry %+v, want not-judged", got)
			}
		})
	}
}

// A removed checkout has no entry, and its row and summary line are what they
// were before the file.
func TestWorkerSeenRemovedCheckout(t *testing.T) {
	f := newShareFix(t)
	removed := f.add("node", "a1", "completed")
	f.merged(41, "a1", headSHA, mergedPull.MergeCommitSHA)
	kept := f.add("node", "a2", "claimed")
	rows, errs := f.stage(t, 0)
	if len(errs) != 0 {
		t.Fatal(errs)
	}
	want := reapReceipt{Action: "remove-worktree", Repo: testRepo.Name, PR: 41, Host: "node", Worktree: removed,
		Cwd: removed, Branch: "wk/a1", Head: headSHA, Job: "a1", Result: "removed", Source: workerSource}
	if len(rows) != 2 || !reflect.DeepEqual(rows[0], want) {
		t.Fatalf("rows %+v, want first %+v", rows, want)
	}
	wantLine := map[string]any{"action": "worker-worktrees", "repo": testRepo.Name, "host": "node", "apply": true,
		"listed": 3.0, "candidates": 2.0, "removed": 1.0, "kept": map[string]any{"skipped|job-active": 1.0}}
	if got := f.summary(t, "node"); !reflect.DeepEqual(got, wantLine) {
		t.Fatalf("summary %v, want %v", got, wantLine)
	}
	entries := f.seenFile(t).Hosts["node"].Entries
	if _, ok := entries[removed]; ok || len(entries) != 1 || entries[kept].Reason != "job-active:claimed" {
		t.Fatalf("entries %+v, want the kept checkout alone", entries)
	}
}

// Only a durable stage reads or writes the file, a shadow one included.
func TestWorkerSeenDryRunAndShadow(t *testing.T) {
	t.Run("dry run", func(t *testing.T) {
		f := newShareFix(t)
		f.add("node", "a1", "completed")
		f.merged(41, "a1", headSHA, mergedPull.MergeCommitSHA)
		path := f.s.workerSeenPath(testRepo.Name)
		reap := func() {
			if err := f.s.Reap(context.Background(), testRepo, 0, Options{DryRun: true}); err != nil {
				t.Fatal(err)
			}
		}
		reap()
		if _, err := os.Stat(path); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("a dry run wrote the file: %v", err)
		}
		// A read of this file would report it.
		writeCorrupt(t, path)
		reap()
		if b, err := os.ReadFile(path); err != nil || string(b) != "{not json" {
			t.Fatalf("file %q (%v), want it untouched", b, err)
		}
	})
	t.Run("shadow", func(t *testing.T) {
		f := newShareFix(t)
		path := f.add("node", "a1", "completed")
		f.merged(41, "a1", headSHA, mergedPull.MergeCommitSHA)
		f.s.Config.Reap.Act = false
		now := f.at(1)
		if err := f.s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
			t.Fatal(err)
		}
		if got := f.removed(); len(got) != 0 {
			t.Fatalf("shadow removed %v", got)
		}
		want := workerSeenEntry{Branch: "wk/a1", PR: 41, Reason: "would-remove",
			FirstSeen: now, LastSeen: now, JudgedAt: now}
		if got := f.seenFile(t).Hosts["node"].Entries[path]; got != want {
			t.Fatalf("entry %+v, want %+v", got, want)
		}
	})
}

// A seen file that cannot be used is one error and changes nothing else: a
// corrupt one is replaced, one an I/O error keeps from being read stays.
func TestWorkerSeenUnusableFile(t *testing.T) {
	type pass struct {
		f       *shareFix
		rows    []reapReceipt
		errs    []error
		removed []string
		cursor  map[string]string
	}
	// One removal, one kept checkout, and a host whose failed listing keeps
	// its cursor entry.
	run := func(t *testing.T, prepare func(path string)) pass {
		f := newShareFix(t)
		f.add("node", "a1", "completed")
		f.merged(41, "a1", headSHA, mergedPull.MergeCommitSHA)
		f.add("node", "a2", "claimed")
		f.hub.listErr = map[string]string{"/b/project/.git": "worktree_unavailable"}
		f.writeCursor(t, `{"hosts":{"node":"/work/a2.wt","second":"/b/b1.wt"}}`)
		prepare(f.s.workerSeenPath(testRepo.Name))
		f.at(1)
		rows, errs := f.stage(t, 0)
		return pass{f, rows, errs, f.removed(), f.cursorEntries(t)}
	}
	good := run(t, func(string) {})
	if len(good.errs) != 1 || len(good.rows) != 2 || len(good.removed) != 1 || len(good.cursor) != 1 {
		t.Fatalf("good pass: rows %+v, errors %v, removed %v, cursor %v", good.rows, good.errs, good.removed, good.cursor)
	}
	same := func(t *testing.T, got pass) {
		t.Helper()
		if !reflect.DeepEqual(got.rows, good.rows) || !slices.Equal(got.removed, good.removed) || !maps.Equal(got.cursor, good.cursor) {
			t.Fatalf("rows %+v, removed %v, cursor %v differ from a good file's", got.rows, got.removed, got.cursor)
		}
		var seen int
		for _, e := range got.errs {
			if strings.Contains(e.Error(), "worker worktrees: seen file") {
				seen++
			}
		}
		if seen != 1 || len(got.errs) != len(good.errs)+1 {
			t.Fatalf("errors %v, want one for the seen file beside %v", got.errs, good.errs)
		}
	}
	for name, raw := range map[string]string{
		"not JSON":   "{not json",
		"wrong type": `{"hosts":{"gone":{"entries":{}},"node":[]}}`,
		"bad time":   `{"hosts":{"node":{"listed_at":"yesterday"}}}`,
	} {
		t.Run(name, func(t *testing.T) {
			got := run(t, func(path string) {
				if err := os.WriteFile(path, []byte(raw), 0o600); err != nil {
					t.Fatal(err)
				}
			})
			same(t, got)
			fresh := got.f.seenFile(t)
			if want := good.f.seenFile(t); !reflect.DeepEqual(fresh, want) {
				t.Fatalf("file %+v, want a fresh one %+v", fresh, want)
			}
		})
	}
	t.Run("I/O error", func(t *testing.T) {
		// A link to itself cannot be read, and a write would replace it.
		got := run(t, func(path string) {
			if err := os.Symlink(path, path); err != nil {
				t.Fatal(err)
			}
		})
		same(t, got)
		path := got.f.s.workerSeenPath(testRepo.Name)
		if target, err := os.Readlink(path); err != nil || target != path {
			t.Fatalf("the unread file was written: link %q (%v)", target, err)
		}
	})
}

// A write that fails is one error and changes no judgment.
func TestWorkerSeenWriteError(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root writes into a read-only directory")
	}
	f := newShareFix(t)
	want := f.add("node", "a1", "completed")
	f.merged(41, "a1", headSHA, mergedPull.MergeCommitSHA)
	// The stage writes nothing else here: its cursor does not change.
	dir := f.s.state(testRepo.Name)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dir, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Chmod(dir, 0o700) })
	rows, errs := f.stage(t, 0)
	if len(errs) != 1 || !errors.Is(errs[0], fs.ErrPermission) || !strings.Contains(errs[0].Error(), "worker worktrees: seen file") {
		t.Fatalf("errors %v, want the seen file's write", errs)
	}
	if len(rows) != 1 || rows[0].Result != "removed" || !slices.Equal(f.removed(), []string{want}) {
		t.Fatalf("rows %+v, removed %v", rows, f.removed())
	}
}
