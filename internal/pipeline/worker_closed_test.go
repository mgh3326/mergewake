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
	"testing/synctest"
	"time"

	"github.com/mgh3326/mergewake/internal/fsutil"
	"github.com/mgh3326/mergewake/internal/github"
)

// updated sets p's updated_at, which is what puts it in an incremental read.
func updated(p *github.Pull, at time.Time) { p.UpdatedAt = at.UTC().Format(time.RFC3339) }

// closedFile is the stored record's bytes.
func (f *shareFix) closedFile(t *testing.T) []byte {
	t.Helper()
	b, err := os.ReadFile(f.s.workerClosedPath(testRepo.Name))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func (f *shareFix) closedRecord(t *testing.T) workerClosedRecord {
	t.Helper()
	var v workerClosedRecord
	if err := json.Unmarshal(f.closedFile(t), &v); err != nil {
		t.Fatal(err)
	}
	return v
}

func (f *shareFix) writeClosed(t *testing.T, v workerClosedRecord) {
	t.Helper()
	if err := f.s.saveWorkerClosed(testRepo.Name, v); err != nil {
		t.Fatal(err)
	}
}

// closedLine is the last worker-closed-pulls line printed, nil when none.
func (f *shareFix) closedLine(t *testing.T) map[string]any {
	t.Helper()
	var found map[string]any
	for _, line := range strings.Split(f.out.String(), "\n") {
		var v map[string]any
		if json.Unmarshal([]byte(line), &v) == nil && v["action"] == "worker-closed-pulls" {
			found = v
		}
	}
	return found
}

// Only repo's own worker branches are kept, one PR each: the highest number,
// merged or not, and the latest read of one number.
func TestWorkerClosedMerge(t *testing.T) {
	pr := func(number int, branch, title string) github.Pull {
		p := workerPR(number, false, "")
		p.Head.Ref, p.Title = branch, title
		return p
	}
	fork := pr(90, "wk/fork", "")
	fork.Head.Repo.FullName = "other/project"
	kept := map[string]github.Pull{"wk/a": pr(5, "wk/a", "old"), "wk/b": pr(6, "wk/b", "old")}
	before := maps.Clone(kept)
	got := mergeWorkerClosed(kept, "example/project", []github.Pull{
		pr(4, "wk/a", "older PR updated later"), pr(6, "wk/b", "new"),
		pr(8, "wk/c", "newest"), pr(7, "wk/c", "older"), pr(91, "feat/x", ""), fork,
	})
	want := map[string]github.Pull{"wk/a": pr(5, "wk/a", "old"), "wk/b": pr(6, "wk/b", "new"), "wk/c": pr(8, "wk/c", "newest")}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("kept %+v, want %+v", got, want)
	}
	if !reflect.DeepEqual(kept, before) {
		t.Fatalf("the merge changed its input: %+v", kept)
	}
}

// What changed between two passes gets the verdict a full read gives it.
func TestWorkerClosedChangesBetweenPasses(t *testing.T) {
	for _, tc := range []struct {
		name string
		// first sets up the first pass, then changes what the second sees,
		// at being a time between them.
		first func(f *shareFix)
		then  func(f *shareFix, at time.Time)
		// before and after are the verdicts of the two passes.
		before, after string
		removed       bool
	}{
		{
			name: "a newer closed-unmerged PR after a merged one decides",
			first: func(f *shareFix) {
				updated(f.closedPR(41, "a1", "m41"), f.at(0))
				f.notGreen("m41")
			},
			then: func(f *shareFix, at time.Time) {
				f.gh.notAncestor = nil
				updated(f.closedPR(42, "a1", ""), at)
			},
			before: "skipped|watch-pending|41", after: "skipped|job-active:claimed|42",
		},
		{
			name:  "a PR merged since the last pass is judged as merged",
			first: func(*shareFix) {},
			then: func(f *shareFix, at time.Time) {
				updated(f.closedPR(43, "a1", mergedPull.MergeCommitSHA), at)
			},
			before: "skipped|job-active:claimed|0", after: "removed||43", removed: true,
		},
		{
			name: "a PR read again replaces the stored one",
			first: func(f *shareFix) {
				updated(f.closedPR(44, "a1", ""), f.at(0))
			},
			then: func(f *shareFix, at time.Time) {
				f.gh.closed = nil
				updated(f.closedPR(44, "a1", mergedPull.MergeCommitSHA), at)
			},
			before: "skipped|job-active:claimed|44", after: "removed||44", removed: true,
		},
		{
			name: "a stored merged PR with an open PR now",
			first: func(f *shareFix) {
				updated(f.closedPR(41, "a1", "m41"), f.at(0))
				f.notGreen("m41")
			},
			then: func(f *shareFix, _ time.Time) {
				f.gh.notAncestor = nil
				p := workerPR(45, false, "")
				p.State, p.Head.Ref = "open", "wk/a1"
				f.gh.open = []github.Pull{p}
			},
			before: "skipped|watch-pending|41", after: "skipped|open-pr|41",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			run := func(t *testing.T, incremental bool) {
				f := newShareFix(t)
				var g *sinceGH
				if incremental {
					g = f.incremental()
				}
				path := f.add("node", "a1", "claimed")
				tc.first(f)
				f.at(1)
				if got := f.verdicts(t, true)[path]; got != tc.before {
					t.Fatalf("first pass %q, want %q", got, tc.before)
				}
				tc.then(f, f.at(1).Add(30*time.Minute))
				f.at(2)
				if got := f.verdicts(t, true)[path]; got != tc.after {
					t.Fatalf("second pass %q, want %q", got, tc.after)
				}
				var want []string
				if tc.removed {
					want = []string{path}
				}
				if got := f.removed(); !slices.Equal(got, want) {
					t.Fatalf("removed %v, want %v", got, want)
				}
				if incremental && (f.gh.closedCalls != 1 || len(g.sinces) != 1) {
					t.Fatalf("%d full and %d incremental reads, want one of each", f.gh.closedCalls, len(g.sinces))
				}
				if !incremental && f.gh.closedCalls != 2 {
					t.Fatalf("%d full reads, want one a pass", f.gh.closedCalls)
				}
			}
			t.Run("incremental", func(t *testing.T) { run(t, true) })
			t.Run("full read", func(t *testing.T) { run(t, false) })
		})
	}
}

// When the record cannot be read on from, the pass reads the whole list.
func TestWorkerClosedFullOrIncremental(t *testing.T) {
	now := seenNow(1).UTC()
	stored := workerPR(7, false, "")
	stored.Head.Ref = "wk/gone"
	record := func(full, synced time.Time) *workerClosedRecord {
		return &workerClosedRecord{Version: workerClosedVersion, FullAt: full, SyncedAt: synced,
			Branches: map[string]github.Pull{"wk/gone": stored}}
	}
	other := record(now.Add(-time.Hour), now.Add(-time.Hour))
	other.Version = workerClosedVersion + 1
	for _, tc := range []struct {
		name      string
		file      *workerClosedRecord
		raw       string
		truncated bool
		full      bool
		incr      int
		errs      int
	}{
		{name: "no file", full: true},
		{name: "undecodable file", raw: "{not json", full: true, errs: 1},
		{name: "wrong type", raw: `{"version":1,"branches":[]}`, full: true, errs: 1},
		{name: "other version", file: other, full: true},
		{name: "full_at 23h59m old", file: record(now.Add(-23*time.Hour-59*time.Minute), now.Add(-time.Hour)), incr: 1},
		{name: "full_at 24h old", file: record(now.Add(-24*time.Hour), now.Add(-time.Hour)), full: true},
		{name: "full_at in the future", file: record(now.Add(time.Second), now.Add(-time.Hour)), full: true},
		{name: "synced_at in the future", file: record(now.Add(-time.Hour), now.Add(time.Second)), full: true},
		{name: "page limit hit", file: record(now.Add(-time.Hour), now.Add(-time.Hour)), truncated: true, full: true, incr: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newShareFix(t)
			g := f.incremental()
			f.add("node", "a1", "claimed")
			f.closedPR(41, "a1", "")
			if tc.truncated {
				g.reply = func(context.Context) ([]github.Pull, error) {
					return make([]github.Pull, 1000), github.ErrClosedListingTruncated
				}
			}
			if tc.file != nil {
				f.writeClosed(t, *tc.file)
			}
			if tc.raw != "" {
				writeClosedRaw(t, f, tc.raw)
			}
			f.at(1)
			rows, errs := f.stage(t, 0)
			if len(errs) != tc.errs || len(rows) != 1 {
				t.Fatalf("rows %+v, errors %v, want one row and %d errors", rows, errs, tc.errs)
			}
			for _, e := range errs {
				if !strings.Contains(e.Error(), "worker worktrees: closed PR file") {
					t.Fatalf("error %v, want the closed PR file's", e)
				}
			}
			fulls := 0
			if tc.full {
				fulls = 1
			}
			if f.gh.closedCalls != fulls || len(g.sinces) != tc.incr {
				t.Fatalf("%d full and %d incremental reads, want %d and %d", f.gh.closedCalls, len(g.sinces), fulls, tc.incr)
			}
			got := f.closedRecord(t)
			mode, read, branches := "full", float64(1), []string{"wk/a1"}
			fullAt := now
			if !tc.full {
				// The fixture's PR has no updated_at: nothing changed.
				mode, read, branches = "incremental", 0, []string{"wk/gone"}
				fullAt = tc.file.FullAt
			}
			if tc.incr == 1 {
				if want := tc.file.SyncedAt.Add(-10 * time.Minute); !g.sinces[0].Equal(want) {
					t.Fatalf("since %s, want %s", g.sinces[0], want)
				}
			}
			if got.Version != workerClosedVersion || !got.FullAt.Equal(fullAt) || !got.SyncedAt.Equal(now) ||
				!slices.Equal(slices.Sorted(maps.Keys(got.Branches)), branches) {
				t.Fatalf("record %+v, want full_at %s, synced_at %s and branches %v", got, fullAt, now, branches)
			}
			line := f.closedLine(t)
			if line["repo"] != testRepo.Name || line["mode"] != mode || line["read"] != read || line["kept"] != float64(1) || line["ms"] == nil {
				t.Fatalf("line %v, want mode %s, read %v, kept 1", line, mode, read)
			}
		})
	}
}

func writeClosedRaw(t *testing.T, f *shareFix, raw string) {
	t.Helper()
	if err := os.MkdirAll(f.s.state(testRepo.Name), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(f.s.workerClosedPath(testRepo.Name), []byte(raw), 0o600); err != nil {
		t.Fatal(err)
	}
}

// A read that fails or is cut leaves the record as it was and judges nothing on
// it: the next pass reads from the same place.
func TestWorkerClosedFailedReadKeepsRecord(t *testing.T) {
	down := errors.New("page two down")
	for _, tc := range []struct {
		name   string
		budget time.Duration
		// full ages the record, so the failing read is the full one.
		full bool
		want error
	}{
		{name: "the incremental read fails after its first page", want: down},
		{name: "the budget cuts the incremental read after its first page", budget: 5 * time.Second, want: ErrReapRepoBudget},
		{name: "the full read fails", full: true, want: down},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				useInProcessHub(t)
				f := newShareFix(t)
				g := f.incremental()
				path := f.add("node", "a1", "claimed")
				updated(f.closedPR(41, "a1", ""), f.at(0))
				f.at(1)
				if got := f.verdicts(t, true)[path]; got != "skipped|job-active:claimed|41" {
					t.Fatalf("first pass %q", got)
				}
				before := f.closedFile(t)
				synced := f.closedRecord(t).SyncedAt
				// The page that arrives holds a PR that would change the verdict.
				page := workerPR(42, true, mergedPull.MergeCommitSHA)
				page.Head.Ref = "wk/a1"
				g.reply = func(ctx context.Context) ([]github.Pull, error) {
					if tc.budget > 0 {
						<-ctx.Done()
						return []github.Pull{page}, ctx.Err()
					}
					return []github.Pull{page}, down
				}
				now := f.at(2)
				if tc.full {
					now = f.at(30)
					f.gh.closedErr = map[string]error{testRepo.Name: down}
				}
				reads, opens := len(g.sinces), f.gh.openCalls
				rows, errs := f.stage(t, tc.budget)
				if len(rows) != 0 || len(f.removed()) != 0 {
					t.Fatalf("judged on a failed read: rows %+v, removed %v", rows, f.removed())
				}
				// A cut ends the stage, so the hosts after it report it too.
				if len(errs) == 0 || !errors.Is(errs[0], tc.want) || !strings.Contains(errs[0].Error(), "closed PR listing") ||
					tc.budget == 0 && len(errs) != 1 {
					t.Fatalf("errors %v, want the closed PR listing's %v", errs, tc.want)
				}
				if got := f.closedFile(t); string(got) != string(before) {
					t.Fatalf("record changed:\n%s\nwas:\n%s", got, before)
				}
				if f.gh.openCalls != opens {
					t.Fatalf("open PRs read after a failed closed read")
				}
				if line := f.closedLine(t); line["kept"] != float64(1) {
					t.Fatalf("line %v, want the record's one entry kept", line)
				}
				if tc.full {
					if len(g.sinces) != reads {
						t.Fatalf("a failed full read went on incrementally: %v", g.sinces)
					}
					return
				}
				g.reply = nil
				if now.After(synced.Add(24 * time.Hour)) {
					t.Fatal("the next pass must be incremental")
				}
				f.stage(t, 0)
				if want := synced.Add(-10 * time.Minute); len(g.sinces) != reads+2 || !g.sinces[reads+1].Equal(want) {
					t.Fatalf("reads %v, want the next pass from %s", g.sinces, want)
				}
			})
		})
	}
}

// The record's times are those before the first request, so what changes while
// a read runs is read again.
func TestWorkerClosedSyncedAtIsBeforeTheRead(t *testing.T) {
	start := seenNow(1).UTC()
	setup := func(t *testing.T) (*shareFix, *sinceGH, *time.Time) {
		f := newShareFix(t)
		g := f.incremental()
		f.add("node", "a1", "claimed")
		clock := start
		f.s.Now = func() time.Time { return clock }
		g.onFull = func() { clock = clock.Add(time.Hour) }
		return f, g, &clock
	}
	stage := func(t *testing.T, f *shareFix) {
		t.Helper()
		if _, errs := f.stage(t, 0); len(errs) != 0 {
			t.Fatal(errs)
		}
	}
	want := func(t *testing.T, f *shareFix, full, synced time.Time) {
		t.Helper()
		if got := f.closedRecord(t); !got.FullAt.Equal(full) || !got.SyncedAt.Equal(synced) {
			t.Fatalf("full_at %s, synced_at %s, want %s and %s", got.FullAt, got.SyncedAt, full, synced)
		}
	}
	t.Run("full then incremental", func(t *testing.T) {
		f, g, clock := setup(t)
		stage(t, f)
		want(t, f, start, start)
		at := *clock
		g.reply = func(context.Context) ([]github.Pull, error) {
			*clock = clock.Add(time.Hour)
			return nil, nil
		}
		stage(t, f)
		want(t, f, start, at)
	})
	t.Run("page limit", func(t *testing.T) {
		f, g, clock := setup(t)
		stage(t, f)
		g.reply = func(context.Context) ([]github.Pull, error) {
			*clock = clock.Add(time.Minute)
			return nil, github.ErrClosedListingTruncated
		}
		at := clock.Add(time.Minute)
		stage(t, f)
		want(t, f, at, at)
	})
}

// Only a durable stage with the incremental read uses the file, and a file that
// cannot be read or written stops no judgment.
func TestWorkerClosedFileUse(t *testing.T) {
	setup := func(t *testing.T) (*shareFix, *sinceGH) {
		f := newShareFix(t)
		g := f.incremental()
		f.add("node", "a1", "claimed")
		f.closedPR(41, "a1", "")
		f.at(1)
		return f, g
	}
	judged := func(t *testing.T, rows []reapReceipt) {
		t.Helper()
		if len(rows) != 1 || rows[0].Reason != "job-active:claimed" || rows[0].PR != 41 {
			t.Fatalf("rows %+v, want the kept PR 41", rows)
		}
	}
	// A link to itself cannot be read, and a write would replace it.
	loop := func(t *testing.T, f *shareFix) func() {
		path := f.s.workerClosedPath(testRepo.Name)
		if err := os.MkdirAll(f.s.state(testRepo.Name), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(path, path); err != nil {
			t.Fatal(err)
		}
		return func() {
			t.Helper()
			if target, err := os.Readlink(path); err != nil || target != path {
				t.Fatalf("the unread file was written: link %q (%v)", target, err)
			}
		}
	}
	dryRun := func(t *testing.T, f *shareFix) {
		t.Helper()
		rows, errs := f.run(context.Background(), f.scan(t), false)
		if len(errs) != 0 {
			t.Fatal(errs)
		}
		judged(t, rows)
	}
	t.Run("dry run writes no file", func(t *testing.T) {
		f, g := setup(t)
		dryRun(t, f)
		if _, err := os.Stat(f.s.workerClosedPath(testRepo.Name)); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("a dry run wrote the file: %v", err)
		}
		if f.gh.closedCalls != 1 || len(g.sinces) != 0 || f.closedLine(t) != nil {
			t.Fatalf("%d full and %d incremental reads, line %v", f.gh.closedCalls, len(g.sinces), f.closedLine(t))
		}
	})
	t.Run("dry run reads no file", func(t *testing.T) {
		f, g := setup(t)
		// A read of this file would report it.
		untouched := loop(t, f)
		dryRun(t, f)
		untouched()
		if f.gh.closedCalls != 1 || len(g.sinces) != 0 {
			t.Fatalf("%d full and %d incremental reads", f.gh.closedCalls, len(g.sinces))
		}
	})
	t.Run("a client without the incremental read", func(t *testing.T) {
		f, _ := setup(t)
		f.s.GH = f.gh
		for pass := range 2 {
			// An hour apart, the kept job is due again.
			f.at(1 + pass)
			rows, errs := f.stage(t, 0)
			if len(errs) != 0 {
				t.Fatal(errs)
			}
			judged(t, rows)
		}
		if _, err := os.Stat(f.s.workerClosedPath(testRepo.Name)); !errors.Is(err, fs.ErrNotExist) || f.gh.closedCalls != 2 {
			t.Fatalf("file %v, %d full reads", err, f.gh.closedCalls)
		}
	})
	t.Run("I/O error on the read", func(t *testing.T) {
		f, g := setup(t)
		untouched := loop(t, f)
		rows, errs := f.stage(t, 0)
		judged(t, rows)
		if len(errs) != 1 || !strings.Contains(errs[0].Error(), "worker worktrees: closed PR file") {
			t.Fatalf("errors %v, want one for the file", errs)
		}
		untouched()
		if f.gh.closedCalls != 1 || len(g.sinces) != 0 {
			t.Fatalf("%d full and %d incremental reads", f.gh.closedCalls, len(g.sinces))
		}
	})
	t.Run("failed write", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("root writes into a read-only directory")
		}
		f, g := setup(t)
		if rows, errs := f.stage(t, 0); len(errs) != 0 {
			t.Fatal(rows, errs)
		}
		before := f.closedFile(t)
		dir := f.s.state(testRepo.Name)
		if err := os.Chmod(dir, 0o500); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { os.Chmod(dir, 0o700) })
		f.at(2)
		rows, errs := f.stage(t, 0)
		judged(t, rows)
		var seen int
		for _, e := range errs {
			if errors.Is(e, fs.ErrPermission) && strings.Contains(e.Error(), "worker worktrees: closed PR file") {
				seen++
			}
		}
		// The seen file's write fails too; it is not this file's report.
		if seen != 1 {
			t.Fatalf("errors %v, want one for the closed PR file", errs)
		}
		if len(g.sinces) != 1 || string(f.closedFile(t)) != string(before) {
			t.Fatalf("incremental reads %v, or the file changed", g.sinces)
		}
	})
}

// Every field of a PR comes back from the file.
func TestWorkerClosedRecordKeepsEveryField(t *testing.T) {
	at, mergeable := "2026-12-26T00:00:00Z", true
	p := workerPR(41, true, "m41")
	p.Labels = []github.PullLabel{{Name: "l"}}
	p.CreatedAt, p.UpdatedAt, p.ClosedAt, p.MergedAt = at, at, &at, &at
	p.HTMLURL, p.Draft, p.Title, p.MergeableState = "u", true, "t", "clean"
	p.User = github.PullUser{Login: "a", Type: "User"}
	p.ChangedFiles, p.Additions, p.Deletions, p.Mergeable = 1, 2, 3, &mergeable
	p.Base.SHA, p.Base.Repo.FullName = "base", "example/project"
	for v, i := reflect.ValueOf(p), 0; i < v.NumField(); i++ {
		if v.Field(i).IsZero() {
			t.Fatalf("set %s: a zero field proves nothing", v.Type().Field(i).Name)
		}
	}
	s := &Service{Config: repoConfig(t.TempDir())}
	if err := s.saveWorkerClosed(testRepo.Name, workerClosedRecord{Branches: map[string]github.Pull{p.Head.Ref: p}}); err != nil {
		t.Fatal(err)
	}
	var got workerClosedRecord
	if _, err := fsutil.ReadJSON(s.workerClosedPath(testRepo.Name), &got); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got.Branches[p.Head.Ref], p) {
		t.Fatalf("read %+v, want %+v", got.Branches[p.Head.Ref], p)
	}
}

// A stored PR gets a candidate the same receipt as a fresh one.
func TestWorkerClosedStoredPRGivesTheSameReceipts(t *testing.T) {
	run := func(t *testing.T, stored bool) []reapReceipt {
		f := newShareFix(t)
		f.add("node", "a1", "claimed")
		f.closedPR(41, "a1", mergedPull.MergeCommitSHA)
		f.add("node", "a2", "claimed")
		f.closedPR(42, "a2", "m42")
		f.notGreen("m42")
		f.add("node", "a3", "claimed")
		f.closedPR(43, "a3", mergedPull.MergeCommitSHA).Head.SHA = "elsewhere"
		f.gh.notAncestor[[2]string{headSHA, "elsewhere"}] = true
		f.gh.notAncestor[[2]string{headSHA, "main"}] = true
		f.add("node", "a4", "completed")
		f.closedPR(44, "a4", "").Body = "Mergewake-Task: 9\n"
		f.sink.jobs["9"] = "old"
		now := f.at(1)
		if stored {
			g := f.incremental()
			f.writeClosed(t, workerClosedRecord{Version: workerClosedVersion, FullAt: now, SyncedAt: now,
				Branches: mergeWorkerClosed(nil, testRepo.Name, f.gh.closed)})
			// Nothing is left to read: the file is all there is.
			f.gh.closed = nil
			defer func() {
				if f.gh.closedCalls != 0 || len(g.sinces) != 1 {
					t.Fatalf("%d full and %d incremental reads", f.gh.closedCalls, len(g.sinces))
				}
			}()
		}
		rows, errs := f.stage(t, 0)
		if len(errs) != 0 {
			t.Fatal(errs)
		}
		return rows
	}
	fresh, stored := run(t, false), run(t, true)
	var reasons []string
	for _, r := range fresh {
		reasons = append(reasons, r.Result+" "+r.Reason)
	}
	if want := []string{"removed ", "skipped watch-pending", "skipped unpushed", "skipped job-conflict"}; !slices.Equal(reasons, want) {
		t.Fatalf("fresh PRs: %v, want %v", reasons, want)
	}
	if !reflect.DeepEqual(stored, fresh) {
		t.Fatalf("stored PRs %+v, want the fresh ones' %+v", stored, fresh)
	}
}
