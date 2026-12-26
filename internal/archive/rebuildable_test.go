package archive

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/mergewake/internal/reap"
)

// rebuildableLayout lays out one job folder with every case of the
// rebuildable-tree table, so one plan shows all of them.
func rebuildableLayout(t *testing.T, dir string) {
	t.Helper()
	write(t, filepath.Join(dir, "pgdata/base/1"), "page\n")
	write(t, filepath.Join(dir, "a/venv/x.py"), "print(1)\n")
	write(t, filepath.Join(dir, "env/pyvenv.cfg"), "home = /usr/bin\n")
	write(t, filepath.Join(dir, "env/lib/site.py"), "site\n")
	write(t, filepath.Join(dir, "env/lib/__pycache__/m.pyc"), "pyc\n")
	mkLink(t, "/etc/hosts", filepath.Join(dir, "env/bin/python"))
	write(t, filepath.Join(dir, "db/PG_VERSION"), "16\n")
	write(t, filepath.Join(dir, "db/global/1"), "global\n")
	write(t, filepath.Join(dir, "db/base/2"), "base\n")
	write(t, filepath.Join(dir, "half/PG_VERSION"), "16\n")
	write(t, filepath.Join(dir, "node_modules/e/pyvenv.cfg"), "x\n")
	write(t, filepath.Join(dir, ".a.lock"), "")
	write(t, filepath.Join(dir, ".b.count"), "")
	write(t, filepath.Join(dir, ".c.lock"), "1")
	write(t, filepath.Join(dir, "d.lock"), "")
}

// layoutLeftOut is what the default rules leave out of rebuildableLayout.
var layoutLeftOut = []string{
	"a/venv cache files=1",
	"db postgres-data files=3",
	"env python-venv files=3",
	"node_modules cache files=1",
	"pgdata cache files=1",
}

// layoutCopied is what the default rules copy of rebuildableLayout.
var layoutCopied = []string{".c.lock", "d.lock", "half/PG_VERSION"}

func mkLink(t *testing.T, target, p string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, p); err != nil {
		t.Fatal(err)
	}
}

// exclusionLines lists exclusions as "path reason files=N", sorted.
func exclusionLines(list []Exclusion) []string {
	out := make([]string, 0, len(list))
	for _, x := range list {
		out = append(out, fmt.Sprintf("%s %s files=%d", x.Path, x.Reason, x.Files))
	}
	slices.Sort(out)
	return out
}

// checkLines fails unless got and want hold the same lines, in any order.
func checkLines(t *testing.T, what string, got, want []string) {
	t.Helper()
	got, want = slices.Clone(got), slices.Clone(want)
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Fatalf("%s:\n got %q\nwant %q", what, got, want)
	}
}

// plannedJob plans job under dir's name with a and fails the test on error.
func plannedJob(t *testing.T, e env, a *Archiver, job string) *Plan {
	t.Helper()
	p, err := a.Plan(context.Background(), reap.Host{Name: "h1", Jobs: e.jobs}, job)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

// failedDelete archives job with a, keeping the source folder: the manifest is
// published and the delete fails, so the next plan is a resume.
func failedDelete(t *testing.T, e env, a *Archiver, job string) {
	t.Helper()
	p := plannedJob(t, e, a, job)
	e.run.failRm = true
	defer func() { e.run.failRm = false }()
	if _, err := a.Apply(context.Background(), p, time.Now()); err == nil {
		t.Fatal("delete failure not reported")
	}
}

func TestRebuildablePlanLeavesOutTreesAndCountsLockFiles(t *testing.T) {
	e := setup(t)
	dir := filepath.Join(e.jobs, "wk-rebuildable")
	rebuildableLayout(t, dir)
	p := plannedJob(t, e, archiver(e, ""), "wk-rebuildable")
	checkLines(t, "excluded", exclusionLines(p.ExcludedEntries), layoutLeftOut)
	checkLines(t, "move", p.Move, layoutCopied)
	if p.EmptyLockFiles != 2 || p.Files != 3 {
		t.Fatalf("empty lock files=%d files=%d", p.EmptyLockFiles, p.Files)
	}
	if len(p.Skipped) != 0 {
		t.Fatalf("symlink below a detected directory is named: %v", p.Skipped)
	}
}

func TestRebuildableMarkersAtJobRootDetectNothing(t *testing.T) {
	e := setup(t)
	dir := filepath.Join(e.jobs, "wk-root-markers")
	write(t, filepath.Join(dir, "pyvenv.cfg"), "home = /usr/bin\n")
	write(t, filepath.Join(dir, "PG_VERSION"), "16\n")
	write(t, filepath.Join(dir, "global/1"), "global\n")
	p := plannedJob(t, e, archiver(e, ""), "wk-root-markers")
	checkLines(t, "excluded", exclusionLines(p.ExcludedEntries), nil)
	checkLines(t, "move", p.Move, []string{"PG_VERSION", "global/1", "pyvenv.cfg"})
}

func TestRebuildableRulesFollowCachePathsConfig(t *testing.T) {
	cases := []struct {
		name      string
		cache     []string // nil keeps the default list
		keepWhole bool
		excluded  []string
		move      []string
		empty     int
	}{
		{
			name:     "explicit empty list turns the rules off",
			cache:    []string{},
			excluded: []string{"env/bin/python non-regular files=0"},
			move: []string{".a.lock", ".b.count", ".c.lock", "a/venv/x.py", "d.lock", "db/PG_VERSION", "db/base/2",
				"db/global/1", "env/lib/__pycache__/m.pyc", "env/lib/site.py", "env/pyvenv.cfg", "half/PG_VERSION",
				"node_modules/e/pyvenv.cfg", "pgdata/base/1"},
		},
		{
			name:     "explicit list replaces only the names",
			cache:    []string{"node_modules/"},
			excluded: []string{"db postgres-data files=3", "env python-venv files=3", "node_modules cache files=1"},
			move:     []string{".c.lock", "a/venv/x.py", "d.lock", "half/PG_VERSION", "pgdata/base/1"},
			empty:    2,
		},
		{
			name:      "KEEP-WHOLE copies the same as the default",
			keepWhole: true,
			excluded:  layoutLeftOut,
			move:      append([]string{"KEEP-WHOLE"}, layoutCopied...),
			empty:     2,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := setup(t)
			dir := filepath.Join(e.jobs, "wk-rules")
			rebuildableLayout(t, dir)
			a := archiver(e, "")
			if tc.cache != nil {
				a.CachePaths = tc.cache
			}
			if tc.keepWhole {
				write(t, filepath.Join(dir, "KEEP-WHOLE"), "")
				a.OmitMedia = true
			}
			p := plannedJob(t, e, a, "wk-rules")
			checkLines(t, "excluded", exclusionLines(p.ExcludedEntries), tc.excluded)
			checkLines(t, "move", p.Move, tc.move)
			if p.EmptyLockFiles != tc.empty {
				t.Fatalf("empty lock files=%d, want %d", p.EmptyLockFiles, tc.empty)
			}
		})
	}
}

// A job with none of the new markers keeps the plan, manifest and hk document
// it had before: no empty_lock_files field and no new line.
func TestRebuildablePlainJobRecordHasNoNewFields(t *testing.T) {
	e := setup(t)
	dir := filepath.Join(e.jobs, "wk-plain")
	write(t, filepath.Join(dir, "brief.md"), "# brief\n")
	write(t, filepath.Join(dir, "report.md"), "# report\n")
	write(t, filepath.Join(dir, "node_modules/pkg/index.js"), "cache\n")
	a := archiver(e, "")
	p := plannedJob(t, e, a, "wk-plain")
	planJSON, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(planJSON), "empty_lock_files") {
		t.Fatalf("plan names empty_lock_files: %s", planJSON)
	}
	if _, err := a.Apply(context.Background(), p, time.Now()); err != nil {
		t.Fatal(err)
	}
	manifestJSON, err := os.ReadFile(filepath.Join(p.Dest, "manifest.json"))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(manifestJSON), "empty_lock_files") {
		t.Fatalf("manifest names empty_lock_files: %s", manifestJSON)
	}
	doc := e.hk.Documents()["archive/no-task/h1-wk-plain"].Body
	if strings.Contains(doc, "empty_lock_files") || !strings.Contains(doc, "- node_modules cache files=1") {
		t.Fatalf("hk document:\n%s", doc)
	}
}

func TestRebuildableApplyKeepsLeftOutFilesOffDriveAndRecordsCount(t *testing.T) {
	e := setup(t)
	dir := filepath.Join(e.jobs, "wk-apply")
	rebuildableLayout(t, dir)
	a := archiver(e, "")
	p := plannedJob(t, e, a, "wk-apply")
	if _, err := a.Apply(context.Background(), p, time.Now()); err != nil {
		t.Fatal(err)
	}
	for _, rel := range []string{"env", "db", "pgdata", "a", "node_modules", ".a.lock", ".b.count"} {
		if _, err := os.Stat(filepath.Join(p.Dest, rel)); !os.IsNotExist(err) {
			t.Fatalf("left-out %s reached Drive: %v", rel, err)
		}
	}
	for _, rel := range layoutCopied {
		if _, err := os.Stat(filepath.Join(p.Dest, rel)); err != nil {
			t.Fatalf("copied %s missing: %v", rel, err)
		}
	}
	raw, err := os.ReadFile(filepath.Join(p.Dest, "manifest.json"))
	if err != nil {
		t.Fatal(err)
	}
	var m manifest
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatal(err)
	}
	if m.EmptyLockFiles != 2 || len(m.Files) != 3 {
		t.Fatalf("manifest empty_lock_files=%d files=%d", m.EmptyLockFiles, len(m.Files))
	}
	checkLines(t, "manifest excluded", exclusionLines(m.ExcludedEntries), layoutLeftOut)
	doc := e.hk.Documents()["archive/no-task/h1-wk-apply"].Body
	for _, want := range []string{"empty_lock_files: 2\n", "- env python-venv files=3\n"} {
		if !strings.Contains(doc, want) {
			t.Fatalf("hk document lacks %q:\n%s", want, doc)
		}
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatalf("source kept after archive: %v", err)
	}
}

func TestRebuildableFileAddedBelowDetectedDirKeepsFolder(t *testing.T) {
	e := setup(t)
	dir := filepath.Join(e.jobs, "wk-added")
	rebuildableLayout(t, dir)
	a := archiver(e, "")
	p := plannedJob(t, e, a, "wk-added")
	a.BeforeRemove = func(context.Context) error {
		write(t, filepath.Join(dir, "env/lib/extra.py"), "added after the plan\n")
		return nil
	}
	if _, err := a.Apply(context.Background(), p, time.Now()); err == nil || err.Error() != "skipped: job-changed" {
		t.Fatalf("apply: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "env/lib/extra.py")); err != nil {
		t.Fatalf("source folder not kept: %v", err)
	}
}

// An archive finished without the rules (cache_paths: []) resumes to its delete
// under the defaults: its files are compared as copied files.
func TestRebuildableResumeOfArchiveWithoutRulesCompareAsCopied(t *testing.T) {
	e := setup(t)
	dir := filepath.Join(e.jobs, "wk-old")
	rebuildableLayout(t, dir)
	old := archiver(e, "")
	old.CachePaths = []string{}
	failedDelete(t, e, old, "wk-old")
	a := archiver(e, "")
	p := plannedJob(t, e, a, "wk-old")
	if !p.Resume {
		t.Fatal("resume not planned")
	}
	// Same size, other content: the file is copied, so its sha256 keeps the folder.
	write(t, filepath.Join(dir, "env/lib/site.py"), "SITE\n")
	if _, err := a.Apply(context.Background(), p, time.Now()); err == nil || err.Error() != "skipped: drive-dir-exists" {
		t.Fatalf("changed copied file: %v", err)
	}
	if _, err := os.Stat(dir); err != nil {
		t.Fatalf("folder not kept: %v", err)
	}
	write(t, filepath.Join(dir, "env/lib/site.py"), "site\n")
	p = plannedJob(t, e, a, "wk-old")
	if _, err := a.Apply(context.Background(), p, time.Now()); err != nil {
		t.Fatalf("resume: %v", err)
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatal("job dir kept after resume")
	}
}

// A lock file that appears after an archive without the lock rule (no
// empty_lock_files recorded) is a copied file the manifest does not list.
func TestRebuildableResumeWithoutLockCountKeepsNewLockFile(t *testing.T) {
	e := setup(t)
	dir := filepath.Join(e.jobs, "wk-nocount")
	rebuildableLayout(t, dir)
	old := archiver(e, "")
	old.CachePaths = []string{}
	failedDelete(t, e, old, "wk-nocount")
	write(t, filepath.Join(dir, ".z.lock"), "")
	if _, err := archiver(e, "").Plan(context.Background(), reap.Host{Name: "h1", Jobs: e.jobs}, "wk-nocount"); err == nil || err.Error() != "skipped: drive-dir-exists" {
		t.Fatalf("plan: %v", err)
	}
}

func TestRebuildableResumeKeepsRecordedDirectoriesOnly(t *testing.T) {
	e := setup(t)
	dir := filepath.Join(e.jobs, "wk-venv")
	rebuildableLayout(t, dir)
	a := archiver(e, "")
	failedDelete(t, e, a, "wk-venv")
	p := plannedJob(t, e, a, "wk-venv")
	if !p.Resume {
		t.Fatal("resume not planned")
	}
	if _, err := a.Apply(context.Background(), p, time.Now()); err != nil {
		t.Fatalf("resume: %v", err)
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatal("job dir kept after resume")
	}
}

func TestRebuildableResumeRejectsNewDetectedDirectory(t *testing.T) {
	e := setup(t)
	dir := filepath.Join(e.jobs, "wk-newenv")
	rebuildableLayout(t, dir)
	a := archiver(e, "")
	failedDelete(t, e, a, "wk-newenv")
	write(t, filepath.Join(dir, "newenv/pyvenv.cfg"), "home = /usr/bin\n")
	if _, err := a.Plan(context.Background(), reap.Host{Name: "h1", Jobs: e.jobs}, "wk-newenv"); err == nil || err.Error() != "skipped: drive-dir-exists" {
		t.Fatalf("plan: %v", err)
	}
}

func TestRebuildableResumeRejectsChangedLockCount(t *testing.T) {
	e := setup(t)
	dir := filepath.Join(e.jobs, "wk-count")
	rebuildableLayout(t, dir)
	a := archiver(e, "")
	failedDelete(t, e, a, "wk-count")
	write(t, filepath.Join(dir, ".e.lock"), "")
	if _, err := a.Plan(context.Background(), reap.Host{Name: "h1", Jobs: e.jobs}, "wk-count"); err == nil || err.Error() != "skipped: drive-dir-exists" {
		t.Fatalf("plan: %v", err)
	}
}

func TestRebuildableOverlapRules(t *testing.T) {
	e := setup(t)
	dir := filepath.Join(e.jobs, "wk-overlap")
	// A detected directory that is also a cache root is reported as cache.
	write(t, filepath.Join(dir, ".venv/pyvenv.cfg"), "home = /usr/bin\n")
	// A cache directory inside a detected one counts for the detected one.
	write(t, filepath.Join(dir, "env2/pyvenv.cfg"), "home = /usr/bin\n")
	write(t, filepath.Join(dir, "env2/venv/x.py"), "print(1)\n")
	// A detected directory inside a nested checkout gets no entry of its own.
	pushedCheckout(t, filepath.Join(dir, "repo"))
	write(t, filepath.Join(dir, "repo/pyvenv.cfg"), "home = /usr/bin\n")
	p := plannedJob(t, e, archiver(e, ""), "wk-overlap")
	lines := exclusionLines(p.ExcludedEntries)
	for _, want := range []string{".venv cache files=1", "env2 python-venv files=2"} {
		if !slices.Contains(lines, want) {
			t.Fatalf("missing %q in %q", want, lines)
		}
	}
	for _, line := range lines {
		if strings.HasPrefix(line, "env2/venv ") || strings.HasPrefix(line, "repo ") && !strings.Contains(line, "git-tracked") {
			t.Fatalf("unexpected entry %q in %q", line, lines)
		}
	}
}

// A regular file named like a cache directory is not a cache directory: it is
// copied to Drive, and only a directory below the name is left out.
func TestRebuildableRegularFilesNamedAsCacheRootsAreCopied(t *testing.T) {
	e := setup(t)
	dir := filepath.Join(e.jobs, "wk-named-files")
	write(t, filepath.Join(dir, "pgdata"), "a note named pgdata\n")
	write(t, filepath.Join(dir, "scripts/venv"), "a script named venv\n")
	a := archiver(e, "")
	p := plannedJob(t, e, a, "wk-named-files")
	checkLines(t, "move", p.Move, []string{"pgdata", "scripts/venv"})
	checkLines(t, "excluded", exclusionLines(p.ExcludedEntries), nil)
	if _, err := a.Apply(context.Background(), p, time.Now()); err != nil {
		t.Fatal(err)
	}
	for _, rel := range []string{"pgdata", "scripts/venv"} {
		if _, err := os.Stat(filepath.Join(p.Dest, rel)); err != nil {
			t.Fatalf("%s did not reach Drive: %v", rel, err)
		}
	}
}

// A recorded detected directory is trusted only while its marker is still
// there: a retry after the marker was swapped for another file keeps the folder.
func TestRebuildableRetryRechecksRecordedMarker(t *testing.T) {
	e := setup(t)
	dir := filepath.Join(e.jobs, "wk-marker-swap")
	rebuildableLayout(t, dir)
	a := archiver(e, "")
	failedDelete(t, e, a, "wk-marker-swap")
	if err := os.Rename(filepath.Join(dir, "env/pyvenv.cfg"), filepath.Join(dir, "env/report.md")); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Plan(context.Background(), reap.Host{Name: "h1", Jobs: e.jobs}, "wk-marker-swap"); err == nil || err.Error() != "skipped: drive-dir-exists" {
		t.Fatalf("plan: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "env/report.md")); err != nil {
		t.Fatalf("unarchived file removed: %v", err)
	}
}

// A file the manifest copied under a no-rules archive, and that the defaults
// now leave out as a cache file (nested under env/), is still compared with its
// manifest sha256 before the delete.
func TestRebuildableResumeComparesCopiedCacheNamedFiles(t *testing.T) {
	e := setup(t)
	dir := filepath.Join(e.jobs, "wk-copied-cache")
	rebuildableLayout(t, dir)
	old := archiver(e, "")
	old.CachePaths = []string{}
	failedDelete(t, e, old, "wk-copied-cache")
	write(t, filepath.Join(dir, "env/lib/__pycache__/m.pyc"), "PYC\n") // same size, other content
	a := archiver(e, "")
	p := plannedJob(t, e, a, "wk-copied-cache")
	if !p.Resume {
		t.Fatal("resume not planned")
	}
	if _, err := a.Apply(context.Background(), p, time.Now()); err == nil || err.Error() != "skipped: drive-dir-exists" {
		t.Fatalf("changed copied cache-named file: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "env/lib/__pycache__/m.pyc")); err != nil {
		t.Fatalf("folder not kept: %v", err)
	}
}

// A kept copy changed between the resume's check and the delete, with the same
// size and mtime, is caught by the content comparison before the delete.
func TestRebuildableResumeRechecksCopiedCacheNamedFilesBeforeDelete(t *testing.T) {
	e := setup(t)
	dir := filepath.Join(e.jobs, "wk-recheck")
	rebuildableLayout(t, dir)
	old := archiver(e, "")
	old.CachePaths = []string{}
	failedDelete(t, e, old, "wk-recheck")
	a := archiver(e, "")
	p := plannedJob(t, e, a, "wk-recheck")
	pyc := filepath.Join(dir, "env/lib/__pycache__/m.pyc")
	info, err := os.Stat(pyc)
	if err != nil {
		t.Fatal(err)
	}
	a.BeforeRemove = func(context.Context) error {
		write(t, pyc, "PYC\n") // same size as "pyc\n"
		return os.Chtimes(pyc, info.ModTime(), info.ModTime())
	}
	if _, err := a.Apply(context.Background(), p, time.Now()); err == nil || err.Error() != "skipped: job-changed" {
		t.Fatalf("apply: %v", err)
	}
	if _, err := os.Stat(pyc); err != nil {
		t.Fatalf("folder not kept: %v", err)
	}
}
