package pipeline

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/mergewake/internal/integrations"
)

func packedFixture(t *testing.T) archiveFixture {
	t.Helper()
	f := newArchiveFixture(t, noAgents)
	f.s.Config.Reap.Archive.Pack = true
	f.s.Config.Reap.Archive.PackDir = filepath.Join(filepath.Dir(f.jobs), "pack")
	return f
}

// archive-jobs hands the pack keys to the archiver: the plan line says so, the
// Drive gets two files and the row records the packed one.
func TestArchiveJobsPacksWithPackOn(t *testing.T) {
	f := packedFixture(t)
	dir := jobDir(t, f.jobs, "old-1", 20*24*time.Hour)
	if err := f.s.ArchiveJobs(context.Background(), "", 14*24*time.Hour, Options{}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatalf("job dir kept: %v", err)
	}
	dest := filepath.Join(f.drive, "tasks", "77", "old-1")
	list, err := os.ReadDir(dest)
	if err != nil || len(list) != 2 || list[0].Name() != "job.tar.gz" || list[1].Name() != "manifest.json" {
		t.Fatalf("destination holds %v: %v", list, err)
	}
	if !strings.Contains(f.out.String(), `"pack":true`) {
		t.Fatalf("no plan line says pack:\n%s", f.out)
	}
	log, err := os.ReadFile(filepath.Join(f.s.Config.StateDir, "archive-jobs.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{`"result":"archived"`, `"pack_bytes":`, `"pack_sha256":"`} {
		if !strings.Contains(string(log), want) {
			t.Fatalf("archive-jobs.jsonl lacks %s:\n%s", want, log)
		}
	}
}

// fullDiskRunner answers df as a file system with no room while full.
type fullDiskRunner struct {
	integrations.Runner
	full bool
}

func (r *fullDiskRunner) Run(ctx context.Context, name string, args []string, input, dir string) ([]byte, error) {
	if r.full && name == "df" {
		return []byte("Filesystem 1024-blocks Used Available Capacity Mounted on\n/dev/x 100 100 0 100% /\n"), nil
	}
	return r.Runner.Run(ctx, name, args, input, dir)
}

// A full pack_dir is not the job's fault: reap keeps the folder, waits the
// retry hour and takes the job up again, instead of leaving it for a person.
func TestReapArchiveRetriesAPackWithNoSpace(t *testing.T) {
	f := packedFixture(t)
	disk := &fullDiskRunner{Runner: f.run, full: true}
	f.s.Runner = disk
	dir := jobDir(t, f.jobs, "wk-7", 48*time.Hour)
	f.withJobs(t, map[string]string{"wk-7": "completed"})
	start := time.Now()
	pass := func(after time.Duration) []reapReceipt {
		t.Helper()
		f.s.Now = func() time.Time { return start.Add(after) }
		if err := f.s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
			t.Fatal(err)
		}
		return f.rows(t)
	}
	pass(0) // the first sighting
	rows := pass(48 * time.Hour)
	if len(rows) != 2 || rows[1].Result != "skipped" || rows[1].Reason != "pack-no-space" {
		t.Fatalf("rows = %+v", rows)
	}
	if _, err := os.Stat(filepath.Join(dir, "report.md")); err != nil {
		t.Fatal("job dir touched without room to pack it")
	}
	if rows = pass(48*time.Hour + archiveRetry/2); len(rows) != 2 {
		t.Fatalf("retried inside the retry wait: %+v", rows)
	}
	disk.full = false
	rows = pass(48*time.Hour + 2*archiveRetry)
	if len(rows) != 3 || rows[2].Reason != "awaiting-min-age" {
		t.Fatalf("rows = %+v", rows)
	}
	rows = pass(100 * time.Hour)
	if len(rows) != 4 || rows[3].Result != "archived" || rows[3].Archive == nil || rows[3].Archive.PackSHA256 == "" || rows[3].Archive.PackBytes == 0 {
		t.Fatalf("rows = %+v", rows)
	}
	if _, err := os.Stat(filepath.Join(rows[3].Archive.Dest, "job.tar.gz")); err != nil {
		t.Fatal(err)
	}
}
