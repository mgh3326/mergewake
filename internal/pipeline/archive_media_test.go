package pipeline

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// mediaJobFolder is an old finished job folder with one png and one mp4 beside
// the jobDir files: 800 bytes of media in all.
func mediaJobFolder(t *testing.T, f archiveFixture, name string) string {
	t.Helper()
	dir := jobDir(t, f.jobs, name, 20*24*time.Hour)
	writeFile(t, filepath.Join(dir, "shot.png"), strings.Repeat("p", 300))
	writeFile(t, filepath.Join(dir, "clip.mp4"), strings.Repeat("v", 500))
	// jobDir aged the folder before the media was written: age it again so the
	// job is old enough to archive.
	old := time.Now().Add(-20 * 24 * time.Hour)
	if err := filepath.Walk(dir, func(p string, _ os.FileInfo, _ error) error { return os.Chtimes(p, old, old) }); err != nil {
		t.Fatal(err)
	}
	return dir
}

// TestArchiveJobsOmitMediaApplyCountsRowAndSummary: an applied archive records
// the omitted counts on its archive row and in the run summary, and the job
// folder, media included, is deleted.
func TestArchiveJobsOmitMediaApplyCountsRowAndSummary(t *testing.T) {
	f := newArchiveFixture(t, noAgents)
	dir := mediaJobFolder(t, f, "wk-media")
	f.s.Config.Reap.Archive.OmitMedia = true
	if err := f.s.ArchiveJobs(context.Background(), "", 14*24*time.Hour, Options{}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatalf("job folder remains: %v", err)
	}
	if !strings.Contains(f.out.String(), `"omitted_media_files":2,"omitted_media_bytes":800`) {
		t.Fatalf("summary lacks the omitted counts: %s", f.out.String())
	}
	b, err := os.ReadFile(filepath.Join(f.s.Config.StateDir, "archive-jobs.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	var found bool
	for _, line := range strings.Split(strings.TrimSpace(string(b)), "\n") {
		var row archiveRow
		if json.Unmarshal([]byte(line), &row) == nil && row.Action == "archive-job" && row.Job == "wk-media" {
			found = row.Result == "archived" && row.Archive != nil && row.Archive.OmittedMediaFiles == 2 && row.Archive.OmittedMediaBytes == 800
		}
	}
	if !found {
		t.Fatalf("archive row lacks the omitted counts: %s", b)
	}
}

// TestArchiveJobsOmitMediaDryRunSummaryCountsPlannedMedia: without --apply the
// summary adds up the media the planned jobs would leave, and nothing is moved.
func TestArchiveJobsOmitMediaDryRunSummaryCountsPlannedMedia(t *testing.T) {
	f := newArchiveFixture(t, noAgents)
	dir := mediaJobFolder(t, f, "wk-media")
	f.s.Config.Reap.Archive.OmitMedia = true
	if err := f.s.ArchiveJobs(context.Background(), "", 14*24*time.Hour, Options{DryRun: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dir, "shot.png")); err != nil {
		t.Fatalf("dry run touched the folder: %v", err)
	}
	if !strings.Contains(f.out.String(), `"omitted_media_files":2,"omitted_media_bytes":800`) {
		t.Fatalf("dry-run summary lacks the planned counts: %s", f.out.String())
	}
}
