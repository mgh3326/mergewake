package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/mergewake/internal/hktest"
)

const archiveHeldJob = "held-job"

// archiveNoticeFixture runs archive-jobs through run, with a real local host,
// a job dir holding a *.glb file, a fake hk, a fake herdr on PATH and a fake
// panewire that logs every call it gets.
type archiveNoticeFixture struct {
	dir      string
	jobs     string
	drive    string
	panewire string
	log      string
	hk       *hktest.Server
}

func newArchiveNoticeFixture(t *testing.T) archiveNoticeFixture {
	t.Helper()
	dir := t.TempDir()
	f := archiveNoticeFixture{
		dir:      dir,
		jobs:     filepath.Join(dir, "jobs"),
		drive:    filepath.Join(dir, "drive"),
		panewire: filepath.Join(dir, "bin", "panewire"),
		log:      filepath.Join(dir, "panewire.log"),
		hk:       hktest.New(t),
	}
	f.hk.SetTask(77, `{"id":77,"state":"merged","refs":{}}`)
	writeArchiveScript(t, filepath.Join(dir, "bin", "herdr"), `case "$*" in
  *"session list"*) echo '{"sessions":[{"name":"default","running":true}]}' ;;
  *"tab list"*) echo '{"result":{"tabs":[]}}' ;;
  *) echo '{"result":{"agents":[],"panes":[]}}' ;;
esac`)
	writeArchiveScript(t, f.panewire, `printf '%s\n' --call-- >> "$ARCHIVE_TEST_PANEWIRE_LOG"
for a in "$@"; do printf '%s\n' "$a" >> "$ARCHIVE_TEST_PANEWIRE_LOG"; done`)
	t.Setenv("ARCHIVE_TEST_PANEWIRE_LOG", f.log)
	t.Setenv("PATH", filepath.Join(dir, "bin")+string(os.PathListSeparator)+os.Getenv("PATH"))
	return f
}

func writeArchiveScript(t *testing.T, path, body string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("#!/bin/sh\n"+body+"\n"), 0o755); err != nil {
		t.Fatal(err)
	}
}

// addHeldJob makes a completed, merged job two days old whose root holds a
// *.glb file, so the archive holds it under hold_files.
func (f archiveNoticeFixture) addHeldJob(t *testing.T) string {
	t.Helper()
	dir := filepath.Join(f.jobs, archiveHeldJob)
	for name, body := range map[string]string{
		"brief.md":                        "# brief\n",
		"report.md":                       "# report\n",
		"model.glb":                       "",
		"events/00004-job.task_link.json": `{"payload":{"task_id":"77"}}`,
		"events/00005-job.completed.json": `{}`,
	} {
		p := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	old := time.Now().Add(-48 * time.Hour)
	if err := filepath.Walk(dir, func(p string, _ os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		return os.Chtimes(p, old, old)
	}); err != nil {
		t.Fatal(err)
	}
	return dir
}

// writeConfig writes the host config. notifier is the notifier block, or ""
// for none.
func (f archiveNoticeFixture) writeConfig(t *testing.T, notifier string) string {
	t.Helper()
	body := "version: 1\nhost: host-a\nstate_dir: " + filepath.Join(f.dir, "state") + "\n" + notifier +
		"hosts:\n  - name: local\n    jobs: " + f.jobs + "\n" +
		"reap:\n  archive: {enabled: true, drive_dir: " + f.drive + ", min_age: 24h, hold_files: ['*.glb'], hold_lane: design}\n"
	p := filepath.Join(f.dir, "config.yaml")
	if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func (f archiveNoticeFixture) notifierBlock() string {
	return "notifier:\n  type: panewire\n  command: " + f.panewire + "\n  lane: desk\n"
}

// panewireCalls returns the argument list of each call the fake panewire got.
func (f archiveNoticeFixture) panewireCalls(t *testing.T) [][]string {
	t.Helper()
	b, err := os.ReadFile(f.log)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	var calls [][]string
	for _, line := range strings.Split(strings.TrimSuffix(string(b), "\n"), "\n") {
		if line == "--call--" {
			calls = append(calls, []string{})
			continue
		}
		calls[len(calls)-1] = append(calls[len(calls)-1], line)
	}
	return calls
}

// argValue returns the word after flag in args, or "" when flag is absent.
func argValue(args []string, flag string) string {
	for i := 0; i+1 < len(args); i++ {
		if args[i] == flag {
			return args[i+1]
		}
	}
	return ""
}

func TestArchiveJobsApplyNotifiesHoldsThroughConfigNotifier(t *testing.T) {
	f := newArchiveNoticeFixture(t)
	held := f.addHeldJob(t)
	cfg := f.writeConfig(t, f.notifierBlock())
	var out bytes.Buffer
	if err := run(context.Background(), []string{"archive-jobs", "--config", cfg, "--apply"}, &out, io.Discard); err != nil {
		t.Fatalf("archive-jobs --apply: %v\n%s", err, out.String())
	}
	calls := f.panewireCalls(t)
	if len(calls) != 1 {
		t.Fatalf("panewire calls = %d, want 1: %q", len(calls), calls)
	}
	args := calls[0]
	if args[0] != "emit" || argValue(args, "--type") != "order" || argValue(args, "--lane") != "design" {
		t.Errorf("emit args = %q, want order to lane design", args)
	}
	if !strings.HasPrefix(argValue(args, "--event-id"), "archive-held-") || !strings.Contains(argValue(args, "--text"), archiveHeldJob) {
		t.Errorf("emit args = %q, want a hold event naming %s", args, archiveHeldJob)
	}
	if doc, ok := f.hk.Documents()["archive-held/local/"+archiveHeldJob]; !ok || !strings.Contains(doc.Body, argValue(args, "--event-id")) {
		t.Errorf("hk record archive-held/local/%s = %+v, ok %v", archiveHeldJob, doc, ok)
	}
	if _, err := os.Stat(held); err != nil {
		t.Errorf("held folder was not kept: %v", err)
	}
}

func TestArchiveJobsDryRunStartsNoNotifier(t *testing.T) {
	f := newArchiveNoticeFixture(t)
	held := f.addHeldJob(t)
	cfg := f.writeConfig(t, f.notifierBlock())
	if err := run(context.Background(), []string{"archive-jobs", "--config", cfg, "--dry-run"}, io.Discard, io.Discard); err != nil {
		t.Fatalf("archive-jobs --dry-run: %v", err)
	}
	if calls := f.panewireCalls(t); len(calls) != 0 {
		t.Errorf("dry run started panewire %d times: %q", len(calls), calls)
	}
	if len(f.hk.Documents()) != 0 {
		t.Errorf("dry run wrote hk documents: %+v", f.hk.Documents())
	}
	if _, err := os.Stat(held); err != nil {
		t.Errorf("held folder was not kept: %v", err)
	}
}

func TestArchiveJobsApplyHoldWithoutNotifierFails(t *testing.T) {
	f := newArchiveNoticeFixture(t)
	held := f.addHeldJob(t)
	cfg := f.writeConfig(t, "")
	err := run(context.Background(), []string{"archive-jobs", "--config", cfg, "--apply"}, io.Discard, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "보관 보류 알림을 보낼 notifier가 없어") {
		t.Fatalf("archive-jobs --apply without notifier: %v", err)
	}
	if len(f.hk.Documents()) != 0 {
		t.Errorf("hk documents written without a notice: %+v", f.hk.Documents())
	}
	if _, statErr := os.Stat(held); statErr != nil {
		t.Errorf("held folder was not kept: %v", statErr)
	}
}
