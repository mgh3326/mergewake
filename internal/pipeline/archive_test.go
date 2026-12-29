package pipeline

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/mgh3326/mergewake/internal/archive"
	"github.com/mgh3326/mergewake/internal/config"
	"github.com/mgh3326/mergewake/internal/hktest"
	"github.com/mgh3326/mergewake/internal/integrations"
	"github.com/mgh3326/mergewake/internal/reap"
)

// archiveRunner scripts herdr and git and runs everything else (sh, bash,
// tar, cat, rm) for real against temp dirs. hk is reached over HTTP
// (hktest); an hk CLI call is recorded and refused.
type archiveRunner struct {
	failCheckoutListing bool
	script              *scriptRunner
	hkCLI               [][]string
	calls               int
	vanishDuringRefresh string
	afterTreeListing    func()
	treeBytes           int
	// failCatPath is a job-relative file the remote reads cannot open. A cat
	// of it exits failCatRC (1 when zero); the batch read's diagnosis command
	// reports that same status for it.
	failCatPath string
	failCatRC   int
	// failTarDir makes the batch read of that dir exit failTarCode (1 when zero).
	failTarDir  string
	failTarCode int
	// failProbeExit makes the diagnosis command itself exit with that status.
	failProbeExit int
	tarProbes     int
	probes        int
}

type archiveBlockRunner struct {
	base  integrations.Runner
	match string
}

type archiveAfterCommandRunner struct {
	base  integrations.Runner
	match string
	after func()
}

type archiveCancelAfterCommandRunner struct {
	base   integrations.Runner
	match  string
	cancel context.CancelFunc
}

func (r archiveCancelAfterCommandRunner) Run(ctx context.Context, name string, args []string, input, dir string) ([]byte, error) {
	out, err := r.base.Run(ctx, name, args, input, dir)
	if err == nil && strings.Contains(name+" "+strings.Join(args, " "), r.match) {
		r.cancel()
	}
	return out, err
}

func (r archiveAfterCommandRunner) Run(ctx context.Context, name string, args []string, input, dir string) ([]byte, error) {
	out, err := r.base.Run(ctx, name, args, input, dir)
	if err == nil && strings.Contains(name+" "+strings.Join(args, " "), r.match) {
		r.after()
	}
	return out, err
}

func (r archiveBlockRunner) Run(ctx context.Context, name string, args []string, input, dir string) ([]byte, error) {
	if strings.Contains(name+" "+strings.Join(args, " "), r.match) {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return r.base.Run(ctx, name, args, input, dir)
}

type archivePauseDeleteRunner struct {
	base        integrations.Runner
	entered     chan struct{}
	release     chan struct{}
	once        sync.Once
	releaseOnce sync.Once
	fail        bool
}

func (r *archivePauseDeleteRunner) unblock() { r.releaseOnce.Do(func() { close(r.release) }) }

// archiveLateWriteRunner overwrites file with content right after the first
// manifest publish, so the job changes between publish and delete.
type archiveLateWriteRunner struct {
	base     integrations.Runner
	file     string
	content  string
	once     sync.Once
	writeErr error
}

func (r *archiveLateWriteRunner) Run(ctx context.Context, name string, args []string, input, dir string) ([]byte, error) {
	out, err := r.base.Run(ctx, name, args, input, dir)
	if err == nil && name == "sh" && strings.Contains(strings.Join(args, " "), `mv -f "$1.partial" "$1"`) {
		r.once.Do(func() { r.writeErr = os.WriteFile(r.file, []byte(r.content), 0o644) })
	}
	return out, err
}

func (r *archivePauseDeleteRunner) Run(ctx context.Context, name string, args []string, input, dir string) ([]byte, error) {
	if name == "sh" && strings.Contains(strings.Join(args, " "), `rm -rf "$1" || {`) {
		r.once.Do(func() { close(r.entered) })
		<-r.release
		if r.fail {
			return nil, errors.New("injected delete failure")
		}
	}
	return r.base.Run(ctx, name, args, input, dir)
}

// testExitStatus is a typed failure carrying an exit code, the shape the real
// runner's *exec.ExitError has. Its text deliberately omits "exit status N".
type testExitStatus int

func (e testExitStatus) Error() string { return fmt.Sprintf("exited with code %d", int(e)) }
func (e testExitStatus) ExitCode() int { return int(e) }

func orDefault(v, def int) int {
	if v == 0 {
		return def
	}
	return v
}

func (a *archiveRunner) Run(ctx context.Context, name string, args []string, input, dir string) ([]byte, error) {
	a.calls++
	if name == "cat" && a.failCatPath != "" && strings.HasSuffix(args[len(args)-1], a.failCatPath) {
		return nil, testExitStatus(orDefault(a.failCatRC, 1))
	}
	if name == "sh" && len(args) > 1 && strings.Contains(args[1], `cat -- "$p"`) {
		a.probes++
		if a.failProbeExit != 0 {
			return nil, testExitStatus(a.failProbeExit)
		}
		if a.failCatPath != "" {
			for _, p := range strings.Split(strings.TrimSuffix(input, "\n"), "\n") {
				if p == a.failCatPath {
					return []byte(fmt.Sprintf("%d %s\n", orDefault(a.failCatRC, 1), p)), nil
				}
			}
		}
	}
	if (name == "tar" || name == "env") && a.failTarDir != "" {
		if name == "env" && strings.Contains(strings.Join(args, " "), "tar") {
			a.tarProbes++
		}
		for i := 0; i+1 < len(args); i++ {
			if args[i] == "-C" && args[i+1] == a.failTarDir && (name == "tar" || strings.Contains(strings.Join(args[:i], " "), "tar")) {
				return nil, testExitStatus(orDefault(a.failTarCode, 1))
			}
		}
	}
	if name == "handoffkeep" || len(args) > 0 && (args[0] == "attach" || args[0] == "tasks" || args[0] == "doc") {
		a.hkCLI = append(a.hkCLI, append([]string{name}, args...))
		return nil, errors.New("hk CLI subprocess refused: " + strings.Join(args, " "))
	}
	switch name {
	case "herdr", "git":
		return a.script.Run(ctx, name, args, input, dir)
	}
	if name == "sh" && a.failCheckoutListing && strings.Contains(strings.Join(args, " "), "find . -name .git") {
		return nil, errors.New("listing failed")
	}
	if name == "sh" && a.vanishDuringRefresh != "" {
		for i, arg := range args {
			if strings.Contains(arg, "find . ! -type d -exec sh -c") && strings.Contains(arg, "|| continue") {
				old := `for f; do if [ -L "$f" ]; then`
				new := `for f; do if [ "$f" = "` + a.vanishDuringRefresh + `" ]; then rm -f "$f"; fi; if [ -L "$f" ]; then`
				args[i] = strings.Replace(arg, old, new, 1)
				a.vanishDuringRefresh = ""
				break
			}
		}
	}
	c := exec.CommandContext(ctx, name, args...)
	c.Stdin = strings.NewReader(input)
	var out, stderr bytes.Buffer
	c.Stdout, c.Stderr = &out, &stderr
	if err := c.Run(); err != nil {
		return nil, fmt.Errorf("%s: %w: %s", name, err, stderr.String())
	}
	if name == "sh" && strings.Contains(strings.Join(args, " "), "for d in *; do") {
		a.treeBytes = out.Len()
		if a.afterTreeListing != nil {
			after := a.afterTreeListing
			a.afterTreeListing = nil
			after()
		}
	}
	return out.Bytes(), nil
}

func TestArchiveJobsPreflightCallCountDoesNotScaleWithSkippedJobs(t *testing.T) {
	for _, count := range []int{40, 80} {
		t.Run(strconv.Itoa(count), func(t *testing.T) {
			f := newArchiveFixture(t, noAgents)
			for i := 0; i < count; i++ {
				name := fmt.Sprintf("too-new-%03d", i)
				jobDir(t, f.jobs, name, time.Hour)
			}
			// Include representative other preflight skips in the same host scan.
			for i := 0; i < 5; i++ {
				name := fmt.Sprintf("no-events-%03d", i)
				dir := jobDir(t, f.jobs, name, time.Hour)
				if err := os.RemoveAll(filepath.Join(dir, "events")); err != nil {
					t.Fatal(err)
				}
			}
			for i := 0; i < 5; i++ {
				name := fmt.Sprintf("unfinished-%03d", i)
				dir := jobDir(t, f.jobs, name, 20*24*time.Hour)
				if err := os.Remove(filepath.Join(dir, "events", "00005-job.completed.json")); err != nil {
					t.Fatal(err)
				}
			}
			f.run.calls = 0
			if err := f.s.ArchiveJobs(context.Background(), "", 14*24*time.Hour, Options{Shadow: true}); err != nil {
				t.Fatal(err)
			}
			t.Logf("host runner calls = %d", f.run.calls)
			if f.run.calls > 7 {
				t.Fatalf("host calls = %d, want <= 7", f.run.calls)
			}
		})
	}
}

func TestArchiveJobsPaneScanFailureIsUnscannedWithoutFailingRun(t *testing.T) {
	f := newArchiveFixture(t, noAgents)
	jobDir(t, f.jobs, "old-job", 20*24*time.Hour)
	f.run.script.errs = map[string]error{}
	f.run.script.errs[archiveSessionListKey("default", "pane")] = errors.New("pane response truncated")
	if err := f.s.ArchiveJobs(context.Background(), "", 14*24*time.Hour, Options{}); err != nil {
		t.Fatalf("pane scan failure made run fail: %v", err)
	}
	out := f.out.String()
	if strings.Contains(out, `"action":"archive-job"`) || strings.Contains(out, `"job":"old-job"`) {
		t.Fatalf("job on unscanned host was archived or recorded: %s", out)
	}
	if !strings.Contains(out, `"unscanned_hosts":["local"]`) || !strings.Contains(out, `"unscanned_host_reasons":{"local":"pane scan: herdr session \"default\" pane list: pane response truncated"}`) {
		t.Fatalf("summary lacks pane scan failure reason: %s", out)
	}
	if !strings.Contains(out, `"eligible_left":0`) || !strings.Contains(out, "pane scan or jobs listing did not complete") {
		t.Fatalf("pane-scan-failed host should contribute zero and be excluded by scope: %s", out)
	}
}

func TestArchiveJobsDropsConfiguredOldJobWithoutHK(t *testing.T) {
	f := newArchiveFixture(t, noAgents)
	dir := jobDir(t, f.jobs, "reviewer-old", 20*24*time.Hour)
	f.s.Config.Reap.Archive.Drop = []config.ArchiveDrop{{Host: "local", Glob: "reviewer-*"}}
	f.s.Config.Reap.Archive.MinAge = "1h"
	if err := f.s.ArchiveJobs(context.Background(), "", 14*24*time.Hour, Options{}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatalf("drop dir remains: %v", err)
	}
	if f.hkCalls() != 0 {
		t.Fatalf("drop made %d hk calls", f.hkCalls())
	}
	b, err := os.ReadFile(filepath.Join(f.s.Config.StateDir, "archive-jobs.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(b), `"result":"dropped"`) || !strings.Contains(string(b), `"files":5`) {
		t.Fatalf("missing dropped receipt: %s", b)
	}
}

func TestArchiveJobsDropDryRunKeepsJob(t *testing.T) {
	f := newArchiveFixture(t, noAgents)
	dir := jobDir(t, f.jobs, "reviewer-old", 20*24*time.Hour)
	f.s.Config.Reap.Archive.Drop = []config.ArchiveDrop{{Host: "local", Glob: "reviewer-*"}}
	if err := f.s.ArchiveJobs(context.Background(), "", 14*24*time.Hour, Options{DryRun: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(dir); err != nil {
		t.Fatalf("dry run deleted job: %v", err)
	}
	if !strings.Contains(f.out.String(), `"result":"would-drop"`) {
		t.Fatalf("missing would-drop: %s", f.out.String())
	}
}

func TestArchiveJobsDropAgeGateAfterRefresh(t *testing.T) {
	f := newArchiveFixture(t, noAgents)
	dir := jobDir(t, f.jobs, "reviewer-old", 20*24*time.Hour)
	f.s.Config.Reap.Archive.Drop = []config.ArchiveDrop{{Host: "local", Glob: "reviewer-*"}}
	f.s.Runner = &archiveDropUncertainRunner{base: f.run, dir: dir}
	if err := f.s.ArchiveJobs(context.Background(), "", 24*time.Hour, Options{}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(dir); err != nil {
		t.Fatalf("fresh job was dropped: %v", err)
	}
	if !strings.Contains(f.out.String(), `"reason":"too-new"`) {
		t.Fatalf("missing too-new row: %s", f.out.String())
	}
}

type archiveDropUncertainRunner struct {
	base integrations.Runner
	dir  string
	once sync.Once
}

func (r *archiveDropUncertainRunner) Run(ctx context.Context, name string, args []string, input, dir string) ([]byte, error) {
	if name == "sh" && len(args) > 1 && strings.Contains(args[1], "for d in *; do") {
		r.once.Do(func() { _ = os.WriteFile(filepath.Join(r.dir, "recent.txt"), []byte("new"), 0o644) })
		// Make only the host-list mtime scan uncertain while keeping the
		// following DropInfo listing operational.
		if strings.Contains(args[1], "newestSummary=$({ find") {
			args = append([]string(nil), args...)
			args[1] = strings.Replace(args[1], `find "$d" ! -type d`, "find /path-that-does-not-exist", 1)
		}
	}
	return r.base.Run(ctx, name, args, input, dir)
}

func TestArchiveJobsDropCapDoesNotFallThrough(t *testing.T) {
	f := newArchiveFixture(t, noAgents)
	jobDir(t, f.jobs, "reviewer-a", 20*24*time.Hour)
	jobDir(t, f.jobs, "reviewer-b", 20*24*time.Hour)
	f.s.Config.Reap.Archive.Drop = []config.ArchiveDrop{{Host: "local", Glob: "reviewer-*"}}
	f.s.Config.Reap.Archive.MaxDropsPerRun = 1
	if err := f.s.ArchiveJobs(context.Background(), "", 14*24*time.Hour, Options{DryRun: true}); err != nil {
		t.Fatal(err)
	}
	out := f.out.String()
	if strings.Contains(out, `"result":""`) || !strings.Contains(out, `"eligible_left":1`) {
		t.Fatalf("invalid cap result: %s", out)
	}
	if strings.Contains(out, `"result":"would-archive"`) {
		t.Fatalf("capped drop fell through to archive: %s", out)
	}
}

func TestArchiveJobsDropSummaryCounts(t *testing.T) {
	f := newArchiveFixture(t, noAgents)
	jobDir(t, f.jobs, "reviewer-old", 20*24*time.Hour)
	f.s.Config.Reap.Archive.Drop = []config.ArchiveDrop{{Host: "local", Glob: "reviewer-*"}}
	if err := f.s.ArchiveJobs(context.Background(), "", 14*24*time.Hour, Options{DryRun: true}); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(f.out.String(), `"would_drop":1`) {
		t.Fatalf("summary omits would_drop: %s", f.out.String())
	}
}

func TestArchiveJobsDropBudgetDeadline(t *testing.T) {
	f := newArchiveFixture(t, noAgents)
	jobDir(t, f.jobs, "reviewer-old", 20*24*time.Hour)
	f.s.Config.Reap.Archive.Drop = []config.ArchiveDrop{{Host: "local", Glob: "reviewer-*"}}
	f.s.Config.Reap.Archive.MaxRun = "2s"
	f.s.Runner = archiveBlockRunner{base: f.run, match: "find \"$1\" -name .git"}
	if err := f.s.ArchiveJobs(context.Background(), "", 14*24*time.Hour, Options{}); err != nil {
		t.Fatalf("budget stop returned error: %v", err)
	}
	out := f.out.String()
	if !strings.Contains(out, `"stopped_on_budget":true`) || !strings.Contains(out, `"eligible_left":1`) {
		t.Fatalf("missing budget accounting: %s", out)
	}
}

func TestArchiveJobsBlockingPaneScanStopsAtMaxRunWithSummary(t *testing.T) {
	f := newArchiveFixture(t, noAgents)
	f.s.Config.Reap.Archive.MaxRun = "50ms"
	f.s.Runner = archiveBlockRunner{base: f.run, match: "herdr --session default agent list"}
	started := time.Now()
	err := f.s.ArchiveJobs(context.Background(), "", 14*24*time.Hour, Options{Shadow: true})
	if err != nil {
		t.Fatalf("deadline stopped the run with error: %v", err)
	}
	if elapsed := time.Since(started); elapsed > time.Second {
		t.Fatalf("run exceeded max_run by too much: %s", elapsed)
	}
	out := f.out.String()
	if !strings.Contains(out, `"stopped_on_budget":true`) || !strings.Contains(out, `"unscanned_hosts":["local"]`) || !strings.Contains(out, `"max_run deadline during pane scan"`) {
		t.Fatalf("deadline run lacks final summary: %s", out)
	}
	if !strings.Contains(out, `"phase":"pane_scan"`) {
		t.Fatalf("deadline run lacks pane scan timing row: %s", out)
	}
}

func TestArchiveJobsBudgetStopDuringHostScanAdvancesRotation(t *testing.T) {
	f := newArchiveFixture(t, noAgents)
	f.s.Config.Reap.Archive.MaxRun = "50ms"
	otherJobs := filepath.Join(filepath.Dir(f.jobs), "other-jobs")
	if err := os.MkdirAll(otherJobs, 0o755); err != nil {
		t.Fatal(err)
	}
	f.s.Config.Hosts = append(f.s.Config.Hosts, reap.Host{Name: "other", Jobs: otherJobs})
	f.s.Runner = archiveBlockRunner{base: f.run, match: "herdr --session default agent list"}
	if err := f.s.ArchiveJobs(context.Background(), "", 14*24*time.Hour, Options{Shadow: true}); err != nil {
		t.Fatalf("deadline stopped the run with error: %v", err)
	}
	out := f.out.String()
	if !strings.Contains(out, `"unscanned_hosts":["local","other"]`) {
		t.Fatalf("summary omitted current scan host: %s", out)
	}
	if b, err := os.ReadFile(filepath.Join(f.s.Config.StateDir, archiveNextHostFile)); err != nil || string(b) != "other\n" {
		t.Fatalf("next-host state = %q, %v; want other host", b, err)
	}
}

func TestArchiveJobsApplyFinishesAndRecordsAfterMaxRun(t *testing.T) {
	f := newArchiveFixture(t, noAgents)
	f.s.Config.Reap.Archive.MaxRun = "2s"
	dir := jobDir(t, f.jobs, "a-old-job", 20*24*time.Hour)
	jobDir(t, f.jobs, "z-next-job", 20*24*time.Hour)
	runner := &archivePauseDeleteRunner{base: f.run, entered: make(chan struct{}), release: make(chan struct{})}
	t.Cleanup(runner.unblock)
	f.s.Runner = runner
	done := make(chan error, 1)
	go func() { done <- f.s.ArchiveJobs(context.Background(), "", 14*24*time.Hour, Options{}) }()
	select {
	case <-runner.entered:
	case <-time.After(10 * time.Second):
		t.Fatal("archive apply never reached source delete")
	}
	time.Sleep(2100 * time.Millisecond)
	runner.unblock()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("apply after max_run returned error: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("archive run did not finish after delete was released")
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatalf("completed archive left source dir: %v", err)
	}
	b, err := os.ReadFile(filepath.Join(f.s.Config.StateDir, "archive-jobs.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	var found bool
	for _, line := range strings.Split(strings.TrimSpace(string(b)), "\n") {
		var row archiveRow
		if json.Unmarshal([]byte(line), &row) == nil && row.Action == "archive-job" && row.Job == "a-old-job" {
			found = row.Result == "archived" && row.Archive != nil && row.Archive.Deleted
		}
	}
	if !found {
		t.Fatalf("durable archive result missing after apply completed: %s", b)
	}
	if !strings.Contains(f.out.String(), `"eligible_left":1`) {
		t.Fatalf("runCtx deadline after apply did not count the remaining listed job: %s", f.out.String())
	}
}

func TestArchiveJobsApplyFailureAfterMaxRunWritesErrorRow(t *testing.T) {
	f := newArchiveFixture(t, noAgents)
	f.s.Config.Reap.Archive.MaxRun = "2s"
	jobDir(t, f.jobs, "old-job", 20*24*time.Hour)
	runner := &archivePauseDeleteRunner{base: f.run, entered: make(chan struct{}), release: make(chan struct{}), fail: true}
	t.Cleanup(runner.unblock)
	f.s.Runner = runner
	done := make(chan error, 1)
	go func() { done <- f.s.ArchiveJobs(context.Background(), "", 14*24*time.Hour, Options{}) }()
	select {
	case <-runner.entered:
	case <-time.After(10 * time.Second):
		t.Fatal("archive apply never reached source delete")
	}
	time.Sleep(2100 * time.Millisecond)
	runner.unblock()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("apply failure was not returned")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("archive run did not finish after delete failed")
	}
	b, err := os.ReadFile(filepath.Join(f.s.Config.StateDir, "archive-jobs.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	var found bool
	for _, line := range strings.Split(strings.TrimSpace(string(b)), "\n") {
		var row archiveRow
		if json.Unmarshal([]byte(line), &row) == nil && row.Action == "archive-job" && row.Job == "old-job" {
			found = row.Result == "error" && row.Archive != nil && row.Archive.Manifest != "" && !row.Archive.Deleted
		}
	}
	if !found {
		t.Fatalf("partial apply result missing from durable row: %s", b)
	}
}

func TestArchiveJobsBusyApplyLockRemainsSkipped(t *testing.T) {
	f := newArchiveFixture(t, noAgents)
	jobDir(t, f.jobs, "old-job", 20*24*time.Hour)
	h := f.s.Config.Hosts[0]
	p, err := f.s.archiver().Plan(context.Background(), h, "old-job")
	if err != nil {
		t.Fatal(err)
	}
	lockDigest := sha256.Sum256([]byte(p.Dest))
	lockDir := filepath.Join(f.drive, ".locks", hex.EncodeToString(lockDigest[:]))
	if err := os.MkdirAll(lockDir, 0o755); err != nil {
		t.Fatal(err)
	}
	writeFile(t, filepath.Join(lockDir, "owner"), "another-owner 9999999999\n")
	if err := f.s.ArchiveJobs(context.Background(), "", 14*24*time.Hour, Options{}); err != nil {
		t.Fatalf("routine archive lock skip failed the run: %v", err)
	}
	b, err := os.ReadFile(filepath.Join(f.s.Config.StateDir, "archive-jobs.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	var skipped, summary bool
	for _, line := range strings.Split(strings.TrimSpace(string(b)), "\n") {
		var row map[string]any
		if err := json.Unmarshal([]byte(line), &row); err != nil {
			t.Fatalf("bad archive row %q: %v", line, err)
		}
		if row["action"] == "archive-job" && row["job"] == "old-job" {
			skipped = row["result"] == "skipped" && row["reason"] == "archive-lock-busy"
		}
		if row["action"] == "archive-jobs" {
			summary = row["errors"] == float64(0)
		}
	}
	if !skipped || !summary {
		t.Fatalf("busy lock was not recorded as a successful skip: %s", b)
	}
}

func TestArchiveJobsPostPublishSkipFailsRunAndRecordsError(t *testing.T) {
	f := newArchiveFixture(t, noAgents)
	dir := jobDir(t, f.jobs, "old-job", 20*24*time.Hour)
	runner := &archiveLateWriteRunner{base: f.run, file: filepath.Join(dir, "late.txt"), content: "written after publish\n"}
	f.s.Runner = runner
	err := f.s.ArchiveJobs(context.Background(), "", 14*24*time.Hour, Options{})
	if runner.writeErr != nil {
		t.Fatalf("late write failed: %v", runner.writeErr)
	}
	if err == nil {
		t.Fatal("post-publish job-changed skip was treated as routine; run did not fail")
	}
	b, rerr := os.ReadFile(filepath.Join(f.s.Config.StateDir, "archive-jobs.jsonl"))
	if rerr != nil {
		t.Fatal(rerr)
	}
	var found bool
	for _, line := range strings.Split(strings.TrimSpace(string(b)), "\n") {
		var row archiveRow
		if json.Unmarshal([]byte(line), &row) == nil && row.Action == "archive-job" && row.Job == "old-job" {
			found = row.Result == "error" && row.Archive != nil && row.Archive.Manifest != "" && !row.Archive.Deleted
		}
	}
	if !found {
		t.Fatalf("published-but-undeleted job was not recorded as an error row: %s", b)
	}
}

// The next run finds the published manifest, whose file now hashes differently
// (same size, so the manifest still matches the plan). That resume skip must
// also stay visible instead of recording as a routine skip every run.
func TestArchiveJobsResumeAfterPublishedManifestChangedFailsRun(t *testing.T) {
	f := newArchiveFixture(t, noAgents)
	dir := jobDir(t, f.jobs, "old-job", 20*24*time.Hour)
	runner := &archiveLateWriteRunner{base: f.run, file: filepath.Join(dir, "brief.md"), content: "# BRIEF\n"}
	f.s.Runner = runner
	_ = f.s.ArchiveJobs(context.Background(), "", 14*24*time.Hour, Options{})
	if runner.writeErr != nil {
		t.Fatalf("rewrite failed: %v", runner.writeErr)
	}
	// Keep the job old so the next run plans it instead of skipping it as too-new.
	old := time.Now().Add(-20 * 24 * time.Hour)
	if err := os.Chtimes(runner.file, old, old); err != nil {
		t.Fatal(err)
	}
	f.s.Runner = f.run
	if err := f.s.ArchiveJobs(context.Background(), "", 14*24*time.Hour, Options{}); err == nil {
		t.Fatal("next run skipped the published-but-changed job as routine; run did not fail")
	}
}

func TestArchiveJobsPersistsPhaseAndSummaryRows(t *testing.T) {
	f := newArchiveFixture(t, noAgents)
	jobDir(t, f.jobs, "old-job", 20*24*time.Hour)
	if err := f.s.ArchiveJobs(context.Background(), "", 14*24*time.Hour, Options{Shadow: true}); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(filepath.Join(f.s.Config.StateDir, "archive-jobs.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	var phase, summary bool
	for _, line := range strings.Split(strings.TrimSpace(string(b)), "\n") {
		var row map[string]any
		if err := json.Unmarshal([]byte(line), &row); err != nil {
			t.Fatalf("bad archive run row %q: %v", line, err)
		}
		switch row["action"] {
		case "archive-phase":
			phase = phase || row["phase"] == "pane_scan"
		case "archive-jobs":
			summary = true
		}
	}
	if !phase || !summary {
		t.Fatalf("archive log lacks phase or summary row: %s", b)
	}
}

func TestArchiveJobsHostPreflightRowsAndEligiblePlan(t *testing.T) {
	f := newArchiveFixture(t, `{"result":{"agents":[{"pane_id":"w2:p1","name":"pane-live","agent_status":"working","cwd":"/x"}]}}`)
	jobDir(t, f.jobs, "eligible", 20*24*time.Hour)
	jobDir(t, f.jobs, "too-new", time.Hour)
	jobDir(t, f.jobs, "unfinished", 20*24*time.Hour)
	if err := os.Remove(filepath.Join(f.jobs, "unfinished", "events", "00005-job.completed.json")); err != nil {
		t.Fatal(err)
	}
	noEvents := jobDir(t, f.jobs, "no-events", 20*24*time.Hour)
	if err := os.RemoveAll(filepath.Join(noEvents, "events")); err != nil {
		t.Fatal(err)
	}
	danglingEvents := jobDir(t, f.jobs, "dangling-events", 20*24*time.Hour)
	if err := os.RemoveAll(filepath.Join(danglingEvents, "events")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(danglingEvents, "missing-events-target"), filepath.Join(danglingEvents, "events")); err != nil {
		t.Fatal(err)
	}
	fileEvents := jobDir(t, f.jobs, "file-events", 20*24*time.Hour)
	if err := os.RemoveAll(filepath.Join(fileEvents, "events")); err != nil {
		t.Fatal(err)
	}
	writeFile(t, filepath.Join(fileEvents, "events"), "not a directory")
	jobDir(t, f.jobs, "pane-live", 20*24*time.Hour)
	if err := os.RemoveAll(filepath.Join(f.jobs, "pane-live", "events")); err != nil {
		t.Fatal(err)
	}
	target, err := os.MkdirTemp(filepath.Dir(f.jobs), "symlink-target")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, filepath.Join(f.jobs, "symlink-job")); err != nil {
		t.Fatal(err)
	}
	if err := f.s.ArchiveJobs(context.Background(), "", 14*24*time.Hour, Options{Shadow: true}); err != nil {
		t.Fatal(err)
	}
	var got []string
	var plan map[string]any
	for _, line := range strings.Split(f.out.String(), "\n") {
		var row archiveRow
		if json.Unmarshal([]byte(line), &row) == nil && row.Action == "archive-job" {
			got = append(got, row.Job+"|"+row.Result+"|"+row.Reason)
		}
		var v map[string]any
		if json.Unmarshal([]byte(line), &v) == nil && v["action"] == "archive-plan" && v["job"] == "eligible" {
			plan = v
		}
	}
	want := []string{"dangling-events|skipped|not-finished", "eligible|would-archive|", "file-events|skipped|not-finished", "no-events|would-archive|", "pane-live|skipped|pane-live", "symlink-job|skipped|job-dir-symlink", "too-new|skipped|too-new", "unfinished|skipped|not-finished"}
	sort.Strings(got)
	sort.Strings(want)
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("rows = %v, want %v", got, want)
	}
	if plan == nil || plan["job"] != "eligible" || plan["task"] != "77" || plan["files"] != float64(4) {
		t.Fatalf("eligible plan = %v", plan)
	}
}

func TestArchiveJobsDryRunAndShadowRespectMaxJobsPerRun(t *testing.T) {
	for _, mode := range []struct {
		name string
		o    Options
	}{
		{name: "apply"},
		{name: "dry-run", o: Options{DryRun: true}},
		{name: "shadow", o: Options{Shadow: true}},
	} {
		t.Run(mode.name, func(t *testing.T) {
			f := newArchiveFixture(t, noAgents)
			f.s.Config.Reap.Archive.MaxJobsPerRun = 2
			for i := 0; i < 5; i++ {
				dir := jobDir(t, f.jobs, fmt.Sprintf("legacy-%d", i), time.Duration(20+i)*24*time.Hour)
				if err := os.RemoveAll(filepath.Join(dir, "events")); err != nil {
					t.Fatal(err)
				}
			}
			if err := f.s.ArchiveJobs(context.Background(), "", 14*24*time.Hour, mode.o); err != nil {
				t.Fatal(err)
			}
			var selected []string
			for _, line := range strings.Split(f.out.String(), "\n") {
				var row archiveRow
				if json.Unmarshal([]byte(line), &row) == nil && row.Action == "archive-job" && (row.Result == "would-archive" || row.Result == "archived") {
					selected = append(selected, row.Job)
				}
			}
			sort.Strings(selected)
			if strings.Join(selected, ",") != "legacy-3,legacy-4" {
				t.Fatalf("selected = %v, want oldest two", selected)
			}
			if !strings.Contains(f.out.String(), `"eligible_left":3`) {
				t.Fatalf("summary missing eligible remainder: %s", f.out.String())
			}
		})
	}
}

func TestArchiveJobsEventlessDryRunUsesNoTaskDestination(t *testing.T) {
	f := newArchiveFixture(t, noAgents)
	old := jobDir(t, f.jobs, "legacy", 20*24*time.Hour)
	if err := os.RemoveAll(filepath.Join(old, "events")); err != nil {
		t.Fatal(err)
	}
	young := jobDir(t, f.jobs, "young", time.Hour)
	if err := os.RemoveAll(filepath.Join(young, "events")); err != nil {
		t.Fatal(err)
	}
	noTaskLink := jobDir(t, f.jobs, "finished-no-task", 20*24*time.Hour)
	if err := os.Remove(filepath.Join(noTaskLink, "events", "00004-job.task_link.json")); err != nil {
		t.Fatal(err)
	}
	if err := f.s.ArchiveJobs(context.Background(), "", 14*24*time.Hour, Options{Shadow: true}); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(f.out.String(), `"job":"legacy","result":"would-archive"`) || !strings.Contains(f.out.String(), filepath.Join(f.drive, "no-task", time.Now().Add(-20*24*time.Hour).UTC().Format("2006-01"), "local-legacy")) {
		t.Fatalf("missing no-task plan: %s", f.out.String())
	}
	if !strings.Contains(f.out.String(), `"job":"young","result":"skipped","reason":"too-new"`) {
		t.Fatalf("young eventless job not skipped by age: %s", f.out.String())
	}
	if !strings.Contains(f.out.String(), filepath.Join(f.drive, "no-task", time.Now().Add(-20*24*time.Hour).UTC().Format("2006-01"), "local-finished-no-task")) {
		t.Fatalf("finished taskless job missing from no-task plans: %s", f.out.String())
	}
}

func TestArchiveJobsMaxJobsPerRunArchivesOldestAndCountsRemainder(t *testing.T) {
	f := newArchiveFixture(t, noAgents)
	f.s.Config.Reap.Archive.MaxJobsPerRun = 2
	for i := 0; i < 5; i++ {
		name := fmt.Sprintf("legacy-%d", i)
		dir := jobDir(t, f.jobs, name, time.Duration(20+i)*24*time.Hour)
		if err := os.RemoveAll(filepath.Join(dir, "events")); err != nil {
			t.Fatal(err)
		}
	}
	if err := f.s.ArchiveJobs(context.Background(), "", 14*24*time.Hour, Options{}); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"legacy-4", "legacy-3"} {
		age := 20 + indexFor(name)
		if _, err := os.Stat(filepath.Join(f.drive, "no-task", time.Now().Add(-time.Duration(age)*24*time.Hour).UTC().Format("2006-01"), "local-"+name, "manifest.json")); err != nil {
			t.Fatalf("oldest %s not archived: %v", name, err)
		}
	}
	for _, name := range []string{"legacy-0", "legacy-1", "legacy-2"} {
		if _, err := os.Stat(filepath.Join(f.jobs, name)); err != nil {
			t.Fatalf("capped job %s removed: %v", name, err)
		}
	}
	if !strings.Contains(f.out.String(), `"eligible_left":3`) {
		t.Fatalf("summary missing eligible remainder: %s", f.out.String())
	}
	if len(f.hk.Comments()) != 0 {
		t.Fatalf("taskless archives wrote task comments: %v", f.hk.Comments())
	}
	if _, ok := f.hk.Documents()["archive/no-task/local-legacy-4"]; !ok {
		t.Fatalf("missing taskless hk record; docs=%v", f.hk.Documents())
	}
}

func indexFor(name string) int {
	switch name {
	case "legacy-4":
		return 4
	case "legacy-3":
		return 3
	}
	return 0
}

func TestArchiveJobsListingContinuesWhenEntryDisappearsBeforeStat(t *testing.T) {
	f := newArchiveFixture(t, noAgents)
	dir := jobDir(t, f.jobs, "volatile", 20*24*time.Hour)
	vanishing := filepath.Join(dir, "vanishing.tmp")
	writeFile(t, vanishing, "temporary")
	old := time.Now().Add(-20 * 24 * time.Hour)
	if err := os.Chtimes(vanishing, old, old); err != nil {
		t.Fatal(err)
	}
	f.run.vanishDuringRefresh = "./vanishing.tmp"
	if err := f.s.ArchiveJobs(context.Background(), "", 14*24*time.Hour, Options{Shadow: true}); err != nil {
		t.Fatal(err)
	}
	if f.run.vanishDuringRefresh != "" {
		t.Fatalf("refresh race hook did not run; output: %s", f.out.String())
	}
	if strings.Contains(f.out.String(), `"action":"archive-job","host":"local","job":"volatile","result":"error"`) {
		t.Fatalf("entry race failed the job scan: %s", f.out.String())
	}
	if _, err := os.Stat(vanishing); !os.IsNotExist(err) {
		t.Fatalf("refresh race did not remove test entry: %v", err)
	}
}

func TestArchiveJobsUnreadableSubtreeDoesNotSkipOtherJobs(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can read mode-000 directories")
	}
	f := newArchiveFixture(t, noAgents)
	bad := jobDir(t, f.jobs, "bad-job", 20*24*time.Hour)
	private := filepath.Join(bad, "private")
	writeFile(t, filepath.Join(private, "contents.txt"), "inaccessible")
	if err := os.Chmod(private, 0); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(private, 0o755) })
	badEvents := jobDir(t, f.jobs, "bad-events", 20*24*time.Hour)
	eventsDir := filepath.Join(badEvents, "events")
	if err := os.Chmod(eventsDir, 0); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(eventsDir, 0o755) })
	jobDir(t, f.jobs, "good-job", 20*24*time.Hour)
	err := f.s.ArchiveJobs(context.Background(), "", 14*24*time.Hour, Options{Shadow: true})
	if err == nil {
		t.Fatal("unreadable job should have an error row")
	}
	if !strings.Contains(f.out.String(), `"job":"bad-job","result":"error"`) || !strings.Contains(f.out.String(), `"job":"bad-events","result":"error"`) || !strings.Contains(f.out.String(), `"job":"good-job","result":"would-archive"`) {
		t.Fatalf("one unreadable job affected other rows: %s", f.out.String())
	}
}

func TestArchiveJobsUnreadableReadSkipsAndContinues(t *testing.T) {
	f := newArchiveFixture(t, noAgents)
	bad := jobDir(t, f.jobs, "bad-job", 20*24*time.Hour)
	if err := os.RemoveAll(filepath.Join(bad, "events")); err != nil {
		t.Fatal(err)
	}
	f.run.failTarDir = bad
	f.run.failCatPath = "brief.md"
	jobDir(t, f.jobs, "good-job", 20*24*time.Hour)
	if err := f.s.ArchiveJobs(context.Background(), "", 14*24*time.Hour, Options{Shadow: true}); err != nil {
		t.Fatalf("unreadable job failed the run: %v", err)
	}
	for _, want := range []string{`"job":"bad-job","result":"skipped","reason":"unreadable: cat brief.md: cat exit status 1"`, `"job":"good-job","result":"would-archive"`} {
		if !strings.Contains(f.out.String(), want) {
			t.Fatalf("missing %s in output: %s", want, f.out.String())
		}
	}
	if f.run.probes != 1 {
		t.Fatalf("diagnosis commands = %d, want exactly 1", f.run.probes)
	}
}

// Only a cat that exits exactly 1 makes a file unreadable; 126, 127 and 137
// (and 255 from a transport) are run errors, whether they come from the batch
// read or from the diagnosis that names the file.
func TestArchiveJobsUnreadableExitCodesOtherThanOneRemainRunErrors(t *testing.T) {
	for _, rc := range []int{126, 127, 137, 255} {
		t.Run(strconv.Itoa(rc), func(t *testing.T) {
			f := newArchiveFixture(t, noAgents)
			bad := jobDir(t, f.jobs, "bad-job", 20*24*time.Hour)
			if err := os.RemoveAll(filepath.Join(bad, "events")); err != nil {
				t.Fatal(err)
			}
			f.run.failTarDir = bad
			f.run.failCatPath = "brief.md"
			f.run.failCatRC = rc
			if err := f.s.ArchiveJobs(context.Background(), "", 14*24*time.Hour, Options{Shadow: true}); err == nil {
				t.Fatalf("cat status %d must fail the run", rc)
			}
			if !strings.Contains(f.out.String(), `"job":"bad-job","result":"error"`) || strings.Contains(f.out.String(), "unreadable") {
				t.Fatalf("cat status %d was not a run error: %s", rc, f.out.String())
			}
		})
	}
}

func TestArchiveJobsBatchReadTransportExit255IsARunErrorWithoutDiagnosis(t *testing.T) {
	f := newArchiveFixture(t, noAgents)
	bad := jobDir(t, f.jobs, "bad-job", 20*24*time.Hour)
	if err := os.RemoveAll(filepath.Join(bad, "events")); err != nil {
		t.Fatal(err)
	}
	f.run.failTarDir = bad
	f.run.failTarCode = 255
	if err := f.s.ArchiveJobs(context.Background(), "", 14*24*time.Hour, Options{Shadow: true}); err == nil {
		t.Fatal("batch read exit 255 must fail the run")
	}
	if f.run.probes != 0 {
		t.Fatalf("exit 255 ran the diagnosis %d times, want 0", f.run.probes)
	}
}

func TestArchiveJobsDiagnosisTransportFailureRemainsRunError(t *testing.T) {
	f := newArchiveFixture(t, noAgents)
	bad := jobDir(t, f.jobs, "bad-job", 20*24*time.Hour)
	if err := os.RemoveAll(filepath.Join(bad, "events")); err != nil {
		t.Fatal(err)
	}
	f.run.failTarDir = bad
	f.run.failCatPath = "brief.md"
	f.run.failProbeExit = 255
	if err := f.s.ArchiveJobs(context.Background(), "", 14*24*time.Hour, Options{Shadow: true}); err == nil {
		t.Fatal("diagnosis exit 255 must fail the run")
	}
	if !strings.Contains(f.out.String(), `"job":"bad-job","result":"error"`) {
		t.Fatalf("transport failure was not recorded as a run error: %s", f.out.String())
	}
}

func TestReapArchiveUnreadableTaskReadRemainsRunError(t *testing.T) {
	f := newArchiveFixture(t, noAgents)
	jobDir(t, f.jobs, "bad-job", 20*24*time.Hour)
	f.run.failCatPath = "00004-job.task_link.json"
	rec := reapReceipt{Host: "local", Job: "bad-job"}
	f.s.archiveRechecked(context.Background(), &reapHost{host: f.s.Config.Hosts[0]}, f.jobs, "bad-job", false, &rec)
	if rec.Result != "error" || !strings.Contains(rec.Reason, "unreadable: cat events/00004-job.task_link.json") {
		t.Fatalf("reap archive row = %+v, want error for the same unreadable task read", rec)
	}
}

// budgetClock is a run clock that is past the budget from the moment the
// first row for job "first" is printed, so the gate's next look sees a spent
// budget and nothing before it moved time.
func budgetClock(f archiveFixture, base time.Time, budget time.Duration) func() time.Time {
	return func() time.Time {
		if strings.Contains(f.out.String(), `"job":"first","result":`) {
			return base.Add(budget)
		}
		return base
	}
}

func TestArchiveJobsBudgetSpentOnHostALastJobRunsNoCommandOnHostB(t *testing.T) {
	f := newArchiveFixture(t, noAgents)
	f.s.Config.Reap.Archive.MaxRun = "2s"
	jobDir(t, f.jobs, "first", 20*24*time.Hour)
	otherJobs := filepath.Join(filepath.Dir(f.jobs), "other-jobs")
	if err := os.MkdirAll(otherJobs, 0o755); err != nil {
		t.Fatal(err)
	}
	jobDir(t, otherJobs, "third", 20*24*time.Hour)
	f.s.Config.Hosts = append(f.s.Config.Hosts, reap.Host{Name: "other", Jobs: otherJobs})
	base := time.Now()
	clock := budgetClock(f, base, time.Hour)
	stopAt := -1
	f.s.Now = func() time.Time {
		// The first look after host A's last row marks the stop point.
		if stopAt < 0 && strings.Contains(f.out.String(), `"job":"first","result":`) {
			stopAt = f.run.calls
		}
		return clock()
	}
	if err := f.s.ArchiveJobs(context.Background(), "", 14*24*time.Hour, Options{Shadow: true}); err != nil {
		t.Fatalf("budget stop failed the run: %v", err)
	}
	if stopAt < 0 {
		t.Fatal("budget never ran out after host A's last job")
	}
	if f.run.calls != stopAt {
		t.Fatalf("runner calls after the budget ran out: %d more", f.run.calls-stopAt)
	}
	out := f.out.String()
	if !strings.Contains(out, `"job":"first","result":"would-archive"`) || !strings.Contains(out, `"stopped_on_budget":true`) || !strings.Contains(out, `"unscanned_hosts":["other"]`) {
		t.Fatalf("budget summary is wrong: %s", out)
	}
	if strings.Contains(out, `"job":"third"`) {
		t.Fatalf("host B was walked after the budget: %s", out)
	}
	if b, err := os.ReadFile(filepath.Join(f.s.Config.StateDir, archiveNextHostFile)); err != nil || string(b) != "other\n" {
		t.Fatalf("next-host state = %q, %v; want %q", b, err, "other\n")
	}
}

func TestArchiveJobsNextRunStartsAtHostAfterBudgetStop(t *testing.T) {
	f := newArchiveFixture(t, noAgents)
	f.s.Config.Reap.Archive.MaxRun = "2s"
	jobDir(t, f.jobs, "first", 20*24*time.Hour)
	otherJobs := filepath.Join(filepath.Dir(f.jobs), "other-jobs")
	if err := os.MkdirAll(otherJobs, 0o755); err != nil {
		t.Fatal(err)
	}
	jobDir(t, otherJobs, "third", 20*24*time.Hour)
	f.s.Config.Hosts = append(f.s.Config.Hosts, reap.Host{Name: "other", Jobs: otherJobs})
	base := time.Now()
	f.s.Now = budgetClock(f, base, time.Hour)
	if err := f.s.ArchiveJobs(context.Background(), "", 14*24*time.Hour, Options{Shadow: true}); err != nil {
		t.Fatal(err)
	}
	f.out.Reset()
	f.s.Config.Reap.Archive.MaxRun = ""
	f.s.Now = func() time.Time { return base }
	if err := f.s.ArchiveJobs(context.Background(), "", 14*24*time.Hour, Options{Shadow: true}); err != nil {
		t.Fatal(err)
	}
	out := f.out.String()
	if i, j := strings.Index(out, `"host":"other"`), strings.Index(out, `"host":"local"`); i < 0 || j < 0 || i > j {
		t.Fatalf("second run did not start at host other: %s", out)
	}
	if _, err := os.Stat(filepath.Join(f.s.Config.StateDir, archiveNextHostFile)); !os.IsNotExist(err) {
		t.Fatalf("a complete run must clear the next-host state, stat err = %v", err)
	}
}

// seedNextHost writes a next-host state naming host and backdates it, so a
// test can tell whether a run touched the file.
func seedNextHost(t *testing.T, f archiveFixture, host string) string {
	t.Helper()
	if err := os.MkdirAll(f.s.Config.StateDir, 0o755); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(f.s.Config.StateDir, archiveNextHostFile)
	writeFile(t, file, host+"\n")
	old := time.Now().Add(-48 * time.Hour)
	if err := os.Chtimes(file, old, old); err != nil {
		t.Fatal(err)
	}
	return file
}

func TestArchiveJobsDryRunPreviewsRotatedOrderAndLeavesNextHostState(t *testing.T) {
	f := newArchiveFixture(t, noAgents)
	jobDir(t, f.jobs, "first", 20*24*time.Hour)
	otherJobs := filepath.Join(filepath.Dir(f.jobs), "other-jobs")
	if err := os.MkdirAll(otherJobs, 0o755); err != nil {
		t.Fatal(err)
	}
	jobDir(t, otherJobs, "third", 20*24*time.Hour)
	f.s.Config.Hosts = append(f.s.Config.Hosts, reap.Host{Name: "other", Jobs: otherJobs})
	file := seedNextHost(t, f, "other")
	before, err := os.Stat(file)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.s.ArchiveJobs(context.Background(), "", 14*24*time.Hour, Options{DryRun: true}); err != nil {
		t.Fatal(err)
	}
	out := f.out.String()
	if i, j := strings.Index(out, `"host":"other"`), strings.Index(out, `"host":"local"`); i < 0 || j < 0 || i > j {
		t.Fatalf("dry run did not preview the rotated order (host other first): %s", out)
	}
	after, err := os.Stat(file)
	if err != nil {
		t.Fatalf("dry run removed the next-host state: %v", err)
	}
	if b, _ := os.ReadFile(file); string(b) != "other\n" {
		t.Fatalf("dry run changed the next-host state to %q", b)
	}
	if !after.ModTime().Equal(before.ModTime()) {
		t.Fatalf("dry run touched the next-host state: mtime %v -> %v", before.ModTime(), after.ModTime())
	}
}

func TestArchiveJobsApplyBudgetStopUpdatesNextHostState(t *testing.T) {
	f := newArchiveFixture(t, noAgents)
	f.s.Config.Reap.Archive.MaxRun = "2s"
	jobDir(t, f.jobs, "first", 20*24*time.Hour)
	otherJobs := filepath.Join(filepath.Dir(f.jobs), "other-jobs")
	if err := os.MkdirAll(otherJobs, 0o755); err != nil {
		t.Fatal(err)
	}
	jobDir(t, otherJobs, "third", 20*24*time.Hour)
	f.s.Config.Hosts = append(f.s.Config.Hosts, reap.Host{Name: "other", Jobs: otherJobs})
	// Seeded at "local", the walk is local then other. The budget runs out
	// after local's first job, so the next run should start at "other".
	file := seedNextHost(t, f, "local")
	base := time.Now()
	f.s.Now = budgetClock(f, base, time.Hour)
	if err := f.s.ArchiveJobs(context.Background(), "", 14*24*time.Hour, Options{}); err != nil {
		t.Fatal(err)
	}
	if b, err := os.ReadFile(file); err != nil || string(b) != "other\n" {
		t.Fatalf("apply budget stop left next-host state %q, %v; want %q", b, err, "other\n")
	}
}

func TestArchiveJobsApplyCrossingBudgetOnLastJobLeavesRotationReset(t *testing.T) {
	f := newArchiveFixture(t, noAgents)
	f.s.Config.Reap.Archive.MaxRun = "2s"
	jobDir(t, f.jobs, "first", 20*24*time.Hour)
	base := time.Now()
	f.s.Now = budgetClock(f, base, time.Hour)
	if err := f.s.ArchiveJobs(context.Background(), "", 14*24*time.Hour, Options{}); err != nil {
		t.Fatal(err)
	}
	// The only job finished, so no work remains: the run must reset rotation
	// instead of recording a budget stop that restarts at this host.
	if _, err := os.Stat(filepath.Join(f.s.Config.StateDir, archiveNextHostFile)); !os.IsNotExist(err) {
		t.Fatalf("apply crossing max_run on the last job left next-host state (stat err %v)", err)
	}
}

func TestArchiveJobsCancelledRunWithSpentBudgetReturnsContextError(t *testing.T) {
	f := newArchiveFixture(t, noAgents)
	f.s.Config.Reap.Archive.MaxRun = "2s"
	jobDir(t, f.jobs, "first", 20*24*time.Hour)
	base := time.Now()
	f.s.Now = func() time.Time { return base.Add(time.Hour) }
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	f.run.calls = 0
	err := f.s.ArchiveJobs(ctx, "", 14*24*time.Hour, Options{Shadow: true})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled run returned %v, want context.Canceled", err)
	}
	if f.run.calls != 0 {
		t.Fatalf("cancelled run issued %d commands", f.run.calls)
	}
	if !strings.Contains(f.out.String(), `"action":"archive-jobs"`) {
		t.Fatalf("cancelled run omitted summary row: %s", f.out.String())
	}
}

func TestArchiveJobsCancelledMidHostCountsInterruptedAndRemainingJobs(t *testing.T) {
	f := newArchiveFixture(t, noAgents)
	jobDir(t, f.jobs, "first", 20*24*time.Hour)
	jobDir(t, f.jobs, "second", 20*24*time.Hour)
	ctx, cancel := context.WithCancel(context.Background())
	f.run.afterTreeListing = cancel
	err := f.s.ArchiveJobs(ctx, "", 14*24*time.Hour, Options{Shadow: true})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled run returned %v, want context.Canceled", err)
	}
	out := f.out.String()
	if !strings.Contains(out, `"eligible_left":2`) || !strings.Contains(out, `"unscanned_hosts":["local"]`) || !strings.Contains(out, `"unscanned_host_reasons":{"local":"caller cancelled during job scan"}`) {
		t.Fatalf("cancelled mid-host summary omitted eligible work or stop host: %s", out)
	}
}

func TestArchiveJobsCancelledDuringRefreshCountsInterruptedJobs(t *testing.T) {
	for _, tc := range []struct {
		name string
		jobs []string
	}{
		{name: "two jobs", jobs: []string{"first", "second"}},
		{name: "last job", jobs: []string{"first"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newArchiveFixture(t, noAgents)
			for _, job := range tc.jobs {
				jobDir(t, f.jobs, job, 20*24*time.Hour)
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			f.s.Runner = archiveCancelAfterCommandRunner{base: f.run, match: "|| continue; printf \"%s %s %s\\0\"", cancel: cancel}
			err := f.s.ArchiveJobs(ctx, "", 14*24*time.Hour, Options{Shadow: true})
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("cancelled run returned %v, want context.Canceled", err)
			}
			out := f.out.String()
			if !strings.Contains(out, `"eligible_left":`+strconv.Itoa(len(tc.jobs))) || !strings.Contains(out, `"unscanned_hosts":["local"]`) || !strings.Contains(out, `"errors":2`) {
				t.Fatalf("refresh cancellation omitted pending work or stop host: %s", out)
			}
			if !strings.Contains(out, `"job":"first","result":"error","reason":"caller cancelled during job reads:`) {
				t.Fatalf("refresh cancellation omitted the interrupted job row: %s", out)
			}
			if !strings.Contains(err.Error(), "job first: caller cancelled during job reads:") {
				t.Fatalf("refresh cancellation error omitted interrupted job: %v", err)
			}
			log, readErr := os.ReadFile(filepath.Join(f.s.Config.StateDir, "archive-jobs.jsonl"))
			if readErr != nil {
				t.Fatal(readErr)
			}
			if !strings.Contains(string(log), `"job":"first","result":"error","reason":"caller cancelled during job reads:`) {
				t.Fatalf("refresh cancellation did not persist the interrupted job row: %s", log)
			}
		})
	}
}

func TestArchiveJobsCancelledDuringPlanCountsInterruptedJobs(t *testing.T) {
	f := newArchiveFixture(t, noAgents)
	jobDir(t, f.jobs, "first", 20*24*time.Hour)
	jobDir(t, f.jobs, "second", 20*24*time.Hour)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	f.s.Runner = archiveCancelAfterCommandRunner{base: f.run, match: "cat " + filepath.Join(f.jobs, "first", "events", "00004-job.task_link.json"), cancel: cancel}
	err := f.s.ArchiveJobs(ctx, "", 14*24*time.Hour, Options{Shadow: true})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled run returned %v, want context.Canceled", err)
	}
	out := f.out.String()
	if !strings.Contains(out, `"eligible_left":2`) || !strings.Contains(out, `"unscanned_hosts":["local"]`) || !strings.Contains(out, `"errors":2`) {
		t.Fatalf("plan cancellation omitted pending work or stop host: %s", out)
	}
	if !strings.Contains(out, `"job":"first","result":"error","reason":"caller cancelled during hk reads:`) {
		t.Fatalf("plan cancellation omitted the interrupted job row: %s", out)
	}
	if !strings.Contains(err.Error(), "job first: caller cancelled during hk reads:") {
		t.Fatalf("plan cancellation error omitted interrupted job: %v", err)
	}
	log, readErr := os.ReadFile(filepath.Join(f.s.Config.StateDir, "archive-jobs.jsonl"))
	if readErr != nil {
		t.Fatal(readErr)
	}
	if !strings.Contains(string(log), `"job":"first","result":"error","reason":"caller cancelled during hk reads:`) {
		t.Fatalf("plan cancellation did not persist the interrupted job row: %s", log)
	}
}

func TestArchiveJobsCancelledDuringApplyRecordsRowAndCountsPending(t *testing.T) {
	f := newArchiveFixture(t, noAgents)
	jobDir(t, f.jobs, "first", 20*24*time.Hour)
	jobDir(t, f.jobs, "second", 20*24*time.Hour)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	f.s.Runner = archiveCancelAfterCommandRunner{base: f.run, match: `mv -f "$1.partial" "$1"`, cancel: cancel}
	err := f.s.ArchiveJobs(ctx, "", 14*24*time.Hour, Options{})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled run returned %v, want context.Canceled", err)
	}
	out := f.out.String()
	if !strings.Contains(out, `"eligible_left":2`) || !strings.Contains(out, `"unscanned_hosts":["local"]`) || !strings.Contains(out, `"errors":2`) {
		t.Fatalf("apply cancellation omitted pending work or stop host: %s", out)
	}
	if !strings.Contains(err.Error(), "job first: caller cancelled during archive apply:") {
		t.Fatalf("apply cancellation error omitted interrupted job: %v", err)
	}
	log, readErr := os.ReadFile(filepath.Join(f.s.Config.StateDir, "archive-jobs.jsonl"))
	if readErr != nil {
		t.Fatal(readErr)
	}
	if !strings.Contains(string(log), `"action":"archive-job","host":"local","job":"first","result":"error","reason":"caller cancelled during archive apply:`) || !strings.Contains(string(log), `"manifest_sha256"`) {
		t.Fatalf("apply cancellation did not persist a cancelled partial archive row: %s", log)
	}
}

func TestArchiveJobsSummaryNamesUnscannedHostsAndEligibleScope(t *testing.T) {
	f := newArchiveFixture(t, noAgents)
	f.s.Config.Reap.Archive.MaxRun = "2s"
	jobDir(t, f.jobs, "first", 20*24*time.Hour)
	jobDir(t, f.jobs, "second", 20*24*time.Hour)
	otherJobs := filepath.Join(filepath.Dir(f.jobs), "other-jobs")
	if err := os.MkdirAll(otherJobs, 0o755); err != nil {
		t.Fatal(err)
	}
	jobDir(t, otherJobs, "third", 20*24*time.Hour)
	f.s.Config.Hosts = append(f.s.Config.Hosts, reap.Host{Name: "other", Jobs: otherJobs})
	base := time.Now()
	f.s.Now = budgetClock(f, base, time.Hour)
	if err := f.s.ArchiveJobs(context.Background(), "", 14*24*time.Hour, Options{Shadow: true}); err != nil {
		t.Fatal(err)
	}
	out := f.out.String()
	if !strings.Contains(out, `"unscanned_hosts":["local","other"]`) || !strings.Contains(out, `"eligible_left":1`) || !strings.Contains(out, `"eligible_left_scope":"`+archiveEligibleScope+`"`) {
		t.Fatalf("summary does not name unscanned hosts or scope eligible_left: %s", out)
	}
	if strings.Contains(out, `"job":"third"`) {
		t.Fatalf("unscanned host was scanned to count it: %s", out)
	}
}

func TestArchiveJobsSummaryScopeWhenNoHostIsReached(t *testing.T) {
	f := newArchiveFixture(t, noAgents)
	f.s.Config.Reap.Archive.MaxRun = "2s"
	otherJobs := filepath.Join(filepath.Dir(f.jobs), "other-jobs")
	if err := os.MkdirAll(otherJobs, 0o755); err != nil {
		t.Fatal(err)
	}
	f.s.Config.Hosts = append(f.s.Config.Hosts, reap.Host{Name: "other", Jobs: otherJobs})
	base := time.Now()
	calls := 0
	f.s.Now = func() time.Time {
		calls++
		if calls > 1 {
			return base.Add(2 * time.Second)
		}
		return base
	}
	if err := f.s.ArchiveJobs(context.Background(), "", 14*24*time.Hour, Options{Shadow: true}); err != nil {
		t.Fatal(err)
	}
	out := f.out.String()
	if !strings.Contains(out, `"stopped_on_budget":true`) || !strings.Contains(out, `"unscanned_hosts":["local","other"]`) || !strings.Contains(out, `"eligible_left":0`) || !strings.Contains(out, `"eligible_left_scope":"`+archiveEligibleScope+`"`) {
		t.Fatalf("summary has incorrect scope when no host was reached: %s", out)
	}
	if f.run.calls != 0 {
		t.Fatalf("budget stop before first host issued %d commands", f.run.calls)
	}
}

func TestArchiveJobsCompletedSummaryScope(t *testing.T) {
	f := newArchiveFixture(t, noAgents)
	jobDir(t, f.jobs, "old-job", 20*24*time.Hour)
	if err := f.s.ArchiveJobs(context.Background(), "", 14*24*time.Hour, Options{Shadow: true}); err != nil {
		t.Fatal(err)
	}
	out := f.out.String()
	if !strings.Contains(out, `"stopped_on_budget":false`) || strings.Contains(out, `"unscanned_hosts"`) || !strings.Contains(out, `"eligible_left_scope":"`+archiveEligibleScope+`"`) {
		t.Fatalf("completed run summary has incorrect scope: %s", out)
	}
}

func TestArchiveJobsFailedBatchReadProbesAreBounded(t *testing.T) {
	f := newArchiveFixture(t, noAgents)
	bad := jobDir(t, f.jobs, "many-files", 20*24*time.Hour)
	if err := os.RemoveAll(filepath.Join(bad, "events")); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 300; i++ {
		file := filepath.Join(bad, fmt.Sprintf("file-%03d.md", i))
		writeFile(t, file, "body")
		old := time.Now().Add(-20 * 24 * time.Hour)
		if err := os.Chtimes(file, old, old); err != nil {
			t.Fatal(err)
		}
	}
	f.run.failTarDir = bad
	if err := f.s.ArchiveJobs(context.Background(), "", 14*24*time.Hour, Options{Shadow: true}); err == nil {
		t.Fatal("generic batch read failure should remain an error")
	}
	// No bisection: one batch read, then one diagnosis command that finds no
	// unreadable file, so the batch error stays a run error.
	if f.run.tarProbes != 1 || f.run.probes != 1 {
		t.Fatalf("failed batch read issued %d tar and %d diagnosis commands, want 1 and 1", f.run.tarProbes, f.run.probes)
	}
}

func TestArchiveJobsRefreshesFinishedStateBeforePlanning(t *testing.T) {
	f := newArchiveFixture(t, noAgents)
	dir := jobDir(t, f.jobs, "restarted", 20*24*time.Hour)
	f.run.afterTreeListing = func() {
		if err := os.Remove(filepath.Join(dir, "events", "00005-job.completed.json")); err != nil {
			t.Fatal(err)
		}
		writeFile(t, filepath.Join(dir, "events", "00006-job.placement.json"), `{}`)
	}
	if err := f.s.ArchiveJobs(context.Background(), "", 14*24*time.Hour, Options{Shadow: true}); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(f.out.String(), `"job":"restarted","result":"skipped","reason":"not-finished"`) {
		t.Fatalf("refreshed restart was not skipped: %s", f.out.String())
	}
	if f.run.script.called("git") {
		t.Fatal("refreshed unfinished job entered remaining planning")
	}
}

func TestArchiveJobsHostListingOutputDoesNotScaleWithJobFiles(t *testing.T) {
	f := newArchiveFixture(t, noAgents)
	dir := jobDir(t, f.jobs, "many-files", time.Hour)
	for i := 0; i < 500; i++ {
		writeFile(t, filepath.Join(dir, fmt.Sprintf("file-%04d.txt", i)), "x")
	}
	if err := f.s.ArchiveJobs(context.Background(), "", 14*24*time.Hour, Options{Shadow: true}); err != nil {
		t.Fatal(err)
	}
	if f.run.treeBytes > 1024 {
		t.Fatalf("host listing summary bytes = %d, want <= 1024", f.run.treeBytes)
	}
	if !strings.Contains(f.out.String(), `"job":"many-files","result":"skipped","reason":"too-new"`) {
		t.Fatalf("missing too-new row: %s", f.out.String())
	}
}

func writeFile(t *testing.T, p, body string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
}

func jobDir(t *testing.T, jobs, name string, age time.Duration) string {
	t.Helper()
	dir := filepath.Join(jobs, name)
	writeFile(t, filepath.Join(dir, "brief.md"), "# brief\n")
	writeFile(t, filepath.Join(dir, "report.md"), "# report\n")
	writeFile(t, filepath.Join(dir, "events", "00004-job.task_link.json"), `{"payload":{"task_id":"77"}}`)
	writeFile(t, filepath.Join(dir, "events", "00005-job.completed.json"), `{}`)
	writeFile(t, filepath.Join(dir, ".env"), "SECRET=1\n")
	old := time.Now().Add(-age)
	_ = filepath.Walk(dir, func(p string, _ os.FileInfo, _ error) error { return os.Chtimes(p, old, old) })
	return dir
}

type archiveFixture struct {
	s     *Service
	run   *archiveRunner
	hk    *hktest.Server
	out   *bytes.Buffer
	jobs  string
	drive string
}

// hkCalls counts the requests the fake hk received.
func (f archiveFixture) hkCalls() int { return len(f.hk.Requests()) }

// comments returns the bodies of the hk comments posted so far.
func (f archiveFixture) comments() []string {
	var out []string
	for _, c := range f.hk.Comments() {
		out = append(out, c.Body)
	}
	return out
}

func newArchiveFixture(t *testing.T, agents string) archiveFixture {
	t.Helper()
	for _, tool := range []string{"bash", "tar", "find", "xargs"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skip(tool + " not available")
		}
	}
	root := t.TempDir()
	f := archiveFixture{jobs: filepath.Join(root, "jobs"), drive: filepath.Join(root, "drive"), out: &bytes.Buffer{}, hk: hktest.New(t)}
	f.hk.SetTask(77, `{"id":77,"state":"merged","refs":{}}`)
	panes := `{"result":{"panes":[]}}`
	f.run = &archiveRunner{script: &scriptRunner{outs: map[string]string{
		key("herdr", "agent", "list"): agents,
		key("herdr", "pane", "list"):  panes,
	}}}
	f.run.script.outs[archiveSessionsKey] = `{"sessions":[{"name":"default","running":true}]}`
	addArchiveSession(f.run.script, "default", agents, panes)
	c := repoConfig(filepath.Join(root, "state"))
	c.Hosts = []reap.Host{{Name: "local", Jobs: f.jobs}}
	c.Reap.Archive = config.Archive{Enabled: true, DriveDir: f.drive, TextMaxBytes: 1 << 20, MinAge: "24h"}
	f.s = &Service{Config: c, GH: &reapGH{}, Runner: f.run, Sink: &fakeSink{}, Notifier: &fakeNotifier{}, Out: f.out}
	t.Cleanup(func() {
		if len(f.run.hkCLI) > 0 {
			t.Errorf("hk CLI subprocesses run: %q", f.run.hkCLI)
		}
		for _, r := range f.hk.Requests() {
			if r.Auth != "Bearer "+hktest.Token {
				t.Errorf("%s: Authorization %q", r.Route(), r.Auth)
			}
		}
	})
	return f
}

// withJobs points the fixture's hk sink at the given job states; a job dir
// with no entry reads as a missing record.
func (f archiveFixture) withJobs(t *testing.T, states map[string]string) {
	t.Helper()
	sink, ok := f.s.Sink.(*jobSink)
	if !ok {
		sink = &jobSink{jobs: map[string]string{}, recs: map[string]integrations.JobRecord{}}
		f.s.Sink = sink
	}
	for job, state := range states {
		rec := sink.recs[job]
		rec.State = state
		sink.recs[job] = rec
	}
}

const noAgents = `{"result":{"agents":[]}}`

// seedArchive writes one archive-job row, standing in for a prior pass, so a
// test can age a sighting without waiting out min_age.
func (f archiveFixture) seedArchive(t *testing.T, job, result, reason string, at time.Time) {
	t.Helper()
	b, _ := json.Marshal(reapReceipt{Time: at, Action: "archive-job", Repo: "example/project", Host: "local", Job: job, Result: result, Reason: reason})
	p := f.s.reapLog("example/project")
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	file, err := os.OpenFile(p, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.Write(append(b, '\n')); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
}

func (f archiveFixture) rows(t *testing.T) []reapReceipt {
	t.Helper()
	all, err := f.s.reapReceipts("example/project")
	if err != nil {
		t.Fatal(err)
	}
	var out []reapReceipt
	for _, r := range all {
		if r.Action == "archive-job" {
			out = append(out, r)
		}
	}
	return out
}

func TestReapArchivesGoneJobOnceAndDeletesIt(t *testing.T) {
	f := newArchiveFixture(t, noAgents)
	dir := jobDir(t, f.jobs, "wk-7", 48*time.Hour)
	f.withJobs(t, map[string]string{"wk-7": "completed"})
	// The first pass sights the ended job — pane gone, events finished —
	// and records the sighting without touching the dir.
	if err := f.s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
		t.Fatal(err)
	}
	rows := f.rows(t)
	if len(rows) != 1 || rows[0].Result != "skipped" || rows[0].Reason != "awaiting-min-age" {
		t.Fatalf("rows = %+v", rows)
	}
	if _, err := os.Stat(filepath.Join(dir, "report.md")); err != nil {
		t.Fatal("job dir touched before min_age")
	}
	if f.hkCalls() != 0 {
		t.Fatal("sighting called hk")
	}
	// A repeat pass before min_age writes nothing new.
	if err := f.s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
		t.Fatal(err)
	}
	if len(f.rows(t)) != 1 {
		t.Fatalf("sighting rewritten: %+v", f.rows(t))
	}
	// Once the sighting ages out, the job archives and deletes.
	f.s.Now = func() time.Time { return time.Now().Add(48 * time.Hour) }
	if err := f.s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
		t.Fatal(err)
	}
	rows = f.rows(t)
	if len(rows) != 2 {
		t.Fatalf("rows = %+v", rows)
	}
	got := rows[1]
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatalf("job dir kept: %v", err)
	}
	if got.Result != "archived" || got.Archive == nil || !got.Archive.Deleted {
		t.Fatalf("rows = %+v", rows)
	}
	if ex := got.Archive.Excluded; len(ex) != 1 || ex[0] != ".env" {
		t.Fatalf("excluded = %v", ex)
	}
	if _, err := os.Stat(filepath.Join(got.Archive.Dest, "manifest.json")); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(got.Archive.Dest, ".env")); !os.IsNotExist(err) {
		t.Fatal("credential file reached drive")
	}
	if c := f.comments(); len(c) != 1 || !strings.Contains(c[0], "archive/77/wk-7") {
		t.Fatalf("hk comments = %q", c)
	}
	calls := f.hkCalls()
	if err := f.s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
		t.Fatal(err)
	}
	if f.hkCalls() != calls || len(f.rows(t)) != 2 {
		t.Fatal("an archived job was processed again")
	}
}

func TestReapArchiveShadowOnlyPlans(t *testing.T) {
	f := newArchiveFixture(t, noAgents)
	dir := jobDir(t, f.jobs, "wk-7", 48*time.Hour)
	f.withJobs(t, map[string]string{"wk-7": "completed"})
	f.seedArchive(t, "wk-7", "skipped", "awaiting-min-age", time.Now().Add(-48*time.Hour))
	if err := f.s.Reap(context.Background(), testRepo, 0, Options{Shadow: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dir, "report.md")); err != nil {
		t.Fatal("shadow reap touched the job dir")
	}
	if f.hkCalls() != 0 {
		t.Fatal("shadow reap called hk")
	}
	rows := f.rows(t)
	if len(rows) != 2 || rows[1].Result != "would-archive" {
		t.Fatalf("rows = %+v", rows)
	}
	// A second shadow pass plans nothing new: one shadow plan per job.
	if err := f.s.Reap(context.Background(), testRepo, 0, Options{Shadow: true}); err != nil {
		t.Fatal(err)
	}
	if len(f.rows(t)) != 2 || f.hkCalls() != 0 {
		t.Fatalf("shadow replanned: %+v", f.rows(t))
	}
	var plan map[string]any
	for _, line := range strings.Split(f.out.String(), "\n") {
		if strings.Contains(line, `"archive-plan"`) {
			_ = json.Unmarshal([]byte(line), &plan)
		}
	}
	if plan == nil || plan["delete"] != dir || !strings.Contains(f.out.String(), `"excluded":[".env"]`) {
		t.Fatalf("dry-run plan missing upload/excluded/delete listing:\n%s", f.out.String())
	}
}

func TestReapArchiveKeepsLiveActiveAndUnfinished(t *testing.T) {
	for name, tc := range map[string]struct {
		agents string
		active bool
		inDir  bool
		setup  func(t *testing.T, f archiveFixture)
		want   string
	}{
		"live-pane":   {`{"result":{"agents":[{"pane_id":"w2:p1","name":"wk-7","agent_status":"working","cwd":"/elsewhere"}]}}`, false, false, nil, "skipped|pane-live"},
		"pane-in-dir": {`{"result":{"agents":[{"pane_id":"w2:p1","name":"other","agent_status":"working","cwd":"/x"}]}}`, false, true, nil, "skipped|pane-live"},
		"job-active":  {noAgents, true, false, nil, "skipped|job-active"},
		"unfinished": {noAgents, false, false, func(t *testing.T, f archiveFixture) {
			if err := os.Remove(filepath.Join(f.jobs, "wk-7", "events", "00005-job.completed.json")); err != nil {
				t.Fatal(err)
			}
		}, "skipped|not-finished"},
	} {
		t.Run(name, func(t *testing.T) {
			f := newArchiveFixture(t, tc.agents)
			dir := jobDir(t, f.jobs, "wk-7", 48*time.Hour)
			f.withJobs(t, map[string]string{"wk-7": "completed"})
			if tc.inDir {
				f.run.script = &scriptRunner{outs: map[string]string{
					key("herdr", "agent", "list"): tc.agents,
					key("herdr", "pane", "list"):  `{"result":{"panes":[{"pane_id":"w2:p1","cwd":"` + dir + `"}]}}`,
				}}
			}
			if tc.setup != nil {
				tc.setup(t, f)
			}
			if tc.active {
				f.s.Sink = &jobSink{recs: map[string]integrations.JobRecord{"wk-7": {State: "spawned", Role: "worker"}}}
			}
			_ = f.s.Reap(context.Background(), testRepo, 0, Options{})
			if _, err := os.Stat(filepath.Join(dir, "report.md")); err != nil {
				t.Fatal("job dir lost")
			}
			rows := f.rows(t)
			got := ""
			if len(rows) > 0 {
				got = rows[len(rows)-1].Result + "|" + rows[len(rows)-1].Reason
			}
			if got != tc.want || f.hkCalls() != 0 {
				t.Fatalf("row = %q, hk calls = %d", got, f.hkCalls())
			}
		})
	}
}

// A job dir no hk record names waits as job-unknown, however finished its
// events look: without hk proof of a terminal job the dir is not archived.
func TestReapArchiveSkipsJobWithoutRecord(t *testing.T) {
	f := newArchiveFixture(t, noAgents)
	dir := jobDir(t, f.jobs, "wk-7", 48*time.Hour)
	if err := f.s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
		t.Fatal(err)
	}
	rows := f.rows(t)
	if len(rows) != 1 || rows[0].Result != "skipped" || rows[0].Reason != "job-unknown" {
		t.Fatalf("rows = %+v", rows)
	}
	if _, err := os.Stat(filepath.Join(dir, "report.md")); err != nil {
		t.Fatal("job dir touched without hk proof")
	}
	// Once the sighting ages out the job still waits: the row is not rewritten.
	f.s.Now = func() time.Time { return time.Now().Add(48 * time.Hour) }
	if err := f.s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
		t.Fatal(err)
	}
	if len(f.rows(t)) != 1 || f.hkCalls() != 0 {
		t.Fatalf("rows = %+v hk calls = %d", f.rows(t), f.hkCalls())
	}
}

func TestArchiveJobsBacklog(t *testing.T) {
	f := newArchiveFixture(t, `{"result":{"agents":[{"pane_id":"w2:p1","name":"live-1","agent_status":"working","cwd":"/x"}]}}`)
	old := jobDir(t, f.jobs, "old-1", 20*24*time.Hour)
	fresh := jobDir(t, f.jobs, "new-1", time.Hour)
	live := jobDir(t, f.jobs, "live-1", 20*24*time.Hour)
	if err := f.s.ArchiveJobs(context.Background(), "", 14*24*time.Hour, Options{Shadow: true}); err != nil {
		t.Fatal(err)
	}
	if f.hkCalls() != 0 {
		t.Fatal("plan-only run called hk")
	}
	if err := f.s.ArchiveJobs(context.Background(), "", 14*24*time.Hour, Options{}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(old); !os.IsNotExist(err) {
		t.Fatal("old job kept")
	}
	for _, d := range []string{fresh, live} {
		if _, err := os.Stat(filepath.Join(d, "report.md")); err != nil {
			t.Fatalf("%s touched", d)
		}
	}
	log, _ := os.ReadFile(filepath.Join(f.s.Config.StateDir, "archive-jobs.jsonl"))
	for _, want := range []string{`"job":"new-1","result":"skipped","reason":"too-new"`, `"job":"live-1","result":"skipped","reason":"pane-live"`, `"job":"old-1","result":"would-archive"`, `"job":"old-1","result":"archived"`} {
		if !strings.Contains(string(log), want) {
			t.Errorf("archive-jobs.jsonl lacks %s:\n%s", want, log)
		}
	}
	f.s.Config.Reap.Archive.Enabled = false
	if err := f.s.ArchiveJobs(context.Background(), "", time.Hour, Options{}); err == nil {
		t.Fatal("archive-jobs ran with archive disabled")
	}
}

func TestArchiveJobsDeletesUnsafeNestedCheckout(t *testing.T) {
	f := newArchiveFixture(t, noAgents)
	dir := jobDir(t, f.jobs, "unsafe-checkout", 20*24*time.Hour)
	if err := os.RemoveAll(filepath.Join(dir, "events")); err != nil {
		t.Fatal(err)
	}
	writeFile(t, filepath.Join(dir, "wt", ".git"), "gitdir: missing\n")
	old := time.Now().Add(-20 * 24 * time.Hour)
	_ = filepath.Walk(dir, func(p string, _ os.FileInfo, _ error) error { return os.Chtimes(p, old, old) })
	if err := f.s.ArchiveJobs(context.Background(), "", 14*24*time.Hour, Options{}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatalf("unsafe source remains: %v", err)
	}
	log, err := os.ReadFile(filepath.Join(f.s.Config.StateDir, "archive-jobs.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(log), `"result":"archived"`) || !strings.Contains(string(log), `"deleted":true`) {
		t.Fatalf("archive completion row missing: %s", log)
	}
}

func TestArchiveExcludesAndFinishedJobs(t *testing.T) {
	f := newArchiveFixture(t, noAgents)
	f.s.Config.Reap.Archive.Exclude = []string{"pw-rollout-*", "pw-hk*", "events-lane"}
	for _, name := range []string{"pw-rollout-x", "pw-hk1", "events-lane", "done-job", "open-job"} {
		jobDir(t, f.jobs, name, 20*24*time.Hour)
	}
	writeFile(t, filepath.Join(f.jobs, "done-job", "events", "00005-job.completed.json"), `{}`)
	if err := os.Remove(filepath.Join(f.jobs, "open-job", "events", "00005-job.completed.json")); err != nil {
		t.Fatal(err)
	}
	writeFile(t, filepath.Join(f.jobs, "open-job", "events", "00005-job.placement.json"), `{}`)
	f.withJobs(t, map[string]string{"done-job": "completed", "open-job": "completed"})
	if err := f.s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
		t.Fatal(err)
	}
	rows := f.rows(t)
	got := map[string]string{}
	for _, row := range rows {
		if row.Action == "archive-job" {
			got[row.Job] = row.Result + "|" + row.Reason
		}
	}
	if got["pw-hk1"] != "skipped|excluded-name" || got["done-job"] != "skipped|awaiting-min-age" || got["open-job"] != "skipped|not-finished" {
		t.Fatalf("reap archive outcomes = %v", got)
	}
	// Once the sighting ages out, the finished job archives; the unfinished
	// one keeps its row without writing a new one.
	f.s.Now = func() time.Time { return time.Now().Add(48 * time.Hour) }
	if err := f.s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
		t.Fatal(err)
	}
	rows = f.rows(t)
	got = map[string]string{}
	for _, row := range rows {
		if row.Action == "archive-job" {
			got[row.Job] = row.Result + "|" + row.Reason
		}
	}
	if got["done-job"] != "archived|" || got["open-job"] != "skipped|not-finished" {
		t.Fatalf("reap archive outcomes after min_age = %v", got)
	}
	if _, err := os.Stat(filepath.Join(f.jobs, "done-job")); !os.IsNotExist(err) {
		t.Fatal("finished job not archived after its own min_age")
	}
}

func TestArchiveJobsSkipsExcludedAndUnfinished(t *testing.T) {
	f := newArchiveFixture(t, noAgents)
	f.s.Config.Reap.Archive.Exclude = config.DefaultArchiveExclude
	for _, name := range []string{"pw-rollout-x", "pw-hk1", "events-lane", "unfinished"} {
		jobDir(t, f.jobs, name, 20*24*time.Hour)
	}
	if err := os.Remove(filepath.Join(f.jobs, "unfinished", "events", "00005-job.completed.json")); err != nil {
		t.Fatal(err)
	}
	writeFile(t, filepath.Join(f.jobs, "unfinished", "events", "00005-job.placement.json"), `{}`)
	if err := f.s.ArchiveJobs(context.Background(), "", time.Hour, Options{Shadow: true}); err != nil {
		t.Fatal(err)
	}
	log, err := os.ReadFile(filepath.Join(f.s.Config.StateDir, "archive-jobs.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"pw-rollout-x", "pw-hk1", "events-lane"} {
		if !strings.Contains(string(log), `"job":"`+name+`","result":"skipped","reason":"excluded-name"`) {
			t.Errorf("missing exclude row for %s: %s", name, log)
		}
	}
	if !strings.Contains(string(log), `"job":"unfinished","result":"skipped","reason":"not-finished"`) {
		t.Errorf("missing not-finished row: %s", log)
	}
}

// A reused job name restarts every clock: an earlier job's archive row is
// final for that job only, and a new dir under the same name is sighted and
// aged on its own.
func TestReapArchiveReusedNameArchivesAgain(t *testing.T) {
	f := newArchiveFixture(t, noAgents)
	jobDir(t, f.jobs, "wk-7", 30*24*time.Hour)
	f.seedArchive(t, "wk-7", "archived", "", time.Now().Add(-29*24*time.Hour))
	// The new incarnation's files are newer than the earlier archive row.
	dir := jobDir(t, f.jobs, "wk-7", time.Hour)
	f.withJobs(t, map[string]string{"wk-7": "completed"})
	if err := f.s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
		t.Fatal(err)
	}
	rows := f.rows(t)
	if len(rows) != 2 || rows[1].Result != "skipped" || rows[1].Reason != "awaiting-min-age" {
		t.Fatalf("rows = %+v", rows)
	}
	if _, err := os.Stat(filepath.Join(dir, "report.md")); err != nil || f.hkCalls() != 0 {
		t.Fatalf("job dir archived before min_age of its own sighting: %v, hk=%d", err, f.hkCalls())
	}
	// Once the new sighting ages out, the earlier job's row does not block it.
	f.s.Now = func() time.Time { return time.Now().Add(48 * time.Hour) }
	if err := f.s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatal("reused job not archived after its own min_age")
	}
}

// A new incarnation after a non-terminal sighting gets its own sighting: the
// old awaiting row does not release the new dir on its own clock.
func TestReapArchiveReusedNameRestartsStaleSighting(t *testing.T) {
	f := newArchiveFixture(t, noAgents)
	jobDir(t, f.jobs, "wk-7", 48*time.Hour)
	f.withJobs(t, map[string]string{"wk-7": "completed"})
	f.seedArchive(t, "wk-7", "skipped", "awaiting-min-age", time.Now().Add(-48*time.Hour))
	// The job runs again under the same name after that sighting: its files
	// are newer than the old row.
	dir := jobDir(t, f.jobs, "wk-7", time.Hour)
	if err := f.s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
		t.Fatal(err)
	}
	rows := f.rows(t)
	if len(rows) != 2 || rows[1].Result != "skipped" || rows[1].Reason != "awaiting-min-age" {
		t.Fatalf("rows = %+v", rows)
	}
	if _, err := os.Stat(filepath.Join(dir, "report.md")); err != nil {
		t.Fatal("reused job archived on the old sighting")
	}
	// Once the new sighting ages out, the new incarnation archives.
	f.s.Now = func() time.Time { return time.Now().Add(48 * time.Hour) }
	if err := f.s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatal("reused job not archived after its own min_age")
	}
}

func TestReapArchiveErrorCountedOnce(t *testing.T) {
	f := newArchiveFixture(t, noAgents)
	f.hk.Fail("POST /v1/tasks/{id}/comments", 500, "internal")
	dir := jobDir(t, f.jobs, "wk-7", 48*time.Hour)
	f.withJobs(t, map[string]string{"wk-7": "completed"})
	f.seedArchive(t, "wk-7", "skipped", "awaiting-min-age", time.Now().Add(-48*time.Hour))
	err := f.s.Reap(context.Background(), testRepo, 0, Options{})
	if err == nil || !strings.Contains(err.Error(), "hk comment") {
		t.Fatalf("err = %v", err)
	}
	if n := summaryCount(t, f.out, "errors"); n != 1 {
		t.Fatalf("summary counts %d errors, want 1:\n%s", n, f.out.String())
	}
	if _, err := os.Stat(filepath.Join(dir, "report.md")); err != nil {
		t.Fatal("job dir lost")
	}
	if rows := f.rows(t); len(rows) != 2 || rows[1].Result != "error" {
		t.Fatalf("rows = %+v", rows)
	}
	// The retry waits out the hour: no new row and no new error.
	if err := f.s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
		t.Fatalf("throttled retry failed: %v", err)
	}
	if len(f.rows(t)) != 2 {
		t.Fatalf("throttled retry wrote a row: %+v", f.rows(t))
	}
	// Past the hour the retry attempts the archive again at once, instead of
	// starting a fresh min_age sighting.
	f.s.Now = func() time.Time { return time.Now().Add(2 * time.Hour) }
	if err := f.s.Reap(context.Background(), testRepo, 0, Options{}); err == nil {
		t.Fatal("unthrottled retry did not fail")
	}
	if rows := f.rows(t); len(rows) != 3 || rows[2].Result != "error" {
		t.Fatalf("retry did not re-attempt the archive: %+v", rows)
	}
}

// An unsafe nested checkout is archived and deleted after the sighting ages.
func TestReapArchiveUnsafeNestedCheckoutDeleted(t *testing.T) {
	f := newArchiveFixture(t, noAgents)
	dir := jobDir(t, f.jobs, "wk-7", 48*time.Hour)
	if err := os.RemoveAll(filepath.Join(dir, "events")); err != nil {
		t.Fatal(err)
	}
	writeFile(t, filepath.Join(dir, "wt", ".git"), "gitdir: missing\n")
	old := time.Now().Add(-48 * time.Hour)
	_ = filepath.Walk(dir, func(p string, _ os.FileInfo, _ error) error { return os.Chtimes(p, old, old) })
	f.withJobs(t, map[string]string{"wk-7": "completed"})
	if err := f.s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
		t.Fatal(err)
	}
	if rows := f.rows(t); len(rows) != 1 || rows[0].Reason != "awaiting-min-age" {
		t.Fatalf("rows = %+v", rows)
	}
	// Once the sighting ages out the archive runs and deletes the source.
	f.s.Now = func() time.Time { return time.Now().Add(48 * time.Hour) }
	if err := f.s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
		t.Fatal(err)
	}
	if rows := f.rows(t); len(rows) != 2 || rows[1].Result != "archived" {
		t.Fatalf("rows = %+v", rows)
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatalf("unsafe source remains: %v", err)
	}
	f.s.Now = func() time.Time { return time.Now().Add(50 * time.Hour) }
	if err := f.s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
		t.Fatal(err)
	}
	if rows := f.rows(t); len(rows) != 2 {
		t.Fatalf("deleted job was reconsidered: %+v", rows)
	}
}

// An hk read failure is reported but never counts as an archive attempt: once
// the hour passes the job is sighted fresh instead of archived sight-unseen.
func TestReapArchiveHkErrorLeadsToSighting(t *testing.T) {
	f := newArchiveFixture(t, noAgents)
	dir := jobDir(t, f.jobs, "wk-7", 48*time.Hour)
	f.s.Sink = failingJobSink{&jobSink{}}
	if err := f.s.Reap(context.Background(), testRepo, 0, Options{}); err == nil {
		t.Fatal("unreadable hk record wrote no error")
	}
	if rows := f.rows(t); len(rows) != 1 || rows[0].Result != "error" {
		t.Fatalf("rows = %+v", rows)
	}
	// Once hk answers again, the stale lookup error must not trigger a
	// direct archive: the job is sighted fresh instead.
	f.s.Now = func() time.Time { return time.Now().Add(2 * time.Hour) }
	f.s.Sink = &jobSink{recs: map[string]integrations.JobRecord{"wk-7": {State: "completed"}}}
	if err := f.s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
		t.Fatal(err)
	}
	if rows := f.rows(t); len(rows) != 2 || rows[1].Result != "skipped" || rows[1].Reason != "awaiting-min-age" {
		t.Fatalf("recovered hk did not sight fresh: %+v", rows)
	}
	if _, err := os.Stat(filepath.Join(dir, "report.md")); err != nil {
		t.Fatal("job dir archived without a sighting")
	}
	// Once the fresh sighting ages out, the ended job archives.
	f.s.Now = func() time.Time { return time.Now().Add(50 * time.Hour) }
	if err := f.s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatal("ended job not archived after hk recovered")
	}
}

// An uncertain host listing is refreshed before any decision: without a
// trustworthy mtime the job is not archived, and the refresh problem is
// recorded instead of a sighting.
func TestReapArchiveUncertainListingRefreshesBeforeDeciding(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can read mode-000 directories")
	}
	f := newArchiveFixture(t, noAgents)
	dir := jobDir(t, f.jobs, "wk-7", 48*time.Hour)
	if err := os.Chmod(filepath.Join(dir, "events"), 0); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(filepath.Join(dir, "events"), 0o755) })
	f.withJobs(t, map[string]string{"wk-7": "completed"})
	err := f.s.Reap(context.Background(), testRepo, 0, Options{})
	if err == nil || !strings.Contains(err.Error(), "Permission denied") {
		t.Fatalf("unreadable listing wrote no error: %v", err)
	}
	rows := f.rows(t)
	if len(rows) != 1 || rows[0].Result != "error" {
		t.Fatalf("uncertain listing not refreshed into an error: %+v", rows)
	}
	if _, err := os.Stat(filepath.Join(dir, "report.md")); err != nil {
		t.Fatal("job dir touched")
	}
}

// A failed listing refresh never counts as an archive attempt: once the
// listing reads cleanly the job gets its first sighting, not a direct
// archive, even past the retry hour.
func TestReapArchiveRefreshErrorSightsBeforeArchiving(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can read mode-000 directories")
	}
	f := newArchiveFixture(t, noAgents)
	dir := jobDir(t, f.jobs, "wk-7", 48*time.Hour)
	if err := os.Chmod(filepath.Join(dir, "events"), 0); err != nil {
		t.Fatal(err)
	}
	f.withJobs(t, map[string]string{"wk-7": "completed"})
	if err := f.s.Reap(context.Background(), testRepo, 0, Options{}); err == nil {
		t.Fatal("unreadable listing wrote no error")
	}
	rows := f.rows(t)
	if len(rows) != 1 || rows[0].Result != "error" || !strings.HasPrefix(rows[0].Reason, "refresh: ") {
		t.Fatalf("refresh failure not marked: %+v", rows)
	}
	// The listing reads cleanly now, past the retry hour: the job still
	// gets its first sighting instead of a direct archive.
	if err := os.Chmod(filepath.Join(dir, "events"), 0o755); err != nil {
		t.Fatal(err)
	}
	f.s.Now = func() time.Time { return time.Now().Add(2 * time.Hour) }
	if err := f.s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
		t.Fatal(err)
	}
	rows = f.rows(t)
	if len(rows) != 2 || rows[1].Result != "skipped" || rows[1].Reason != "awaiting-min-age" {
		t.Fatalf("refresh error archived without a sighting: %+v", rows)
	}
	if _, err := os.Stat(filepath.Join(dir, "report.md")); err != nil {
		t.Fatal("job dir archived without a sighting")
	}
}

// Under reap.transport panewire a remote host is reached through the hub, so
// archive, which moves files over ssh, must leave it alone even when it also
// has an ssh destination.
func TestArchiveJobsSkipsHubHost(t *testing.T) {
	f := newArchiveFixture(t, noAgents)
	dir := jobDir(t, f.jobs, "old-1", 20*24*time.Hour)
	f.s.Config.Reap.Transport = config.ReapTransportPanewire
	f.s.Config.Hosts[0].SSH, f.s.Config.Hosts[0].Machine = "ops@node.example", "node-a"
	err := f.s.ArchiveJobs(context.Background(), "", time.Hour, Options{})
	if err == nil || !strings.Contains(err.Error(), "panewire") {
		t.Fatalf("hub host archived: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "report.md")); err != nil {
		t.Fatal("job dir touched")
	}
}

// archiveFailRunner fails every command of one executable with err while fail
// reports true; other commands run on the wrapped runner.
type archiveFailRunner struct {
	base integrations.Runner
	name string
	err  error
	fail func() bool
}

func (r archiveFailRunner) Run(ctx context.Context, name string, args []string, input, dir string) ([]byte, error) {
	if name == r.name && r.fail() {
		return nil, r.err
	}
	return r.base.Run(ctx, name, args, input, dir)
}

func TestArchiveJobsNonDeadlineErrorAfterMaxRunFailsRun(t *testing.T) {
	f := newArchiveFixture(t, noAgents)
	f.s.Config.Reap.Archive.MaxRun = "2s"
	jobDir(t, f.jobs, "old-job", 20*24*time.Hour)
	base := time.Now()
	// The wall clock reads as spent from the first command on, while the run's
	// own timer never fires: the listing failure is a real error, not a stop.
	f.s.Now = func() time.Time {
		if f.run.calls > 0 {
			return base.Add(time.Hour)
		}
		return base
	}
	f.s.Runner = archiveFailRunner{base: f.run, name: "sh", err: errors.New("permission denied"), fail: func() bool { return f.run.calls > 0 }}
	err := f.s.ArchiveJobs(context.Background(), "", 14*24*time.Hour, Options{Shadow: true})
	if err == nil || !strings.Contains(err.Error(), "permission denied") {
		t.Fatalf("listing failure after max_run was not returned as a run error: %v", err)
	}
	if out := f.out.String(); strings.Contains(out, `"stopped_on_budget":true`) {
		t.Fatalf("real failure was classified as a budget stop: %s", out)
	}
}

func TestArchiveJobsBudgetGateBetweenJobsNamesCurrentHost(t *testing.T) {
	f := newArchiveFixture(t, noAgents)
	f.s.Config.Reap.Archive.MaxRun = "2s"
	jobDir(t, f.jobs, "a-job", 20*24*time.Hour)
	jobDir(t, f.jobs, "b-job", 20*24*time.Hour)
	base := time.Now()
	// The wall clock passes max_run after the first job's row; the run's own
	// timer has not fired, so the between-jobs gate is what stops the run.
	f.s.Now = func() time.Time {
		if strings.Contains(f.out.String(), `"action":"archive-job"`) {
			return base.Add(time.Hour)
		}
		return base
	}
	if err := f.s.ArchiveJobs(context.Background(), "", 14*24*time.Hour, Options{Shadow: true}); err != nil {
		t.Fatalf("budget stop failed the run: %v", err)
	}
	out := f.out.String()
	if !strings.Contains(out, `"stopped_on_budget":true`) || !strings.Contains(out, `"unscanned_hosts":["local"]`) || !strings.Contains(out, `"max_run deadline during job scan"`) {
		t.Fatalf("summary omits the host stopped between jobs: %s", out)
	}
	if !strings.Contains(out, `"eligible_left":1`) {
		t.Fatalf("between-jobs stop did not count remaining listed eligible job: %s", out)
	}
}

func TestArchiveJobsDeadlineDuringJobReadsCountsInterruptedAndRemainingJobs(t *testing.T) {
	f := newArchiveFixture(t, noAgents)
	f.s.Config.Reap.Archive.MaxRun = "2s"
	jobDir(t, f.jobs, "first", 20*24*time.Hour)
	jobDir(t, f.jobs, "second", 20*24*time.Hour)
	f.s.Runner = archiveBlockRunner{base: f.run, match: "|| continue; printf \"%s %s %s\\0\""}
	if err := f.s.ArchiveJobs(context.Background(), "", 14*24*time.Hour, Options{Shadow: true}); err != nil {
		t.Fatal(err)
	}
	if out := f.out.String(); !strings.Contains(out, `"max_run deadline during job reads"`) || !strings.Contains(out, `"eligible_left":2`) {
		t.Fatalf("job-read deadline did not count interrupted and remaining jobs: %s", out)
	}
}

func TestArchiveJobsDeadlineDuringHKReadsCountsInterruptedAndRemainingJobs(t *testing.T) {
	f := newArchiveFixture(t, noAgents)
	f.s.Config.Reap.Archive.MaxRun = "2s"
	jobDir(t, f.jobs, "first", 20*24*time.Hour)
	jobDir(t, f.jobs, "second", 20*24*time.Hour)
	f.s.Runner = archiveBlockRunner{base: f.run, match: "cat " + filepath.Join(f.jobs, "first", "events", "00004-job.task_link.json")}
	if err := f.s.ArchiveJobs(context.Background(), "", 14*24*time.Hour, Options{Shadow: true}); err != nil {
		t.Fatal(err)
	}
	if out := f.out.String(); !strings.Contains(out, `"max_run deadline during hk reads"`) || !strings.Contains(out, `"eligible_left":2`) {
		t.Fatalf("hk-read deadline did not count interrupted and remaining jobs: %s", out)
	}
}

func TestArchiveJobsDeadlineBeforeApplyCountsInterruptedAndRemainingJobs(t *testing.T) {
	f := newArchiveFixture(t, noAgents)
	f.s.Config.Reap.Archive.MaxRun = "2s"
	jobDir(t, f.jobs, "first", 20*24*time.Hour)
	jobDir(t, f.jobs, "second", 20*24*time.Hour)
	base := time.Now()
	f.s.Now = func() time.Time { return base }
	f.s.Runner = archiveAfterCommandRunner{base: f.run, match: "cat " + filepath.Join(f.jobs, "first", "events", "00004-job.task_link.json"), after: func() {
		f.s.Now = func() time.Time { return base.Add(time.Hour) }
	}}
	if err := f.s.ArchiveJobs(context.Background(), "", 14*24*time.Hour, Options{Shadow: true}); err != nil {
		t.Fatal(err)
	}
	if out := f.out.String(); !strings.Contains(out, `"max_run deadline before archive apply"`) || !strings.Contains(out, `"eligible_left":2`) {
		t.Fatalf("pre-apply deadline did not count interrupted and remaining jobs: %s", out)
	}
}

// archiveFailDeleteRunner fails the source delete without blocking, so the
// first run leaves a published manifest behind for a later resume.
type archiveFailDeleteRunner struct {
	base integrations.Runner
}

func (r *archiveFailDeleteRunner) Run(ctx context.Context, name string, args []string, input, dir string) ([]byte, error) {
	if name == "sh" && strings.Contains(strings.Join(args, " "), `rm -rf "$1" || {`) {
		return nil, errors.New("injected delete failure")
	}
	return r.base.Run(ctx, name, args, input, dir)
}

// A legacy manifest that names a retained checkout must not turn a resumed
// delete into archived-retained: the job is deleted, so the row is archived.
func TestArchiveJobsResumeDeleteLegacyRetainedRecordsArchived(t *testing.T) {
	f := newArchiveFixture(t, noAgents)
	jobDir(t, f.jobs, "old-job", 20*24*time.Hour)
	f.s.Runner = &archiveFailDeleteRunner{base: f.run}
	_ = f.s.ArchiveJobs(context.Background(), "", 14*24*time.Hour, Options{})
	var manifestPath string
	err := filepath.Walk(f.drive, func(p string, info os.FileInfo, err error) error {
		if err == nil && info.Name() == "manifest.json" {
			manifestPath = p
		}
		return err
	})
	if err != nil || manifestPath == "" {
		t.Fatalf("no published manifest after failed delete: %v", err)
	}
	b, err := os.ReadFile(manifestPath)
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]any
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatal(err)
	}
	m["retained"] = []map[string]string{{"path": "wt", "class": "checkout-unsafe", "reason": "dirty"}}
	b, err = json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(manifestPath, b, 0o644); err != nil {
		t.Fatal(err)
	}
	f.s.Runner = f.run
	if err := f.s.ArchiveJobs(context.Background(), "", 14*24*time.Hour, Options{}); err != nil {
		t.Fatalf("resume run failed: %v", err)
	}
	rows, err := os.ReadFile(filepath.Join(f.s.Config.StateDir, "archive-jobs.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	var last *archiveRow
	for _, line := range strings.Split(strings.TrimSpace(string(rows)), "\n") {
		var row archiveRow
		if json.Unmarshal([]byte(line), &row) == nil && row.Action == "archive-job" && row.Job == "old-job" {
			r := row
			last = &r
		}
	}
	if last == nil || last.Archive == nil || !last.Archive.Deleted {
		t.Fatalf("resumed job was not deleted: %s", rows)
	}
	if last.Result != "archived" {
		t.Fatalf("resumed deleted job recorded %q (%s), want archived", last.Result, last.Reason)
	}
}

// archiveDriveReadBlockRunner blocks the planner's Drive read of one job's
// manifest until the read's context ends: a cat when op is "cat", an existence
// probe when op is "exists". Every other command runs on the base runner.
type archiveDriveReadBlockRunner struct {
	base  integrations.Runner
	op    string
	match string
}

func (r archiveDriveReadBlockRunner) Run(ctx context.Context, name string, args []string, input, dir string) ([]byte, error) {
	line := name + " " + strings.Join(args, " ")
	blocked := strings.Contains(line, r.match) && strings.Contains(line, "manifest.json") &&
		((r.op == "cat" && name == "cat") || (r.op == "exists" && strings.Contains(line, "test -e")))
	if blocked {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return r.base.Run(ctx, name, args, input, dir)
}

// A Drive manifest read that stalls costs its own job, not the run: the job is
// skipped with drive-read-timeout, the next job is still archived, and the run
// does not stop on max_run. The bubble's clock stands still while a real
// process runs, so only the read blocked on its context can reach the 50ms.
// The fixture's hk server listens on a socket, so it is made outside the bubble.
func TestArchiveJobsDriveManifestCatTimeoutSkipsJobAndContinues(t *testing.T) {
	f := newArchiveFixture(t, noAgents)
	f.s.Config.Reap.Archive.MaxRun = "5s"
	f.s.Config.Reap.Archive.DriveReadTimeout = "50ms"
	synctest.Test(t, func(t *testing.T) {
		jobDir(t, f.jobs, "bad-job", 20*24*time.Hour)
		jobDir(t, f.jobs, "good-job", 21*24*time.Hour)
		writeFile(t, filepath.Join(f.drive, "tasks", "77", "bad-job", "manifest.json"), "{}")
		f.s.Runner = archiveDriveReadBlockRunner{base: f.run, op: "cat", match: "bad-job"}
		started := time.Now()
		if err := f.s.ArchiveJobs(context.Background(), "", 14*24*time.Hour, Options{Shadow: true}); err != nil {
			t.Fatalf("stalled manifest read failed the run: %v", err)
		}
		if elapsed := time.Since(started); elapsed > 3*time.Second {
			t.Fatalf("stalled read held the run for %s", elapsed)
		}
		out := f.out.String()
		for _, want := range []string{`"job":"bad-job","result":"skipped","reason":"drive-read-timeout"`, `"job":"good-job","result":"would-archive"`} {
			if !strings.Contains(out, want) {
				t.Fatalf("missing %s in output: %s", want, out)
			}
		}
		if strings.Contains(out, `"stopped_on_budget":true`) {
			t.Fatalf("per-read timeout reported as max_run stop: %s", out)
		}
	})
}

// The same bound covers the existence probe that precedes the manifest read, and
// the probe test runs in a synctest bubble for the same reason as the cat test.
func TestArchiveJobsDriveManifestExistsTimeoutSkipsJobAndContinues(t *testing.T) {
	f := newArchiveFixture(t, noAgents)
	f.s.Config.Reap.Archive.MaxRun = "5s"
	f.s.Config.Reap.Archive.DriveReadTimeout = "50ms"
	synctest.Test(t, func(t *testing.T) {
		jobDir(t, f.jobs, "bad-job", 20*24*time.Hour)
		jobDir(t, f.jobs, "good-job", 21*24*time.Hour)
		f.s.Runner = archiveDriveReadBlockRunner{base: f.run, op: "exists", match: "bad-job"}
		started := time.Now()
		if err := f.s.ArchiveJobs(context.Background(), "", 14*24*time.Hour, Options{Shadow: true}); err != nil {
			t.Fatalf("stalled existence probe failed the run: %v", err)
		}
		if elapsed := time.Since(started); elapsed > 3*time.Second {
			t.Fatalf("stalled probe held the run for %s", elapsed)
		}
		out := f.out.String()
		for _, want := range []string{`"job":"bad-job","result":"skipped","reason":"drive-read-timeout"`, `"job":"good-job","result":"would-archive"`} {
			if !strings.Contains(out, want) {
				t.Fatalf("missing %s in output: %s", want, out)
			}
		}
		if strings.Contains(out, `"stopped_on_budget":true`) {
			t.Fatalf("per-read timeout reported as max_run stop: %s", out)
		}
	})
}

// A stalled Drive read is transient: its prior skip is not terminal, so the job
// is re-attempted after the one-hour archiveRetry backoff, not before.
func TestReapArchiveDriveReadTimeoutRetriesAfterHour(t *testing.T) {
	f := newArchiveFixture(t, noAgents)
	dir := jobDir(t, f.jobs, "wk-7", 48*time.Hour)
	f.withJobs(t, map[string]string{"wk-7": "completed"})
	f.seedArchive(t, "wk-7", "skipped", "drive-read-timeout", time.Now().Add(-30*time.Minute))
	if err := f.s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
		t.Fatal(err)
	}
	if n := len(f.rows(t)); n != 1 {
		t.Fatalf("re-attempted inside the hour: rows = %+v", f.rows(t))
	}
	if _, err := os.Stat(filepath.Join(dir, "report.md")); err != nil {
		t.Fatal("job archived inside the one-hour backoff")
	}
	f.s.Now = func() time.Time { return time.Now().Add(time.Hour) }
	if err := f.s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
		t.Fatal(err)
	}
	rows := f.rows(t)
	if len(rows) != 2 || rows[1].Result != "skipped" || rows[1].Reason != "awaiting-min-age" {
		t.Fatalf("not re-attempted after the backoff: rows = %+v", rows)
	}
	// The fresh sighting then ages out like any new job, and the job archives.
	f.s.Now = func() time.Time { return time.Now().Add(48 * time.Hour) }
	if err := f.s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatalf("job not archived after its sighting aged out: rows = %+v", f.rows(t))
	}
}

func holdFixture(t *testing.T) archiveFixture {
	f := newArchiveFixture(t, noAgents)
	a := &f.s.Config.Reap.Archive
	a.HoldFiles = []string{"*.glb", "*.patch"}
	a.HoldCheckouts = true
	a.HoldLane = "desk"
	a.CachePaths = config.DefaultArchiveCachePaths
	return f
}

func TestArchiveHoldRules(t *testing.T) {
	for _, tc := range []struct {
		name  string
		files []string
		want  string
	}{
		{"drop", []string{"model.glb"}, "dropped"},
		{"checkout", []string{"tree/.git", "KEEP-WHOLE"}, "held:checkout"},
		{"listing-error", []string{"tree/.git"}, "find git metadata"},
		{"marker", []string{"model.glb", "KEEP-WHOLE"}, "archived"},
		{"except", []string{"model.glb"}, "archived"},
		{"file", []string{"data/Model.GLB"}, "held:file"},
		{"other", []string{"node_modules/tree/.git", "node_modules/data.glb", "env/pyvenv.cfg", "env/a.patch"}, "archived"},
		{"both", []string{"tree/.git", "a.patch"}, "held:checkout,file"},
		{"except-tree", []string{"tree/.git", "a.glb"}, "held:checkout"},
		{"root", []string{".git"}, "held:checkout"},
		{"defaults", []string{"tree/.git", "a.glb", "b.patch"}, "archived"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := holdFixture(t)
			a := &f.s.Config.Reap.Archive
			a.HoldFilesExcept = []string{"except*"}
			a.MediaKeep = []string{"file"}
			a.Drop = []config.ArchiveDrop{{Host: "local", Glob: "drop"}}
			if tc.name == "defaults" {
				a.HoldFiles = nil
				a.HoldFilesExcept = nil
				a.HoldLane = ""
				a.HoldCheckouts = false
			}
			dir := jobDir(t, f.jobs, tc.name, 48*time.Hour)
			for _, name := range tc.files {
				writeFile(t, filepath.Join(dir, name), "")
			}
			if tc.name == "listing-error" {
				f.run.failCheckoutListing = true
			}
			err := f.s.ArchiveJobs(context.Background(), "", 0, Options{})
			if (err != nil) != (tc.name == "listing-error") || !strings.Contains(f.out.String(), tc.want) {
				t.Fatalf("want %s, got %v %s", tc.want, err, f.out)
			}
			_, statErr := os.Stat(dir)
			if tc.want == "archived" || tc.want == "dropped" {
				if !os.IsNotExist(statErr) {
					t.Fatal("source kept")
				}
				if tc.name == "defaults" {
					if !strings.Contains(f.out.String(), `"deleted":true`) || len(f.hk.Documents()) != 1 {
						t.Fatal(f.out)
					}
					for _, name := range []string{"a.glb", "b.patch"} {
						matched := false
						err := filepath.WalkDir(f.drive, func(p string, d os.DirEntry, err error) error {
							if err == nil && d.Name() == name {
								matched = true
							}
							return err
						})
						if err != nil || !matched {
							t.Fatalf("missing %s: %v", name, err)
						}
					}
				}
			} else {
				if statErr != nil {
					t.Fatal(statErr)
				}
				f.checkHeldSource(t)
			}
		})
	}
}

func (f archiveFixture) checkHeldSource(t *testing.T) {
	t.Helper()
	if _, err := os.Stat(f.drive); !os.IsNotExist(err) {
		t.Fatalf("Drive touched: %v", err)
	}
	for key := range f.hk.Documents() {
		if strings.HasPrefix(key, "archive/") {
			t.Fatalf("published %s", key)
		}
	}
}

func TestArchiveHoldNotices(t *testing.T) {
	f := holdFixture(t)
	n := f.s.Notifier.(*fakeNotifier)
	for _, job := range []string{"one", "two", "three"} {
		dir := jobDir(t, f.jobs, job, 48*time.Hour)
		writeFile(t, filepath.Join(dir, "foo.PATCH"), "diff")
		if job != "three" {
			writeFile(t, filepath.Join(dir, "events", "00001-job.claim.json"), `{"payload":{"owner_lane":"old"}}`)
			writeFile(t, filepath.Join(dir, "events", "00002-job.claim.json"), `{"payload":{"owner_lane":"owner"}}`)
		}
	}
	run := func(o Options) error { return f.s.ArchiveJobs(context.Background(), "", 0, o) }
	for _, o := range []Options{{DryRun: true}, {Shadow: true}} {
		f.out.Reset()
		if err := run(o); err != nil || n.count != 0 || f.hkCalls() != 0 {
			t.Fatalf("preview: %v %+v", err, n.events)
		}
		if !strings.Contains(f.out.String(), `"held":3`) {
			t.Errorf("preview %+v: missing held count: %s", o, f.out)
		}
	}
	n.err = errors.New("offline")
	if err := run(Options{}); err == nil || len(f.hk.Documents()) != 0 {
		t.Fatalf("failed delivery: %v", err)
	}
	n.err = nil
	if err := run(Options{}); err != nil {
		t.Fatal(err)
	}
	if n.count != 2 || n.events[0].Lane != "desk" || n.events[1].Lane != "owner" || n.events[1].Type != "order" || len(f.hk.Documents()) != 3 {
		t.Fatalf("%+v %+v", n.events, f.hk.Documents())
	}
	log, err := os.ReadFile(filepath.Join(f.s.Config.StateDir, "archive-jobs.jsonl"))
	if err != nil || bytes.Count(log, []byte(`"notified":true`)) != 3 {
		t.Fatalf("confirmation rows: %v %s", err, log)
	}
	for _, job := range []string{"one", "two"} {
		doc := f.hk.Documents()["archive-held/local/"+job]
		if !strings.Contains(n.events[1].Text, job) || !strings.Contains(doc.Body, n.events[1].ID) || !strings.Contains(doc.Body, "foo.PATCH") {
			t.Fatalf("%+v %+v", doc, n.events)
		}
	}
	for i := 0; i < 2; i++ {
		if err := run(Options{}); err != nil || n.count != 2 {
			t.Fatalf("duplicate: %v %+v", err, n.events)
		}
		f.s.Config.StateDir = t.TempDir()
	}
	if !strings.Contains(f.out.String(), `"held":3`) {
		t.Fatal(f.out)
	}
	f.checkHeldSource(t)
}

func TestReapArchiveHoldRelease(t *testing.T) {
	f := holdFixture(t)
	now := time.Now().Add(48 * time.Hour)
	f.s.Now = func() time.Time { return now }
	for _, job := range []string{"marker", "gone", "checkout"} {
		dir := jobDir(t, f.jobs, job, 48*time.Hour)
		writeFile(t, filepath.Join(dir, "model.glb"), "model")
		if job == "checkout" {
			writeFile(t, filepath.Join(dir, "tree", ".git"), "gitdir: missing")
		}
		f.withJobs(t, map[string]string{job: "completed"})
		f.seedArchive(t, job, "skipped", "awaiting-min-age", now.Add(-36*time.Hour))
	}
	run := func() {
		t.Helper()
		if err := f.s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
			t.Fatal(err)
		}
	}
	run()
	if len(f.rows(t)) != 6 || len(f.hk.Documents()) != 3 {
		t.Fatalf("%+v %v", f.rows(t), f.hk.Documents())
	}
	f.checkHeldSource(t)
	for _, job := range []string{"marker", "checkout"} {
		writeFile(t, filepath.Join(f.jobs, job, "KEEP-WHOLE"), "")
	}
	if err := os.Remove(filepath.Join(f.jobs, "gone", "model.glb")); err != nil {
		t.Fatal(err)
	}
	now = now.Add(23 * time.Hour)
	run()
	if len(f.rows(t)) != 6 {
		t.Fatal(f.rows(t))
	}
	now = now.Add(time.Hour)
	run()
	for _, job := range []string{"marker", "gone", "checkout"} {
		_, err := os.Stat(filepath.Join(f.jobs, job))
		if (job == "checkout" && err != nil) || (job != "checkout" && !os.IsNotExist(err)) {
			t.Fatalf("%s: %v %+v", job, err, f.rows(t))
		}
	}
}

func TestArchiveHoldResume(t *testing.T) {
	f := holdFixture(t)
	dir := jobDir(t, f.jobs, "resume", 48*time.Hour)
	writeFile(t, filepath.Join(dir, "asset.glb"), "asset")
	f.s.Config.Reap.Archive.HoldFiles = nil
	f.s.Runner = &archiveFailDeleteRunner{base: f.run}
	if err := f.s.ArchiveJobs(context.Background(), "", 0, Options{}); err == nil || len(f.hk.Documents()) != 1 {
		t.Fatalf("publish: %v", err)
	}
	f.s.Runner = f.run
	f.s.Config.Reap.Archive.HoldFiles = []string{"*.glb"}
	f.out.Reset()
	if err := f.s.ArchiveJobs(context.Background(), "", 0, Options{}); err != nil || !strings.Contains(f.out.String(), "held:file") {
		t.Fatalf("resume: %v %s", err, f.out)
	}
	if _, err := os.Stat(dir); err != nil {
		t.Fatal(err)
	}
}

func TestArchiveHoldReceiptFailure(t *testing.T) {
	for _, method := range []string{"GET", "PUT", "disabled"} {
		t.Run(method, func(t *testing.T) {
			f := holdFixture(t)
			dir := jobDir(t, f.jobs, "notice", 48*time.Hour)
			writeFile(t, filepath.Join(dir, "asset.glb"), "asset")
			n := f.s.Notifier.(*fakeNotifier)
			if method == "disabled" {
				f.s.Notifier = integrations.Noop{}
			} else {
				f.hk.Fail(method+" /v1/documents/{key}", 500, "unavailable")
			}
			err := f.s.ArchiveJobs(context.Background(), "", 0, Options{})
			if err == nil || !strings.Contains(f.out.String(), `"errors":1`) || len(f.hk.Documents()) != 0 || (n.count == 1) != (method == "PUT") {
				t.Fatalf("%v %+v %s", err, n.events, f.out)
			}
			if method == "PUT" {
				if err := f.s.ArchiveJobs(context.Background(), "", 0, Options{}); err == nil || n.count != 2 || n.events[0].ID != n.events[1].ID {
					t.Fatalf("retry: %v %+v", err, n.events)
				}
			}
		})
	}
}

func TestArchiveHoldOverflow(t *testing.T) {
	f := holdFixture(t)
	n := f.s.Notifier.(*fakeNotifier)
	var jobs []heldJob
	for i := 0; i < 30; i++ {
		jobs = append(jobs, heldJob{"local", fmt.Sprintf("wk-%03d-%s", i, strings.Repeat("x", 80)), &archive.Hold{Lane: "desk", Kinds: "file"}})
	}
	for i := 1; i <= 2; i++ {
		if errs := f.s.notifyArchiveHolds(context.Background(), jobs); len(errs) != 0 || n.count != i || len(n.events[i-1].Text) > 2048 {
			t.Fatalf("%v %+v", errs, n.events)
		}
		for _, j := range jobs {
			_, recorded := f.hk.Documents()[j.key()]
			if j.Notified != recorded {
				t.Fatalf("%s confirmed=%v recorded=%v", j.Job, j.Notified, recorded)
			}
		}
		if i == 1 && (len(f.hk.Documents()) >= 30 || !strings.Contains(n.events[0].Text, fmt.Sprintf("%d개", 30-len(f.hk.Documents())))) {
			t.Fatal(n.events)
		}
	}
	if len(f.hk.Documents()) != 30 {
		t.Fatalf("receipts: %d", len(f.hk.Documents()))
	}
	jobs[0].Started = time.Now().Add(time.Hour)
	if errs := f.s.notifyArchiveHolds(context.Background(), jobs); len(errs) != 0 || n.count != 3 || !strings.Contains(n.events[2].Text, jobs[0].Job) {
		t.Fatalf("reuse: %v %+v", errs, n.events)
	}
}

func TestArchiveMarkerPreservesUncopiedMatches(t *testing.T) {
	for _, tc := range []struct {
		name, file string
		cap        int64
	}{
		{"oversized", "a.blend", 128},
		{"credential", "keys/a.blend", 0},
		{"excluded-checkout", "tree/a.blend", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := holdFixture(t)
			a := &f.s.Config.Reap.Archive
			a.HoldFiles = []string{"*.blend"}
			a.DriveMaxFileBytes = tc.cap
			a.HoldCheckouts = false
			dir := jobDir(t, f.jobs, tc.name, 48*time.Hour)
			if tc.name == "excluded-checkout" {
				writeFile(t, filepath.Join(dir, "tree", ".git"), "gitdir: missing")
			}
			file := filepath.Join(dir, tc.file)
			writeFile(t, file, strings.Repeat("a", 129))
			writeFile(t, filepath.Join(dir, "KEEP-WHOLE"), "")
			if err := f.s.ArchiveJobs(context.Background(), "", 0, Options{}); err != nil {
				t.Fatal(err)
			}
			if _, err := os.Stat(file); err != nil || !strings.Contains(f.out.String(), "held:file") {
				t.Fatalf("source %v, rows %s", err, f.out)
			}
			f.checkHeldSource(t)
			n := f.s.Notifier.(*fakeNotifier)
			if n.count != 1 || !strings.Contains(n.events[0].Text, "제외") || !strings.Contains(n.events[0].Text, "크기") {
				t.Fatalf("notice: %+v", n.events)
			}
		})
	}
}

func TestReapArchiveHoldPending(t *testing.T) {
	for _, mode := range []string{"offline", "shadow", "read-error", "write-error", "legacy"} {
		t.Run(mode, func(t *testing.T) {
			f := holdFixture(t)
			n := f.s.Notifier.(*fakeNotifier)
			now := time.Now().Add(48 * time.Hour)
			f.s.Now = func() time.Time { return now }
			const job = "pending"
			dir := jobDir(t, f.jobs, job, 48*time.Hour)
			writeFile(t, filepath.Join(dir, "model.glb"), "model")
			f.withJobs(t, map[string]string{job: "completed"})
			f.seedArchive(t, job, "skipped", "awaiting-min-age", now.Add(-36*time.Hour))
			if mode == "offline" {
				n.err = errors.New("offline")
			}
			if mode == "read-error" {
				f.hk.Fail("GET /v1/documents/{key}", 500, "unavailable")
			}
			if mode == "write-error" {
				f.hk.Fail("PUT /v1/documents/{key}", 500, "unavailable")
			}
			if mode == "legacy" {
				// An older receipt has no local confirmation field.
				row := reapReceipt{
					Action: "archive-job", Repo: testRepo.Name, Host: "local", Job: job,
					Result: "skipped", Reason: "held:file",
					Hold: &archive.Hold{Lane: "desk", Kinds: "file", Paths: []string{"model.glb"}, Total: 1},
				}
				if err := f.s.reapNote(row, false); err != nil {
					t.Fatal(err)
				}
			} else {
				err := f.s.Reap(context.Background(), testRepo, 0, Options{Shadow: mode == "shadow"})
				if (err != nil) != (mode != "shadow") || len(f.hk.Documents()) != 0 || (n.count == 1) != (mode == "write-error") {
					t.Fatalf("first: %v %+v", err, n.events)
				}
			}
			n.err = nil
			sends := n.count
			if mode == "read-error" || mode == "write-error" {
				f.hk = hktest.New(t) // The receipt store is reachable again.
			}
			now = now.Add(time.Minute)
			f.run.failCheckoutListing = true
			if err := f.s.Reap(context.Background(), testRepo, 0, Options{}); err != nil || n.count != sends+1 || len(f.hk.Documents()) != 1 {
				t.Fatalf("retry: %v %+v %+v", err, n.events, f.rows(t))
			}
			rows := f.rows(t)
			if len(rows) != 3 || !rows[2].Time.Equal(rows[1].Time) || !rows[2].Hold.Notified {
				t.Fatalf("confirmation moved check time or missing: %+v", rows)
			}
			calls := f.hkCalls()
			if err := f.s.Reap(context.Background(), testRepo, 0, Options{}); err != nil || n.count != sends+1 || f.hkCalls() != calls {
				t.Fatalf("duplicate: %v %+v", err, n.events)
			}
			f.checkHeldSource(t)
		})
	}
}

func TestArchiveHoldReusedNameEventID(t *testing.T) {
	f := holdFixture(t)
	n := f.s.Notifier.(*fakeNotifier)
	now := time.Now().UTC().Truncate(time.Second)
	f.s.Now = func() time.Time { return now }
	jobs := []heldJob{{"local", "same", &archive.Hold{Lane: "desk", Kinds: "file", Started: now.Add(-time.Hour)}}}
	send := func() {
		t.Helper()
		if errs := f.s.notifyArchiveHolds(context.Background(), jobs); len(errs) > 0 {
			t.Fatal(errs)
		}
	}
	send()
	jobs[0].Started = now.Add(time.Second)
	now = now.Add(time.Minute)
	send()
	if n.count != 2 || n.events[0].ID == n.events[1].ID {
		t.Fatalf("reused ID: %+v", n.events)
	}
	send()
	if n.count != 2 {
		t.Fatalf("duplicate: %+v", n.events)
	}
}

func TestArchiveHoldMissingHoldReceiptDoesNotStopOtherFolders(t *testing.T) {
	f := holdFixture(t)
	now := time.Now().UTC().Truncate(time.Second)
	started := now.Add(-time.Hour)
	jobs := []heldJob{
		{Host: "local", Job: "a-missing-hold", Hold: &archive.Hold{Lane: "desk", Kinds: "file", Started: started}},
		{Host: "local", Job: "b-valid", Hold: &archive.Hold{Lane: "desk", Kinds: "file", Started: started}},
	}
	f.hk.SetDocument(jobs[0].key(), `{"time":"2026-12-30T00:00:00Z"}`)
	body, err := json.Marshal(holdNotice{heldJob: jobs[1], EventID: "already-sent", Time: now})
	if err != nil {
		t.Fatal(err)
	}
	f.hk.SetDocument(jobs[1].key(), string(body))

	errs := f.s.notifyArchiveHolds(context.Background(), jobs)
	if len(errs) != 1 || !strings.Contains(errs[0].Error(), "invalid archive hold receipt") {
		t.Fatalf("invalid receipt error: %v", errs)
	}
	if !jobs[1].Notified || f.s.Notifier.(*fakeNotifier).count != 0 {
		t.Fatalf("valid receipt was not honored after malformed one: notified=%v events=%+v", jobs[1].Notified, f.s.Notifier.(*fakeNotifier).events)
	}
}

func TestReapArchiveHoldConfirmed(t *testing.T) {
	f := holdFixture(t)
	f.s.GH = &multiRepoGH{}
	now := time.Now().Add(48 * time.Hour).UTC().Truncate(time.Second)
	f.s.Now = func() time.Time { return now }
	const job = "shared"
	dir := jobDir(t, f.jobs, job, 48*time.Hour)
	writeFile(t, filepath.Join(dir, "model.glb"), "model")
	f.withJobs(t, map[string]string{job: "completed"})
	other := testRepo
	other.Name = "example/other"
	repos := []config.Repo{testRepo, other}
	for _, repo := range repos {
		row := reapReceipt{Time: now.Add(-36 * time.Hour), Repo: repo.Name, Host: "local", Job: job, Action: "archive-job", Result: "skipped", Reason: "awaiting-min-age"}
		b, err := json.Marshal(row)
		if err != nil {
			t.Fatal(err)
		}
		writeFile(t, f.s.reapLog(repo.Name), string(b)+"\n")
	}
	reads := func() int {
		count := 0
		for _, r := range f.hk.Requests() {
			if r.Method == "GET" && strings.HasPrefix(r.Path, "/v1/documents/") {
				count++
			}
		}
		return count
	}
	n := f.s.Notifier.(*fakeNotifier)
	for pass := 1; pass <= 3; pass++ {
		for _, repo := range repos {
			if err := f.s.Reap(context.Background(), repo, 0, Options{}); err != nil {
				t.Fatal(err)
			}
			rows, err := f.s.reapReceipts(repo.Name)
			if err != nil {
				t.Fatal(err)
			}
			if len(rows) != 2 || rows[1].Hold == nil {
				t.Fatalf("%s rows=%+v", repo.Name, rows)
			}
		}
		if reads() != 2 || n.count != 1 {
			t.Fatalf("pass %d: reads=%d sends=%d", pass, reads(), n.count)
		}
		now = now.Add(time.Hour)
	}
	// A new generation must consult hk again even with a confirmed local row.
	now = now.Add(24 * time.Hour)
	claim := filepath.Join(dir, "events", "00001-job.claim.json")
	writeFile(t, claim, "{}")
	if err := os.Chtimes(claim, now.Add(-time.Hour), now.Add(-time.Hour)); err != nil {
		t.Fatal(err)
	}
	if err := f.s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
		t.Fatal(err)
	}
	if got := f.rows(t); got[len(got)-1].Reason != "awaiting-min-age" {
		t.Fatalf("reuse: %+v", got)
	}
	now = now.Add(25 * time.Hour)
	if err := f.s.Reap(context.Background(), testRepo, 0, Options{}); err != nil || reads() != 3 || n.count != 2 {
		t.Fatalf("reuse: %v reads=%d events=%+v", err, reads(), n.events)
	}
}

type holdDeliveryHook struct {
	*fakeNotifier
	onSend func()
}

func (n holdDeliveryHook) Notify(ctx context.Context, e integrations.Event) error {
	n.onSend()
	return n.fakeNotifier.Notify(ctx, e)
}

func TestReapArchiveHoldBatchReuse(t *testing.T) {
	f := holdFixture(t)
	checked := time.Now().Add(48 * time.Hour).UTC().Truncate(time.Second)
	now := checked
	f.s.Now = func() time.Time { return now }
	// Long names put the last jobs beyond the first message's byte limit.
	var jobs []string
	states := map[string]string{}
	for i := 0; i < 11; i++ {
		job := fmt.Sprintf("batch-%02d-%s", i, strings.Repeat("x", 170))
		jobs = append(jobs, job)
		dir := jobDir(t, f.jobs, job, 48*time.Hour)
		writeFile(t, filepath.Join(dir, "model.glb"), "model")
		states[job] = "completed"
		f.seedArchive(t, job, "skipped", "awaiting-min-age", checked.Add(-36*time.Hour))
	}
	f.withJobs(t, states)
	first, last := jobs[0], jobs[len(jobs)-1]
	n := f.s.Notifier.(*fakeNotifier)
	f.s.Notifier = holdDeliveryHook{n, func() {
		// Both a sent job and an overflow job are replaced during delivery.
		now = checked.Add(10 * time.Minute)
		for _, job := range []string{first, last} {
			claim := filepath.Join(f.jobs, job, "events", "00001-job.claim.json")
			writeFile(t, claim, `{"payload":{"owner_lane":"replacement"}}`)
			stamp := checked.Add(5 * time.Minute)
			if err := os.Chtimes(claim, stamp, stamp); err != nil {
				t.Fatal(err)
			}
		}
	}}
	run := func() {
		t.Helper()
		if err := f.s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
			t.Fatal(err)
		}
	}
	run()
	f.s.Notifier = n
	sent := f.hk.Documents()
	if n.count != 1 || len(sent) == 0 || len(sent) > len(jobs)-2 {
		t.Fatalf("first batch: sends=%d documents=%d", n.count, len(sent))
	}
	for _, row := range f.rows(t) {
		if row.Hold == nil {
			continue
		}
		_, confirmed := sent["archive-held/local/"+row.Job]
		if !row.Time.Equal(checked) || row.Hold.Notified != confirmed {
			t.Errorf("%s: check=%v confirmed=%v want %v %v", row.Job[:8], row.Time, row.Hold.Notified, checked, confirmed)
		}
	}
	before := len(f.hk.Requests())
	run()
	var reads int
	for _, req := range f.hk.Requests()[before:] {
		if req.Method == "GET" && strings.HasPrefix(req.Path, "/v1/documents/") {
			reads++
		}
	}
	want := len(jobs) - len(sent) - 1
	if n.count != 2 || reads != want {
		t.Errorf("second pass: sends=%d reads=%d want 2 and %d", n.count, reads, want)
		if n.count != 2 {
			return
		}
	}
	after := f.hk.Documents()
	for _, job := range jobs {
		key := "archive-held/local/" + job
		_, previous := sent[key]
		_, stored := after[key]
		if stored != (job != last) || strings.Contains(n.events[1].Text, job) != (!previous && job != last) {
			t.Errorf("job %s: first=%v stored=%v message=%s", job[:8], previous, stored, n.events[1].Text)
		}
	}
	// At the daily recheck, both replacements need a fresh min_age sighting.
	now = checked.Add(25 * time.Hour)
	run()
	rows := f.rows(t)
	for _, job := range []string{first, last} {
		var latest reapReceipt
		for _, row := range rows {
			if row.Job == job {
				latest = row
			}
		}
		if latest.Reason != "awaiting-min-age" || latest.Hold != nil {
			t.Errorf("reused %s: %+v", job[:8], latest)
		}
	}
	// Once those sightings age out, the old receipts must not cover the
	// replacement uses of the same names.
	now = now.Add(25 * time.Hour)
	run()
	replacementStarted := checked.Add(5 * time.Minute)
	for _, job := range []string{first, last} {
		mentions := 0
		for _, event := range n.events {
			if event.Lane == "replacement" && strings.Contains(event.Text, job) {
				mentions++
			}
		}
		doc, stored := f.hk.Documents()["archive-held/local/"+job]
		var receipt struct {
			Started time.Time `json:"started"`
		}
		if json.Unmarshal([]byte(doc.Body), &receipt) != nil {
			stored = false
		}
		if mentions != 1 || !stored || !receipt.Started.Equal(replacementStarted) {
			t.Errorf("replacement %s: mentions=%d stored=%v started=%v want %v; events=%+v", job[:8], mentions, stored, receipt.Started, replacementStarted, n.events)
		}
	}
	f.checkHeldSource(t)
}

func TestReapArchiveHoldReceiptSameStarted(t *testing.T) {
	f := holdFixture(t)
	now := time.Now().Add(48 * time.Hour).UTC().Truncate(time.Second)
	f.s.Now = func() time.Time { return now }
	claimedStarted := now.Add(-48 * time.Hour)
	claimed := jobDir(t, f.jobs, "claimed", 48*time.Hour)
	writeFile(t, filepath.Join(claimed, "model.glb"), "model")
	claim := filepath.Join(claimed, "events", "00001-job.claim.json")
	writeFile(t, claim, `{"payload":{"owner_lane":"replacement"}}`)
	if err := os.Chtimes(claim, claimedStarted, claimedStarted); err != nil {
		t.Fatal(err)
	}
	bare := filepath.Join(f.jobs, "bare")
	writeFile(t, filepath.Join(bare, "model.glb"), "model")
	f.withJobs(t, map[string]string{"claimed": "completed", "bare": "completed"})
	for _, job := range []string{"claimed", "bare"} {
		f.seedArchive(t, job, "skipped", "awaiting-min-age", now.Add(-36*time.Hour))
	}
	writeReceipt := func(job string, started, sentAt time.Time) {
		t.Helper()
		body, err := json.Marshal(holdNotice{
			heldJob: heldJob{Host: "local", Job: job, Hold: &archive.Hold{Started: started}},
			EventID: "archive-held-other-machine",
			Time:    sentAt,
		})
		if err != nil {
			t.Fatal(err)
		}
		f.hk.SetDocument("archive-held/local/"+job, string(body))
	}
	writeReceipt("claimed", claimedStarted, claimedStarted.Add(-time.Hour))
	writeReceipt("bare", time.Time{}, now.Add(-time.Hour))
	before := f.hk.Documents()
	if err := f.s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
		t.Fatal(err)
	}
	if n := f.s.Notifier.(*fakeNotifier); n.count != 0 {
		t.Fatalf("same-use receipts sent another notice: %+v", n.events)
	}
	for _, job := range []string{"claimed", "bare"} {
		key := "archive-held/local/" + job
		if f.hk.Documents()[key].Body != before[key].Body {
			t.Errorf("%s receipt rewritten", job)
		}
		var latest reapReceipt
		for _, row := range f.rows(t) {
			if row.Job == job {
				latest = row
			}
		}
		if latest.Hold == nil || !latest.Hold.Notified {
			t.Errorf("%s hold not confirmed by the shared receipt: %+v", job, latest)
		}
	}
}
