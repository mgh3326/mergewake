package pipeline

import (
	"context"
	"errors"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/mergewake/internal/config"
)

func TestArchiveJobsSessionPaneAfterPublish(t *testing.T) {
	for _, resume := range []bool{false, true} {
		t.Run(strconv.FormatBool(resume), func(t *testing.T) {
			f := newArchiveFixture(t, noAgents)
			archiveTwoSessions(f)
			dir := jobDir(t, f.jobs, "old-job", 20*24*time.Hour)
			openPane := func() {
				f.run.script.outs[archiveSessionListKey("second", "pane")] = `{"result":{"panes":[{"cwd":` + strconv.Quote(dir) + `}]}}`
			}
			if resume {
				f.s.Runner = &archiveFailDeleteRunner{base: f.run}
				if err := f.s.ArchiveJobs(context.Background(), "", 14*24*time.Hour, Options{}); err == nil {
					t.Fatal("expected injected delete failure")
				}
				f.out.Reset()
				reads := 0
				f.s.Runner = archiveAfterCommandRunner{base: f.run, match: "herdr --session second tab list", after: func() {
					reads++
					if reads == 2 {
						openPane()
					}
				}}
			} else {
				f.s.Runner = archiveAfterCommandRunner{base: f.run, match: `mv -f "$1.partial" "$1"`, after: openPane}
			}
			if err := f.s.ArchiveJobs(context.Background(), "", 14*24*time.Hour, Options{}); err != nil {
				t.Fatal(err)
			}
			if _, err := os.Stat(dir); err != nil {
				t.Fatalf("source lost after pane opened: %v", os.IsNotExist(err))
			}
			if !strings.Contains(f.out.String(), `"result":"skipped","reason":"pane-live"`) ||
				!strings.Contains(f.out.String(), `"manifest_sha256":`) {
				t.Fatalf("missing pane-live receipt with manifest: %s", f.out)
			}
		})
	}
}

func TestArchiveJobsSessionForegroundCwd(t *testing.T) {
	f := newArchiveFixture(t, noAgents)
	archiveTwoSessions(f)
	dir := jobDir(t, f.jobs, "old-job", 20*24*time.Hour)
	f.run.script.outs[archiveSessionListKey("second", "pane")] =
		`{"result":{"panes":[{"cwd":"/elsewhere","foreground_cwd":` + strconv.Quote(dir) + `}]}}`
	if err := f.s.ArchiveJobs(context.Background(), "", 14*24*time.Hour, Options{}); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(f.out.String(), `"result":"skipped","reason":"pane-live"`) {
		t.Fatal("missing foreground cwd pane-live receipt")
	}
}

func TestArchiveJobsSessionDropRefreshError(t *testing.T) {
	f := newArchiveFixture(t, noAgents)
	dir := jobDir(t, f.jobs, "old-job", 20*24*time.Hour)
	f.s.Config.Reap.Archive.Drop = []config.ArchiveDrop{{Host: "local", Glob: "old-job"}}
	f.run.afterTreeListing = func() {
		f.run.script.errs = map[string]error{archiveSessionListKey("default", "tab"): errors.New("tab read failed")}
	}
	err := f.s.ArchiveJobs(context.Background(), "", 14*24*time.Hour, Options{})
	if err == nil || !strings.Contains(err.Error(), "tab read failed") || !strings.Contains(f.out.String(), `"result":"error"`) {
		t.Fatalf("drop refresh failure was not surfaced: %v", err)
	}
	if _, err := os.Stat(dir); err != nil {
		t.Fatal(err)
	}
}

func TestArchiveJobsSessionRefreshCancellation(t *testing.T) {
	for _, drop := range []bool{false, true} {
		t.Run(strconv.FormatBool(drop), func(t *testing.T) {
			f := newArchiveFixture(t, noAgents)
			jobDir(t, f.jobs, "old-job", 20*24*time.Hour)
			if drop {
				f.s.Config.Reap.Archive.Drop = []config.ArchiveDrop{{Host: "local", Glob: "old-job"}}
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			f.run.afterTreeListing = func() {
				f.run.script.errs = map[string]error{archiveSessionListKey("default", "tab"): context.Canceled}
			}
			f.s.Runner = archiveAfterCommandRunner{base: f.run, match: "herdr --session default pane list", after: func() {
				if f.run.afterTreeListing == nil {
					cancel()
				}
			}}
			err := f.s.ArchiveJobs(ctx, "", 14*24*time.Hour, Options{})
			if !errors.Is(err, context.Canceled) || !strings.Contains(f.out.String(), `"eligible_left":1`) ||
				!strings.Contains(f.out.String(), `"unscanned_hosts":["local"]`) {
				t.Fatalf("cancelled refresh lost interrupted work: %v", err)
			}
		})
	}
}
