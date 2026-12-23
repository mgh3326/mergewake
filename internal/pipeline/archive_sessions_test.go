package pipeline

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/mergewake/internal/reap"
)

const archiveSessionsKey = "herdr\x00session\x00list\x00--json"

func archiveSessionListKey(session, kind string) string {
	return key("herdr", "--session", session, kind, "list")
}

func addArchiveSession(run *scriptRunner, session, agents, panes string) {
	run.outs[archiveSessionListKey(session, "agent")] = agents
	run.outs[archiveSessionListKey(session, "pane")] = panes
	run.outs[archiveSessionListKey(session, "tab")] = `{"result":{"tabs":[]}}`
}

func archiveTwoSessions(f archiveFixture) {
	run := f.run.script
	run.outs[archiveSessionsKey] = `{"sessions":[{"name":"default","running":true},{"name":"stopped","running":false},{"name":"second","running":true}]}`
	addArchiveSession(run, "default", noAgents, `{"result":{"panes":[]}}`)
	addArchiveSession(run, "second", noAgents, `{"result":{"panes":[]}}`)
}

func TestArchiveJobsSessionLiveness(t *testing.T) {
	for _, name := range []string{"second-session-agent", "second-session-tab", "late-second-session-pane"} {
		t.Run(name, func(t *testing.T) {
			f := newArchiveFixture(t, noAgents)
			dir := jobDir(t, f.jobs, "live-job", 20*24*time.Hour)
			archiveTwoSessions(f)
			run := f.run.script
			switch name {
			case "second-session-agent":
				run.outs[archiveSessionListKey("second", "agent")] = `{"result":{"agents":[{"name":"live-job","cwd":"/elsewhere"}]}}`
			case "second-session-tab":
				run.outs[archiveSessionListKey("second", "tab")] = `{"result":{"tabs":[{"label":"live-job"}]}}`
			case "late-second-session-pane":
				f.run.afterTreeListing = func() {
					run.outs[archiveSessionListKey("second", "pane")] = `{"result":{"panes":[{"cwd":` + strconv.Quote(filepath.Join(dir, "nested")) + `}]}}`
				}
			}
			if err := f.s.ArchiveJobs(context.Background(), "", 14*24*time.Hour, Options{}); err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(f.out.String(), `"job":"live-job","result":"skipped","reason":"pane-live"`) {
				_, err := os.Stat(dir)
				t.Fatalf("missing pane-live row (source removed: %t)", os.IsNotExist(err))
			}
			if _, err := os.Stat(dir); err != nil {
				t.Fatal(err)
			}
			if _, err := os.Stat(f.drive); !os.IsNotExist(err) {
				t.Fatalf("archive destination was touched: %v", err)
			}
		})
	}
}

func TestArchiveJobsSessionScanFailsClosed(t *testing.T) {
	type failure struct {
		name, command, output string
		readError             bool
	}
	tests := []failure{
		{name: "session list error", command: archiveSessionsKey, readError: true},
		{name: "invalid session list", command: archiveSessionsKey, output: "not JSON"},
		{name: "no running sessions", command: archiveSessionsKey, output: `{"sessions":[{"name":"stopped","running":false}]}`},
	}
	for _, kind := range []string{"agent", "pane", "tab"} {
		command := archiveSessionListKey("second", kind)
		tests = append(tests,
			failure{name: kind + " list error", command: command, readError: true},
			failure{name: kind + " list missing array", command: command, output: `{"result":{}}`},
		)
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newArchiveFixture(t, noAgents)
			archiveTwoSessions(f)
			first := jobDir(t, f.jobs, "first", 20*24*time.Hour)
			second := jobDir(t, f.jobs, "second", 20*24*time.Hour)
			run := f.run.script
			if tc.readError {
				run.errs = map[string]error{tc.command: errors.New("read failed")}
			} else {
				run.outs[tc.command] = tc.output
			}
			if err := f.s.ArchiveJobs(context.Background(), "", 14*24*time.Hour, Options{}); err != nil {
				t.Fatal(err)
			}
			out := f.out.String()
			if strings.Contains(out, `"action":"archive-job"`) || !strings.Contains(out, `"unscanned_host_reasons":{"local":"pane scan:`) {
				t.Fatalf("expected whole host skipped: %s", out)
			}
			for _, dir := range []string{first, second} {
				if _, err := os.Stat(dir); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := os.Stat(f.drive); !os.IsNotExist(err) {
				t.Fatalf("archive destination was touched: %v", err)
			}
			if run.called("--session\x00stopped\x00") {
				t.Fatal("read a stopped session")
			}
		})
	}
}

func TestArchiveJobsSessionsWithoutLiveJob(t *testing.T) {
	f := newArchiveFixture(t, noAgents)
	archiveTwoSessions(f)
	dir := jobDir(t, f.jobs, "old-job", 20*24*time.Hour)
	if err := f.s.ArchiveJobs(context.Background(), "", 14*24*time.Hour, Options{}); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(f.out.String(), `"job":"old-job","result":"archived"`) {
		t.Fatalf("expected archive row: %s", f.out)
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatalf("source was not removed: %v", err)
	}
	if f.run.script.called("--session\x00stopped\x00") {
		t.Fatal("read a stopped session")
	}
}

func TestArchiveSessionRecheckKeepsPaneListsSeparate(t *testing.T) {
	f := newArchiveFixture(t, noAgents)
	archiveTwoSessions(f)
	dir := jobDir(t, f.jobs, "old-job", 20*24*time.Hour)
	run := f.run.script
	run.outs[archiveSessionListKey("second", "agent")] = `{"result":{"agents":[{"name":"old-job"}]}}`
	run.outs[archiveSessionListKey("second", "pane")] = `{"result":{"panes":[{"cwd":` + strconv.Quote(dir) + `}]}}`
	hs := &reapHost{
		host:  f.s.Config.Hosts[0],
		exec:  reap.Exec{Host: f.s.Config.Hosts[0], Runner: f.run},
		panes: []reap.Pane{{Name: "initial-agent"}},
		all:   []reap.Pane{{Cwd: "/initial"}},
	}
	var rec reapReceipt
	f.s.archiveRechecked(context.Background(), hs, f.jobs, "old-job", true, &rec)
	if rec.Result != "skipped" || rec.Reason != "pane-live" {
		t.Fatalf("reap archive receipt = %+v", rec)
	}
	if !slices.Equal(hs.panes, []reap.Pane{{Name: "initial-agent"}}) || !slices.Equal(hs.all, []reap.Pane{{Cwd: "/initial"}}) {
		t.Fatalf("pane lists changed: agents=%+v all=%+v", hs.panes, hs.all)
	}
}

func TestArchiveJobsSessionRefreshFailureSkipsApply(t *testing.T) {
	f := newArchiveFixture(t, noAgents)
	archiveTwoSessions(f)
	dir := jobDir(t, f.jobs, "old-job", 20*24*time.Hour)
	f.run.afterTreeListing = func() {
		f.run.script.errs = map[string]error{archiveSessionListKey("second", "tab"): errors.New("read failed")}
	}
	if err := f.s.ArchiveJobs(context.Background(), "", 14*24*time.Hour, Options{}); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(f.out.String(), `"job":"old-job","result":"skipped","reason":"pane-scan-failed"`) {
		t.Fatalf("expected pane-scan-failed row: %s", f.out)
	}
	if _, err := os.Stat(dir); err != nil {
		t.Fatal(err)
	}
}

func TestReapArchiveSessionRefreshFailureSkipsApply(t *testing.T) {
	f := newArchiveFixture(t, noAgents)
	archiveTwoSessions(f)
	dir := jobDir(t, f.jobs, "old-job", 20*24*time.Hour)
	f.run.script.outs[archiveSessionListKey("second", "tab")] = `{"result":{}}`
	hs := &reapHost{host: f.s.Config.Hosts[0], exec: reap.Exec{Host: f.s.Config.Hosts[0], Runner: f.run}}
	var rec reapReceipt
	f.s.archiveRechecked(context.Background(), hs, f.jobs, "old-job", true, &rec)
	if rec.Result != "error" || !strings.HasPrefix(rec.Reason, "refresh: pane read: ") {
		t.Fatalf("reap archive receipt = %+v", rec)
	}
	if _, err := os.Stat(dir); err != nil {
		t.Fatal(err)
	}
}
