package pipeline

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/mergewake/internal/github"
	"github.com/mgh3326/mergewake/internal/integrations"
)

// jobRecordPR is a merged PR whose body carries a task bound to a job.
var jobRecordPR = github.Pull{
	Number: 12, State: "closed", Merged: true,
	Body:     "Reap through the job record.\n\nMergewake-Task: 4669\n",
	Head:     github.Ref{Ref: "feat/x", SHA: headSHA},
	Base:     github.Ref{Ref: "main"},
	MergedAt: rfc(time.Now().Add(-8 * 24 * time.Hour)), MergeCommitSHA: "abc123",
}

type jobCandGH struct{ reapGH }

func (jobCandGH) MergedPulls(context.Context, string, string, time.Time) ([]github.Pull, error) {
	return []github.Pull{jobRecordPR}, nil
}

// jobCandFixture is a local host with no pane and no reap row, and a merged PR
// whose task is bound to job-a: nothing names a worktree until a test does.
func jobCandFixture(t *testing.T) (*Service, *scriptRunner) {
	t.Helper()
	outs := map[string]string{}
	for k, v := range worktreeOuts("/repo") {
		outs[k] = v
	}
	outs[key("herdr", "agent", "list")] = `{"result":{"agents":[]}}`
	outs[key("herdr", "pane", "list")] = `{"result":{"panes":[]}}`
	run := &scriptRunner{outs: outs}
	s := svc(t, &jobCandGH{}, run)
	s.Sink = &jobSink{
		jobs: map[string]string{"4669": "job-a"},
		recs: map[string]integrations.JobRecord{"job-a": {State: "completed", Host: "local"}},
	}
	s.Out = &bytes.Buffer{}
	return s, run
}

// reapSummary is the pass summary the service printed: the last "reap" audit
// record's value.
func reapSummary(t *testing.T, out *bytes.Buffer) map[string]any {
	t.Helper()
	var last map[string]any
	for _, line := range strings.Split(strings.TrimSpace(out.String()), "\n") {
		var rec struct {
			Command string         `json:"command"`
			Value   map[string]any `json:"value"`
		}
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("summary line %q: %v", line, err)
		}
		if rec.Command == "reap" {
			last = rec.Value
		}
	}
	if last == nil {
		t.Fatalf("no reap summary in %q", out.String())
	}
	return last
}

// summaryCount is one numeric counter of the last pass summary.
func summaryCount(t *testing.T, out *bytes.Buffer, key string) int {
	t.Helper()
	n, _ := reapSummary(t, out)[key].(float64)
	return int(n)
}

// docsJobRecord is a worker's job record in the JSON shape of handoffkeep
// docs/jobs.md. hk stores no absolute local path, so that shape names no
// directory: the cwd key is added here so that a decode which still read one
// would send a host a request for it.
const docsJobRecord = `{"job_id":"job","task_id":3074,"host":"node-a","state":"completed",
"role":"implementer","label":"job","family":"anthropic","profile":"sonnet@high","pool":"claude",
"owner_lane":"desk","parent_lane":"desk","pane_id":"w3:p1",
"worktree":{"origin":"git@github.com:example/project.git","branch":"wk/job","head":%q},
"result":{},"owner_node":"","owner_epoch":0,"cwd":%q}`

// A merged PR's checkout known only from the worktree listing is judged and
// removed, and no host is asked about a directory from the job record: not by a
// whole-repo pass, and not by a --pr pass, whose merged-PR stage resolves the
// PR's binding too and, as before, leaves a wk/ checkout to the whole-repo
// pass. The pass record counts no job-record source.
func TestReapJobRecordNamesNoDirectory(t *testing.T) {
	const recordDir = "/record/job.wt"
	for _, tc := range []struct {
		name        string
		pr, removes int
	}{{"whole repo", 0, 1}, {"one PR", 40, 0}} {
		t.Run(tc.name, func(t *testing.T) {
			s, hub, _ := workerFixture(t, workerPR(40, true, "abc123"))
			var rec integrations.JobRecord
			if err := json.Unmarshal(fmt.Appendf(nil, docsJobRecord, headSHA, recordDir), &rec); err != nil {
				t.Fatal(err)
			}
			sink := s.Sink.(*jobSink)
			sink.jobs["3074"], sink.recs["job"] = "job", rec
			// A request for the record's directory would find a checkout there.
			hub.wtPaths[recordDir], hub.branches[recordDir] = true, "wk/job"

			if err := s.Reap(context.Background(), testRepo, tc.pr, Options{}); err != nil {
				t.Fatal(err)
			}
			removes := hub.ops("worktree.remove")
			if len(removes) != tc.removes || tc.removes == 1 && (removes[0]["cwd"] != workerCwd || removes[0]["expect_head"] != headSHA) {
				t.Fatalf("removes: %#v", removes)
			}
			if rows := workerLogRows(t, s); len(rows) != tc.removes || tc.removes == 1 && (rows[0]["result"] != "removed" || rows[0]["worktree"] != workerCwd) {
				t.Fatalf("rows: %v", rows)
			}
			for _, command := range hub.commands {
				if sent := fmt.Sprint(command); strings.Contains(sent, recordDir) {
					t.Fatalf("a host was asked about the record's directory: %s", sent)
				}
			}
			records := auditRows(t, s, testRepo, auditReap)
			if len(records) != 1 {
				t.Fatalf("pass records: %v", records)
			}
			want := []string{"action", "branches_deleted", "errors", "held", "jobs_archived", "planned", "prs_scanned", "removed", "repo", "shadow", "skipped"}
			if got := slices.Sorted(maps.Keys(records[0])); !slices.Equal(got, want) {
				t.Fatalf("pass record fields = %v, want %v", got, want)
			}
		})
	}
}
