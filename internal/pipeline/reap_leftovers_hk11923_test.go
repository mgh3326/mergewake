package pipeline

import (
	"context"
	"fmt"
	"slices"
	"testing"

	"github.com/mgh3326/handoffkeep/client"
	"github.com/mgh3326/mergewake/internal/integrations"
)

// hk 11923, the findings deferred from the leftovers step's review.

// With no job bound to the merged PR no job finished its task, whatever job the
// node names for the checkout.
func TestLeftoverNoBoundJobNamesNoFinisher(t *testing.T) {
	for _, outcome := range []string{"removed", "leftovers-unsaved"} {
		t.Run(outcome, func(t *testing.T) {
			s, h, _ := leftoverFixture(t)
			answer := savedLeftovers()
			answer.outcome, answer.extra["job"] = outcome, "node-job"
			leftoverNode(h, answer)
			rows := reapOnce(t, s, testRepo)
			last := rows[len(rows)-1]
			if last["job"] != "node-job" || last["taken_over_by"] != nil {
				t.Fatal(last)
			}
		})
	}
}

// jobReads counts the job records read.
type jobReads struct {
	*jobSink
	read []string
}

func (s *jobReads) Job(ctx context.Context, id string) (integrations.JobRecord, error) {
	s.read = append(s.read, id)
	return s.jobSink.Job(ctx, id)
}

// The five records takenOver reads include the finishing job's: at the limit
// the checkout stays `dirty`, without a sixth read and without a request.
func TestTakenOverRecordLimit(t *testing.T) {
	for _, chain := range []int{4, 5} {
		t.Run(fmt.Sprint(chain, " in the chain"), func(t *testing.T) {
			useInProcessHub(t)
			s, h, gh := workerFixture(t)
			s.Config.Reap.LeftoverEdits = true
			g := &takenOverGH{workerGH: gh, pull: workerPR(72, true, "merge72")}
			g.pull.Head.Ref = "wk/finish"
			s.GH = g
			jobs := &jobReads{jobSink: s.Sink.(*jobSink)}
			s.Sink = jobs
			jobs.tasks = map[string]client.Task{"3074": {Refs: client.TaskRefs{PR: "https://github.com/example/project/pull/72", JobID: "finish"}}}
			jobs.recs["finish"] = takeoverRecord(t, 3074, "")
			// job, j1, ... each superseded by the next; the last one's task
			// names the finishing job.
			ids := []string{"job", "j1", "j2", "j3", "j4"}[:chain]
			for i, id := range ids {
				task, next := 3074, ""
				if i+1 < len(ids) {
					task, next = i+1, "superseded_by="+ids[i+1]
				}
				jobs.recs[id] = takeoverRecord(t, task, next)
			}
			leftoverNode(h, savedLeftovers())
			rows := reapOnce(t, s, testRepo)
			finisherRead := slices.Contains(jobs.read, "finish")
			if chain < 5 {
				if len(leftoverRequests(h)) != 1 || rows[len(rows)-1]["result"] != "removed" || !finisherRead {
					t.Fatal(rows, jobs.read)
				}
				return
			}
			keptFor(t, h, rows, "dirty", 1)
			if finisherRead {
				t.Fatal("sixth record read", jobs.read)
			}
		})
	}
}

// A `job` of another JSON type in the answer is ignored: the document, patch,
// files and reason are kept.
func TestLeftoverJobOfAnotherType(t *testing.T) {
	for name, job := range map[string]any{"number": 5, "object": map[string]any{"id": "x"}, "list": []string{"x"}} {
		t.Run("removed "+name, func(t *testing.T) {
			s, h, _ := leftoverFixture(t)
			answer := savedLeftovers()
			answer.extra["job"] = job
			leftoverNode(h, answer)
			rows := reapOnce(t, s, testRepo)
			last := rows[len(rows)-1]
			if last["result"] != "removed" || last["job"] != "job" || last["leftovers_document"] != "leftovers/job/sha256/list" || last["patch"] == nil {
				t.Fatal(last)
			}
		})
		t.Run("unsaved "+name, func(t *testing.T) {
			s, h, _ := leftoverFixture(t)
			leftoverNode(h, nodeAnswer{"leftovers-unsaved", map[string]any{"job": job, "reason": "too_large", "files": []string{"big.bin"}, "files_total": 1}})
			rows := reapOnce(t, s, testRepo)
			last := rows[len(rows)-1]
			if last["result"] != "skipped" || last["reason"] != "leftovers-unsaved:too_large" || last["job"] != "job" || last["files_total"] != float64(1) {
				t.Fatal(last)
			}
		})
	}
}

// The same in the evidence: the read that carries it is not lost. The base
// reads no `job` there, so this one holds the new field to that.
func TestLeftoverEvidenceJobOfAnotherType(t *testing.T) {
	useInProcessHub(t)
	s, h, _ := leftoverFixture(t)
	s.Config.Reap.WorkerUnboundAfter = ""
	s.Now = nil
	evidence := idleEvidence(0)
	evidence["touched_at"], evidence["job"] = int64(1), 5
	h.evidence = map[string]map[string]any{workerCwd: evidence}
	job := s.Sink.(*jobSink).recs["job"]
	job.Host = "node-b"
	s.Sink.(*jobSink).recs["job"] = job
	s.GH.(*workerGH).closed[0] = workerPR(40, false, "")
	h.onRemove = nil
	rows := reapOnce(t, s, testRepo)
	if len(rows) != 1 || rows[0]["reason"] != "unbound:job-elsewhere" || rows[0]["result"] != "removed" {
		t.Fatal(rows)
	}
}
