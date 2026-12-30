package pipeline

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/mgh3326/mergewake/internal/config"
	"github.com/mgh3326/mergewake/internal/github"
	"github.com/mgh3326/mergewake/internal/integrations"
)

// A merged PR carrying Mergewake-Task has a job as well as a worktree: the
// same binding the findings router uses (Mergewake-Task → hk task → bound job).
// The job's hk record says whether it is still live; it names no directory, so
// a merged PR's worktree is found from the panes and the earlier reap rows, and
// a worker's from the host's own worktree list. Mergewake never closes the pane
// itself and never marks the job done: the node owns the pane's close, and the
// job's own harness ends it.

// reapJobs is the hk surface reap reads jobs through.
type reapJobs interface {
	TaskJob(context.Context, string) (string, string, error)
	Job(context.Context, string) (integrations.JobRecord, error)
}

// reapBinding is a merged PR's Mergewake-Task and the job hk bound to it;
// Job is empty when the PR has no trailer or its task no job.
type reapBinding struct{ Task, Job string }

// passJobRecords is one pass's read of hk job records, shared by the pass's
// stages so a job is read at most once a pass. A read error is kept for the
// pass, so no later reader retries it, but it is never remembered across passes
// and never reads as a missing record.
type passJobRecords struct {
	jobs reapJobs
	recs map[string]integrations.JobRecord
	errs map[string]error
}

func newPassJobRecords(jobs reapJobs) *passJobRecords {
	return &passJobRecords{jobs: jobs, recs: map[string]integrations.JobRecord{}, errs: map[string]error{}}
}

// job reads one record, from the pass's cache when a reader already did.
func (c *passJobRecords) job(ctx context.Context, id string) (integrations.JobRecord, error) {
	if rec, ok := c.recs[id]; ok {
		return rec, nil
	}
	if e, ok := c.errs[id]; ok {
		return integrations.JobRecord{}, e
	}
	rec, e := c.jobs.Job(ctx, id)
	if e != nil {
		// A read the stage share cut is not kept: a later stage of the pass,
		// with budget left, must read the record rather than replay the cut.
		if !(errors.Is(e, ErrReapRepoBudget) && stageShareEnded(ctx)) {
			c.errs[id] = e
		}
		return integrations.JobRecord{}, e
	}
	c.recs[id] = rec
	return rec, nil
}

// fresh is job for a decision that a job is not live: a miss or a record the
// pass already holds is read again, since a job can spawn, or start again, after
// the pass read it. The answer replaces the held one. A held read error stays:
// it is never read as "not live".
func (c *passJobRecords) fresh(ctx context.Context, id string) (integrations.JobRecord, error) {
	delete(c.recs, id)
	if errors.Is(c.errs[id], integrations.ErrJobNotFound) {
		delete(c.errs, id)
	}
	return c.job(ctx, id)
}

var reapBindMu sync.Mutex

// reapBind resolves a merged PR to its task and bound job once per process: a
// merged PR's trailer and binding do not change, so neither the head commit
// nor hk is read again for it on later passes. A read error is not cached
// and retries next pass, and neither is a task with no job yet or one read
// without an hk jobs reader.
func (s *Service) reapBind(ctx context.Context, r config.Repo, p github.Pull) (reapBinding, error) {
	k := fmt.Sprintf("%s#%d", r.Name, p.Number)
	reapBindMu.Lock()
	b, ok := s.reapBinds[k]
	reapBindMu.Unlock()
	if ok {
		return b, nil
	}
	task, e := s.prTask(ctx, r, p)
	if e != nil {
		return b, e
	}
	if task != "" {
		jobs, ok := s.Sink.(reapJobs)
		if !ok {
			return reapBinding{Task: task}, nil
		}
		job, _, e := jobs.TaskJob(ctx, task)
		switch {
		case e != nil:
			return b, e
		case job == "":
			// A job may still be bound to the task later: ask again.
			return reapBinding{Task: task}, nil
		}
		b = reapBinding{Task: task, Job: job}
	}
	reapBindMu.Lock()
	if s.reapBinds == nil {
		s.reapBinds = map[string]reapBinding{}
	}
	s.reapBinds[k] = b
	reapBindMu.Unlock()
	return b, nil
}
