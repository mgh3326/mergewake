package pipeline

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/mgh3326/mergewake/internal/github"
	"github.com/mgh3326/mergewake/internal/integrations"
	"github.com/mgh3326/mergewake/internal/reap"
)

// The leftovers step is for a merged or taken-over checkout that stays because it holds
// uncommitted edits. The node saves the edits on hk, proves they restore and
// removes the checkout; this side proves the merge (workerPass.merged), the job
// and the task, and records where the edits are.

// leftoversInvalidArgs is the reason of a request the node does not know: the
// checkout keeps the row it had before the step.
const leftoversInvalidArgs = "invalid_args"

func (w *workerPass) leftoversEnabled(hs *reapHost) bool {
	return w.acting && hs.viaHub && w.s.Config.Reap.LeftoverEdits
}

// leftoversAfter reports whether a row kept for reason goes on to the step: the
// checkout is still dirty, or the snapshot step could not stand for its edits.
func leftoversAfter(reason string) bool {
	switch reason {
	case "dirty", "snapshot-mismatch", "snapshot-unavailable", "untracked-unsaved":
		return true
	}
	return false
}

// removeLeftovers asks once more for the checkout, with `leftovers`. prior is
// the row the checkout has without this step, and the answer when the step does
// not apply or the node does not know it. It returns nil on a budget cut, as
// evaluate does.
func (w *workerPass) removeLeftovers(ctx context.Context, hs *reapHost, c workerCand, p *github.Pull, prior *reapReceipt, bound func() (string, error), errs *[]error) *reapReceipt {
	if prior == nil || prior.Result != "skipped" || !leftoversAfter(prior.Reason) {
		return prior
	}
	rec, ok := w.stepRow(hs, c, prior, errs)
	if !ok {
		return &rec
	}
	keep := func(reason string) *reapReceipt {
		rec.Result, rec.Reason = "skipped", reason
		return &rec
	}
	var reason string
	var cut bool
	if p == nil || !(p.Merged || p.MergedAt != nil) {
		proof, job, why, err := w.takenOver(ctx, c, "")
		if cutRead(ctx, err, c.path, "taken-over evidence", errs) {
			return nil
		}
		if err != nil {
			rec.Error = receiptError(err)
			return keep("taken-over-unread")
		}
		if proof.Pull == 0 {
			if why == "" {
				return prior
			}
			return keep(why)
		}

		rec.TakenOverPull = proof.Pull
		rec.Task = strconv.FormatInt(proof.Task, 10)
		rec.setFinishingJob(job)
		c.leftovers = &proof
		reason = why
	} else {
		task, err := w.s.prTaskWithCommits(ctx, w.r, *p, w.bySHA)
		if cutRead(ctx, err, fmt.Sprintf("PR %d task", p.Number), "PR task read", errs) {
			return nil
		}
		if err != nil {
			rec.Error = receiptError(err)
			return keep("leftovers-task-unread")
		}
		id, err := strconv.ParseInt(task, 10, 64)
		if err != nil || id <= 0 {
			return keep("leftovers-task-unknown")
		}
		rec.Task = task
		job, _ := bound()
		rec.setFinishingJob(job)
		reason, cut = w.unboundLiveness(ctx, c, p, bound, errs)
		c.leftovers = &reap.Leftovers{Task: id, Pull: p.Number}
	}
	if !cut && reason == "" {
		reason, cut = w.openSince(ctx, c.branch, errs)
	}
	if cut {
		return nil
	}
	if reason != "" {
		return keep(reason)
	}
	out := w.remove(ctx, hs, c, &rec, errs)
	if out != nil && out.Reason == leftoversInvalidArgs {
		return prior
	}
	return out
}

// requestLeftovers records the request, sends it and reads the answer into rec.
// A removal the node does not say it saved is an error row, as is a lost or
// unreadable answer.
func (w *workerPass) requestLeftovers(ctx context.Context, hs *reapHost, c workerCand, rec *reapReceipt, errs *[]error) *reapReceipt {
	rec.Result = "skipped"
	remover, ok := hs.ops.(reap.LeftoversRemover)
	if !ok {
		rec.Reason = leftoversInvalidArgs
		return rec
	}
	planned := *rec
	planned.Files, planned.FilesTotal, planned.Error = nil, 0, ""
	planned.Result, planned.Reason, planned.beforeRemoval = "would-remove", "", true
	if err := w.noteErr(planned); err != nil {
		*errs = append(*errs, err)
		rec.Reason, rec.Error = "leftovers-record-failed", receiptError(err)
		return rec
	}
	answer, err := remover.WorktreeRemoveLeftovers(ctx, c.path, c.head, w.r.Branch, w.s.Config.ReapRegenerable(w.r), *c.leftovers)
	if ctx.Err() != nil {
		w.overran = true
	}
	if reap.UnsupportedArg(err) || answer.Outcome == leftoversInvalidArgs {
		rec.Reason = leftoversInvalidArgs
		return rec
	}
	// A plain request lets the job the node names replace the row's; a
	// `keep_commits` request named the job itself.
	keep := c.leftovers.KeepCommits
	if keep == nil && (answer.Outcome == "removed" || answer.Outcome == "leftovers-unsaved") && integrations.ValidJobRecordID(answer.Job) {
		rec.Job = answer.Job
		rec.setFinishingJob(rec.finisher)
	}
	rec.Files, rec.FilesTotal, rec.Error = nil, 0, ""
	if err == nil && (answer.Outcome == "" || (answer.Outcome == "removed" && answer.LeftoversDocument == "")) {
		err = errors.New("missing outcome or leftovers_document in worktree.remove answer")
	}
	if err == nil && answer.Outcome == "removed" && (answer.ChangedTotal > 0 || len(answer.Changed) > 0) &&
		(answer.Patch == nil || answer.Patch.SHA256 == "" || answer.Patch.Attachment == "") {
		rec.LeftoversDocument = answer.LeftoversDocument
		err = errors.New("missing patch proof for changed files in worktree.remove answer")
	}
	if keep != nil {
		kept := rec.recordKept(answer, keep.Job, c.head)
		if err == nil && kept != nil {
			rec.LeftoversDocument, rec.Patch = answer.LeftoversDocument, answer.Patch
			err = kept
		}
	}
	if err != nil {
		rec.hostSkip = hostUnreachableFailure(hs.host.Name, fmt.Errorf("%s %s: %w", hs.host.Name, c.path, err))
		rec.Result, rec.Reason, rec.Error = "error", "guard-error", receiptError(err)
		return rec
	}
	rec.Error = boundReceiptError(answer.Detail)
	switch answer.Outcome {
	case "removed":
		rec.Result, rec.Reason = "removed", ""
		rec.LeftoversDocument, rec.Patch = answer.LeftoversDocument, answer.Patch
		rec.Changed, rec.ChangedTotal = answer.Changed, answer.ChangedTotal
	case "leftovers-unsaved":
		rec.Reason = answer.Outcome
		if why := boundReceiptError(answer.Reason); why != "" {
			rec.Reason += ":" + why
		}
		rec.Files, rec.FilesTotal = answer.Files, answer.FilesTotal
	default:
		rec.Reason = boundReceiptError(answer.Outcome)
		rec.Files, rec.FilesTotal = answer.Files, answer.FilesTotal
	}
	return rec
}

// setFinishingJob names the job that finished the task, "" for none. The row
// shows it only when it is another job than the row's.
func (rec *reapReceipt) setFinishingJob(job string) {
	rec.finisher, rec.TakenOverBy = job, ""
	if job != rec.Job && integrations.ValidJobRecordID(job) {
		rec.TakenOverBy = job
	}
}

// takenOverRecords bounds the job records takenOver reads for one checkout, the
// finishing job's included.
const takenOverRecords = 5

// takenOver follows only explicit hk links. A zero pull and no reason or
// error leaves the original dirty verdict in force. node, when the
// kept-commits step has one, is the job the node knows for the checkout: the
// links start there, and its record need not name this checkout.
func (w *workerPass) takenOver(ctx context.Context, c workerCand, node string) (proof reap.Leftovers, by, reason string, err error) {
	start := node
	if start == "" {
		start = c.job
	}
	if !integrations.ValidJobRecordID(start) {
		return
	}
	if w.records == nil {
		return proof, "", "", errors.New("hk job reader unavailable")
	}
	seen := make(map[string]string)
	for id := start; id != "" && len(seen) < takenOverRecords; {
		if _, visited := seen[id]; visited {
			break
		}
		job, e := w.records.fresh(ctx, id)
		if errors.Is(e, integrations.ErrJobNotFound) {
			break
		}
		if e != nil {
			return proof, "", "", e
		}
		if id == start {
			if node == "" && !jobWorktreeIs(job.Worktree, w.r.Name, c.branch) {
				break
			}
			if !terminalJobState(job.State) {
				return proof, "", jobActiveReason(job.State), nil
			}
		}
		seen[id] = job.State
		if job.TaskID != nil && *job.TaskID > 0 {
			proof, by, err = w.finishingTask(ctx, *job.TaskID, start)
			if err != nil || proof.Pull != 0 {
				break
			}
		}
		id = successorJob(job.EndReason)
	}
	if err != nil || proof.Pull == 0 {
		return
	}
	state, visited := seen[by]
	if !visited {
		// The finishing job's record counts toward the limit (hk 11923).
		if len(seen) >= takenOverRecords {
			return reap.Leftovers{}, "", "", nil
		}
		job, e := w.records.fresh(ctx, by)
		if errors.Is(e, integrations.ErrJobNotFound) {
			return
		}
		if e != nil {
			return proof, by, "", e
		}
		state = job.State
	}
	if !terminalJobState(state) {
		reason = jobActiveReason(state)
	}
	return
}

func successorJob(reason string) string {
	for word := range strings.FieldsSeq(reason) {
		key, id, _ := strings.Cut(word, "=")
		if (key == "handed_over_to" || key == "superseded_by") && integrations.ValidJobRecordID(id) {
			return id
		}
	}
	return ""
}

func (w *workerPass) finishingTask(ctx context.Context, task int64, original string) (reap.Leftovers, string, error) {
	var none reap.Leftovers
	tasks, ok := w.s.Sink.(legacyTaskReader)
	if !ok {
		return none, "", errors.New("hk task reader unavailable")
	}
	t, err := tasks.Task(ctx, strconv.FormatInt(task, 10))
	if errors.Is(err, integrations.ErrTaskNotFound) {
		return none, "", nil
	}
	if err != nil {
		return none, "", err
	}
	n := pullNumber(t.Refs.PR)
	if !integrations.ValidJobRecordID(t.Refs.JobID) || t.Refs.JobID == original || n <= 0 ||
		!strings.EqualFold(t.Refs.PR, fmt.Sprintf("https://github.com/%s/pull/%d", w.r.Name, n)) {
		return none, "", nil
	}
	ctx = github.Uncached(ctx)
	pr, err := w.s.GH.Pull(ctx, w.r.Name, n)
	if err != nil {
		return none, "", err
	}
	if pr.Number != n || pr.Base.Ref != w.r.Branch || !(pr.Merged || pr.MergedAt != nil) {
		return none, "", nil
	}
	watcher, ok := w.s.GH.(legacyRevertWatcher)
	if !ok || pr.MergeCommitSHA == "" {
		return none, "", errors.New("missing revert watcher or merge commit")
	}
	revert, err := watcher.WatchRevert(ctx, w.r.Name, n, pr.MergeCommitSHA)
	if err != nil {
		return none, "", err
	}
	if revert != nil && (revert.Merged || revert.MergedAt != nil) {
		return none, "", nil
	}
	return reap.Leftovers{Task: task, Pull: n}, t.Refs.JobID, nil
}
