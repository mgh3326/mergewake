package pipeline

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"github.com/mgh3326/mergewake/internal/github"
	"github.com/mgh3326/mergewake/internal/reap"
)

// The leftovers step is for a merged PR's checkout that stays because it holds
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
	// The step's rows are its own: nothing of a snapshot attempt goes in them.
	rec := reapReceipt{Action: prior.Action, Repo: w.r.Name, PR: p.Number, Host: hs.host.Name, Cwd: c.path,
		Worktree: c.path, Branch: c.branch, Head: c.head, Job: c.job, Source: workerSource,
		Files: prior.Files, FilesTotal: prior.FilesTotal}
	keep := func(reason string) *reapReceipt {
		rec.Result, rec.Reason = "skipped", reason
		return &rec
	}
	// A snapshot request has its row before it; finish it with the answer
	// before this step writes its own.
	if prior.Snapshot != "" {
		if err := w.noteErr(*prior); err != nil {
			*errs = append(*errs, err)
			rec.Error = receiptError(err)
			return keep("leftovers-record-failed")
		}
	}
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
	reason, cut := w.unboundLiveness(ctx, c, p, bound, errs)
	if !cut && reason == "" {
		reason, cut = w.openSince(ctx, c.branch, errs)
	}
	if cut {
		return nil
	}
	if reason != "" {
		return keep(reason)
	}
	c.leftovers = &reap.Leftovers{Task: id, Pull: p.Number}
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
	rec.Files, rec.FilesTotal, rec.Error = nil, 0, ""
	if err == nil && (answer.Outcome == "" || (answer.Outcome == "removed" && answer.LeftoversDocument == "")) {
		err = errors.New("missing outcome or leftovers_document in worktree.remove answer")
	}
	if err == nil && answer.Outcome == "removed" && (answer.ChangedTotal > 0 || len(answer.Changed) > 0) &&
		(answer.Patch == nil || answer.Patch.SHA256 == "" || answer.Patch.Attachment == "") {
		rec.LeftoversDocument = answer.LeftoversDocument
		err = errors.New("missing patch proof for changed files in worktree.remove answer")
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
