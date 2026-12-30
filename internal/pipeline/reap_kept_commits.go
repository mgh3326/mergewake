package pipeline

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/mgh3326/mergewake/internal/fleetevent"
	"github.com/mgh3326/mergewake/internal/github"
	"github.com/mgh3326/mergewake/internal/integrations"
	"github.com/mgh3326/mergewake/internal/reap"
)

// The kept-commits step (operator decision 669 = A) is for a checkout whose
// work another job finished and merged, while commits that are not on GitHub
// are still only in it. The node gives those commits a name of their own on
// GitHub (refs/panewire/kept/<job>/<HEAD>), saves the edits and removes the
// checkout; this side proves the take-over, names the checkout's job and
// records the name. docs/config.md has both tables: whose job a checkout is,
// and when the step runs.

// keptRefPrefix is the namespace of the names the node gives kept commits.
const keptRefPrefix = "refs/panewire/kept/"

// keptRecordsRead bounds the job records the parent chain and the task list
// read for one checkout's job, the finishing job's record included.
const keptRecordsRead = 10

// keptTakeover is a proven take-over. The zero value proves none.
type keptTakeover struct {
	job      string         // the checkout's own job: its commits are kept under it
	finisher string         // the job that finished the task
	ask      reap.Leftovers // the task and the merged PR
	// pull is the PR another job finished with, for a branch whose own PR did
	// not merge.
	pull int
}

func (w *workerPass) keepCommitsEnabled(hs *reapHost) bool {
	return w.leftoversEnabled(hs) && w.s.Config.Reap.KeepCommits
}

// validCheckoutJob reports whether id can name a checkout's job: an hk job id
// that also makes one part of a ref name.
func validCheckoutJob(id string) bool {
	return integrations.ValidJobRecordID(id) && reap.ValidJobName(id)
}

// afterRefusal is the step that follows a kept checkout's refusal: the
// kept-commits step where it opens, else the leftovers step after the node's
// `dirty`. refused is that refusal, "unpushed" or "dirty"; out is the row after
// the snapshot step, which may keep another reason. It returns nil on a budget
// cut, as evaluate does.
func (w *workerPass) afterRefusal(ctx context.Context, hs *reapHost, c workerCand, p *github.Pull, out *reapReceipt, refused string, bound func() (string, error), errs *[]error) *reapReceipt {
	if out != nil && out.Result == "skipped" && w.keepCommitsEnabled(hs) {
		merged := p != nil && (p.Merged || p.MergedAt != nil)
		switch {
		case merged && refused == "unpushed" && commitsLeft(out.Reason):
			return w.keepMerged(ctx, hs, c, p, out, bound, errs)
		case !merged && (refused == "unpushed" || refused == "dirty"):
			return w.keepTakenOver(ctx, hs, c, p, out, bound, errs)
		}
	}
	if refused != "dirty" || !c.askLeftovers {
		return out
	}
	return w.removeLeftovers(ctx, hs, c, p, out, bound, errs)
}

// commitsLeft reports whether a merged branch's checkout, refused as `unpushed`
// and kept for reason, still waits on those commits: the snapshot step found or
// proved nothing, so no snapshot stands for them.
func commitsLeft(reason string) bool {
	return reason == "unpushed" || reason != "dirty" && leftoversAfter(reason)
}

// keepMerged is the step for a branch whose own PR merged, on a checkout that
// would stay as `unpushed`.
func (w *workerPass) keepMerged(ctx context.Context, hs *reapHost, c workerCand, p *github.Pull, prior *reapReceipt, bound func() (string, error), errs *[]error) *reapReceipt {
	t, why, err := w.mergedTakeover(ctx, hs, c, p, bound, errs)
	without := func() *reapReceipt { return prior }
	return w.keepCommits(ctx, hs, c, prior, t, why, err, without, errs)
}

// keepTakenOver is the step for a branch with no PR, or one closed unmerged,
// after the node's `unpushed` or `dirty`.
func (w *workerPass) keepTakenOver(ctx context.Context, hs *reapHost, c workerCand, p *github.Pull, prior *reapReceipt, bound func() (string, error), errs *[]error) *reapReceipt {
	// Without the step the checkout has the row it had, after the node's
	// `dirty` the one the plain leftovers step gives it.
	without := func() *reapReceipt {
		if prior.Reason != "dirty" {
			return prior
		}
		return w.removeLeftovers(ctx, hs, c, p, prior, bound, errs)
	}
	t, why, err := w.unmergedTakeover(ctx, hs, c, errs)
	return w.keepCommits(ctx, hs, c, prior, t, why, err, without, errs)
}

// keepCommits turns a take-over verdict into the checkout's row: a budget cut
// gives none, a failed read or a live job keeps the checkout, no take-over
// leaves without(), and a take-over asks the node once with `keep_commits`.
func (w *workerPass) keepCommits(ctx context.Context, hs *reapHost, c workerCand, prior *reapReceipt, t keptTakeover, why string, err error, without func() *reapReceipt, errs *[]error) *reapReceipt {
	if cutRead(ctx, err, c.path, "kept-commits evidence", errs) {
		return nil
	}
	if err == nil && why == "" && t.job == "" {
		return without()
	}
	rec, ok := w.stepRow(hs, c, prior, errs)
	switch {
	case !ok:
		return &rec
	case err != nil:
		rec.Result, rec.Reason, rec.Error = "skipped", "taken-over-unread", receiptError(err)
		return &rec
	case why != "":
		rec.Result, rec.Reason = "skipped", why
		return &rec
	}
	rec.Task, rec.TakenOverPull = strconv.FormatInt(t.ask.Task, 10), t.pull
	plain := rec
	rec.Job = t.job
	rec.setFinishingJob(t.finisher)
	ask := t.ask
	ask.KeepCommits = &reap.KeepCommits{Job: t.job}
	out := w.requestAgain(ctx, hs, c, &rec, ask, errs)
	if out == nil || out.Reason != leftoversInvalidArgs {
		return out
	}
	// The node predates keep_commits. After its `dirty` the plain request is
	// still worth asking once; a merged branch's checkout is only `unpushed`.
	if prior.Reason != "dirty" {
		return prior
	}
	plain.setFinishingJob(t.finisher)
	out = w.requestAgain(ctx, hs, c, &plain, t.ask, errs)
	if out != nil && out.Reason == leftoversInvalidArgs {
		return prior
	}
	return out
}

// stepRow is the row a step after prior writes: the checkout and the files the
// refusal named, nothing of a snapshot attempt. A snapshot request has its row
// before it, so its answer is written first; false means that write failed, and
// the row keeps the checkout for it.
func (w *workerPass) stepRow(hs *reapHost, c workerCand, prior *reapReceipt, errs *[]error) (reapReceipt, bool) {
	rec := reapReceipt{Action: prior.Action, Repo: w.r.Name, PR: prior.PR, Host: hs.host.Name, Cwd: c.path,
		Worktree: c.path, Branch: c.branch, Head: c.head, Job: c.job, Source: workerSource,
		Files: prior.Files, FilesTotal: prior.FilesTotal}
	if prior.Snapshot == "" {
		return rec, true
	}
	if err := w.noteErr(*prior); err != nil {
		*errs = append(*errs, err)
		rec.Result, rec.Reason, rec.Error = "skipped", "leftovers-record-failed", receiptError(err)
		return rec, false
	}
	return rec, true
}

// requestAgain re-reads the branch's open PRs and asks for the checkout with
// `leftovers`, through the one removal path. A nil row is a budget cut.
func (w *workerPass) requestAgain(ctx context.Context, hs *reapHost, c workerCand, rec *reapReceipt, ask reap.Leftovers, errs *[]error) *reapReceipt {
	reason, cut := w.openSince(ctx, c.branch, errs)
	if cut {
		return nil
	}
	if reason != "" {
		rec.Result, rec.Reason = "skipped", reason
		return rec
	}
	c.leftovers = &ask
	return w.remove(ctx, hs, c, rec, errs)
}

// mergedTakeover proves the take-over of a branch whose own PR merged: the
// finishing job is the one hk binds to the PR's task. No take-over, no reason
// and no error leave the checkout its row; why keeps a live job's checkout, and
// err is a read that failed.
func (w *workerPass) mergedTakeover(ctx context.Context, hs *reapHost, c workerCand, p *github.Pull, bound func() (string, error), errs *[]error) (t keptTakeover, why string, err error) {
	finisher, err := bound()
	if errors.Is(err, errNoTaskJobs) {
		return t, "", nil
	}
	if err != nil || !integrations.ValidJobRecordID(finisher) {
		return t, "", err
	}
	task, err := w.s.prTaskWithCommits(ctx, w.r, *p, w.bySHA)
	if err != nil {
		return t, "", err
	}
	id, parseErr := strconv.ParseInt(task, 10, 64)
	if parseErr != nil || id <= 0 {
		return t, "", nil
	}
	// A merged recovery revert takes the merged work back.
	reverted, err := w.revertMerged(ctx, p)
	if err != nil || reverted {
		return t, "", err
	}
	f, found, err := w.freshJob(ctx, finisher)
	if err != nil {
		return t, "", err
	}
	node, err := w.nodeJob(ctx, hs, c, errs)
	if err != nil {
		return t, "", err
	}
	job, why, err := w.checkoutJob(ctx, hs, c, node, finisher, f, id)
	if err != nil || why != "" {
		return t, why, err
	}
	why, ok, err := w.checkoutJobOver(ctx, job, finisher)
	if err != nil || !ok {
		return t, why, err
	}
	if found && !terminalJobState(f.State) {
		return t, jobActiveReason(f.State), nil
	}
	return keptTakeover{job: job, finisher: finisher, ask: reap.Leftovers{Task: id, Pull: p.Number}}, "", nil
}

// unmergedTakeover proves the take-over of a branch whose own PR did not merge,
// by takenOver's links, starting at the node's job when it names one. It
// returns as mergedTakeover does.
func (w *workerPass) unmergedTakeover(ctx context.Context, hs *reapHost, c workerCand, errs *[]error) (t keptTakeover, why string, err error) {
	node, err := w.nodeJob(ctx, hs, c, errs)
	if err != nil {
		return t, "", err
	}
	proof, finisher, why, err := w.takenOver(ctx, c, node)
	if err != nil || why != "" || proof.Pull == 0 {
		return t, why, err
	}
	// takenOver has proven the finishing job over.
	f, _, err := w.freshJob(ctx, finisher)
	if err != nil {
		return t, "", err
	}
	job, why, err := w.checkoutJob(ctx, hs, c, node, finisher, f, 0)
	if err != nil || why != "" {
		return t, why, err
	}
	why, ok, err := w.checkoutJobOver(ctx, job, finisher)
	if err != nil || !ok {
		return t, why, err
	}
	return keptTakeover{job: job, finisher: finisher, ask: proof, pull: proof.Pull}, "", nil
}

// checkoutJobOver reports whether the checkout's job lets the step go on: it is
// known, it is not the finishing job, hk has its record and it is over.
func (w *workerPass) checkoutJobOver(ctx context.Context, job, finisher string) (why string, ok bool, err error) {
	if job == "" || job == finisher {
		return "", false, nil
	}
	rec, found, err := w.freshJob(ctx, job)
	if err != nil || !found {
		return "", false, err
	}
	if !terminalJobState(rec.State) {
		return jobActiveReason(rec.State), false, nil
	}
	return "", true, nil
}

// revertMerged reports whether mergewake's recovery revert of p is merged.
func (w *workerPass) revertMerged(ctx context.Context, p *github.Pull) (bool, error) {
	ctx = github.Uncached(ctx)
	sha := p.MergeCommitSHA
	if sha == "" {
		full, err := w.s.GH.Pull(ctx, w.r.Name, p.Number)
		if err != nil {
			return false, err
		}
		sha = full.MergeCommitSHA
	}
	watcher, ok := w.s.GH.(legacyRevertWatcher)
	if !ok || sha == "" {
		return false, errors.New("missing revert watcher or merge commit")
	}
	revert, err := watcher.WatchRevert(ctx, w.r.Name, p.Number, sha)
	if err != nil {
		return false, err
	}
	return revert != nil && (revert.Merged || revert.MergedAt != nil), nil
}

// freshJob reads id's record now; found is false when hk has none.
func (w *workerPass) freshJob(ctx context.Context, id string) (rec integrations.JobRecord, found bool, err error) {
	if w.records == nil {
		return rec, false, errors.New("hk job reader unavailable")
	}
	rec, err = w.records.fresh(ctx, id)
	if errors.Is(err, integrations.ErrJobNotFound) {
		return integrations.JobRecord{}, false, nil
	}
	return rec, err == nil, err
}

// nodeJob is the job the node knows for the checkout, "" when it names none: a
// node that cannot be asked for evidence names none. An `error` in the evidence
// is about the node's git and process reads, not about the job: a repository
// with a submodule always has one.
func (w *workerPass) nodeJob(ctx context.Context, hs *reapHost, c workerCand, errs *[]error) (string, error) {
	inspector, ok := hs.ops.(reap.WorktreeEvidenceInspector)
	if !ok {
		return "", nil
	}
	_, evidence, err := inspector.InspectWithEvidence(ctx, c.path, w.r.Branch)
	switch {
	case reap.UnsupportedArg(err):
		return "", nil
	case err != nil:
		err = fmt.Errorf("%s %s evidence: %w", hs.host.Name, c.path, err)
		// keepCommits records a budget cut.
		if !repoBudgetFailure(ctx, err) {
			*errs = append(*errs, hostUnreachableFailure(hs.host.Name, err))
		}
		return "", err
	case evidence == nil || !validCheckoutJob(string(evidence.Job)):
		return "", nil
	}
	return string(evidence.Job), nil
}

// checkoutJob is the job whose checkout c is, "" when unknown. node is what the
// node knows for it, and f the finishing job's record. task is the finishing
// job's task for a branch whose own PR merged, else 0: only that checkout is
// looked for among the task's earlier jobs, where why keeps a live one's.
func (w *workerPass) checkoutJob(ctx context.Context, hs *reapHost, c workerCand, node, finisher string, f integrations.JobRecord, task int64) (job, why string, err error) {
	if node != "" {
		return node, "", nil
	}
	// The checkout may be the finishing job's own.
	if onHost(f, hs.host) && f.Worktree != nil && f.Worktree.Branch != nil && *f.Worktree.Branch == c.branch {
		return "", "", nil
	}
	if validCheckoutJob(c.job) {
		rec, found, err := w.freshJob(ctx, c.job)
		if err != nil {
			return "", "", err
		}
		if found && namesCheckout(rec, hs.host, w.r.Name, c.branch) {
			return c.job, "", nil
		}
	}
	if task == 0 {
		return "", "", nil
	}
	return w.earlierSeat(ctx, hs, c.branch, finisher, f, task)
}

// earlierSeat looks for a job other than the finishing one that worked this
// host, repository and branch: along the parent chain from the finishing job,
// nearest first, then among the task's jobs, newest first. Every match has to
// be over; the first is the checkout's job.
func (w *workerPass) earlierSeat(ctx context.Context, hs *reapHost, branch, finisher string, f integrations.JobRecord, task int64) (job, why string, err error) {
	seen := map[string]bool{finisher: true}
	var matches []string
	live := ""
	consider := func(id string, rec integrations.JobRecord) {
		seen[id] = true
		if !namesCheckout(rec, hs.host, w.r.Name, branch) {
			return
		}
		matches = append(matches, id)
		if live == "" && !terminalJobState(rec.State) {
			live = jobActiveReason(rec.State)
		}
	}
	for id := f.ParentJob; len(seen) < keptRecordsRead && integrations.ValidJobRecordID(id) && !seen[id]; {
		rec, found, err := w.freshJob(ctx, id)
		if err != nil {
			return "", "", err
		}
		if !found {
			break
		}
		consider(id, rec)
		id = rec.ParentJob
	}
	if len(seen) < keptRecordsRead {
		list, err := w.taskJobs(ctx, task)
		if err != nil {
			return "", "", err
		}
		// hk lists the oldest claim first.
		for _, rec := range slices.Backward(list) {
			if len(seen) >= keptRecordsRead {
				break
			}
			if integrations.ValidJobRecordID(rec.JobID) && !seen[rec.JobID] {
				consider(rec.JobID, rec)
			}
		}
	}
	if live != "" {
		return "", live, nil
	}
	if len(matches) == 0 || !validCheckoutJob(matches[0]) {
		return "", "", nil
	}
	return matches[0], "", nil
}

func (w *workerPass) taskJobs(ctx context.Context, task int64) ([]integrations.JobRecord, error) {
	lister, ok := w.s.Sink.(integrations.TaskJobLister)
	if !ok {
		return nil, errors.New("hk job list unavailable")
	}
	started := time.Now()
	jobs, err := lister.TaskJobs(ctx, task)
	telemetryFrom(ctx).record("hk", "task-jobs", time.Since(started))
	return jobs, budgetCut(ctx, err, "hk task job list")
}

// onHost reports whether the job record names this host.
func onHost(rec integrations.JobRecord, h reap.Host) bool {
	return rec.Host != "" && (rec.Host == h.Name || rec.Host == h.MachineID())
}

// namesCheckout reports whether the job record names this host, repository and
// branch.
func namesCheckout(rec integrations.JobRecord, h reap.Host, repo, branch string) bool {
	return onHost(rec, h) && jobWorktreeIs(rec.Worktree, repo, branch)
}

// recordKept puts on the row the name a `keep_commits` answer gives the commits
// and checks it: it is the one asked for, and a removal that says it kept
// commits names it. The row holds what the node said either way.
func (rec *reapReceipt) recordKept(answer reap.WorktreeRemoveResult, job, head string) error {
	said := answer.Outcome == "removed" || answer.Outcome == "leftovers-unsaved"
	if said {
		rec.KeptRef, rec.KeptCommits = answer.KeptRef, answer.KeptCommits
	}
	if answer.KeptRef != "" && answer.KeptRef != keptRefPrefix+job+"/"+head {
		rec.KeptRef = boundKeptRef(answer.KeptRef)
		return errors.New("kept_ref in the worktree.remove answer is not the one asked for")
	}
	if answer.Outcome == "removed" && answer.KeptRef == "" && answer.KeptCommits > 0 {
		return errors.New("the worktree.remove answer says commits were kept and names no kept_ref")
	}
	return nil
}

// boundKeptRef is boundReceiptError for a ref name. The redaction goes part by
// part: a whole name reads as one long blob.
func boundKeptRef(ref string) string {
	parts := strings.Split(strings.Join(strings.Fields(ref), " "), "/")
	for i := range parts {
		parts[i] = fleetevent.Redact(parts[i])
	}
	return cutReceiptText(strings.Join(parts, "/"))
}
