package pipeline

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/mgh3326/mergewake/internal/config"
	"github.com/mgh3326/mergewake/internal/integrations"
	"github.com/mgh3326/mergewake/internal/reap"
)

// orphanDetached is what the orphan worktree stage needs to remove a detached
// checkout on a hub host, under reap.orphan_worktrees.act_detached. Its zero
// value removes nothing.
type orphanDetached struct {
	passActing bool                    // reap.act and an acting invocation
	records    *passJobRecords         // nil when the sink reads no job records
	record     func(reapReceipt) error // writes a row and reports a failed write
}

// untouchedRemover is the node's guarded removal of a detached checkout that
// nothing has touched for a given time.
type untouchedRemover interface {
	WorktreeRemoveUntouched(ctx context.Context, cwd, expectHead, base string, regenerable []string, untouchedS int64) (reap.WorktreeRemoveResult, error)
}

// removeOrphanDetached ends one detached hub checkout that passed every guard:
// the job check, the row that records its commit, then the node's guarded
// removal. rec is the candidate's row, its head included. final is the row that
// ends the candidate. It is nil when there is none: the stage budget cut a read
// or the call (cut has recorded it), or the row before the removal could not be
// written (err). A failed call returns both its guard-error row and the host's
// error.
func (s *Service) removeOrphanDetached(ctx context.Context, r config.Repo, hs *reapHost, rec reapReceipt, age time.Duration, det orphanDetached, cut func(error, string) bool) (final *reapReceipt, err error) {
	kept := func(reason string) *reapReceipt {
		rec.Result, rec.Reason = "kept", reason
		return &rec
	}
	// The row and the node's expect_head both need the whole id.
	if !fullCommitID(rec.Head) {
		return kept("worktree-identity-unknown"), nil
	}
	reason, readErr := orphanJobReason(ctx, det.records, r.Name, rec.Worktree)
	if readErr != nil && cut(readErr, "orphan job check") {
		return nil, nil
	}
	if reason != "" {
		rec.Error = receiptError(readErr)
		return kept(reason), nil
	}
	// A read can answer after the stage budget ended. Nothing is removed on a
	// spent budget: the candidate waits for the next pass.
	if cut(ctx.Err(), "orphan job check") {
		return nil, nil
	}
	remover, ok := hs.ops.(untouchedRemover)
	if !ok {
		return kept("host-removal-unavailable"), nil
	}
	// The commit is in the receipt file before the command is sent, so a
	// removed checkout can always be made again.
	planned := rec
	planned.Result, planned.beforeRemoval = "would-remove", true
	if err := det.record(planned); err != nil {
		return nil, fmt.Errorf("%s orphan worktrees row before removing %s: %w", hs.host.Name, rec.Worktree, err)
	}
	answer, err := remover.WorktreeRemoveUntouched(ctx, rec.Worktree, rec.Head, r.Branch, s.Config.ReapRegenerable(r), int64(age/time.Second))
	switch {
	case reap.UnsupportedArg(err):
		return kept("host-removal-unavailable"), nil
	case err != nil && cut(err, "orphan worktree removal"):
		return nil, nil
	case err != nil:
		rec.Error = receiptError(err)
		return kept("guard-error"), hostUnreachableFailure(hs.host.Name, fmt.Errorf("%s orphan worktrees removal: %w", hs.host.Name, err))
	}
	rec.Result, rec.Reason = orphanRemoveVerdict(answer)
	rec.Files, rec.Error = answer.Files, boundReceiptError(answer.Detail)
	return &rec, nil
}

// orphanRemoveVerdict is worktreeRemoveVerdict for this stage, whose refusals
// are kept rows. The outcomes only a detached removal is answered with keep
// their own names.
func orphanRemoveVerdict(v reap.WorktreeRemoveResult) (result, reason string) {
	switch v.Outcome {
	case "not_detached", "too-recent", "touched-unknown", "process-in-use", "process-scan-incomplete":
		return "kept", v.Outcome
	}
	result, reason = worktreeRemoveVerdict(v)
	if result == "skipped" {
		result = "kept"
	}
	return result, reason
}

// orphanJobReason keeps a checkout whose directory names a job that is not
// finished. Every name is read fresh from hk. A name hk does not know is no
// obstacle. A failed read, or no job reader, keeps the checkout; unread is that
// read's error.
func orphanJobReason(ctx context.Context, records *passJobRecords, repo, path string) (reason string, unread error) {
	if records == nil {
		return "job-unreadable", nil
	}
	for _, name := range orphanJobNames(repo, path) {
		job, err := records.fresh(ctx, name)
		switch {
		case errors.Is(err, integrations.ErrJobNotFound):
		case err != nil:
			unread = err
		case !terminalJobState(job.State):
			return jobActiveReason(job.State), nil
		}
	}
	if unread != nil {
		return "job-unreadable", unread
	}
	return "", nil
}

// orphanJobNames are the job names a checkout's directory can stand for: its
// base name, with and without a final "-checkout", a leading "<repository>.",
// or both.
func orphanJobNames(repo, path string) []string {
	base := filepath.Base(path)
	short := strings.TrimPrefix(base, repoSegment(repo)+".")
	var names []string
	for _, name := range []string{base, strings.TrimSuffix(base, "-checkout"), short, strings.TrimSuffix(short, "-checkout")} {
		if reap.ValidJobName(name) && integrations.ValidJobRecordID(name) && !slices.Contains(names, name) {
			names = append(names, name)
		}
	}
	return names
}

// fullCommitID reports whether head is a whole 40-digit commit id.
func fullCommitID(head string) bool {
	_, err := hex.DecodeString(head)
	return err == nil && len(head) == 40
}
