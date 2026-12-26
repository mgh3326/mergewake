package pipeline

import (
	"context"
	"errors"
	"strings"

	"github.com/mgh3326/mergewake/internal/config"
	"github.com/mgh3326/mergewake/internal/github"
	"github.com/mgh3326/mergewake/internal/outcomes"
)

// freshPathReason prefixes the gate reason of a PR that touches a
// merge.fresh_paths glob while its head lacks the current base. The glob
// follows the prefix: base_stale_fresh_path:<glob>.
const freshPathReason = "base_stale_fresh_path:"

// freshPathRefused is the gate reason added to that hold once GitHub refused
// to update the PR's current head. The hold stands; the update is not re-sent.
const freshPathRefused = "fresh_path_update_refused"

// freshUpdateRefused reports whether GitHub already refused to update head.
// A ledger that cannot be read answers no, so the update is attempted as usual.
func (s *Service) freshUpdateRefused(repo string, pr int, head string) bool {
	state, err := s.ledger().Read()
	if err != nil {
		return false
	}
	_, ok := state.Latest[outcomes.Key(repo, pr)].FreshUpdateRefused[head]
	return ok
}

// refusedUpdate reports whether err is GitHub refusing the update outright:
// the head is not writable by mergewake, or the update cannot be applied to
// it. A rate limit is delayed, not refused, and 409 and 5xx may pass by the
// next pass, so neither is recorded. A 403 with the primary budget spent is a
// rate limit too, even without Retry-After.
func refusedUpdate(err error) bool {
	var limited *github.RateLimitedError
	if errors.As(err, &limited) {
		return false
	}
	var api *github.APIError
	if !errors.As(err, &api) || api.BudgetExhausted {
		return false
	}
	switch api.Code {
	case 403, 404, 422:
		return true
	}
	return false
}

// recordFreshUpdateRefusal keeps GitHub's refusal of head, so the next pass
// holds the PR with freshPathRefused rather than sending the update again.
func (s *Service) recordFreshUpdateRefusal(repo string, pr int, head, refusal string) error {
	return s.ledger().Update(repo, pr, func(v *outcomes.Outcome) {
		if v.FreshUpdateRefused == nil {
			v.FreshUpdateRefused = map[string]string{}
		}
		v.FreshUpdateRefused[head] = refusal
	})
}

// freshPathHold returns the fresh_paths glob that a gate verdict holds a PR
// for, if it holds one.
func freshPathHold(reasons []string) (string, bool) {
	for _, r := range reasons {
		if glob, ok := strings.CutPrefix(r, freshPathReason); ok {
			return glob, true
		}
	}
	return "", false
}

// freshPathStaleError is mergePinned's refusal when the base read under the
// merge lock is not an ancestor of the head, and the head touches a fresh
// path. Nothing is merged. Land updates the branch after the lock is released.
type freshPathStaleError struct{ glob string }

func (e *freshPathStaleError) Error() string { return freshPathReason + e.glob }

// updateFreshPathBranch brings a PR held for a fresh path up to its base, so
// its next pass reviews the composed head and merges it as usual. The update
// names the head the gate read: GitHub refuses it when the head has moved
// since, and the next pass decides again. A refused update is audited, not
// returned, because the hold stands whether or not the branch moved. A head
// GitHub refused is not sent again: the gate names it (freshPathRefused) and
// only a moved head gets another update.
func (s *Service) updateFreshPathBranch(ctx context.Context, r config.Repo, pr github.Pull, glob string) error {
	if s.freshUpdateRefused(r.Name, pr.Number, pr.Head.SHA) {
		return nil
	}
	rec := struct {
		PR    int    `json:"pr"`
		Head  string `json:"head"`
		Glob  string `json:"glob"`
		Error string `json:"error,omitempty"`
	}{PR: pr.Number, Head: pr.Head.SHA, Glob: glob}
	var refusal error
	if e := s.GH.UpdateBranch(ctx, r.Name, pr.Number, pr.Head.SHA); e != nil {
		rec.Error = e.Error()
		if refusedUpdate(e) {
			refusal = s.recordFreshUpdateRefusal(r.Name, pr.Number, pr.Head.SHA, rec.Error)
		}
	}
	return errors.Join(refusal, s.audit(r.Name, auditFreshPathUpdate, rec, false))
}
