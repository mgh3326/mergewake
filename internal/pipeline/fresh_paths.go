package pipeline

import (
	"context"
	"strings"

	"github.com/mgh3326/mergewake/internal/config"
	"github.com/mgh3326/mergewake/internal/github"
)

// freshPathReason prefixes the gate reason of a PR that touches a
// merge.fresh_paths glob while its head lacks the current base. The glob
// follows the prefix: base_stale_fresh_path:<glob>.
const freshPathReason = "base_stale_fresh_path:"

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
// returned, because the hold stands whether or not the branch moved.
func (s *Service) updateFreshPathBranch(ctx context.Context, r config.Repo, pr github.Pull, glob string) error {
	rec := struct {
		PR    int    `json:"pr"`
		Head  string `json:"head"`
		Glob  string `json:"glob"`
		Error string `json:"error,omitempty"`
	}{PR: pr.Number, Head: pr.Head.SHA, Glob: glob}
	if e := s.GH.UpdateBranch(ctx, r.Name, pr.Number, pr.Head.SHA); e != nil {
		rec.Error = e.Error()
	}
	return s.audit(r.Name, "fresh-path-update", rec, false)
}
