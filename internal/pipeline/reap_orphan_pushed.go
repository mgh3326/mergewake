package pipeline

import (
	"context"
	"encoding/hex"
	"errors"
	"net/http"
	"sync"
	"time"

	"github.com/mgh3326/mergewake/internal/config"
	"github.com/mgh3326/mergewake/internal/github"
	"github.com/mgh3326/mergewake/internal/reap"
)

// orphanPushedRetry is how long a "no" from GitHub stands for one commit.
const orphanPushedRetry = 24 * time.Hour

// orphanPushedMu guards Service.orphanPushed.
var orphanPushedMu sync.Mutex

// orphanCommitMerged is the push proof of a detached checkout whose PR landed
// by squash: GitHub lists a merged PR into r's branch for head, and no open PR
// for it. GitHub keeps a merged PR's commits, so head stays fetchable. A proof
// is remembered for the life of the process, a "no" for orphanPushedRetry, and
// a failed read not at all.
func (s *Service) orphanCommitMerged(ctx context.Context, r config.Repo, head string) (bool, error) {
	if !s.orphanProofAskable(head) {
		return false, nil
	}
	key := [2]string{r.Name, head}
	orphanPushedMu.Lock()
	refused, known := s.orphanPushed[key]
	orphanPushedMu.Unlock()
	if known && (refused.IsZero() || s.now().Sub(refused) < orphanPushedRetry) {
		return refused.IsZero(), nil
	}
	pulls, err := s.GH.PRsForCommit(ctx, r.Name, head)
	// GitHub answers 422 for a commit it does not have, which is every commit
	// that was never pushed: that is an answer, and no PR holds the commit.
	var api *github.APIError
	if errors.As(err, &api) && api.Code == http.StatusUnprocessableEntity {
		pulls, err = nil, nil
	}
	if err != nil {
		return false, budgetCut(ctx, err, "orphan pushed check")
	}
	merged, open := false, false
	for _, p := range pulls {
		merged = merged || p.MergedAt != nil && p.Base.Ref == r.Branch
		open = open || p.State == "open"
	}
	proven := merged && !open
	refused = time.Time{}
	if !proven {
		refused = s.now()
	}
	orphanPushedMu.Lock()
	if s.orphanPushed == nil {
		s.orphanPushed = map[[2]string]time.Time{}
	}
	s.orphanPushed[key] = refused
	orphanPushedMu.Unlock()
	// A read that answers after the budget ran out still ends the stage, as a
	// late inspect does.
	return proven, budgetCut(ctx, ctx.Err(), "orphan pushed check")
}

// orphanProofAskable reports whether GitHub can be asked about head at all.
func (s *Service) orphanProofAskable(head string) bool {
	_, err := hex.DecodeString(head)
	return err == nil && len(head) == 40 && s.GH != nil
}

// orphanProofRemembered reports whether head is already proven pushed, so that
// orphanCommitMerged would answer yes without a read.
func (s *Service) orphanProofRemembered(r config.Repo, head string) bool {
	orphanPushedMu.Lock()
	defer orphanPushedMu.Unlock()
	refused, known := s.orphanPushed[[2]string{r.Name, head}]
	return known && refused.IsZero()
}

// orphanLocalPushed is orphanWorktreePushed, plus the merged-PR proof for a
// detached checkout on the daemon's own host. The error is a GitHub read that
// failed or that the budget cut.
func (s *Service) orphanLocalPushed(ctx context.Context, r config.Repo, hs *reapHost, entry reap.Entry, head, branch string) (bool, error) {
	pushed, err := orphanWorktreePushed(ctx, hs.exec, entry.Path, head, branch, r.Branch)
	if err != nil {
		return false, nil // the local evidence is unknown: not proven
	}
	if pushed || !entry.Detached || !hs.host.Local() {
		return pushed, nil
	}
	return s.orphanCommitMerged(ctx, r, head)
}
