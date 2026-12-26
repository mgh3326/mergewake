package pipeline

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/mgh3326/mergewake/internal/fsutil"
	"github.com/mgh3326/mergewake/internal/github"
)

// The whole closed PR list of a repository takes a large part of the worker
// stage to read once it is long. A durable stage therefore keeps the closed PRs
// it judges by in a file of the repository's state, and on each pass reads only
// those updated since the previous read.

const (
	// workerClosedVersion is the format of worker-closed-pulls.json.
	workerClosedVersion = 1
	// workerClosedFullAge is the age of the last full read from which the next
	// read is a full one again.
	workerClosedFullAge = 24 * time.Hour
	// workerClosedOverlap is how far before synced_at an incremental read
	// reaches.
	workerClosedOverlap = 10 * time.Minute
)

// workerClosedRecord is the file worker-closed-pulls.json. FullAt is the start
// of the last full read and SyncedAt that of the last complete read of either
// kind. Branches holds the newest closed PR of each worker branch.
type workerClosedRecord struct {
	Version  int                    `json:"version"`
	FullAt   time.Time              `json:"full_at"`
	SyncedAt time.Time              `json:"synced_at"`
	Branches map[string]github.Pull `json:"branches"`
}

// closedUpdateLister is the incremental read of the closed PRs. A client
// without it reads the whole list.
type closedUpdateLister interface {
	ClosedPullsUpdatedSince(context.Context, string, time.Time) ([]github.Pull, error)
}

// Without the method every pass reads the whole list, so the real client must
// keep it.
var _ closedUpdateLister = (*github.Client)(nil)

// workerClosedStale reports that prev cannot be read on from at now, so the
// read has to be a full one. A missing file and one that does not decode are
// the zero record, which has no version.
func workerClosedStale(prev workerClosedRecord, now time.Time) bool {
	return prev.Version != workerClosedVersion || now.Sub(prev.FullAt) >= workerClosedFullAge ||
		prev.FullAt.After(now) || prev.SyncedAt.After(now)
}

// mergeWorkerClosed is kept with the closed PRs of a read added: those of
// repo's own worker branches, the highest number of a branch winning, merged or
// not. A PR read again replaces the stored one.
func mergeWorkerClosed(kept map[string]github.Pull, repo string, read []github.Pull) map[string]github.Pull {
	next := map[string]github.Pull{}
	maps.Copy(next, kept)
	for _, p := range read {
		if !sameRepoHead(p, repo) || !strings.HasPrefix(p.Head.Ref, workerBranchPrefix) {
			continue
		}
		if prev, ok := next[p.Head.Ref]; !ok || prev.Number <= p.Number {
			next[p.Head.Ref] = p
		}
	}
	return next
}

func (s *Service) workerClosedPath(repo string) string {
	return filepath.Join(s.state(repo), "worker-closed-pulls.json")
}

func (s *Service) saveWorkerClosed(repo string, v workerClosedRecord) error {
	defer lockPath(s.workerClosedPath(repo))()
	return fsutil.WriteJSON(s.workerClosedPath(repo), v)
}

// closedPulls is the closed PRs the pass judges by. A durable stage answers from
// its record, brought up to date by an incremental or a full read; any other
// reads the whole list. Only a complete read changes the record, and a failed
// one answers nothing, never the record alone. errs takes a file that could not
// be read or written.
func (w *workerPass) closedPulls(ctx context.Context, all legacyClosedLister, errs *[]error) ([]github.Pull, error) {
	updated, ok := w.s.GH.(closedUpdateLister)
	if !w.resumable || !ok {
		return all.AllClosedPulls(ctx, w.r.Name)
	}
	began := time.Now()
	var prev workerClosedRecord
	// ReadJSON reports true once the bytes are read, so an error beside it is a
	// decode error: that file is replaced, one an I/O error kept from being read
	// is not written.
	read, readErr := fsutil.ReadJSON(w.s.workerClosedPath(w.r.Name), &prev)
	if readErr != nil {
		*errs = append(*errs, fmt.Errorf("worker worktrees: closed PR file: %w", readErr))
		// A failed decode can leave a part behind: start from nothing.
		prev = workerClosedRecord{}
	}
	writable := read || readErr == nil

	// The times of the record are taken before the read's first request: what
	// changes while it runs is read again.
	var pulls []github.Pull
	var err error
	next := prev
	full := workerClosedStale(prev, w.now)
	if !full {
		next.SyncedAt = w.s.now().UTC()
		pulls, err = updated.ClosedPullsUpdatedSince(ctx, w.r.Name, prev.SyncedAt.Add(-workerClosedOverlap))
		// More changed than the listing reaches: only a full read is complete.
		full = errors.Is(err, github.ErrClosedListingTruncated)
	}
	mode := "incremental"
	if full {
		mode = "full"
		at := w.s.now().UTC()
		next = workerClosedRecord{Version: workerClosedVersion, FullAt: at, SyncedAt: at}
		pulls, err = all.AllClosedPulls(ctx, w.r.Name)
	}
	if err == nil {
		next.Branches = mergeWorkerClosed(next.Branches, w.r.Name, pulls)
		prev = next
		if writable {
			if e := w.s.saveWorkerClosed(w.r.Name, next); e != nil {
				*errs = append(*errs, fmt.Errorf("worker worktrees: closed PR file: %w", e))
			}
		}
	}
	// prev is now what the pass leaves kept: a failed read did not change it.
	if e := w.s.Print(map[string]any{"action": "worker-closed-pulls", "repo": w.r.Name, "mode": mode,
		"read": len(pulls), "kept": len(prev.Branches), "ms": time.Since(began).Milliseconds()}); e != nil {
		*errs = append(*errs, e)
	}
	if err != nil {
		return nil, err
	}
	return slices.Collect(maps.Values(prev.Branches)), nil
}
