package pipeline

import (
	"fmt"
	"path/filepath"
	"slices"
)

// A worker checkout deleted outside mergewake leaves no row: the receipt log
// holds only changed rows, and the seen record (worker_seen.go) is the only
// place it was ever named. workerGoneRows writes the row that closes it, so the
// worker-worktrees count (worker_worktrees.go) does not keep it open for the
// window. A checkout is proven gone only by a whole listing of its host, not
// by a missing row alone; see workerGonePaths.

// workerGonePaths is the paths of prev's entries that sight proves gone. Each
// needs all of: the host's listing was whole; no row of any listing this pass
// names the path, whatever its branch or head; and the entry's clone was listed
// this pass. An entry with no clone, written by an older version, proves
// nothing. The paths are sorted.
func workerGonePaths(prev workerSeenHost, sight workerSighting) []string {
	if !sight.whole {
		return nil
	}
	var out []string
	for path, e := range prev.Entries {
		if e.Common == "" || sight.named[filepath.Clean(path)] || !sight.clones[e.Common] {
			continue
		}
		out = append(out, path)
	}
	slices.Sort(out)
	return out
}

// workerGoneRows writes the gone row of each path workerGonePaths proves gone
// on hs, in a durable pass only: a dry run keeps no record, so it has none to
// prove from. The row is skipped as worktree-gone, with the entry's pr, and
// goes through note, so an acting and a shadow pass both write it. A path
// whose newest remove-worktree row, under any PR and stored at this point of
// the pass, is already terminal gets none: another stage or reap --pr removed
// it, or the row was written before and the seen file was not saved. The
// entry leaves the record either way, as updateWorkerSeenHost does.
func (w *workerPass) workerGoneRows(hs *reapHost, sight *workerSighting, note func(reapReceipt), errs *[]error) {
	if !w.resumable {
		return
	}
	prev := w.record.Hosts[hs.host.Name]
	paths := workerGonePaths(prev, *sight)
	if len(paths) == 0 {
		return
	}
	receipts, e := w.s.reapReceipts(w.r.Name)
	if e != nil {
		*errs = append(*errs, fmt.Errorf("%s worker worktrees: receipts: %w", hs.host.Name, e))
		return
	}
	// Later rows of the file are newer: the last one per path wins.
	newest := map[string]string{}
	for _, v := range receipts {
		if v.Action != "remove-worktree" || v.Host != hs.host.Name {
			continue
		}
		path := v.Worktree
		if path == "" {
			path = v.Cwd
		}
		if path != "" {
			newest[path] = reapRowSig(v)
		}
	}
	for _, path := range paths {
		if terminalWorktreeSig(newest[path]) {
			continue
		}
		e := prev.Entries[path]
		note(reapReceipt{Action: "remove-worktree", Repo: w.r.Name, PR: e.PR, Host: hs.host.Name,
			Cwd: path, Worktree: path, Branch: e.Branch, Result: "skipped", Reason: "worktree-gone", Source: workerSource})
	}
}
