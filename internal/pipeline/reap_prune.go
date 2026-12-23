package pipeline

import (
	"context"
	"fmt"
	"path/filepath"

	"github.com/mgh3326/mergewake/internal/config"
	"github.com/mgh3326/mergewake/internal/fsutil"
	"github.com/mgh3326/mergewake/internal/reap"
)

// The registration pass removes the stale worktree registrations a deleted
// checkout leaves in its clone. Git keeps a registration whose directory is gone
// for ever, and every later worktree listing reads it again. Once a day, for
// each hub host, the node prunes the clone's stale registrations under its own
// guards (panewire docs/node-commands.md, worktree.prune), and mergewake writes
// one row per pruned or kept path. It runs on whole-repository passes only and
// follows reap.act: a pass that is not acting asks for a dry run. An ssh or local
// host has no node call and keeps its registrations.

const (
	// pruneAction is the action of the rows this stage writes.
	pruneAction = "prune-worktree-registration"
	// pruneOlderThanS is the age a registration's admin files must reach before
	// the node prunes it: one day, as the node requires.
	pruneOlderThanS = 86400
	// pruneStateFile is the repository's state file for the daily record.
	pruneStateFile = "registration-prune.json"
	// pruneWhat names the budget stop before a prune call in the pass's record.
	pruneWhat = "worktree registration prune"
)

// pruneState is, per host, the UTC day of the last finished prune call and
// whether that call was a dry run. First is the host the last pass's budget
// stopped before: the next pass starts there. It is empty when the last pass
// reached the end of its host order.
type pruneState struct {
	Hosts map[string]pruneHostDay `json:"hosts,omitempty"`
	First string                  `json:"first,omitempty"`
}

type pruneHostDay struct {
	Day    string `json:"day"`
	DryRun bool   `json:"dry_run"`
}

// due reports whether host needs a call on today's pass: it has no finished call
// today, or today's was a dry run and this pass acts.
func (st pruneState) due(host, today string, acting bool) bool {
	d, ok := st.Hosts[host]
	if !ok || d.Day != today {
		return true
	}
	return d.DryRun && acting
}

// finish records that host's call finished today as a dry run or not.
func (st *pruneState) finish(host, today string, dryRun bool) {
	if st.Hosts == nil {
		st.Hosts = map[string]pruneHostDay{}
	}
	st.Hosts[host] = pruneHostDay{Day: today, DryRun: dryRun}
}

func (s *Service) prunePath(repo string) string {
	return filepath.Join(s.state(repo), pruneStateFile)
}

// pruneStageState reads the repository's record. A damaged file is an error, and
// the caller treats the record as empty.
func (s *Service) pruneStageState(repo string) (pruneState, error) {
	var st pruneState
	if _, err := fsutil.ReadJSON(s.prunePath(repo), &st); err != nil {
		return pruneState{}, err
	}
	return st, nil
}

func (s *Service) savePruneState(repo string, st pruneState) error {
	defer lockPath(s.prunePath(repo))()
	return fsutil.WriteJSON(s.prunePath(repo), st)
}

// reapRegistrationPrune is one repo's daily registration prune over the hub
// hosts, one call at a time in host order. A durable pass starts that order at
// the state's First host. acting is the pass's reap.act value: it sets dry_run
// and whether a day's dry run is called again. durable reports that this pass
// writes its record: only then is the record read and saved, so a --dry-run pass
// leaves the state directory as it was.
//
// The budget is checked before each host's call and nowhere else: a call's
// answer is the node's, whatever the budget did while it ran.
func (s *Service) reapRegistrationPrune(ctx context.Context, r config.Repo, hosts []*reapHost, acting, durable bool, note func(reapReceipt)) []error {
	today := s.now().UTC().Format(reviewerSummaryDay)
	var errs []error
	var st pruneState
	damaged := false
	if durable {
		var e error
		if st, e = s.pruneStageState(r.Name); e != nil {
			note(reapReceipt{Action: pruneAction, Repo: r.Name, Result: "error", Reason: "state-unreadable", Error: e.Error()})
			st, damaged = pruneState{}, true
		}
	}
	changed := false
	first := ""
	for _, hs := range startHostsAt(hosts, st.First) {
		// Only a scanned hub host with a work root has a clone to prune.
		if hs.failed || !hs.viaHub || hs.host.WorkRoot == "" {
			continue
		}
		pruner, ok := hs.ops.(reap.WorktreePruner)
		if !ok || !st.due(hs.host.Name, today, acting) {
			continue
		}
		if e := reapBudgetCheck(ctx, pruneWhat); e != nil {
			errs = append(errs, e)
			first = hs.host.Name
			break
		}
		common := filepath.Join(hs.host.WorkRoot, repoSegment(r.Name), ".git")
		res, e := pruner.WorktreePrune(ctx, common, pruneOlderThanS, !acting)
		if e != nil {
			// The hub or node does not know the command, or the clone is not on this
			// host: both are settled for the day, and neither is an error.
			if reap.UnknownCommand(e) || reap.InvalidArgs(e) {
				st.finish(hs.host.Name, today, !acting)
				changed = true
				continue
			}
			errs = append(errs, hostUnreachableFailure(hs.host.Name, fmt.Errorf("%s worktree.prune %s: %w", hs.host.Name, common, e)))
			continue
		}
		if s.notePrune(note, r.Name, hs.host.Name, common, acting, res) {
			st.finish(hs.host.Name, today, !acting)
			changed = true
		}
	}
	if st.First != first {
		st.First = first
		changed = true
	}
	if durable && (changed || damaged) {
		if e := s.savePruneState(r.Name, st); e != nil {
			errs = append(errs, fmt.Errorf("registration prune: state: %w", e))
		}
	}
	return errs
}

// pruneActingRow reports whether v is an acting prune's pruned row. It is never
// compared against the stream's previous row: a registration the node prunes
// again after it came back is a new prune, and its row is written (reap.go).
func pruneActingRow(v reapReceipt) bool {
	return v.Action == pruneAction && v.Result == "pruned"
}

// notePrune writes the rows of one answered call and reports whether the call
// finished for the day. A truncated ok is not finished: the next pass calls again.
func (s *Service) notePrune(note func(reapReceipt), repo, host, common string, acting bool, res reap.WorktreePruneResult) bool {
	row := func(v reapReceipt) {
		v.Action, v.Repo, v.Host = pruneAction, repo, host
		note(v)
	}
	skipped := func(reason string) {
		row(reapReceipt{Worktree: common, Result: "skipped", Reason: reason})
	}
	switch res.Outcome {
	case "ok":
		result := "would-prune"
		if acting {
			result = "pruned"
		}
		for _, p := range res.Pruned {
			row(reapReceipt{Worktree: p, Result: result})
		}
		for _, k := range res.Kept {
			row(reapReceipt{Worktree: k.Path, Result: "kept", Reason: k.Reason})
		}
		return !res.Truncated
	case "outside-work-root", "git_too_old":
		skipped(res.Outcome)
		return true
	case "git-failed":
		skipped(res.Outcome)
		return false
	}
	// busy: the node is held by another op; the next pass calls again.
	return false
}
