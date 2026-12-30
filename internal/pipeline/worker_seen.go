package pipeline

import (
	"fmt"
	"maps"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/mgh3326/mergewake/internal/fsutil"
	"github.com/mgh3326/mergewake/internal/reap"
)

// The receipt log holds only changed rows, so it cannot say which worker
// checkouts are still there: one deleted by hand gets no closing row. The
// worker stage therefore keeps, per repository, what its listings last saw on
// each host. No removal rule reads the file. The stage reads it to divide its
// time between the hosts (workerHostShare) and to order and choose each host's
// candidates (workerOrder).

// workerSeen is the file worker-worktrees-seen.json.
type workerSeen struct {
	Hosts map[string]workerSeenHost `json:"hosts"`
}

// workerSeenHost is one host's record. ListedAt is the last pass that listed
// the host whole, so an old one marks a record not fully checked since.
type workerSeenHost struct {
	ListedAt time.Time                  `json:"listed_at"`
	Entries  map[string]workerSeenEntry `json:"entries"`
}

// workerSeenEntry is one worker checkout, keyed by path: why it was kept and
// since when. PR and JudgedAt are those of its last judgment; JudgedAt is zero
// when there is none, or when the open PR it was seen with closed before the
// checkout was judged again. OpenPR is that the last PR inventory read over it
// had an open PR from its branch: Reason can name the pane evidence first, so it
// does not say.
type workerSeenEntry struct {
	TakenOverBy string `json:"taken_over_by,omitempty"`

	Branch    string    `json:"branch"`
	PR        int       `json:"pr,omitempty"`
	Reason    string    `json:"reason"`
	FirstSeen time.Time `json:"first_seen"`
	LastSeen  time.Time `json:"last_seen"`
	JudgedAt  time.Time `json:"judged_at,omitzero"`
	OpenPR    bool      `json:"open_pr,omitempty"`
	// Common is the git common dir of the clone the checkout was last seen in:
	// a gone entry's clone must have been listed in the pass that proves it gone
	// (workerGoneRows). An entry without it, written by an older version, proves
	// nothing.
	Common string `json:"common,omitempty"`
}

// A judged checkout is due again at the due age of the reason it was kept for:
// workerRetryAge when the answer was not there yet, workerDueAge for every other
// reason.
const (
	workerDueAge   = 6 * time.Hour
	workerRetryAge = time.Hour
)

// workerDueAgeOf is the due age of a recorded reason, read up to its first ':'.
// A reason not named here, an unknown one included, has workerDueAge.
func workerDueAgeOf(reason string) time.Duration {
	reason, _, _ = strings.Cut(reason, ":")
	switch reason {
	case
		// What is waited for can happen on its own.
		"watch-pending", "too-young", "recovery-open", "job-active", "snapshot-job-active", "pane-in-use", "pane-scan-failed", "busy",
		// Waits only for the revert's own merge to be green.
		"reverted",
		// A read, or a call of the node, that failed.
		"ancestry-unread", "branch-head-unread", "verdict-unread", "open-pr-unread", "revert-check-failed", "merge-commit-unknown",
		"merged-at-unknown", "job-unreadable", "job-binding-error", "status-check-failed", "git-failed",
		"worktree-inspect-error", "guard-error", "snapshot-unread", "leftovers-task-unread", "taken-over-unread":
		return workerRetryAge
	}
	return workerDueAge
}

// workerDueByAge reports whether a judgment made at judgedAt, which kept the
// checkout for reason, is due again at now. One dated after now is due.
func workerDueByAge(reason string, judgedAt, now time.Time) bool {
	return judgedAt.After(now) || now.Sub(judgedAt) >= workerDueAgeOf(reason)
}

// workerDueSeenAge is how old last_seen may be for an entry to be counted due:
// one no listing has named for longer, as when a host's listing keeps failing,
// does not hold a share of the stage.
const workerDueSeenAge = 24 * time.Hour

// workerSeenDue counts the entries of h that are due at now: no open PR, never
// judged or due by age, and not last seen more than workerDueSeenAge ago.
func workerSeenDue(h workerSeenHost, now time.Time) int {
	n := 0
	for _, e := range h.Entries {
		if !e.LastSeen.IsZero() && now.Sub(e.LastSeen) > workerDueSeenAge {
			continue
		}
		if !e.OpenPR && (e.JudgedAt.IsZero() || workerDueByAge(e.Reason, e.JudgedAt, now)) {
			n++
		}
	}
	return n
}

// entry is the record of c: the entry of its path, when it is of the same
// branch; otherwise there is none.
func (h workerSeenHost) entry(c workerCand) *workerSeenEntry {
	if e, ok := h.Entries[c.path]; ok && e.Branch == c.branch {
		return &e
	}
	return nil
}

// dueCounts reads the record, once a pass: it keeps it for workerOrder and
// returns each recorded host's due count; a host the record knows nothing of has
// no key. A stage that is not durable and a file that is missing, cannot be read
// or does not decode leave no record, so no host is recorded; saveSeen reports
// the file.
func (w *workerPass) dueCounts() map[string]int {
	if !w.resumable {
		return nil
	}
	var seen workerSeen
	if _, e := fsutil.ReadJSON(w.s.workerSeenPath(w.r.Name), &seen); e != nil {
		// A failed decode can leave a part behind: count none of it.
		return nil
	}
	w.record = seen
	due := make(map[string]int, len(seen.Hosts))
	for name, h := range seen.Hosts {
		// A listing cut before its first row writes a host with neither.
		if h.ListedAt.IsZero() && len(h.Entries) == 0 {
			continue
		}
		due[name] = workerSeenDue(h, w.now)
	}
	return due
}

// workerSighting is what one pass saw of one host.
type workerSighting struct {
	cands []workerCand
	// whole marks a listing neither failed nor cut, over a complete pane scan:
	// a path it does not name is gone.
	whole bool
	// judged holds the row of every candidate judged, by path.
	judged map[string]reapReceipt
	// open is the branches with an open PR, nil when the pass did not read the
	// inventory.
	open map[string]bool
	// named is every path a listing of this host read in this pass, with the
	// branches it was listed on ("" for a detached one), whatever its head, and
	// clones is the common dir of every clone whose listing was read to the end
	// and was neither refused nor left inconclusive. Both are kept for
	// workerGoneRows.
	named  map[string]map[string]bool
	clones map[string]bool
	// kept marks a path proven gone whose gone row was not written this pass
	// (workerGoneRows): its entry stays as it was, so the next pass proves it
	// gone again and writes the row then.
	kept map[string]bool
}

// listedOn reports whether a listing of this pass named path on branch. A
// detached row names no branch, so it matches no entry.
func (s workerSighting) listedOn(path, branch string) bool {
	return branch != "" && s.named[path][branch]
}

// The reasons of a kept entry no row names.
const (
	workerSeenNotJudged   = "not-judged"
	workerSeenWouldRemove = "would-remove"
)

// updateWorkerSeenHost applies one pass's sighting of a host to its record. An
// entry a whole listing names on its own branch, or whose gone row it could not
// write, stays exactly as it was, last_seen too: its checkout is still there, or
// its proof is still owed.
func updateWorkerSeenHost(prev workerSeenHost, sight workerSighting, now time.Time) workerSeenHost {
	now = now.UTC()
	next := workerSeenHost{ListedAt: prev.ListedAt, Entries: map[string]workerSeenEntry{}}
	if sight.whole {
		next.ListedAt = now
		for path, e := range prev.Entries {
			if sight.kept[path] || sight.listedOn(filepath.Clean(path), e.Branch) {
				next.Entries[path] = e
			}
		}
	} else {
		maps.Copy(next.Entries, prev.Entries)
	}
	for _, c := range sight.cands {
		rec, judged := sight.judged[c.path]
		if judged && (rec.Result == "removed" || rec.Reason == "worktree-gone") {
			delete(next.Entries, c.path)
			continue
		}
		v := workerSeenEntry{Branch: c.branch, Reason: workerSeenNotJudged, FirstSeen: now}
		if e := prev.entry(c); e != nil {
			v = *e
		}
		v.LastSeen = now
		v.Common = c.common
		if sight.open != nil {
			// The PR is no longer open and this pass did not reach the checkout:
			// open_pr was all that said the judgment is out of date, so the
			// judgment goes with it.
			if v.OpenPR && !sight.open[c.branch] && !judged {
				v.JudgedAt = time.Time{}
			}
			v.OpenPR = sight.open[c.branch]
		}
		if judged {
			v.TakenOverBy = rec.TakenOverBy
			v.PR, v.Reason, v.JudgedAt = rec.PR, rec.Reason, now
			if rec.Result == "would-remove" {
				v.Reason = workerSeenWouldRemove
			}
		}
		next.Entries[c.path] = v
	}
	return next
}

// updateWorkerSeen applies a pass to the whole file: each host it sighted is
// updated, the others stay, and one neither in passHosts nor configured goes.
func updateWorkerSeen(prev workerSeen, sights map[string]*workerSighting, passHosts []string, configured []reap.Host, now time.Time) workerSeen {
	next := workerSeen{Hosts: map[string]workerSeenHost{}}
	for name, h := range prev.Hosts {
		if slices.Contains(passHosts, name) || slices.ContainsFunc(configured, func(c reap.Host) bool { return c.Name == name }) {
			next.Hosts[name] = h
		}
	}
	for name, sight := range sights {
		next.Hosts[name] = updateWorkerSeenHost(prev.Hosts[name], *sight, now)
	}
	return next
}

func (s *Service) workerSeenPath(repo string) string {
	return filepath.Join(s.state(repo), "worker-worktrees-seen.json")
}

// saveSeen folds what the pass saw into the seen file. A file that does not
// decode is replaced; one an I/O error kept from being read is never written.
// Either is reported, as is a failed write. Only a durable stage touches it.
func (w *workerPass) saveSeen(hosts []*reapHost) error {
	if !w.resumable {
		return nil
	}
	path := w.s.workerSeenPath(w.r.Name)
	defer lockPath(path)()
	var prev workerSeen
	// ReadJSON reports true once the bytes are read, so an error beside it is a
	// decode error.
	read, readErr := fsutil.ReadJSON(path, &prev)
	if readErr != nil {
		readErr = fmt.Errorf("worker worktrees: seen file: %w", readErr)
		if !read {
			return readErr
		}
		// A failed decode can leave a part behind: start from nothing.
		prev = workerSeen{}
	}
	names := make([]string, len(hosts))
	for i, hs := range hosts {
		names[i] = hs.host.Name
	}
	if e := fsutil.WriteJSON(path, updateWorkerSeen(prev, w.seen, names, w.s.Config.Hosts, w.now)); e != nil {
		return fmt.Errorf("worker worktrees: seen file: %w", e)
	}
	return readErr
}
