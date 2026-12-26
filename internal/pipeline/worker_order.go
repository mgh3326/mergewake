package pipeline

import (
	"slices"
	"time"
)

// A host's share of the stage covers few judgments, so the record of earlier
// ones (worker_seen.go) decides which candidates a pass judges and in what
// order: those never judged as they are now, then those due again, then those
// with an open PR. The others wait. No rule that keeps or removes a worktree
// reads this.

// workerClass places one candidate in its host's turn.
type workerClass int

const (
	// workerFirst has no judgment that still stands.
	workerFirst workerClass = iota
	// workerSecond was judged and is due again.
	workerSecond
	// workerLast has an open PR: its judgment reads nothing remote.
	workerLast
	// workerNotDue is not judged in this pass.
	workerNotDue
)

// classifyWorker is a candidate's class from its record entry (nil for none),
// the newest closed PR number of its branch (0 for none), whether its branch has
// an open PR, whether the pass removes and its now. The first case that matches
// decides.
func classifyWorker(e *workerSeenEntry, pr int, open, acting bool, now time.Time) workerClass {
	switch {
	case open:
		return workerLast
	case e == nil || e.JudgedAt.IsZero():
		return workerFirst
	case e.OpenPR:
		// The PR the record saw open is closed now, maybe under the same
		// number and merged.
		return workerFirst
	case e.PR != pr:
		return workerFirst
	case e.Reason == "open-pr":
		return workerFirst
	case e.Reason == workerSeenWouldRemove && acting:
		// A pass that does not remove would only plan it again, and it would
		// take the cap and the share from the others.
		return workerFirst
	case workerDueByAge(e.Reason, e.JudgedAt, now):
		return workerSecond
	}
	return workerNotDue
}

// workerOrder is the candidates of one host that this pass judges, in turn, and
// the number it leaves out as not due. cands are sorted by path and h is the
// host's record. The first and the last class keep path order rotated to from,
// the host's resume cursor; the second goes from the oldest judgment.
func workerOrder(h workerSeenHost, cands []workerCand, inv *workerInventory, from string, acting bool, now time.Time) (order []workerCand, notDue int) {
	var first, second, last []workerCand
	for _, c := range cands {
		pr := 0
		if p := inv.newest[c.branch]; p != nil {
			pr = p.Number
		}
		switch classifyWorker(h.entry(c), pr, inv.open[c.branch], acting, now) {
		case workerFirst:
			first = append(first, c)
		case workerSecond:
			second = append(second, c)
		case workerLast:
			last = append(last, c)
		case workerNotDue:
			notDue++
		}
	}
	// The sort is stable over path order, so the path breaks a tie.
	slices.SortStableFunc(second, func(a, b workerCand) int {
		return h.Entries[a.path].JudgedAt.Compare(h.Entries[b.path].JudgedAt)
	})
	return slices.Concat(resumeWorkerCands(first, from), second, resumeWorkerCands(last, from)), notDue
}
