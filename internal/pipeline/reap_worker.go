package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/mgh3326/mergewake/internal/config"
	"github.com/mgh3326/mergewake/internal/github"
	"github.com/mgh3326/mergewake/internal/integrations"
	"github.com/mgh3326/mergewake/internal/reap"
)

// The worker-worktree pass removes a worker's checkout once its work is on
// GitHub. It is the only code that removes a wk/ checkout: the older
// merged-author cleanup hands these back to it. Discovery and removal both go
// through the hub's node commands, the same transport reap uses: a host with no
// node mapping or no guarded removal keeps its checkouts and records why.
// A merged PR's worktree goes when the watch verdict for its merge commit is
// healthy, or when a revert's own follow-up is green; an unmerged one goes when
// its PR is closed (or absent) and the hk job on its branch is terminal, or,
// with no job that could own it live, once it has been untouched for
// reap.worker_unbound_after.

// workerBranchPrefix marks a worker's own worktree branch. The job name after
// the slash binds the checkout to its hk job record.
const workerBranchPrefix = "wk/"

// workerSource is the receipt Source of a row this pass wrote.
const workerSource = "worktree-list"

// workerDirtyFiles is the most paths a dirty row names.
const workerDirtyFiles = 20

// workerRows counts one host's work in a pass.
type workerRows struct {
	// Listed is the worktree.list rows read, of every clone and branch.
	Listed     int
	Candidates int
	Removed    int
	Kept       map[string]int
	// NotDue counts the candidates the pass did not judge because their last
	// judgment still stands (workerOrder).
	NotDue int
	// Partial marks a listing the host's share cut.
	Partial bool
	// Share is the host's share of the stage, zero when it has no deadline.
	Share time.Duration
}

// reapWorkerWorktrees is one repo's worker-worktree pass over every host, one
// host at a time: list it, judge its candidates, then the next. Each host has its
// own share of the stage time left (workerHostShare), so a slow listing or read
// never uses another's share; a guarded removal can, and then the next pass
// starts at the host that lost its turn. durable reports that this pass writes
// its rows: only then is the stage's resume cursor read and saved
// (worker_cursor.go). noteErr writes each row of the stage; a row whose write
// fails is an error of the stage, and the gone rows keep their entry on that
// (workerGoneRows).
func (s *Service) reapWorkerWorktrees(ctx context.Context, r config.Repo, hosts []*reapHost, records *passJobRecords, acting, durable bool, noteErr func(reapReceipt) error) []error {
	after, e := config.OptionalDuration(s.Config.Reap.WorktreeAfter)
	if e != nil {
		return []error{e}
	}
	unboundAfter, e := s.Config.Reap.WorkerUnboundAfterOrDefault()
	if e != nil {
		return []error{e}
	}
	w := &workerPass{s: s, r: r, records: records, acting: acting, now: s.now(), after: after, unboundAfter: unboundAfter,
		healthyCache: map[string]workerAnswer{}, ancestry: map[string]workerAnswer{}, resumable: durable,
		seen: map[string]*workerSighting{}, noteErr: noteErr}
	var errs []error
	note := func(v reapReceipt) {
		if e := noteErr(v); e != nil {
			errs = append(errs, e)
		}
	}
	var from workerCursor
	if durable {
		c, e := s.workerStageCursor(r.Name)
		if e != nil {
			errs = append(errs, fmt.Errorf("worker worktrees: resume cursor: %w", e))
			w.unreadable = cursorDecodeError(e)
			w.cursorReadFailed = !w.unreadable
		} else {
			from = c
		}
	}
	next := from.clone()
	order := startHostsAt(workerHostOrder(s.Config, hosts), from.First)
	// Read once, before the first host: what this pass records does not move
	// its own shares or order.
	due := w.dueCounts()
	// Only a host the hub can list takes time, so only those divide it. dueLeft
	// holds what the record says of them in turn order, the next host's first.
	var dueLeft []workerHostDue
	for _, hs := range order {
		if workerListable(hs) {
			n, recorded := due[hs.host.Name]
			dueLeft = append(dueLeft, workerHostDue{due: n, recorded: recorded})
		}
	}
	// first is the first host this pass leaves without its turn: the one after
	// a removal that outlasted its host's share, or one the stage did not reach.
	// The next pass starts there.
	var first string
	for i, hs := range order {
		e := reapBudgetCheck(ctx, "worker worktree discovery and cleanup")
		if e == nil {
			e = budgetCut(ctx, ctx.Err(), "worker worktree discovery")
		}
		if e != nil {
			errs = append(errs, e)
			if at := slices.IndexFunc(order[i:], workerListable); first == "" && at >= 0 {
				first = order[i+at].host.Name
			}
			break
		}
		rows := workerRows{Kept: map[string]int{}}
		turn := time.Now()
		switch {
		case hs.failed:
			// A skipped host was not discovered: its cursor entry survives
			// until a pass reads the host.
		case !workerListable(hs):
			// No node mapping means no registered-worktree view and no
			// guarded removal. A wk/ checkout some pane or job record already
			// named stays and gets one row; there is no ssh or local fallback.
			for _, t := range hs.trees {
				if t == nil || !strings.HasPrefix(t.Branch, workerBranchPrefix) || !strings.EqualFold(t.Repo, r.Name) {
					continue
				}
				note(reapReceipt{Action: "remove-worktree", Repo: r.Name, Host: hs.host.Name,
					Worktree: t.Path, Cwd: t.Path, Branch: t.Branch, Result: "skipped", Reason: "hub-required", Source: workerSource})
			}
		default:
			if w.overran && first == "" {
				first = hs.host.Name
			}
			var hostErrs []error
			rows, hostErrs = w.reapHost(ctx, hs, dueLeft, &next, note)
			errs = append(errs, hostErrs...)
			dueLeft = dueLeft[1:]
		}
		line := map[string]any{"action": "worker-worktrees", "repo": r.Name, "host": hs.host.Name, "apply": acting,
			"listed": rows.Listed, "candidates": rows.Candidates, "removed": rows.Removed, "kept": rows.Kept,
			"not_due": rows.NotDue,
			"due":     due[hs.host.Name], "share_ms": rows.Share.Milliseconds(), "used_ms": time.Since(turn).Milliseconds()}
		if rows.Partial {
			line["listing"] = "partial"
		}
		if e := s.Print(line); e != nil {
			errs = append(errs, e)
		}
	}
	next.First = first
	if e := w.saveCursor(from, next); e != nil {
		errs = append(errs, e)
	}
	if e := w.saveSeen(hosts); e != nil {
		errs = append(errs, e)
	}
	return errs
}

// startHostsAt rotates order to begin with the named host; an empty or unknown
// name leaves it as it is.
func startHostsAt(order []*reapHost, name string) []*reapHost {
	i := slices.IndexFunc(order, func(hs *reapHost) bool { return hs.host.Name == name })
	if i <= 0 {
		return order
	}
	return slices.Concat(order[i:], order[:i])
}

// workerListable reports whether the pass lists hs: it was scanned, and the hub
// gives its registered-worktree view.
func workerListable(hs *reapHost) bool {
	_, ok := hs.ops.(reap.StatusFreeLister)
	return ok && hs.viaHub && !hs.failed
}

// workerHostDue is what the record says of one host left to list: whether it
// knows the host and how many of its checkouts are due. The zero value is a host
// it knows nothing of.
type workerHostDue struct {
	due      int
	recorded bool
}

// workerHostShare is the share of remaining that host, an index into hosts, gets
// when hosts are those left. An unrecorded one gets an equal share: no count says
// its listing is short, and one that does not fit records nothing. The recorded
// ones divide what that leaves, half equally between them and half by their due
// counts, or all equally with nothing due.
func workerHostShare(remaining time.Duration, hosts []workerHostDue, host int) time.Duration {
	equal := remaining / time.Duration(len(hosts))
	recorded, total := 0, 0
	for _, h := range hosts {
		if h.recorded {
			recorded++
			total += h.due
		}
	}
	if !hosts[host].recorded || total == 0 {
		return equal
	}
	theirs := remaining * time.Duration(recorded) / time.Duration(len(hosts))
	return (theirs/time.Duration(recorded) + theirs*time.Duration(hosts[host].due)/time.Duration(total)) / 2
}

// reapHost lists and judges one host on its share of the stage, dueLeft holding
// the hosts left, this one first, and records in next where the host resumes.
// Listing uses at most half of the share; the rows it read by then are judged.
func (w *workerPass) reapHost(ctx context.Context, hs *reapHost, dueLeft []workerHostDue, next *workerCursor, note func(reapReceipt)) (workerRows, []error) {
	rows := workerRows{Kept: map[string]int{}}
	var deadline time.Time
	if b, _ := ctx.Value(reapBudgetKey{}).(reapBudget); !b.deadline.IsZero() {
		rows.Share = workerHostShare(max(time.Until(b.deadline), 0), dueLeft, 0)
		deadline = time.Now().Add(rows.Share)
	}
	hostCtx, cancel := reapStageUntil(ctx, deadline)
	defer func() { cancel() }()
	listCtx, cancelList := reapStageShare(hostCtx, 1, 2)
	found := w.discover(hostCtx, listCtx, hs, note)
	cancelList()
	errs := found.errs
	rows.Listed, rows.Candidates, rows.Partial = found.rows, len(found.cands), found.partial
	// A clone other than <work_root>/<repo> is known only from a pane's tree,
	// so only a complete pane scan makes a listing whole.
	scanned := !hs.usageUnknown && agentTreesInspected(hs, hs.panes) && agentTreesInspected(hs, hs.all)
	sight := &workerSighting{cands: found.cands, whole: !found.failed && !found.partial && scanned, judged: map[string]reapReceipt{},
		named: found.named, clones: found.clones}
	w.seen[hs.host.Name] = sight
	w.workerGoneRows(hs, sight, &errs)

	// Both PR and snapshot inventories run against the stage. Restore the
	// unused host share even if its timer fired during the inventory read.
	refund := func(started time.Time) {
		if !deadline.IsZero() {
			deadline = deadline.Add(time.Since(started))
			cancel()
			hostCtx, cancel = reapStageUntil(ctx, deadline)
		}
	}
	w.handovers = func() (context.Context, []handoverCommit, error) {
		if !w.listedOnce {
			// A late removal must leave the shared read for the next host.
			if err := reapBudgetCheck(hostCtx, "snapshot inventory"); err != nil {
				return hostCtx, nil, err
			}
			if hostCtx.Err() != nil {
				return hostCtx, nil, hostCtx.Err()
			}
			started := time.Now()
			w.listed, w.listingErr = w.listedSnapshots(ctx)
			w.listedOnce = true
			refund(started)
		}
		return hostCtx, w.listed, w.listingErr
	}
	defer func() { w.handovers = nil }()
	var inv *workerInventory
	if len(found.cands) > 0 {
		// The inventories are the stage's read, not this host's: they run on
		// the stage deadline and the host's share does not count their time.
		started := time.Now()
		var e error
		if inv, e = w.inventory(ctx, &errs); e != nil {
			errs = append(errs, e)
		}
		refund(started)
		if inv == nil {
			return rows, errs
		}
		sight.open = inv.open
	}

	// A share resumes at the candidate its last budget stopped before and wraps
	// round (worker_cursor.go). The record orders the candidates and leaves out
	// those not due. With no record every one is first, an open PR's included:
	// all are judged in path order.
	from := next.Hosts[hs.host.Name]
	cands := resumeWorkerCands(found.cands, from)
	if w.record.Hosts != nil {
		cands, rows.NotDue = workerOrder(w.record.Hosts[hs.host.Name], found.cands, inv, from, w.acting, w.now)
	}
	drain := w.s.Config.Reap.WorktreeDrain.DrainPerHost(config.DefaultWorktreeDrainPerHost)
	for _, c := range cands {
		if e := reapBudgetCheck(hostCtx, "worker worktree candidates"); e != nil {
			next.stopAt(hs.host.Name, c.path)
			return rows, append(errs, e)
		}
		if e := budgetCut(hostCtx, hostCtx.Err(), "worker worktree candidates"); e != nil {
			next.stopAt(hs.host.Name, c.path)
			return rows, append(errs, e)
		}
		if drain <= 0 {
			// The cap only bounds removals; the rest wait for the next
			// pass, so a host's backlog drains in bounded steps.
			break
		}
		rec := w.evaluate(hostCtx, hs, c, inv.newest, inv.open, &errs)
		if rec == nil {
			next.stopAt(hs.host.Name, c.path)
			return rows, errs
		}
		note(*rec)
		sight.judged[c.path] = *rec
		if rec.Result == "removed" || rec.Result == "would-remove" {
			rows.Removed++
			drain--
		} else {
			rows.Kept[rec.Result+"|"+strings.SplitN(rec.Reason, ":", 2)[0]]++
		}
	}
	if !found.failed {
		next.clear(hs.host.Name)
	}
	return rows, errs
}

// workerInventory is the repository's PR branches: the newest closed PR per head
// branch and the branches with an open one.
type workerInventory struct {
	newest map[string]*github.Pull
	open   map[string]bool
}

// inventory reads the PR inventories, once per pass: the first call reads them
// and reports a failed read, the later ones answer what it got. A nil inventory
// means no candidate can be judged. errs takes what went wrong beside a read
// (worker_closed.go).
func (w *workerPass) inventory(ctx context.Context, errs *[]error) (*workerInventory, error) {
	if w.inventoryRead {
		return w.inv, nil
	}
	w.inventoryRead = true
	closedLister, okClosed := w.s.GH.(legacyClosedLister)
	openLister, okOpen := w.s.GH.(interface {
		OpenPulls(context.Context, string, string) ([]github.Pull, error)
	})
	// Without the branch inventories the pass cannot decide any candidate, so
	// every candidate keeps its row rather than reading as unmerged.
	if !okClosed || !okOpen {
		return nil, nil
	}
	closed, e := w.closedPulls(ctx, closedLister, errs)
	if e != nil {
		return nil, fmt.Errorf("worker worktrees: closed PR listing: %w", budgetCut(ctx, e, "closed PR listing"))
	}
	open, e := openLister.OpenPulls(ctx, w.r.Name, "")
	if e != nil {
		return nil, fmt.Errorf("worker worktrees: open PR listing: %w", budgetCut(ctx, e, "open PR listing"))
	}
	// The newest closed PR of this repository per head branch decides, whether
	// or not it merged: a newer closed-unmerged PR on a reused branch keeps the
	// worktree of an older merged one.
	newest := map[string]*github.Pull{}
	for i := range closed {
		p := &closed[i]
		if !sameRepoHead(*p, w.r.Name) {
			continue
		}
		if prev := newest[p.Head.Ref]; prev == nil || prev.Number < p.Number {
			newest[p.Head.Ref] = p
		}
	}
	w.inv = &workerInventory{newest: newest, open: openBranches(open, w.r.Name)}
	return w.inv, nil
}

// workerHostOrder visits the hosts in reap.worktree_drain.host_order first,
// then in config order, the way the reviewer sweep visits its queue.
func workerHostOrder(c config.Config, hosts []*reapHost) []*reapHost {
	ordered := make([]*reapHost, 0, len(hosts))
	seen := map[string]bool{}
	for _, name := range c.Reap.WorktreeDrain.HostOrder {
		for _, hs := range hosts {
			if hs.host.Name == name && !seen[name] {
				ordered = append(ordered, hs)
				seen[name] = true
			}
		}
	}
	for _, hs := range hosts {
		if !seen[hs.host.Name] {
			ordered = append(ordered, hs)
		}
	}
	return ordered
}

// workerPass is one repo's pass state: the ancestry and watch-verdict answers
// it reads at most once each.
type workerPass struct {
	// One repository per pass. Share each successful list by PR, empty ones
	// included, and index their commits by SHA for hand-over task reads.
	pulls map[int][]github.Commit
	bySHA map[string]*github.Commit
	// The inventory is shared by the stage, but the first reader resumes
	// with a new host deadline that excludes the shared read.
	handovers    func() (context.Context, []handoverCommit, error)
	listed       []handoverCommit
	listingErr   error
	listedOnce   bool
	s            *Service
	r            config.Repo
	records      *passJobRecords
	acting       bool
	now          time.Time
	after        time.Duration
	unboundAfter time.Duration
	healthyCache map[string]workerAnswer
	ancestry     map[string]workerAnswer
	// inv is the pass's PR inventories, nil before the first candidate or after
	// a failed read; inventoryRead keeps them to one read.
	inv           *workerInventory
	inventoryRead bool
	// overran marks that a guarded removal of this pass ended after its host's
	// share: it runs on its own bound, so it can take the later hosts' time.
	overran bool
	// resumable marks a durable stage: only it reads and records the resume
	// cursor (worker_cursor.go).
	resumable bool
	// unreadable marks a corrupt resume cursor the stage can safely reset.
	unreadable bool
	// cursorReadFailed prevents a later budget stop from overwriting a cursor
	// that could not be read due to an I/O error.
	cursorReadFailed bool
	// record is the seen file as it was before the first host, empty when the
	// pass has none (dueCounts).
	record workerSeen
	// seen is what this pass saw of each host it listed (worker_seen.go).
	seen map[string]*workerSighting
	// noteErr writes a row of this pass and reports its write error; the gone
	// rows go through it so a failed write keeps its entry (workerGoneRows).
	noteErr func(reapReceipt) error
}

// workerAnswer is one cached GitHub answer: yes, no, or the error that left it
// unknown. A read the budget cut is never cached.
type workerAnswer struct {
	ok  bool
	err error
}

func cursorDecodeError(err error) bool {
	var syntaxErr *json.SyntaxError
	var typeErr *json.UnmarshalTypeError
	return errors.As(err, &syntaxErr) || errors.As(err, &typeErr)
}

// workerClone is one registered clone to list: its main checkout and its git
// common dir, which is what the node's worktree.list takes.
type workerClone struct {
	main   string
	common string
	// trusted marks a clone reap already knows: a common dir of an inspected
	// worktree whose origin is this repository. Any other clone is a path
	// guess and must prove its origin before its worktrees count.
	trusted bool
}

// workerCand is one listed worktree on a worker branch.
type workerCand struct {
	retryDirty bool
	snapshots  []handoverCommit
	snapshot   *reap.Snapshot
	// askLeftovers marks a checkout the leftovers step may ask for again, and
	// leftovers is that request while remove makes it (reap_leftovers.go).
	askLeftovers bool
	leftovers    *reap.Leftovers
	path         string
	branch       string
	head         string
	job          string
	common       string // the clone's git common dir
	// expendable are the changed-path globs this judgment lets the removal
	// delete, empty unless the merged rule passed it (evaluate).
	expendable []string
}

// workerListing is what discovery read of one host.
type workerListing struct {
	cands []workerCand
	rows  int
	// partial marks a listing the share cut after what rows counts.
	partial bool
	// failed marks a host not listed as far as it could be: a clone's list or
	// identity read failed, or the cut came before any row. Its cursor entry
	// stays.
	failed bool
	errs   []error
	// named is every path a clone's listing read this pass named, with the
	// branches it named them on, whatever its head, refused clones included;
	// clones is the common dir of each clone listed to the end and neither
	// refused nor left inconclusive.
	named  map[string]map[string]bool
	clones map[string]bool
}

// discover lists every clone's registered worktrees on the hub host and keeps
// the worker branches. Clones are the common dirs reap already knows from
// panes, plus the configured clone `<work_root>/<repo>`; a worktree no pane,
// receipt or job record names is still found. listCtx bounds the listing and ctx
// the identity proof of a guessed clone.
func (w *workerPass) discover(ctx, listCtx context.Context, hs *reapHost, note func(reapReceipt)) workerListing {
	out := workerListing{named: map[string]map[string]bool{}, clones: map[string]bool{}}
	lister, ok := hs.ops.(reap.StatusFreeLister)
	if !ok {
		return out
	}
	seen := map[string]bool{}
	var clones []workerClone
	add := func(c workerClone) {
		c.main, c.common = filepath.Clean(c.main), filepath.Clean(c.common)
		if c.main == "" || c.common == "" || seen[c.common] {
			return
		}
		seen[c.common] = true
		clones = append(clones, c)
	}
	for _, t := range hs.trees {
		if t != nil && t.Common != "" && strings.EqualFold(t.Repo, w.r.Name) {
			add(workerClone{main: filepath.Dir(t.Common), common: t.Common, trusted: true})
		}
	}
	if hs.host.WorkRoot != "" {
		main := filepath.Join(hs.host.WorkRoot, repoSegment(w.r.Name))
		// A path guess is trusted only after its worktrees' origin says it is
		// this repository: two configured repositories can share the last
		// segment, and another owner's clone must never be judged against this
		// repository's PRs and jobs.
		add(workerClone{main: main, common: filepath.Join(main, ".git")})
	}
	sort.Slice(clones, func(i, j int) bool { return clones[i].common < clones[j].common })
	seenPath := map[string]bool{}
	for _, clone := range clones {
		if out.partial {
			break
		}
		rows, e := reap.ListWorktreesPartialWithoutStatus(listCtx, lister, clone.common)
		if e != nil {
			switch {
			case listCtx.Err() != nil:
				// The share cut the listing: not a failure of the host, and the
				// rows read so far are judged.
				out.partial = true
				if !errors.Is(e, ErrReapRepoBudget) {
					e = budgetCut(listCtx, e, "worktree list")
				}
				out.errs = append(out.errs, fmt.Errorf("%s worktree.list %s: %w", hs.host.Name, clone.common, e))
			case reap.InvalidArgs(e):
				// A repository not cloned on this host answers invalid args: that
				// is an absence, not a failure. Anything else is reported once.
				continue
			default:
				out.failed = true
				out.errs = append(out.errs, hostUnreachableFailure(hs.host.Name, fmt.Errorf("%s worktree.list %s: %w", hs.host.Name, clone.common, e)))
				continue
			}
		}
		out.rows += len(rows)
		var listed []workerCand
		for _, row := range rows {
			p, branch := filepath.Clean(row.Path), row.Branch
			if row.Detached {
				branch = ""
			}
			if out.named[p] == nil {
				out.named[p] = map[string]bool{}
			}
			out.named[p][branch] = true
			if row.Detached || !strings.HasPrefix(row.Branch, workerBranchPrefix) {
				continue
			}
			if filepath.Clean(row.Path) == clone.main {
				continue
			}
			if strings.HasPrefix(filepath.Base(row.Path), "mwr-") || seenPath[row.Path] {
				continue
			}
			listed = append(listed, workerCand{path: row.Path, branch: row.Branch, head: row.Head,
				job: strings.TrimPrefix(row.Branch, workerBranchPrefix), common: clone.common})
		}
		if len(listed) == 0 {
			// Read to the end and holding no worker worktree: the clone counts as
			// listed, so a checkout that was its last one can be proven gone.
			out.clones[clone.common] = true
			continue
		}
		if !clone.trusted {
			// Every worktree of a clone shares its origin. Inspect registered
			// candidates in turn: a stale registration answers nothing and is
			// inconclusive, a proven origin and common dir admit the clone,
			// and a verified mismatch refuses it. None proven keeps it out.
			sort.Slice(listed, func(i, j int) bool { return listed[i].path < listed[j].path })
			admitted, proven, errored := false, false, false
			stale := 0
			for _, c := range listed {
				wt, e := hs.ops.Inspect(ctx, c.path)
				switch {
				case e != nil:
					errored = true
					out.errs = append(out.errs, hostUnreachableFailure(hs.host.Name, fmt.Errorf("%s %s repository identity: %w", hs.host.Name, c.path, e)))
				case wt == nil:
					// A registered worktree whose directory is gone: stale,
					// inconclusive.
					stale++
				case !strings.EqualFold(wt.Repo, w.r.Name) || filepath.Clean(wt.Common) != clone.common:
					// A proven different repository or clone: refuse the
					// whole path guess.
					proven = true
				default:
					proven, admitted = true, true
				}
				// An ended share fails every later read the same way.
				if proven || ctx.Err() != nil {
					break
				}
			}
			if !admitted {
				switch {
				case proven:
					// A verified mismatch refuses the clone silently.
				case !errored && stale == len(listed):
					// Only stale registrations: nothing proves or refutes the
					// clone this pass. Skipped, not a pass error.
					if e := w.noteInconclusiveClone(hs, clone, note); e != nil {
						out.errs = append(out.errs, e)
					}
				default:
					out.failed = true
					// A proof the share cut has already reported that cut.
					if ctx.Err() == nil {
						out.errs = append(out.errs, fmt.Errorf("%s clone %s: repository identity not established", hs.host.Name, clone.main))
					}
				}
				continue
			}
		}
		out.clones[clone.common] = true
		for _, c := range listed {
			seenPath[c.path] = true
			out.cands = append(out.cands, c)
		}
	}
	if out.partial && out.rows == 0 {
		out.failed = true
	}
	sort.Slice(out.cands, func(i, j int) bool { return out.cands[i].path < out.cands[j].path })
	return out
}

// inconclusiveCloneReason names the skipped row of a clone whose every
// registered worktree is stale, so no pass can prove its identity yet.
const inconclusiveCloneReason = "repository-identity-inconclusive"

// inconclusiveCloneAction is the action of that skipped row. It is not
// remove-worktree: the clone is never removed, so the worker-worktree and
// author-sweep tallies must not count it as made.
const inconclusiveCloneAction = "clone-identity"

// inconclusiveCloneRow reports whether v is a clone's once-a-day skipped row.
// It is never compared against the stream's previous row: the same clone keeps
// the same key and signature on every day, and the day gate in
// noteInconclusiveClone already limits it to one a day.
func inconclusiveCloneRow(v reapReceipt) bool {
	return v.Action == inconclusiveCloneAction && v.Reason == inconclusiveCloneReason
}

// noteInconclusiveClone records one skipped row for an untrusted clone whose
// registrations are all stale, at most once per clone per UTC day, so the skip
// stays visible without repeating on every pass.
func (w *workerPass) noteInconclusiveClone(hs *reapHost, clone workerClone, note func(reapReceipt)) error {
	day := w.now.UTC().Format(reviewerSummaryDay)
	receipts, e := w.s.reapReceipts(w.r.Name)
	if e != nil {
		return fmt.Errorf("%s clone %s: receipts: %w", hs.host.Name, clone.main, e)
	}
	for _, v := range receipts {
		if inconclusiveCloneRow(v) && v.Host == hs.host.Name && v.Worktree == clone.main &&
			v.Time.UTC().Format(reviewerSummaryDay) == day {
			return nil
		}
	}
	note(reapReceipt{Action: inconclusiveCloneAction, Repo: w.r.Name, Host: hs.host.Name, Worktree: clone.main,
		Result: "skipped", Reason: inconclusiveCloneReason, Source: workerSource})
	return nil
}

// repoSegment is the clone directory name panewire prepares under a host's
// work root: the last segment of owner/name.
func repoSegment(repo string) string {
	if i := strings.LastIndex(repo, "/"); i >= 0 {
		return repo[i+1:]
	}
	return repo
}

// evaluate decides one candidate and returns its row, or nil when the budget cut
// a read the decision needs: nothing is established, so nothing is recorded.
func (w *workerPass) evaluate(ctx context.Context, hs *reapHost, c workerCand, newest map[string]*github.Pull, open map[string]bool, errs *[]error) *reapReceipt {
	rec := reapReceipt{Action: "remove-worktree", Repo: w.r.Name, Host: hs.host.Name, Cwd: c.path,
		Worktree: c.path, Branch: c.branch, Head: c.head, Job: c.job, Source: workerSource}
	var p *github.Pull
	if q := newest[c.branch]; q != nil {
		rec.PR = q.Number
		p = q
	}
	keep := func(reason string) *reapReceipt {
		rec.Result, rec.Reason = "skipped", reason
		return &rec
	}
	if reason := paneUse(hs, c.path); reason != "" {
		return keep(reason)
	}
	// bound reads the job hk binds p's task to when a rule first asks, and the
	// closed-unmerged and unbound rules share that read.
	bound := sync.OnceValues(func() (string, error) {
		if p == nil {
			return "", nil
		}
		return w.s.prJobNow(ctx, w.r, *p)
	})
	// unbound is the no-owning-job verdict the unbound-worker rule took over.
	unbound := ""
	switch {
	case open[c.branch]:
		return keep("open-pr")
	case p != nil && (p.Merged || p.MergedAt != nil):
		asMerged := false
		reason, cut := w.merged(ctx, hs, &c, p, &asMerged, func() (context.Context, string, bool) {
			var reason string
			var cut bool
			ctx, reason, cut = w.findSnapshots(hs, &c, p, &rec, errs)
			return ctx, reason, cut
		}, errs)
		if cut {
			return nil
		}
		if reason != "" {
			return w.afterRefusal(ctx, hs, c, p, keep(reason), reason, bound, errs)
		}
		// Changed files go only with the merged work: after a revert, or in a
		// checkout that moved past the PR, they may belong to the next try.
		if asMerged {
			c.expendable = w.r.Reap.ExpendableChanges
		}
	default:
		// A closed-unmerged PR or none at all: the job has to be over.
		reason, cut := w.unmerged(ctx, hs, c, p, bound, errs)
		if !cut && w.unboundAfter > 0 && workerUnboundReason(reason) {
			unbound = reason
			reason, cut = w.unboundLiveness(ctx, c, p, bound, errs)
		}
		if cut {
			return nil
		}
		if reason != "" {
			return keep(reason)
		}
		c.askLeftovers = w.leftoversEnabled(hs)
	}
	reason, cut := w.openSince(ctx, c.branch, errs)
	if cut {
		return nil
	}
	if reason != "" {
		return keep(reason)
	}
	if unbound == "" {
		if len(c.snapshots) > 0 {
			out := w.removeSnapshots(ctx, hs, c, rec, "unpushed", errs)
			return w.afterRefusal(ctx, hs, c, p, out, "unpushed", bound, errs)
		}
		out := w.remove(ctx, hs, c, &rec, errs)
		// The node's refusal of the ordinary removal opens the steps that
		// follow, whatever the snapshot step answers after it.
		refused := ""
		if out != nil && out.Result == "skipped" {
			refused = out.Reason
		}
		ctx, out = w.retrySnapshot(ctx, hs, c, p, out, errs)
		return w.afterRefusal(ctx, hs, c, p, out, refused, bound, errs)
	}
	// Read last: it is the dearest check, and a pass that does not act reads it
	// too, so a would-remove row is true to the rule.
	reason, cut = w.unboundEvidence(ctx, hs, c, unbound, errs)
	if cut {
		return nil
	}
	if reason != "" {
		return keep(reason)
	}
	out := w.remove(ctx, hs, c, &rec, errs)
	if out != nil && (out.Reason == "dirty" || out.Reason == "unpushed") {
		return w.afterRefusal(ctx, hs, c, p, out, out.Reason, bound, errs)
	}
	// A refusal keeps the guard's own reason.
	if out != nil && (out.Result == "removed" || out.Result == "would-remove") {
		out.Reason = "unbound:" + unbound
	}
	return out
}

// retrySnapshot is the snapshot step after the ordinary removal: a `dirty` or
// `unpushed` checkout the merged rule marked is asked for again against a
// hand-over snapshot. It returns the row that step ends with, nil on a budget
// cut, and the context to go on with: reading the inventory can renew it.
func (w *workerPass) retrySnapshot(ctx context.Context, hs *reapHost, c workerCand, p *github.Pull, out *reapReceipt, errs *[]error) (context.Context, *reapReceipt) {
	if !c.retryDirty || out == nil || out.Result != "skipped" || (out.Reason != "dirty" && out.Reason != "unpushed") {
		return ctx, out
	}
	ctx, why, cut := w.findSnapshots(hs, &c, p, out, errs)
	if cut {
		return ctx, nil
	} else if why != "" {
		out.Result, out.Reason = "skipped", why
		return ctx, out
	}
	if len(c.snapshots) == 0 {
		return ctx, out
	}
	return ctx, w.removeSnapshots(ctx, hs, c, *out, out.Reason, errs)
}

// headPullLister asks GitHub for one branch's open PRs.
type headPullLister interface {
	OpenPullsByHead(context.Context, string, string) ([]github.Pull, error)
}

// Without the method nothing is removed, so the real client must keep it.
var _ headPullLister = (*github.Client)(nil)

// openSince reads branch's open PRs past the caches, right before a removal:
// the inventory is read once per pass, and a PR can have opened since. It
// returns as merged does.
func (w *workerPass) openSince(ctx context.Context, branch string, errs *[]error) (reason string, cut bool) {
	lister, ok := w.s.GH.(headPullLister)
	if !ok {
		return "open-pr-unread", false
	}
	open, e := lister.OpenPullsByHead(github.Uncached(ctx), w.r.Name, branch)
	what := "open PR check " + branch
	if cutRead(ctx, e, what, "open PR check", errs) {
		return "", true
	}
	switch {
	case e != nil:
		*errs = append(*errs, fmt.Errorf("%s: %w", what, e))
		return "open-pr-unread", false
	case openBranches(open, w.r.Name)[branch]:
		return "open-pr", false
	}
	return "", false
}

// paneUse names the pane evidence keeping path: the node's pane list includes
// plain shells, so it is the usage evidence the guard observes.
func paneUse(hs *reapHost, path string) string {
	if hs.usageUnknown {
		return "pane-scan-failed"
	}
	if hs.paneInUse(path) {
		return "pane-in-use"
	}
	return ""
}

// merged is the merged-PR rule: the merge is followed by a watch verdict that
// is healthy, or by a revert whose own follow-up is green. It returns a keep
// reason, or "" when the checkout may go; cut reports that the budget cut a
// read, so there is no reason to give. asMerged is set when the merged PR's
// head contains the checkout's commit and the revert watch answers no merged
// revert of the PR.
func (w *workerPass) merged(ctx context.Context, hs *reapHost, c *workerCand, p *github.Pull, asMerged *bool, find func() (context.Context, string, bool), errs *[]error) (reason string, cut bool) {
	var mergedAt *time.Time
	if p.MergedAt != nil {
		mergedAt = parsedTime(*p.MergedAt)
	}
	if p.Base.Ref != w.r.Branch {
		return "base-mismatch", false
	}
	if mergedAt == nil {
		return "merged-at-unknown", false
	}
	// reap.worktree_after is an optional extra delay a host may set; zero is
	// the default: the verdict, not the clock, decides.
	if w.after > 0 && w.now.Sub(*mergedAt) < w.after {
		return "too-young", false
	}
	// A head that the merged PR and the base do not contain, and that is not
	// its branch's head either, is local work GitHub never got; it must never be
	// removed without independent snapshot proof.
	inPR := p.Head.SHA != "" && c.head == p.Head.SHA
	if p.Head.SHA != "" && c.head != p.Head.SHA {
		ok, e := w.ancestor(ctx, c.head, p.Head.SHA, errs)
		inPR = ok
		// The base is asked only once the PR head has answered no. A failed or
		// cut read is not made good by the other comparison, cached or not.
		if e == nil && !ok {
			ok, e = w.ancestor(ctx, c.head, w.r.Branch, errs)
		}
		switch {
		case e != nil:
			return unreadAnswer(e, "ancestry-unread")
		case !ok:
			if reason, cut := w.onItsBranch(ctx, *c, errs); cut || reason != "" {
				if cut || reason != "unpushed" || !w.handoverEnabled(hs) {
					return reason, cut
				}
				var why string
				ctx, why, cut = find()
				if cut || why != "" {
					return why, cut
				}
				if len(c.snapshots) == 0 {
					return reason, false
				}
			}
		}
	}
	mergeSHA := p.MergeCommitSHA
	if mergeSHA == "" {
		fp, e := w.s.GH.Pull(github.Uncached(ctx), w.r.Name, p.Number)
		if cutRead(ctx, e, fmt.Sprintf("PR %d merge commit", p.Number), "merge commit read", errs) {
			return "", true
		}
		switch {
		case e != nil:
			*errs = append(*errs, fmt.Errorf("PR %d merge commit: %w", p.Number, e))
			return "merge-commit-unknown", false
		case fp.MergeCommitSHA == "":
			return "merge-commit-unknown", false
		}
		mergeSHA = fp.MergeCommitSHA
	}
	watcher, ok := w.s.GH.(interface {
		WatchRevert(context.Context, string, int, string) (*github.Pull, error)
	})
	if !ok {
		return "revert-check-unavailable", false
	}
	recovery, e := watcher.WatchRevert(ctx, w.r.Name, p.Number, mergeSHA)
	if cutRead(ctx, e, fmt.Sprintf("PR %d revert check", p.Number), "revert check", errs) {
		return "", true
	}
	if e != nil {
		*errs = append(*errs, fmt.Errorf("PR %d revert check: %w", p.Number, e))
		return "revert-check-failed", false
	}
	if len(c.snapshots) > 0 && recovery != nil && (recovery.Merged || recovery.MergedAt != nil) {
		return "reverted", false
	}
	stands := recovery == nil || (!recovery.Merged && recovery.MergedAt == nil)
	c.retryDirty = len(c.snapshots) == 0 && w.handoverEnabled(hs) && stands
	c.askLeftovers = w.leftoversEnabled(hs) && stands
	*asMerged = inPR && (recovery == nil || recovery.MergedAt == nil)
	if recovery != nil {
		if recovery.MergedAt != nil {
			at := parsedTime(*recovery.MergedAt)
			if at != nil && !at.Before(*mergedAt) && !at.After(mergedAt.Add(7*24*time.Hour)) {
				// Reverted: the worktree goes once the revert's own follow-up
				// is healthy. The head branch is never deleted, so the work
				// stays fetchable from GitHub.
				if recovery.MergeCommitSHA != "" {
					switch ok, e := w.healthy(ctx, recovery.MergeCommitSHA, errs); {
					case ok:
						return "", false
					case e != nil:
						return unreadAnswer(e, "verdict-unread")
					}
				}
				return "reverted", false
			}
		}
		if recovery.State == "open" {
			return "recovery-open", false
		}
	}
	switch ok, e := w.healthy(ctx, mergeSHA, errs); {
	case ok:
		return "", false
	case e != nil:
		return unreadAnswer(e, "verdict-unread")
	}
	return "watch-pending", false
}

// onItsBranch is asked for a head that neither the merged PR nor the base
// contains: a commit pushed to the branch after the merge is still on GitHub
// while it is the branch's head. Only equality counts, as the node's guard
// refuses anything else. The head is read past the caches, since an earlier
// read can be from before the push. It returns as merged does, "" when the
// branch holds the checkout's head.
func (w *workerPass) onItsBranch(ctx context.Context, c workerCand, errs *[]error) (reason string, cut bool) {
	head, e := w.s.GH.Head(github.Uncached(ctx), w.r.Name, c.branch)
	what := "branch head " + c.branch
	if cutRead(ctx, e, what, "branch head read", errs) {
		return "", true
	}
	switch {
	case github.NotFound(e):
		return "unpushed", false
	case e != nil:
		*errs = append(*errs, fmt.Errorf("%s: %w", what, e))
		return "branch-head-unread", false
	case head != c.head:
		return "unpushed", false
	}
	return "", false
}

// unreadAnswer is merged's result for a read that failed with e: reason, or a
// cut when the budget ended the read.
func unreadAnswer(e error, reason string) (string, bool) {
	if errors.Is(e, ErrReapRepoBudget) {
		return "", true
	}
	return reason, false
}

// unmerged is the closed-unmerged and no-PR rule: the hk job encoded by
// wk/<job> on this host must be terminal. A PR binding another job refuses the
// checkout instead of standing in for the branch's own job. It returns as
// merged does.
func (w *workerPass) unmerged(ctx context.Context, hs *reapHost, c workerCand, p *github.Pull, bound func() (string, error), errs *[]error) (reason string, cut bool) {
	job := c.job
	if job == "" || !reap.ValidJobName(job) {
		return "job-unknown", false
	}
	if p != nil {
		boundJob, e := bound()
		if cutRead(ctx, e, fmt.Sprintf("PR %d job binding", p.Number), "job binding", errs) {
			return "", true
		}
		switch {
		// A sink that reads no task's job binds none; the job read below
		// refuses the checkout.
		case e != nil && !errors.Is(e, errNoTaskJobs):
			return "job-binding-error", false
		case boundJob != "" && boundJob != job:
			return "job-conflict", false
		}
	}
	if w.records == nil {
		return "job-unreadable", false
	}
	rec, e := w.records.job(ctx, job)
	switch {
	case errors.Is(e, integrations.ErrJobNotFound):
		return "job-unknown", false
	case cutRead(ctx, e, "job "+job, "hk job lookup", errs):
		return "", true
	case e != nil:
		return "job-unreadable", false
	}
	if !jobOnHost(rec, hs.host, c.branch) {
		return "job-elsewhere", false
	}
	if !terminalJobState(rec.State) {
		return jobActiveReason(rec.State), false
	}
	return "", false
}

// workerUnboundReason reports whether reason is one of the no-owning-job
// verdicts the unbound-worker rule reexamines. Every other unmerged verdict is
// final.
func workerUnboundReason(reason string) bool {
	switch reason {
	case "job-conflict", "job-unknown", "job-elsewhere":
		return true
	}
	return false
}

func jobActiveReason(state string) string {
	if state == "" {
		return "job-active:unknown"
	}
	return "job-active:" + state
}

// errNoTaskJobs is prJobNow's answer for a sink that reads no task's job.
var errNoTaskJobs = errors.New("the sink reads no task's job")

// prJobNow is the job hk binds p's task to at this read. reapBind keeps a
// binding for the life of the process and a task can be bound again, so the
// closed-unmerged and unbound-worker rules do not ask it. A PR naming a task
// whose job the sink cannot be asked about is an error, never a task with no
// job.
func (s *Service) prJobNow(ctx context.Context, r config.Repo, p github.Pull) (string, error) {
	task, err := s.prTask(ctx, r, p)
	if err != nil || task == "" {
		return "", err
	}
	jobs, ok := s.Sink.(reapJobs)
	if !ok {
		return "", errNoTaskJobs
	}
	job, _, err := jobs.TaskJob(ctx, task)
	return job, err
}

// unboundLiveness is the job part of the unbound-worker rule: the PR's bound
// job, then the job the branch names, each on any host. It returns a keep
// reason, or "" when neither is live: hk does not have it, or its state is
// terminal. It returns as merged does.
func (w *workerPass) unboundLiveness(ctx context.Context, c workerCand, p *github.Pull, bound func() (string, error), errs *[]error) (reason string, cut bool) {
	var boundJob string
	var bindErr error
	if p != nil {
		boundJob, bindErr = bound()
		if cutRead(ctx, bindErr, fmt.Sprintf("PR %d job binding", p.Number), "job binding", errs) {
			return "", true
		}
	}
	branchJob := c.job
	if !reap.ValidJobName(branchJob) {
		branchJob = ""
	}
	unread := false
	for _, job := range []string{boundJob, branchJob} {
		switch {
		case job == "":
			continue
		case w.records == nil:
			unread = true
			continue
		}
		rec, err := w.records.fresh(ctx, job)
		switch {
		case errors.Is(err, integrations.ErrJobNotFound):
		case cutRead(ctx, err, "job "+job, "hk job lookup", errs):
			return "", true
		case err != nil:
			unread = true
		case !terminalJobState(rec.State):
			return jobActiveReason(rec.State), false
		}
	}
	switch {
	case unread:
		return "job-unreadable", false
	case bindErr != nil:
		return "job-binding-error", false
	}
	return "", false
}

// unboundEvidence is the node-evidence part of the unbound-worker rule. Its
// keep reasons carry why, the verdict the rule took over, before the first ':',
// which is what the kept count reads. It returns as merged does.
func (w *workerPass) unboundEvidence(ctx context.Context, hs *reapHost, c workerCand, why string, errs *[]error) (reason string, cut bool) {
	inspector, ok := hs.ops.(reap.WorktreeEvidenceInspector)
	if !ok {
		return why + ":evidence-unavailable", false
	}
	wt, evidence, err := inspector.InspectWithEvidence(ctx, c.path, w.r.Branch)
	if cutRead(ctx, err, fmt.Sprintf("%s %s evidence", hs.host.Name, c.path), "worktree evidence", errs) {
		return "", true
	}
	if err != nil {
		if !reap.UnsupportedArg(err) {
			*errs = append(*errs, hostUnreachableFailure(hs.host.Name, fmt.Errorf("%s %s evidence: %w", hs.host.Name, c.path, err)))
		}
		return why + ":evidence-unavailable", false
	}
	switch {
	case evidence == nil:
		return why + ":evidence-unavailable", false
	case evidence.Error != "":
		return why + ":evidence-" + evidence.Error, false
	case wt == nil || wt.Path != c.path || wt.Branch != c.branch || wt.Head != c.head ||
		filepath.Clean(wt.Common) != c.common || !strings.EqualFold(wt.Repo, w.r.Name):
		return "worktree-changed", false
	case evidence.Locked:
		return "locked", false
	case evidence.ProcessInUse == nil:
		return why + ":process-scan-unavailable", false
	case *evidence.ProcessInUse:
		return why + ":process-in-use", false
	case evidence.TouchedAt == 0 || time.Unix(evidence.TouchedAt, 0).After(w.now):
		return why + ":age-unknown", false
	case w.now.Sub(time.Unix(evidence.TouchedAt, 0)) < w.unboundAfter:
		return why + ":too-young", false
	}
	return "", false
}

// jobOnHost reports whether the job record names this host and this checkout's
// branch, so a job reusing the name elsewhere never releases this worktree.
func jobOnHost(rec integrations.JobRecord, h reap.Host, branch string) bool {
	if rec.Host == "" || (rec.Host != h.Name && rec.Host != h.MachineID()) {
		return false
	}
	if rec.Worktree != nil && rec.Worktree.Branch != nil && *rec.Worktree.Branch != "" {
		return *rec.Worktree.Branch == branch
	}
	return true
}

// terminalJobState names the job states a finished job ends in.
func terminalJobState(state string) bool {
	switch state {
	case "completed", "abandoned", "escalated", "lost":
		return true
	}
	return false
}

// A listed ref names a job and an immutable commit. Only the ref inventory
// expires at the end of a pass. Failed reads never enter the commit cache.
type handoverParent struct {
	head string
	date time.Time
}

type handoverCommit struct {
	handoverParent
	snapshot reap.Snapshot
}

func (w *workerPass) handoverEnabled(hs *reapHost) bool {
	return w.acting && hs.viaHub && w.s.Config.Reap.HandoverCheckouts
}

func (w *workerPass) listedSnapshots(ctx context.Context) ([]handoverCommit, error) {
	reader, ok := w.s.GH.(interface {
		HandoverRefs(context.Context, string) ([]github.Ref, error)
	})
	if !ok {
		return nil, errors.New("handover refs unavailable")
	}
	refs, err := reader.HandoverRefs(ctx, w.r.Name)
	if err != nil {
		return nil, err
	}
	var out []handoverCommit
	for _, r := range refs {
		name, found := strings.CutPrefix(r.Ref, "refs/panewire/handover/")
		job, sha, _ := strings.Cut(name, "/")
		if r.SHA == "" {
			return nil, fmt.Errorf("missing commit for %s", r.Ref)
		}
		if !found || !reap.ValidJobName(job) || sha == "" || sha != r.SHA || strings.Contains(sha, "/") {
			continue
		}
		commit, e := w.s.reapCommit(ctx, w.r, sha)
		if e != nil {
			return nil, e
		}
		if commit.SHA != sha {
			return nil, fmt.Errorf("unexpected handover commit %q for %s", commit.SHA, sha)
		}
		if len(commit.Parents) != 1 {
			continue
		}
		meta := handoverParent{commit.Parents[0].SHA, commit.Commit.Committer.Date}
		out = append(out, handoverCommit{meta, reap.Snapshot{Commit: sha, Ref: r.Ref, Job: job}})
	}
	return out, nil
}

func snapshotUnread(ctx context.Context, err error, rec *reapReceipt, errs *[]error) (string, bool) {
	if cutRead(ctx, err, rec.Worktree, "snapshot read", errs) {
		return "", true
	}
	rec.Error = receiptError(err)
	return "snapshot-unread", false
}

func (w *workerPass) findSnapshots(hs *reapHost, c *workerCand, p *github.Pull, rec *reapReceipt, errs *[]error) (context.Context, string, bool) {
	ctx, listed, err := w.handovers()
	if cutRead(ctx, ctx.Err(), c.path, "snapshot inventory", errs) {
		return ctx, "", true
	}
	if err != nil {
		reason, cut := snapshotUnread(ctx, err, rec, errs)
		return ctx, reason, cut
	}
	reason, cut := w.matchSnapshots(ctx, hs, c, p, rec, listed, errs)
	return ctx, reason, cut
}

// pullCommits reads PR number's commit list and keeps a successful one for the
// pass. A failed, cancelled or cut read is not kept: the next checkout or host
// reads again with its own time.
func (w *workerPass) pullCommits(ctx context.Context, number int) ([]github.Commit, error) {
	if commits, ok := w.pulls[number]; ok {
		return commits, nil
	}
	commits, err := w.s.GH.PullCommits(ctx, w.r.Name, number)
	if err != nil {
		return nil, err
	}
	if w.pulls == nil {
		w.pulls = make(map[int][]github.Commit)
		w.bySHA = make(map[string]*github.Commit)
	}
	w.pulls[number] = commits
	for i := range commits {
		if sha := commits[i].SHA; sha != "" {
			w.bySHA[sha] = &commits[i]
		}
	}
	return commits, nil
}

func (w *workerPass) matchSnapshots(ctx context.Context, hs *reapHost, c *workerCand, p *github.Pull, rec *reapReceipt, listed []handoverCommit, errs *[]error) (string, bool) {
	var matches []handoverCommit
	for _, v := range listed {
		if v.head != "" && v.head == c.head {
			matches = append(matches, v)
		}
	}
	// A shared parent only identifies a possible snapshot. Foreign or missing
	// jobs leave the PR fallback available. A refusal for this folder is final.
	if reason, cut := w.selectSnapshots(ctx, hs, c, p, rec, matches, errs); cut || reason != "" {
		return reason, cut
	}
	// A kept job may have newer snapshots released into the PR. Prefer
	// its retained ref if both routes name the same immutable commit.
	seen := map[string]bool{}
	for _, v := range c.snapshots {
		seen[v.snapshot.Commit] = true
	}
	matches = nil
	commits, e := w.pullCommits(ctx, p.Number)
	if e != nil {
		return snapshotUnread(ctx, e, rec, errs)
	}
	for _, v := range commits {
		if v.SHA == "" {
			continue
		}
		subject, _, _ := strings.Cut(v.Commit.Message, "\n")
		job, ok := strings.CutPrefix(strings.TrimSuffix(subject, "\r"), "panewire hand-over snapshot of ")
		if !ok || !reap.ValidJobName(job) || seen[v.SHA] || len(v.Parents) != 1 || v.Parents[0].SHA != c.head {
			continue
		}
		seen[v.SHA] = true
		matches = append(matches, handoverCommit{handoverParent{c.head, v.Commit.Committer.Date}, reap.Snapshot{
			Commit: v.SHA, Ref: fmt.Sprintf("refs/pull/%d/head", p.Number), Job: job}})
	}

	if reason, cut := w.selectSnapshots(ctx, hs, c, p, rec, matches, errs); cut || reason != "" {
		return reason, cut
	}
	if len(c.snapshots) > 0 {
		slices.SortStableFunc(c.snapshots, newestSnapshot)
		first := c.snapshots[0].snapshot
		rec.Snapshot, rec.SnapshotRef = first.Commit, first.Ref
	}
	return "", false
}

func newestSnapshot(a, b handoverCommit) int { return b.date.Compare(a.date) }

func (w *workerPass) selectSnapshots(ctx context.Context, hs *reapHost, c *workerCand, p *github.Pull, rec *reapReceipt, matches []handoverCommit, errs *[]error) (string, bool) {
	slices.SortStableFunc(matches, newestSnapshot)
	// Once hk identifies the folder's job, retries may use only that job.
	for _, v := range matches {
		snap := v.snapshot
		if len(c.snapshots) > 0 {
			if snap.Job == c.snapshots[0].snapshot.Job {
				snap.Task = c.snapshots[0].snapshot.Task
				v.snapshot = snap
				c.snapshots = append(c.snapshots, v)
			}
			continue
		}
		found, reason, cut := w.snapshotJob(ctx, hs, c.branch, &snap, rec, errs)
		if cut || reason != "" {
			return reason, cut
		}
		if !found {
			continue
		}
		task, e := w.s.prTaskWithCommits(ctx, w.r, *p, w.bySHA)
		if e != nil {
			return snapshotUnread(ctx, e, rec, errs)
		}
		if task != rec.Task {
			return "snapshot-task-mismatch", false
		}
		v.snapshot = snap
		c.snapshots = append(c.snapshots, v)
	}
	return "", false
}

// snapshotJob refreshes ownership on discovery and before every attempt.
// A retry is bound to the task already proved against the merged PR.
func (w *workerPass) snapshotJob(ctx context.Context, hs *reapHost, branch string, snap *reap.Snapshot, rec *reapReceipt, errs *[]error) (found bool, reason string, cut bool) {
	if w.records == nil || w.records.jobs == nil {
		reason, cut = snapshotUnread(ctx, errors.New("hk job reader unavailable"), rec, errs)
		return false, reason, cut
	}
	job, e := w.records.fresh(ctx, snap.Job)
	if errors.Is(e, integrations.ErrJobNotFound) {
		return false, "", false
	}
	if e != nil {
		reason, cut = snapshotUnread(ctx, e, rec, errs)
		return false, reason, cut
	}
	if (job.Host != hs.host.Name && job.Host != hs.host.MachineID()) || !jobWorktreeIs(job.Worktree, w.r.Name, branch) {
		return false, "", false
	}
	rec.Snapshot, rec.SnapshotRef, rec.Job = snap.Commit, snap.Ref, snap.Job
	if !terminalJobState(job.State) {
		return true, "snapshot-job-active:" + job.State, false
	}
	if job.TaskID == nil || *job.TaskID <= 0 || (snap.Task != 0 && *job.TaskID != snap.Task) {
		return true, "snapshot-task-mismatch", false
	}
	snap.Task = *job.TaskID
	rec.Task = strconv.FormatInt(snap.Task, 10)
	return true, "", false
}

// jobWorktreeIs reports whether a job record's checkout is of repo on branch.
// An hk record holds no directory (handoffkeep refuses absolute local paths),
// so its origin and branch are what names the checkout; the node still proves
// the head, the snapshot and the content.
func jobWorktreeIs(wt *integrations.JobWorktree, repo, branch string) bool {
	return wt != nil && wt.Branch != nil && *wt.Branch == branch && strings.EqualFold(reap.RepoFromRemote(wt.Origin), repo)
}

func snapshotPanes(ctx context.Context, ops reap.Ops) ([]reap.Pane, error) {
	if reader, ok := ops.(interface {
		SnapshotPanes(context.Context) ([]reap.Pane, error)
	}); ok {
		return reader.SnapshotPanes(ctx)
	}
	return ops.AllPanes(ctx)
}

func (w *workerPass) removeSnapshots(ctx context.Context, hs *reapHost, c workerCand, rec reapReceipt, original string, errs *[]error) *reapReceipt {
	var out *reapReceipt
	attempts := c.snapshots[:min(3, len(c.snapshots))]
	for i, v := range attempts {
		snap := v.snapshot
		// The unpushed path just checked the branch, after finding its snapshots.
		if i > 0 || c.retryDirty {
			if reason, cut := w.openSince(ctx, c.branch, errs); cut {
				return nil
			} else if reason != "" {
				rec.Result, rec.Reason = "skipped", reason
				return &rec
			}
		}
		attempt := rec
		attempt.Snapshot, attempt.SnapshotRef = snap.Commit, snap.Ref
		attempt.Reason = original
		found, reason, cut := w.snapshotJob(ctx, hs, c.branch, &snap, &attempt, errs)
		if cut {
			return nil
		}
		if reason != "" {
			attempt.Reason = reason
		}
		if !found || reason != "" {
			attempt.Result = "skipped"
			return &attempt
		}
		c.snapshot = &snap
		out = w.remove(ctx, hs, c, &attempt, errs)
		if out == nil || out.Reason != "snapshot-mismatch" || i+1 == len(attempts) {
			return out
		}
		// The next attempt has its own beforeRemoval row. Finish this one first.
		if e := w.noteErr(*out); e != nil {
			*errs = append(*errs, e)
			return out
		}
	}
	return out
}

func (w *workerPass) requestSnapshot(ctx context.Context, hs *reapHost, c workerCand, rec *reapReceipt, errs *[]error) *reapReceipt {
	remover, ok := hs.ops.(reap.SnapshotRemover)
	rec.Result = "skipped"
	if !ok {
		return rec
	}
	planned := *rec
	planned.Files, planned.FilesTotal, planned.Error = nil, 0, ""
	planned.Result, planned.Reason, planned.beforeRemoval = "would-remove", "", true
	if err := w.noteErr(planned); err != nil {
		*errs = append(*errs, err)
		rec.Reason, rec.Error = "snapshot-record-failed", receiptError(err)
		return rec
	}
	answer, err := remover.WorktreeRemoveSnapshot(ctx, c.path, c.head, w.r.Branch, w.s.Config.ReapRegenerable(w.r), *c.snapshot)
	if ctx.Err() != nil {
		w.overran = true
	}
	if reap.UnsupportedArg(err) || answer.Outcome == "invalid_args" {
		return rec
	}
	rec.Files, rec.FilesTotal, rec.Error = nil, 0, ""
	if err == nil && (answer.Outcome == "" || (answer.Outcome == "removed" && answer.Snapshot != rec.Snapshot)) {
		err = errors.New("missing outcome or inconsistent snapshot in worktree.remove answer")
	}
	if err != nil {
		rec.hostSkip = hostUnreachableFailure(hs.host.Name, fmt.Errorf("%s %s: %w", hs.host.Name, c.path, err))
		rec.Result, rec.Reason, rec.Error = "error", "guard-error", receiptError(err)
		return rec
	}
	rec.Reason = answer.Outcome
	rec.Files, rec.FilesTotal = answer.Files, answer.FilesTotal
	rec.Error = boundReceiptError(answer.Detail)
	if answer.Outcome == "removed" {
		rec.Result, rec.Reason, rec.SavedFiles = "removed", "", answer.Saved
		rec.SavedTotal, rec.SavedDocument = answer.SavedTotal, answer.SavedDocument
	} else if answer.Outcome == "untracked-unsaved" {
		rec.UnsavedReason = boundReceiptError(answer.Reason)
	}
	return rec
}

// remove is the one removal path: re-read the pane list, revalidate the whole
// candidate identity through the node, then ask the node's guarded removal
// with the disposable list and the candidate's expendable globs. A refusal is
// a row with its reason; nothing is deleted here, so a refused removal leaves
// the checkout, draft included. A budget cut in either read returns nil, as in
// evaluate.
func (w *workerPass) remove(ctx context.Context, hs *reapHost, c workerCand, rec *reapReceipt, errs *[]error) *reapReceipt {
	keep := func(reason string) *reapReceipt {
		rec.Result, rec.Reason = "skipped", reason
		return rec
	}
	remover, ok := hs.ops.(interface {
		WorktreeRemoveDisposable(context.Context, string, string, string, []string, []string, []string, bool) (reap.WorktreeRemoveResult, error)
	})
	if !ok || !hs.viaHub {
		return keep("hub-guard-unavailable")
	}
	if !w.acting {
		rec.Result, rec.Reason = "would-remove", ""
		return rec
	}
	// The pane list is a stale snapshot by now; a worker spawned into the
	// checkout after discovery must stop the removal.
	list := freshAllPanes
	if c.snapshot != nil || c.leftovers != nil {
		list = snapshotPanes
	}
	if e := hs.readPanes(ctx, list); e != nil {
		if cutRead(ctx, e, hs.host.Name+" pane list", "pane list", errs) {
			return nil
		}
		*errs = append(*errs, fmt.Errorf("%s pane list: %w", hs.host.Name, e))
		rec.Error = receiptError(e)
		return keep("pane-scan-failed")
	}
	if reason := paneUse(hs, c.path); reason != "" {
		return keep(reason)
	}
	// Bind the policy to the checkout the node is about to act on: the same
	// origin, common dir, path, branch and head that discovery proved.
	wt, e := hs.ops.Inspect(ctx, c.path)
	if cutRead(ctx, e, fmt.Sprintf("%s %s", hs.host.Name, c.path), "worktree inspect", errs) {
		return nil
	}
	switch {
	case e != nil:
		*errs = append(*errs, hostUnreachableFailure(hs.host.Name, fmt.Errorf("%s %s: %w", hs.host.Name, c.path, e)))
		rec.Error = receiptError(e)
		return keep("worktree-inspect-error")
	case wt == nil:
		return keep("worktree-gone")
	case wt.Path != c.path || wt.Branch != c.branch || wt.Head != c.head ||
		filepath.Clean(wt.Common) != c.common || !strings.EqualFold(wt.Repo, w.r.Name):
		return keep("worktree-changed")
	}
	if c.snapshot != nil {
		return w.requestSnapshot(ctx, hs, c, rec, errs)
	}
	if c.leftovers != nil {
		return w.requestLeftovers(ctx, hs, c, rec, errs)
	}
	result, e := remover.WorktreeRemoveDisposable(ctx, c.path, c.head, w.r.Branch,
		w.s.Config.ReapRegenerable(w.r), w.s.Config.Reap.Disposable, c.expendable, false)
	if ctx.Err() != nil {
		w.overran = true
	}
	if e != nil {
		*errs = append(*errs, hostUnreachableFailure(hs.host.Name, fmt.Errorf("%s %s: %w", hs.host.Name, c.path, e)))
		rec.Error = receiptError(e)
		return keep("guard-error")
	}
	rec.Files = result.Files
	switch result.Outcome {
	case "removed":
		rec.Result = "removed"
		// The changes are gone with the worktree; their names are kept.
		if len(result.Changed) > 0 {
			rec.Changed, rec.ChangedTotal = result.Changed, result.ChangedTotal
		}
	case "dirty":
		rec.Result, rec.Reason = "skipped", "dirty"
		rec.Files = result.Files[:min(len(result.Files), workerDirtyFiles)]
		rec.FilesTotal = result.FilesTotal
	case "unmerged-or-unpushed", "unpushed":
		rec.Result, rec.Reason = "skipped", "unpushed"
	case "ignored-files":
		rec.Result, rec.Reason = "skipped", "ignored-files:"+filesSig(result.Files)
	default:
		rec.Result, rec.Reason = worktreeRemoveVerdict(result)
	}
	rec.Error = boundReceiptError(result.Detail)
	return rec
}

// healthy reports whether a watch verdict on main covers sha, cached for the
// pass. The error is the read that left the answer unknown.
func (w *workerPass) healthy(ctx context.Context, sha string, errs *[]error) (bool, error) {
	if v, ok := w.healthyCache[sha]; ok {
		return v.ok, v.err
	}
	ok, e := w.s.watchCovers(ctx, w.r, sha)
	return w.answer(ctx, w.healthyCache, sha, workerAnswer{ok, e}, "watch verdict", "watch verdict", errs)
}

// answer reports a failed read and caches v. A read the budget cut comes back
// wrapping ErrReapRepoBudget and is not cached: a later host has its own share.
func (w *workerPass) answer(ctx context.Context, cache map[string]workerAnswer, key string, v workerAnswer, what, operation string, errs *[]error) (bool, error) {
	if v.err != nil {
		if cutRead(ctx, v.err, what, operation, errs) {
			return false, ErrReapRepoBudget
		}
		*errs = append(*errs, fmt.Errorf("%s: %w", what, v.err))
		v.ok = false
	}
	cache[key] = v
	return v.ok, v.err
}

// cutRead reports whether e is a read the budget ended, and records the cut.
// Such a read established nothing, so nothing is decided on it.
func cutRead(ctx context.Context, e error, what, operation string, errs *[]error) bool {
	if e == nil || !repoBudgetFailure(ctx, e) {
		return false
	}
	*errs = append(*errs, fmt.Errorf("%s: %w", what, budgetCut(ctx, e, operation)))
	return true
}

// watchCovers reports whether a watch verdict on main covers sha: the last
// green main head is sha itself or a descendant of it. A repository with no
// verdict yet reads false, so its worktrees wait instead of leaving at the
// merge.
func (s *Service) watchCovers(ctx context.Context, r config.Repo, sha string) (bool, error) {
	if sha == "" {
		return false, nil
	}
	b, e := os.ReadFile(filepath.Join(s.state(r.Name), "last-green"))
	if e != nil {
		if os.IsNotExist(e) {
			return false, nil
		}
		return false, e
	}
	green := strings.TrimSpace(string(b))
	if green == "" {
		return false, nil
	}
	if green == sha {
		return true, nil
	}
	ok, e := s.GH.Ancestor(ctx, r.Name, sha, green)
	if github.NotFound(e) {
		return false, nil
	}
	return ok, e
}

// ancestor reports whether older is an ancestor of newer in this repository,
// reading GitHub at most once per pair per pass. An unknown commit is not an
// ancestor; a failed read is reported and returned as the error.
func (w *workerPass) ancestor(ctx context.Context, older, newer string, errs *[]error) (bool, error) {
	if older == "" || newer == "" {
		return false, nil
	}
	if older == newer {
		return true, nil
	}
	k := older + "\x00" + newer
	if v, ok := w.ancestry[k]; ok {
		return v.ok, v.err
	}
	ok, e := w.s.GH.Ancestor(ctx, w.r.Name, older, newer)
	if github.NotFound(e) {
		ok, e = false, nil
	}
	return w.answer(ctx, w.ancestry, k, workerAnswer{ok, e}, fmt.Sprintf("ancestry %s..%s", older, newer), "ancestry read", errs)
}

// under reports whether p sits inside root.
func under(root, p string) bool {
	root, p = filepath.Clean(root), filepath.Clean(p)
	return p == root || strings.HasPrefix(p, root+string(filepath.Separator))
}

// mergedProcessEvidence is the process scan the older merged-author path
// consults before its Exec removal. It is a variable so a test can stand in for
// the platform scan, which sees the test runner's own processes.
var mergedProcessEvidence = func(ctx context.Context, s *Service) (procEvidence, error) {
	return processScan(ctx, s.Runner)
}

// processInUse names the process evidence keeping the older merged-author path
// from removing path on this machine, or "". A scan that cannot read every
// process fails closed: no proof means the checkout stays.
func (s *Service) processInUse(ctx context.Context, path string) string {
	ev, e := mergedProcessEvidence(ctx, s)
	if e != nil {
		return "process-scan-unavailable"
	}
	held, unresolved := ev.heldPaths()
	for _, p := range held {
		// Fail closed across spellings: a held path may name a symlinked root
		// (macOS /var) while path is the physical path git printed.
		if under(path, p) || under(path, physicalPath(p)) {
			return "process-in-use"
		}
	}
	if len(unresolved) > 0 {
		return "process-unknown"
	}
	return ""
}

// physicalPath returns p with symlinks expanded, or p unchanged when it cannot
// be resolved (for example, the directory is gone).
func physicalPath(p string) string {
	if resolved, err := filepath.EvalSymlinks(p); err == nil {
		return resolved
	}
	return p
}
