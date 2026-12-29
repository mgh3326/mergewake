package pipeline

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/mgh3326/mergewake/internal/config"
	"github.com/mgh3326/mergewake/internal/fsutil"
	"github.com/mgh3326/mergewake/internal/reap"
)

const orphanWorktreeAction = "orphan-worktree"

type orphanWorktreeCursor struct {
	Hosts    map[string]string `json:"hosts,omitempty"`
	NextHost string            `json:"next_host,omitempty"`
	// Host and Path read cursors written by the first version.
	Host string `json:"host,omitempty"`
	Path string `json:"path,omitempty"`
}
type orphanWorktreeVisit struct {
	host  string
	hs    *reapHost
	entry reap.Entry
}

func (s *Service) orphanWorktreeCursorPath(repo string) string {
	return filepath.Join(s.state(repo), "orphan-worktree-cursor.json")
}
func (s *Service) orphanWorktreeCursor(repo string) (orphanWorktreeCursor, error) {
	var c orphanWorktreeCursor
	_, e := fsutil.ReadJSON(s.orphanWorktreeCursorPath(repo), &c)
	return c, e
}
func (s *Service) saveOrphanWorktreeCursor(repo string, c orphanWorktreeCursor) error {
	defer lockPath(s.orphanWorktreeCursorPath(repo))()
	return fsutil.WriteJSON(s.orphanWorktreeCursorPath(repo), c)
}

func resumeOrphanWorktreeVisits(visits []orphanWorktreeVisit, from orphanWorktreeCursor) []orphanWorktreeVisit {
	if from.Path == "" || len(visits) == 0 {
		return visits
	}
	start := sort.Search(len(visits), func(i int) bool {
		return visits[i].host > from.Host || (visits[i].host == from.Host && visits[i].entry.Path > from.Path)
	})
	out := append([]orphanWorktreeVisit{}, visits[start:]...)
	return append(out, visits[:start]...)
}

// reapOrphanWorktrees considers registered one-level worktrees below each
// configured work root. Unknown evidence is always a kept row. The default
// configuration is shadow-only; acting additionally requires reap.act and
// the CLI's acting mode. acting removes on the daemon's own host; det removes
// detached checkouts on hub hosts.
func (s *Service) reapOrphanWorktrees(ctx context.Context, r config.Repo, hosts []*reapHost, acting, durable bool, det orphanDetached, note func(reapReceipt)) []error {
	if !s.Config.Reap.OrphanWorktrees.Enabled {
		return nil
	}
	age, err := s.Config.Reap.OrphanWorktrees.MinAgeOrDefault()
	if err != nil {
		return []error{fmt.Errorf("reap.orphan_worktrees.min_age: %w", err)}
	}
	limit := s.Config.Reap.OrphanWorktrees.PerHostOrDefault()
	// A pass that writes no row must not remove: the row holds the commit.
	removeDetached := det.passActing && durable && s.Config.Reap.OrphanWorktrees.ActDetached
	from, cursorErr := s.orphanWorktreeCursor(r.Name)
	if cursorErr != nil {
		// A stale or damaged cursor must not make the stage permanently fail.
		// Report it and start this pass without resume state.
		note(reapReceipt{Action: orphanWorktreeAction, Repo: r.Name, Result: "error", Reason: fmt.Sprintf("orphan worktrees resume cursor: %v", cursorErr)})
		from = orphanWorktreeCursor{}
	}
	owned, err := s.orphanReviewerPaths()
	if err != nil {
		return []error{fmt.Errorf("orphan worktrees reviewer records: %w", err)}
	}
	counts := map[string]int{}
	var errs []error
	orderedHosts := append([]*reapHost(nil), hosts...)
	sort.SliceStable(orderedHosts, func(i, j int) bool { return orderedHosts[i].host.Name < orderedHosts[j].host.Name })
	if from.NextHost != "" && len(orderedHosts) > 1 {
		start := sort.Search(len(orderedHosts), func(i int) bool { return orderedHosts[i].host.Name >= from.NextHost })
		if start == len(orderedHosts) {
			start = 0
		}
		orderedHosts = append(append([]*reapHost(nil), orderedHosts[start:]...), orderedHosts[:start]...)
	}
	visited := map[string]int{}
	lastVisited := map[string]string{}
	nextHost := from.NextHost
	var budgetStopped bool
	var unread error // the pass's first failed GitHub push check
	for hostIndex, hs := range orderedHosts {
		if err := reapBudgetCheck(ctx, "orphan worktree discovery"); err != nil {
			errs = append(errs, err)
			budgetStopped = true
			break
		}
		if err := budgetCut(ctx, ctx.Err(), "orphan worktree discovery"); err != nil {
			errs = append(errs, err)
			budgetStopped = true
			break
		}
		if hs.host.WorkRoot == "" || hs.failed {
			continue
		}
		// Move discovery start before the potentially slow host listing. If
		// this host consumes the stage share, the next pass starts at its peer.
		nextHost = orderedHosts[(hostIndex+1)%len(orderedHosts)].host.Name
		for _, kind := range []string{"exp", "detached", "branch", "worker-owned", "other"} {
			counts[hs.host.Name+"\x00"+kind] = 0
		}
		main := filepath.Join(hs.host.WorkRoot, repoSegment(r.Name))
		var entries []reap.Entry
		if hs.viaHub {
			lister, ok := hs.ops.(reap.WorktreeLister)
			if !ok {
				continue
			}
			rows, e := reap.ListWorktrees(ctx, lister, filepath.Join(main, ".git"))
			if e != nil {
				if reap.InvalidArgs(e) {
					continue // this host has no clone of this repo
				}
				errs = append(errs, hostUnreachableFailure(hs.host.Name, fmt.Errorf("%s orphan worktrees list: %w", hs.host.Name, e)))
				continue
			}
			for _, row := range rows {
				entries = append(entries, reap.Entry{Path: row.Path, Branch: row.Branch, Detached: row.Detached})
			}
		} else {
			if hs.host.Local() {
				if _, e := os.Stat(main); os.IsNotExist(e) {
					continue // a host need not clone every configured repo
				} else if e != nil {
					errs = append(errs, fmt.Errorf("%s orphan worktrees root: %w", hs.host.Name, e))
					continue
				}
			} else if _, e := hs.exec.Run(ctx, "test", "-d", main); e != nil {
				if commandExitCode(e) == 1 {
					continue
				}
				errs = append(errs, hostUnreachableFailure(hs.host.Name, fmt.Errorf("%s orphan worktrees root: %w", hs.host.Name, e)))
				continue
			}
			entries, err = hs.exec.WorktreeEntries(ctx, main)
			if err != nil {
				if commandExitCode(err) == 128 {
					continue // existing path is not a git clone
				}
				errs = append(errs, hostUnreachableFailure(hs.host.Name, fmt.Errorf("%s orphan worktrees list: %w", hs.host.Name, err)))
				continue
			}
		}
		// git prints physical paths; the configured work root may be a symlink
		// (macOS /var -> /private/var). Compare against the resolved root.
		root, rootErr := hs.orphanResolvedRoot(ctx)
		if rootErr != nil {
			if hs.host.Local() {
				errs = append(errs, fmt.Errorf("%s orphan worktrees root resolve: %w", hs.host.Name, rootErr))
			} else {
				errs = append(errs, hostUnreachableFailure(hs.host.Name, fmt.Errorf("%s orphan worktrees root resolve: %w", hs.host.Name, rootErr)))
			}
			continue
		}
		if hs.viaHub {
			root = orphanHubWorkRoot(root, repoSegment(r.Name), entries)
		}
		resolvedMain := filepath.Join(root, repoSegment(r.Name))
		// A listing without the clone at the chosen root means the root is
		// wrong: every candidate would be dropped without a word.
		if hs.viaHub && len(entries) != 0 && !slices.ContainsFunc(entries, func(e reap.Entry) bool { return filepath.Clean(e.Path) == resolvedMain }) {
			errs = append(errs, fmt.Errorf("%s orphan worktrees root: %s listing has no main clone at %s", hs.host.Name, r.Name, resolvedMain))
			continue
		}
		candidates := make([]reap.Entry, 0, len(entries))
		for _, entry := range entries {
			path := filepath.Clean(entry.Path)
			if path == filepath.Clean(resolvedMain) || filepath.Dir(path) != root || filepath.Base(path) == "" || filepath.Base(path) == "herdr-inbox" {
				continue
			}
			// The canonical clone and arbitrary directories never qualify: require
			// registration in this clone's worktree list. Inspect validates identity
			// before any removal; a separate test -f per entry made discovery
			// unbounded and could consume the entire stage budget.
			// Reviewer receipts record the configured spelling, so match both.
			if owned[path] || owned[filepath.Join(filepath.Clean(hs.host.WorkRoot), filepath.Base(path))] {
				continue // reviewer receipts own this path
			}
			candidates = append(candidates, entry)
		}
		sort.Slice(candidates, func(i, j int) bool { return candidates[i].Path < candidates[j].Path })
		var visits []orphanWorktreeVisit
		for _, entry := range candidates {
			visits = append(visits, orphanWorktreeVisit{hs.host.Name, hs, entry})
		}
		// Resume this host independently, then inspect its candidates before
		// spending the remaining budget discovering another host.
		cursor := orphanWorktreeCursor{Host: hs.host.Name, Path: from.Hosts[hs.host.Name]}
		visits = resumeOrphanWorktreeVisits(visits, cursor)
		var paneErrorReported bool // a hub host reports a failed pane list once
		for _, visit := range visits {
			hs, entry := visit.hs, visit.entry
			main := filepath.Join(hs.host.WorkRoot, repoSegment(r.Name))
			if visited[visit.host] >= limit {
				continue
			}
			if err := reapBudgetCheck(ctx, "orphan worktrees"); err != nil {
				errs = append(errs, err)
				budgetStopped = true
				break
			}
			if err := budgetCut(ctx, ctx.Err(), "orphan worktree candidate"); err != nil {
				errs = append(errs, err)
				budgetStopped = true
				break
			}
			kind := orphanWorktreeKind(entry)
			prior, hadPrior := lastVisited[visit.host]
			rec := reapReceipt{Action: orphanWorktreeAction, Repo: r.Name, Host: hs.host.Name, Worktree: entry.Path, Branch: entry.Branch, Kind: kind}
			keep := func(reason string) {
				lastVisited[visit.host] = entry.Path
				rec.Result, rec.Reason = "kept", reason
				note(rec)
				counts[hs.host.Name+"\x00"+kind]++
			}
			// cutCandidate handles a failed read whose stage budget ended. The
			// candidate stays pending, with its cursor restored, and the caller
			// ends this stage without writing a row or count.
			cutCandidate := func(err error, operation string) bool {
				cut := budgetCut(ctx, err, operation)
				if !errors.Is(cut, ErrReapRepoBudget) {
					return false
				}
				if hadPrior {
					lastVisited[visit.host] = prior
				} else {
					delete(lastVisited, visit.host)
				}
				errs = append(errs, cut)
				budgetStopped = true
				if hostIndex != 0 {
					nextHost = visit.host
				}
				return true
			}
			// unpushed preserves the existing kept-row reason for a push check
			// that fails while the stage still has budget.
			unpushed := func(err error) bool {
				if cutCandidate(err, "orphan pushed check") {
					return true
				}
				keep("pushed-check-unread")
				if unread == nil {
					unread = err
				}
				return false
			}
			if entry.Locked {
				keep("locked")
				continue
			}
			if strings.HasPrefix(entry.Branch, workerBranchPrefix) {
				keep("worker-owned")
				continue
			}
			visited[visit.host]++
			if hs.viaHub {
				inspector, ok := hs.ops.(reap.WorktreeEvidenceInspector)
				if !ok {
					keep("host-evidence-unavailable")
					continue
				}
				wt, evidence, err := inspector.InspectWithEvidence(ctx, entry.Path, r.Branch)
				if err == nil {
					err = budgetCut(ctx, ctx.Err(), "worktree inspect")
				}
				if errors.Is(err, ErrReapRepoBudget) {
					errs = append(errs, err)
					budgetStopped = true
					if hostIndex != 0 {
						nextHost = visit.host
					}
					break
				}
				if reap.UnsupportedArg(err) {
					keep("host-evidence-unavailable")
					continue
				}
				if err != nil {
					keep("inspect-failed")
					errs = append(errs, hostUnreachableFailure(hs.host.Name, fmt.Errorf("%s orphan worktrees inspect: %w", hs.host.Name, err)))
					break
				}
				reason := orphanHubEvidenceReason(r, entry, wt, evidence, s.Config.ReapRegenerable(r), age, s.now())
				// paneFree reads the pane list and keeps the candidate when the
				// list cannot be read or, for inUse, when a pane is in it.
				paneFree := func(inUse string) bool {
					// Reuse the candidate's identity if its exact cwd appears in the pane scan.
					hs.trees[entry.Path] = wt
					if err := hs.refreshPanes(ctx); err != nil {
						// A budget stop is not a repeat of the pane failure.
						if !paneErrorReported || errors.Is(err, ErrReapRepoBudget) {
							errs = append(errs, fmt.Errorf("%s orphan worktrees pane scan: %w", hs.host.Name, err))
						}
						paneErrorReported = true
						keep("pane-scan-failed")
						return false
					}
					if hs.paneInUse(entry.Path) {
						keep(inUse)
						return false
					}
					return true
				}
				var panesRead bool
				if reason == "commits-not-proven-pushed" && entry.Detached {
					// Ask GitHub only when the push is all that keeps the checkout.
					taken := *evidence
					taken.Merged = true
					if orphanHubEvidenceReason(r, entry, wt, &taken, s.Config.ReapRegenerable(r), age, s.now()) == "" {
						// Before a commit not yet proven is asked about, the panes
						// are read: a checkout with a pane in it needs no read.
						if s.orphanProofAskable(wt.Head) && !s.orphanProofRemembered(r, wt.Head) {
							if !paneFree(reason) {
								continue
							}
							panesRead = true
						}
						proven, err := s.orphanCommitMerged(ctx, r, wt.Head)
						if err != nil {
							if unpushed(err) {
								break
							}
							continue
						}
						if proven {
							reason = ""
						}
					}
				}
				if reason != "" {
					keep(reason)
					continue
				}
				if !panesRead && !paneFree("pane-in-use") {
					continue
				}
				rec.Head = wt.Head
				if entry.Detached && removeDetached {
					final, err := s.removeOrphanDetached(ctx, r, hs, rec, age, det, cutCandidate)
					if err != nil {
						errs = append(errs, err)
					}
					if budgetStopped {
						break
					}
					lastVisited[visit.host] = entry.Path
					if final != nil {
						note(*final)
						counts[hs.host.Name+"\x00"+kind]++
						// A failed call ends this host, as a failed inspect does.
						if err != nil {
							break
						}
					}
					continue
				}
				// Every other hub candidate is only recorded, in acting mode too.
				lastVisited[visit.host] = entry.Path
				rec.Result = "would-remove"
				note(rec)
				counts[hs.host.Name+"\x00"+kind]++
				continue
			}
			lastVisited[visit.host] = entry.Path
			wt, e := hs.exec.Inspect(ctx, entry.Path)
			if e != nil && cutCandidate(e, "worktree inspect") {
				break
			}
			if e != nil || wt == nil || filepath.Clean(wt.Path) != filepath.Clean(entry.Path) || !strings.EqualFold(wt.Repo, r.Name) {
				keep("worktree-identity-unknown")
				continue
			}
			if ok, reason, readErr := orphanWorktreeClean(ctx, hs.exec, entry.Path, s.Config.ReapRegenerable(r)); !ok {
				if readErr != nil && cutCandidate(readErr, "worktree status") {
					break
				}
				keep(reason)
				continue
			}
			pushed, e := s.orphanLocalPushed(ctx, r, hs, entry, wt.Head, wt.Branch)
			if e != nil {
				if unpushed(e) {
					break
				}
				continue
			}
			if !pushed {
				keep("commits-not-proven-pushed")
				continue
			}
			old, e := orphanWorktreeOld(ctx, hs.exec, entry.Path, age, s.now())
			if e != nil || !old {
				if e != nil && cutCandidate(e, "worktree age") {
					break
				}
				keep("younger-than-min-age-or-age-unknown")
				continue
			}
			if e := hs.refreshPanes(ctx); e != nil {
				errs = append(errs, fmt.Errorf("%s orphan worktrees pane scan: %w", hs.host.Name, e))
				keep("pane-scan-failed")
				continue
			}
			if hs.paneInUse(entry.Path) {
				keep("pane-in-use")
				continue
			}
			if !hs.host.Local() {
				keep("process-scan-unavailable")
				continue
			}
			if reason := s.processInUse(ctx, entry.Path); reason != "" {
				if reason == "process-scan-unavailable" && cutCandidate(ctx.Err(), "orphan process scan") {
					break
				}
				keep(reason)
				continue
			}
			// A clean scan can finish after the stage budget ended (/proc takes no
			// context), so it proves nothing about this candidate. A holder found
			// above is kept as it is.
			if cutCandidate(ctx.Err(), "orphan process scan") {
				break
			}
			if !acting {
				rec.Result, rec.Reason = "would-remove", ""
				note(rec)
				counts[hs.host.Name+"\x00"+kind]++
				continue
			}
			fresh, e := hs.exec.Inspect(ctx, entry.Path)
			if e != nil && cutCandidate(e, "worktree re-inspect") {
				break
			}
			if e != nil || fresh == nil || filepath.Clean(fresh.Path) != filepath.Clean(wt.Path) || fresh.Head != wt.Head || fresh.Branch != wt.Branch || !strings.EqualFold(fresh.Repo, r.Name) {
				keep("worktree-changed")
				continue
			}
			if ok, reason, readErr := orphanWorktreeClean(ctx, hs.exec, entry.Path, s.Config.ReapRegenerable(r)); !ok {
				if readErr != nil && cutCandidate(readErr, "worktree status recheck") {
					break
				}
				keep(reason)
				continue
			}
			if pushed, e = s.orphanLocalPushed(ctx, r, hs, entry, fresh.Head, fresh.Branch); e != nil {
				if unpushed(e) {
					break
				}
				continue
			}
			if !pushed {
				keep("commits-not-proven-pushed")
				continue
			}
			if old, e := orphanWorktreeOld(ctx, hs.exec, entry.Path, age, s.now()); e != nil || !old {
				if e != nil && cutCandidate(e, "worktree age recheck") {
					break
				}
				keep("younger-than-min-age-or-age-unknown")
				continue
			}
			// Pane evidence is refreshed immediately before the non-forcing
			// removal, after the other guards have been repeated.
			if e := hs.refreshPanes(ctx); e != nil {
				errs = append(errs, fmt.Errorf("%s orphan worktrees pane recheck: %w", hs.host.Name, e))
				keep("pane-scan-failed")
				continue
			}
			if hs.paneInUse(entry.Path) {
				keep("pane-in-use")
				continue
			}
			if reason := s.processInUse(ctx, entry.Path); reason != "" {
				if reason == "process-scan-unavailable" && cutCandidate(ctx.Err(), "orphan process scan recheck") {
					break
				}
				keep(reason)
				continue
			}
			// The same late clean read, right before the removal: the candidate
			// waits for the next pass with budget, as in the scan above.
			if cutCandidate(ctx.Err(), "orphan process scan recheck") {
				break
			}
			if e := hs.exec.RemoveWorktree(ctx, main, entry.Path); e != nil {
				rec.Result, rec.Reason = "error", e.Error()
				note(rec)
				counts[hs.host.Name+"\x00"+kind]++
				continue
			}
			rec.Result = "removed"
			note(rec)
			counts[hs.host.Name+"\x00"+kind]++
		}
		if budgetStopped {
			break
		}
	}
	if unread != nil {
		errs = append(errs, fmt.Errorf("orphan worktrees pushed check: %w", unread))
	}
	if durable && (len(lastVisited) != 0 || nextHost != from.NextHost || (!budgetStopped && len(lastVisited) == 0)) {
		if from.Hosts == nil {
			from.Hosts = map[string]string{}
		}
		for host, path := range lastVisited {
			from.Hosts[host] = path
		}
		if !budgetStopped && len(lastVisited) == 0 {
			from.Hosts = nil
		}
		from.NextHost = nextHost
		from.Host, from.Path = "", ""
		if e := s.saveOrphanWorktreeCursor(r.Name, from); e != nil {
			errs = append(errs, e)
		}
	}
	// The regular reap CLI prints one machine-readable summary row per host and
	// kind so a shadow pass can be routed for policy review.
	keys := make([]string, 0, len(counts))
	for key := range counts {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		host, kind, _ := strings.Cut(key, "\x00")
		if e := s.Print(map[string]any{"action": "orphan-worktree-count", "repo": r.Name, "host": host, "kind": kind, "count": counts[key]}); e != nil {
			errs = append(errs, e)
		}
	}
	return errs
}

// orphanHubWorkRoot is the parent of the listed row named after the repository,
// whatever that directory is called, or, of several such rows, of the only one
// under a directory with the configured root's name. Otherwise it is the
// configured root.
func orphanHubWorkRoot(configured, repo string, entries []reap.Entry) string {
	var parents, named []string
	for _, entry := range entries {
		path := filepath.Clean(entry.Path)
		if filepath.Base(path) != repo {
			continue
		}
		parent := filepath.Dir(path)
		parents = append(parents, parent)
		if filepath.Base(parent) == filepath.Base(configured) {
			named = append(named, parent)
		}
	}
	switch {
	case len(parents) == 1:
		return parents[0]
	case len(named) == 1:
		return named[0]
	}
	return configured
}

func orphanHubEvidenceReason(r config.Repo, entry reap.Entry, wt *reap.Worktree, e *reap.WorktreeEvidence, globs []string, age time.Duration, now time.Time) string {
	switch {
	case wt == nil || filepath.Clean(wt.Path) != filepath.Clean(entry.Path) || !strings.EqualFold(wt.Repo, r.Name):
		return "worktree-identity-unknown"
	case e == nil:
		return "host-evidence-unavailable"
	case e.Error != "":
		return "evidence-" + e.Error
	case e.Locked:
		return "locked"
	case e.Modified:
		return "modified-file"
	case e.IgnoredTruncated:
		return "ignored-list-truncated"
	}
	for _, path := range e.Ignored {
		if !reap.Regenerable(globs, path) {
			return "ignored-file-not-regenerable"
		}
	}
	switch {
	case !e.Merged && (entry.Detached || wt.Branch == "" || e.Upstream == "" || wt.Head == "" || e.UpstreamHead != wt.Head):
		return "commits-not-proven-pushed"
	case e.TouchedAt == 0 || now.Sub(time.Unix(e.TouchedAt, 0)) <= age:
		return "younger-than-min-age-or-age-unknown"
	case e.ProcessInUse == nil:
		return "process-scan-unavailable"
	case *e.ProcessInUse:
		return "process-in-use"
	}
	return ""
}

// orphanResolvedRoot returns the host's work root as the host resolves it, once
// per sweep. Local hosts expand symlinks in process; ssh hosts run `pwd -P`.
// Hub hosts use the configured spelling as a fallback when the clone listing
// doesn't identify a unique physical root.
func (hs *reapHost) orphanResolvedRoot(ctx context.Context) (string, error) {
	if !hs.rootResolved {
		hs.rootResolved = true
		root := filepath.Clean(hs.host.WorkRoot)
		switch {
		case hs.viaHub:
			// The clone listing can refine this root for each repository.
			hs.rootPath = root
		case hs.host.Local():
			hs.rootPath, hs.rootErr = filepath.EvalSymlinks(root)
		default:
			hs.rootPath, hs.rootErr = hs.exec.ResolveDir(ctx, root)
		}
		hs.rootPath = filepath.Clean(hs.rootPath)
	}
	return hs.rootPath, hs.rootErr
}

func orphanWorktreeKind(entry reap.Entry) string {
	if entry.Detached {
		return "detached"
	}
	branch := entry.Branch
	base := filepath.Base(entry.Path)
	if strings.HasPrefix(branch, "exp/") || orphanExperimentName(base) {
		return "exp"
	}
	if strings.HasPrefix(branch, workerBranchPrefix) {
		return "worker-owned"
	}
	if branch != "" {
		return "branch"
	}
	return "other"
}

func orphanExperimentName(name string) bool {
	_, suffix, ok := strings.Cut(name, ".exp")
	if !ok || len(suffix) < 6 || suffix[4] != '-' {
		return false
	}
	for _, r := range suffix[:4] {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}

func (s *Service) orphanReviewerPaths() (map[string]bool, error) {
	named := map[string]bool{}
	files, e := recordFiles(s.Config.StateDir)
	if e != nil {
		return nil, e
	}
	for _, file := range files {
		var job reviewerJob
		if _, e := fsutil.ReadJSON(file, &job); e != nil {
			return nil, fmt.Errorf("reviewer job record %s: %w", file, e)
		}
		if job.Checkout != "" {
			named[filepath.Clean(job.Checkout)] = true
		}
		if job.Label != "" {
			for _, host := range s.Config.Hosts {
				if path := reviewerWorktreePath(&reapHost{host: host}, reviewerLabel{name: job.Label}); path != "" {
					named[filepath.Clean(path)] = true
				}
			}
		}
	}
	dir := config.Expand(s.Config.Review.Panewire.Checkouts)
	if dir != "" {
		recorded, err := s.recordedCheckouts(dir)
		if err != nil {
			return nil, err
		}
		for path := range recorded {
			named[path] = true
		}
	}
	for _, r := range s.Config.Repos {
		rows, e := s.reapReceipts(r.Name)
		if e != nil {
			return nil, e
		}
		for _, row := range rows {
			if row.Action == "reviewer-cleanup" || row.Action == "reviewer-reap" {
				if row.Worktree != "" {
					path := row.Worktree
					if !filepath.IsAbs(path) {
						for _, host := range s.Config.Hosts {
							if host.Name == row.Host && host.WorkRoot != "" {
								path = filepath.Join(host.WorkRoot, path)
								break
							}
						}
					}
					named[filepath.Clean(path)] = true
				}
			}
		}
	}
	return named, nil
}

func orphanWorktreeClean(ctx context.Context, ex reap.Exec, path string, globs []string) (bool, string, error) {
	b, err := ex.Run(ctx, "git", "--no-optional-locks", "-C", path, "-c", "status.showUntrackedFiles=normal", "status", "--porcelain", "--ignored", "--untracked-files=normal", "-z")
	if err != nil {
		return false, "status-unreadable", err
	}
	for _, entry := range strings.Split(string(b), "\x00") {
		if entry == "" {
			continue
		}
		if !strings.HasPrefix(entry, "!! ") {
			return false, "modified-file", nil
		}
		if !reap.Regenerable(globs, strings.TrimPrefix(entry, "!! ")) {
			return false, "ignored-file-not-regenerable", nil
		}
	}
	return true, "", nil
}

func orphanWorktreePushed(ctx context.Context, ex reap.Exec, path, head, branch, base string) (bool, error) {
	for _, ref := range []string{"origin/" + base} {
		if _, err := ex.Run(ctx, "git", "--no-optional-locks", "-C", path, "merge-base", "--is-ancestor", head, ref); err == nil {
			return true, nil
		}
	}
	if branch == "" {
		return false, nil
	}
	ref := branch + "@{upstream}"
	full, err := ex.Run(ctx, "git", "--no-optional-locks", "-C", path, "rev-parse", "--symbolic-full-name", "--verify", "--quiet", ref)
	if err != nil || !strings.HasPrefix(strings.TrimSpace(string(full)), "refs/remotes/") {
		return false, nil
	}
	got, err := ex.Run(ctx, "git", "--no-optional-locks", "-C", path, "rev-parse", "--verify", "--quiet", ref)
	if err != nil {
		return false, nil
	}
	return strings.TrimSpace(string(got)) == head, nil
}

// orphanWorktreeOld reports whether nothing in the checkout changed within age.
// logs/HEAD counts by the time of its last entry: git gc rewrites the file of
// every linked worktree, even when no entry expires, so its mtime says when the
// clone was last collected. The index, HEAD and the root count by mtime.
func orphanWorktreeOld(ctx context.Context, ex reap.Exec, path string, age time.Duration, now time.Time) (bool, error) {
	gitdir, err := ex.Run(ctx, "git", "--no-optional-locks", "-C", path, "rev-parse", "--absolute-git-dir")
	if err != nil {
		return false, err
	}
	gd := strings.TrimSpace(string(gitdir))
	paths := []string{filepath.Join(gd, "index"), filepath.Join(gd, "HEAD"), path}
	newest, err := orphanReflogTime(ctx, ex, filepath.Join(gd, "logs", "HEAD"))
	if err != nil {
		return false, err
	}
	for _, p := range paths {
		out, e := ex.Run(ctx, "stat", "-c", "%Y", p)
		if e != nil {
			out, e = ex.Run(ctx, "stat", "-f", "%m", p)
		}
		if e != nil {
			return false, e
		}
		var sec int64
		if _, e := fmt.Sscan(strings.TrimSpace(string(out)), &sec); e != nil {
			return false, e
		}
		mt := time.Unix(sec, 0)
		if mt.After(newest) {
			newest = mt
		}
	}
	return now.Sub(newest) > age, nil
}

// orphanReflogTime is the time of the reflog's last entry, or the zero time for
// an empty file. An entry is "<old> <new> <name> <<email>> <unix seconds> <zone>",
// then a tab and the message when there is one. The read goes through ex, so it
// also serves ssh hosts.
func orphanReflogTime(ctx context.Context, ex reap.Exec, path string) (time.Time, error) {
	out, err := ex.Run(ctx, "tail", "-n", "1", path)
	if err != nil || len(out) == 0 {
		return time.Time{}, err
	}
	ident, _, _ := strings.Cut(strings.TrimSuffix(string(out), "\n"), "\t")
	fields := strings.Fields(ident)
	// The email before the seconds and the zone after them keep a cut line's
	// other numbers from passing as a time.
	if n := len(fields); n >= 5 && strings.HasSuffix(fields[n-3], ">") && strings.ContainsAny(fields[n-1][:1], "+-") {
		// 40 bits keeps time.Unix from wrapping a huge value into the past.
		if sec, err := strconv.ParseUint(fields[n-2], 10, 40); err == nil {
			return time.Unix(int64(sec), 0), nil
		}
	}
	return time.Time{}, fmt.Errorf("%s: last entry has no valid time", path)
}
