package pipeline

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/mgh3326/mergewake/internal/config"
	"github.com/mgh3326/mergewake/internal/fsutil"
	"github.com/mgh3326/mergewake/internal/github"
	"github.com/mgh3326/mergewake/internal/integrations"
	"github.com/mgh3326/mergewake/internal/policy"
)

// fixWindow is how long a red main has to go green again by a fix before watch
// may merge the exact revert of the confirmed culprit.
const fixWindow = 30 * time.Minute

// confirmRuns is how many independent any-ref results a commit needs before it
// counts as 2/2: the recorded result, when one exists, plus re-runs. A window
// alone never reverts; a flaky result never blames a commit.
const confirmRuns = 2

// recoveryIncident is one repository's red-main incident: when main first
// turned red with an identified culprit, the confirmation evidence, and the
// revert PR watch opened for it. It is persisted per repo, so a restart keeps
// the same window and evidence.
type recoveryIncident struct {
	RedSince  time.Time `json:"red_since"`
	Culprit   string    `json:"culprit"`
	CulpritPR int       `json:"culprit_pr"`
	Head      string    `json:"head"`
	Baseline  string    `json:"baseline,omitempty"`
	Task      string    `json:"task,omitempty"`
	// Checks is the bisect check set the evidence was read under. A policy that
	// changes it makes the recorded confirmation unusable.
	Checks string `json:"checks,omitempty"`
	// Runs is the confirmation evidence: per commit, each observed outcome
	// (true pass, false fail). The recorded first result is included.
	Runs map[string][]bool `json:"runs,omitempty"`
	// Pending maps a commit watch dispatched any-ref CI for to the dispatch
	// time; only statuses posted after it count as that run's result.
	Pending map[string]time.Time `json:"pending,omitempty"`
	// PendingRuns maps a pending commit to the id of the workflow run its
	// dispatch started, when GitHub reported one. Only that run's statuses
	// count as the re-run's result.
	PendingRuns map[string]int64 `json:"pending_runs,omitempty"`
	// Dispatches counts the re-runs per commit, bounding them at confirmRuns.
	Dispatches map[string]int `json:"dispatches,omitempty"`
	Confirmed  bool           `json:"confirmed,omitempty"`
	// Flaky records a mixed result: the incident then holds and blames nobody.
	Flaky     string `json:"flaky,omitempty"`
	RevertPR  int    `json:"revert_pr,omitempty"`
	RevertURL string `json:"revert_url,omitempty"`
	FixPR     int    `json:"fix_pr,omitempty"`
	// TaskReopen is the outcome of reopening the culprit's task when the revert
	// PR opened: "reopened", "failed" or "none" (no task). Empty means the
	// incident predates the record.
	TaskReopen string `json:"task_reopen,omitempty"`
	Yielding   bool   `json:"yielding,omitempty"`
}

// revertCloser closes an open pull request without merging it.
type revertCloser interface {
	ClosePull(context.Context, string, int) error
}

// treeReader reads one path's entry from a commit tree. Revert verification
// compares the culprit's pre- and post-images with what the revert restores.
type treeReader interface {
	Entry(context.Context, string, string, string) (github.TreeEntry, error)
}

// statusReader reads the newest commit status a check name has on a sha.
type statusReader interface {
	LatestStatus(context.Context, string, string, string) (github.CI, time.Time, bool, error)
}

// runStatusReader reads the newest commit status a check name has on a sha
// from one workflow run, so another run's status for the same sha is not read.
type runStatusReader interface {
	LatestRunStatus(context.Context, string, string, string, int64) (github.CI, time.Time, bool, error)
}

// openLister lists the open pull requests of a repository.
type openLister interface {
	OpenPulls(context.Context, string, string) ([]github.Pull, error)
}

var (
	_ recoveryLatchGH = (*github.Client)(nil)
	_ revertCloser    = (*github.Client)(nil)
	_ treeReader      = (*github.Client)(nil)
	_ statusReader    = (*github.Client)(nil)
	_ runStatusReader = (*github.Client)(nil)
	_ openLister      = (*github.Client)(nil)
)

func (s *Service) recoveryFile(repo string) string {
	return filepath.Join(s.state(repo), "recovery.json")
}

func (s *Service) loadRecovery(repo string) (recoveryIncident, bool, error) {
	var st recoveryIncident
	found, e := fsutil.ReadJSON(s.recoveryFile(repo), &st)
	return st, found, e
}

func (s *Service) saveRecovery(repo string, st recoveryIncident) error {
	return fsutil.WriteJSON(s.recoveryFile(repo), st)
}

func (s *Service) clearRecoveryState(repo string) error {
	var errs []error
	for _, file := range []string{s.recoveryFile(repo), s.urgentFile(repo)} {
		if e := os.Remove(file); e != nil && !errors.Is(e, os.ErrNotExist) {
			errs = append(errs, e)
		}
	}
	return errors.Join(errs...)
}

// urgentFile names the PRs watch named as the fix for a red main. The review
// queue reads it through ReviewPriority, so the fix is reviewed first through
// the existing priority mechanism.
func (s *Service) urgentFile(repo string) string {
	return filepath.Join(s.state(repo), "recovery-urgent.json")
}

func (s *Service) markUrgent(repo string, pr int) error {
	urgent := map[int]bool{}
	if found, e := fsutil.ReadJSON(s.urgentFile(repo), &urgent); e != nil {
		return e
	} else if !found {
		urgent = map[int]bool{}
	}
	urgent[pr] = true
	return fsutil.WriteJSON(s.urgentFile(repo), urgent)
}

func (s *Service) urgentFix(repo string, pr int) bool {
	urgent := map[int]bool{}
	found, e := fsutil.ReadJSON(s.urgentFile(repo), &urgent)
	return found && e == nil && urgent[pr]
}

// beginRecovery records the incident's first red observation and its recorded
// evidence. The same culprit keeps its red_since and evidence; a different
// culprit starts a new incident. culpritCI is the recorded state of the
// culprit on the bisect checks; known is false when that read was unknown.
func (s *watchStream) beginRecovery(r config.Repo, culprit string, culpritPR int, head, baseline, task, checks string, culpritCI github.CI, known, persist bool) (recoveryIncident, error) {
	st, found, e := s.loadRecovery(r.Name)
	if e != nil {
		return st, e
	}
	save := func(st recoveryIncident) (recoveryIncident, error) {
		if !persist {
			return st, nil
		}
		return st, s.saveRecovery(r.Name, st)
	}
	if found && st.Culprit == culprit {
		st.Head = head
		if st.Checks == "" {
			st.Checks = checks
		}
		if st.Baseline == "" {
			st.Baseline = baseline
		}
		if st.Task == "" {
			st.Task = task
		}
		if st.CulpritPR == 0 {
			st.CulpritPR = culpritPR
		}
		return save(st)
	}
	st = recoveryIncident{
		RedSince: s.now().UTC(), Culprit: culprit, CulpritPR: culpritPR,
		Head: head, Baseline: baseline, Task: task, Checks: checks,
		Runs: map[string][]bool{}, Pending: map[string]time.Time{}, Dispatches: map[string]int{},
	}
	if baseline != "" {
		st.Runs[baseline] = []bool{true}
	}
	switch {
	case known && culpritCI == github.Red:
		st.Runs[culprit] = []bool{false}
	case known && culpritCI == github.Green:
		st.Runs[culprit] = []bool{true}
	}
	return save(st)
}

// recordRecoveryRevert binds the revert PR watch opened to the incident.
func (s *watchStream) recordRecoveryRevert(repo, url string, pr int) error {
	st, found, e := s.loadRecovery(repo)
	if e != nil || !found {
		return e
	}
	st.RevertPR, st.RevertURL = pr, url
	return s.saveRecovery(repo, st)
}

// recordTaskReopen stores the outcome of reopening the culprit's task.
func (s *watchStream) recordTaskReopen(repo, outcome string) error {
	st, found, e := s.loadRecovery(repo)
	if e != nil || !found {
		return e
	}
	st.TaskReopen = outcome
	return s.saveRecovery(repo, st)
}

// pullNumber reads the PR number out of a pull request URL.
func pullNumber(url string) int {
	n, _ := strconv.Atoi(url[strings.LastIndex(url, "/")+1:])
	return n
}

// culpritFromRevertBody reads the culprit commit and PR an automatic revert's
// body names. It is the fallback when the incident state was lost: the body is
// written by RevertWithTrailers as "Reverts <sha> from PR #<n>.".
func culpritFromRevertBody(body string) (string, int) {
	fields := strings.Fields(body)
	if len(fields) < 2 || fields[0] != "Reverts" {
		return "", 0
	}
	culprit := fields[1]
	for i, f := range fields {
		if f == "PR" && i+1 < len(fields) {
			n, _ := strconv.Atoi(strings.TrimPrefix(strings.TrimRight(fields[i+1], "."), "#"))
			return culprit, n
		}
	}
	return culprit, 0
}

// freshRevertIncident rebuilds a missing or mismatched incident for revert PR
// pr the way recovery() does: the window starts now so the row and the notice
// carry a real time, and the incident names this revert so the merged-notice
// retry guard matches it.
func (s *watchStream) freshRevertIncident(pr *github.Pull, head, checks string) recoveryIncident {
	culprit, culpritPR := culpritFromRevertBody(pr.Body)
	return recoveryIncident{
		RedSince: s.now().UTC(), Culprit: culprit, CulpritPR: culpritPR, Head: head,
		RevertPR: pr.Number, RevertURL: pr.HTMLURL, Checks: checks,
		Runs: map[string][]bool{}, Pending: map[string]time.Time{}, Dispatches: map[string]int{},
	}
}

// confirmRecovery advances the failure evidence: each needed commit is re-run
// through the repo's any-ref CI until it has confirmRuns results. It reports
// whether the incident is confirmed and, when it is not, a reason and whether
// that reason needs the desk (a flaky result, a timed-out re-run or a reached
// bound) rather than a quiet wait for the next poll.
func (s *watchStream) confirmRecovery(ctx context.Context, r config.Repo, p policy.Policy, st recoveryIncident, acting, persist bool) (recoveryIncident, bool, string, bool, error) {
	save := func(st recoveryIncident) error {
		if !persist {
			return nil
		}
		return s.saveRecovery(r.Name, st)
	}
	// Evidence read under another check set proves nothing about this one: hold
	// rather than merge a revert for a failure the recorded runs never judged.
	if st.Checks != "" && st.Checks != strings.Join(p.BisectChecks(), ",") {
		return st, false, "the confirmation check set changed; rediagnose", true, nil
	}
	if st.Flaky != "" {
		return st, false, st.Flaky, true, nil
	}
	if st.Confirmed {
		return st, true, "", false, nil
	}
	if st.Baseline == "" {
		return st, false, "confirmation needs a green baseline", true, nil
	}
	reader, ok := s.GH.(statusReader)
	if !ok {
		return st, false, "GitHub client cannot read any-ref statuses", true, nil
	}
	names := p.BisectChecks()
	hold := func(st recoveryIncident, reason string) (recoveryIncident, bool, string, bool, error) {
		return st, false, reason, true, save(st)
	}
	// A result that landed is evidence even when a sibling re-run timed out, so
	// every ready result is collected before a timeout is reported; otherwise a
	// completed mixed result is lost behind the timeout.
	var timedOut []string
	for _, sha := range slices.Sorted(maps.Keys(st.Pending)) {
		at := st.Pending[sha]
		state, ready, e := s.rerunOutcome(ctx, reader, r, sha, names, at, st.PendingRuns[sha])
		if e != nil {
			return st, false, "", false, e
		}
		if !ready {
			if s.now().Sub(at) >= policy.DefaultAnyRefTimeout {
				timedOut = append(timedOut, sha)
			}
			continue
		}
		delete(st.Pending, sha)
		delete(st.PendingRuns, sha)
		st.Runs[sha] = append(st.Runs[sha], state == github.Green)
	}
	for _, v := range st.Runs[st.Baseline] {
		if !v {
			st.Flaky = "the green baseline failed a re-run"
			return hold(st, st.Flaky)
		}
	}
	for _, v := range st.Runs[st.Culprit] {
		if v {
			st.Flaky = "the culprit passed a re-run"
			return hold(st, st.Flaky)
		}
	}
	if len(st.Runs[st.Baseline]) >= confirmRuns && len(st.Runs[st.Culprit]) >= confirmRuns {
		st.Confirmed = true
		return st, true, "", false, save(st)
	}
	if len(timedOut) > 0 {
		for _, sha := range timedOut {
			delete(st.Pending, sha)
			delete(st.PendingRuns, sha)
		}
		return hold(st, "any-ref re-run timed out on "+short7(timedOut[0]))
	}
	for _, sha := range []string{st.Baseline, st.Culprit} {
		if len(st.Runs[sha]) >= confirmRuns {
			continue
		}
		if _, pending := st.Pending[sha]; pending {
			continue
		}
		if st.Dispatches[sha] >= confirmRuns {
			return hold(st, "confirmation bound reached on "+short7(sha))
		}
		if !acting {
			return st, false, "would re-run any-ref CI on " + short7(sha), false, nil
		}
		dispatcher, ok := s.GH.(workflowDispatcher)
		if !ok {
			return hold(st, "GitHub client cannot dispatch workflows")
		}
		if p.AnyRefWorkflow == "" {
			return hold(st, "no any_ref_workflow to confirm the failure")
		}
		if st.Pending == nil {
			st.Pending = map[string]time.Time{}
		}
		if st.Dispatches == nil {
			st.Dispatches = map[string]int{}
		}
		st.Pending[sha] = s.now().UTC()
		st.Dispatches[sha]++
		if e := save(st); e != nil {
			return st, false, "", false, e
		}
		// The re-run repeats the scope the original verdict judged. Narrowing it
		// to the culprit's changed packages would let a dependent package's
		// failure pass unseen and read as a flaky culprit.
		run, e := s.dispatch(ctx, dispatcher, r, p, sha)
		if e != nil {
			if github.DispatchRefused(e) {
				delete(st.Pending, sha)
				return hold(st, "any-ref CI dispatch refused for "+short7(sha)+": "+e.Error())
			}
			return st, false, "", false, e
		}
		if run != 0 {
			if st.PendingRuns == nil {
				st.PendingRuns = map[string]int64{}
			}
			st.PendingRuns[sha] = run
			if e := save(st); e != nil {
				return st, false, "", false, e
			}
		}
	}
	if e := save(st); e != nil {
		return st, false, "", false, e
	}
	return st, false, fmt.Sprintf("confirming the failure: %d/%d at %s, %d/%d at %s",
		len(st.Runs[st.Baseline]), confirmRuns, short7(st.Baseline),
		len(st.Runs[st.Culprit]), confirmRuns, short7(st.Culprit)), false, nil
}

// rerunOutcome reads the any-ref statuses a dispatch posted after at. ready is
// false until every check has a status newer than the dispatch. When GitHub
// named the dispatch's workflow run, only that run's statuses count.
func (s *Service) rerunOutcome(ctx context.Context, reader statusReader, r config.Repo, sha string, names []string, at time.Time, run int64) (github.CI, bool, error) {
	outcome := github.Green
	for _, name := range names {
		var state github.CI
		var seenAt time.Time
		var ok bool
		var e error
		if rr, bound := reader.(runStatusReader); bound && run != 0 {
			state, seenAt, ok, e = rr.LatestRunStatus(ctx, r.Name, sha, name, run)
		} else {
			state, seenAt, ok, e = reader.LatestStatus(ctx, r.Name, sha, name)
		}
		if e != nil {
			return "", false, e
		}
		if !ok || !seenAt.After(at) {
			return "", false, nil
		}
		switch state {
		case github.Green:
		case github.Red:
			outcome = github.Red
		default:
			return "", false, nil
		}
	}
	return outcome, true, nil
}

// fixPR finds the open PR that names this red as its fix through a
// `Fixes-Red-Main: <sha>` line in its body or head commit message. The match
// covers the incident's culprit, its recorded head, and the current red head
// recovery is handling: a held incident keeps its recorded head.
func (s *Service) fixPR(ctx context.Context, r config.Repo, st recoveryIncident, head string) (*github.Pull, error) {
	lister, ok := s.GH.(openLister)
	if !ok {
		return nil, nil
	}
	prs, e := lister.OpenPulls(ctx, r.Name, r.Branch)
	if e != nil {
		return nil, e
	}
	for i := range prs {
		pr := &prs[i]
		if pr.Number == st.RevertPR {
			continue
		}
		if namesFix(pr.Body, st, head) {
			return pr, nil
		}
		c, e := s.GH.Commit(ctx, r.Name, pr.Head.SHA)
		if e != nil {
			continue
		}
		if namesFix(c.Commit.Message, st, head) {
			return pr, nil
		}
	}
	return nil, nil
}

// namesFix reports whether text names the red through a Fixes-Red-Main line.
func namesFix(text string, st recoveryIncident, head string) bool {
	for _, line := range strings.Split(text, "\n") {
		v, ok := strings.CutPrefix(strings.TrimSpace(line), "Fixes-Red-Main:")
		if !ok {
			continue
		}
		v = strings.TrimSpace(v)
		for _, sha := range []string{st.Culprit, st.Head, head} {
			if sha != "" && (v == sha || len(v) >= 7 && strings.HasPrefix(sha, v)) {
				return true
			}
		}
	}
	return false
}

// checkSetChanged reports whether a deploy incident was recorded under a
// different bisect check set than the policy now names. Such an incident is held
// and keeps the head it was last validated at: moving the head past commits
// that were never read under its own set would hide a fix among them.
func (s *watchStream) checkSetChanged(p policy.Policy, st recoveryIncident) bool {
	return s.deploy && st.Checks != "" && st.Checks != strings.Join(p.BisectChecks(), ",")
}

// incidentCurrent reports whether the current red head still belongs to the
// recorded incident. A green commit between them means main was fixed and broke
// again, so that red needs a fresh diagnosis rather than the old culprit's
// revert.
func (s *watchStream) incidentCurrent(ctx context.Context, r config.Repo, p policy.Policy, head string, st recoveryIncident) (bool, error) {
	if head == st.Head {
		return true, nil
	}
	// A recorded deploy incident whose check set differs from the current one
	// stays current: confirmRecovery holds it for rediagnosis. Reading the
	// intervening commits by the new set could otherwise call it fixed and
	// discard its culprit and evidence. Its head is not advanced meanwhile (see
	// checkSetChanged), so the range is examined once the set matches again.
	if s.checkSetChanged(p, st) {
		return true, nil
	}
	current := head
	for i := 0; i < s.Config.WatchLimit; i++ {
		c, e := s.GH.Commit(ctx, r.Name, current)
		if e != nil {
			return false, e
		}
		if len(c.Parents) == 0 {
			return false, nil
		}
		current = c.Parents[0].SHA
		v, e := s.candidateCI(ctx, r.Name, current, p)
		if e != nil {
			if !errors.Is(e, github.ErrAmbiguousCheck) {
				return false, e
			}
			v = github.Pending
		}
		if current == st.Head {
			// A green recorded head whose culprit is that same commit is the
			// incident's own re-run: confirmation must consume it first. Green
			// anywhere else after the head was a fix that no poll saw.
			if v == github.Green && st.Head != st.Culprit {
				return false, nil
			}
			return true, nil
		}
		if v == github.Green {
			return false, nil
		}
	}
	return false, nil
}

// settleMixedHead resolves a head-culprit incident whose aggregate head check
// reads green because a same-sha re-run passed. It records the mixed result and
// tells the design lane once; the caller then takes the healthy path, which
// clears the incident. It reports whether the pass may continue as healthy.
func (s *watchStream) settleMixedHead(ctx context.Context, r config.Repo, p policy.Policy, result watchResult, o Options, inc recoveryIncident) (bool, error) {
	acting := !result.Shadow && !o.DryRun
	st, confirmed, reason, needsDesk, e := s.confirmRecovery(ctx, r, p, inc, acting, acting)
	if e != nil {
		return false, e
	}
	if st.Flaky != "" {
		result.Action = "recovery-confirming"
		result.Reason = reason
		if needsDesk {
			if e = s.reportWatch(ctx, r, result, "recovery:"+st.Culprit+":confirm:"+reason, o); e != nil {
				return false, e
			}
		}
		return true, nil
	}
	if confirmed {
		return true, nil
	}
	// Unconfirmed evidence, including a timeout or another desk hold, keeps the
	// incident: a green read alone must not discard what the re-runs recorded.
	result.Action = "recovery-confirming"
	result.Reason = reason
	if needsDesk {
		return false, s.reportWatch(ctx, r, result, "recovery:"+st.Culprit+":confirm:"+reason, o)
	}
	return false, s.audit(r.Name, auditWatch, result, o.DryRun)
}

// settleConfirmedHead records a confirmed incident's ambiguous read at its
// culprit head once and holds the automatic revert on it. A same-sha re-run
// that passes beside the head's own failed run is a mixed result, and a mixed
// result never justifies reverting the commit the failure was confirmed on; the
// rule the incident was confirmed under already holds on one (confirmRecovery).
//
// The read is not proof of a pass, so no flaky mark is written: Check raises it
// for any same-name check/status conflict on the head, and the statuses it
// folds cannot be attributed to one run (a confirmation run can leave a sibling
// green when another check failed, and an overlapping run can post its own
// statuses; the confirmation's own rerunOutcome reads them the same way). The
// incident therefore keeps its culprit, baseline and confirmation and resumes
// the normal recovery path as soon as the head's checks read decisively again.
func (s *watchStream) settleConfirmedHead(ctx context.Context, r config.Repo, result watchResult, o Options, inc recoveryIncident) error {
	const reason = "the culprit head's checks conflict; the automatic revert is held"
	result.Culprit, result.PR = inc.Culprit, inc.CulpritPR
	result.Action, result.Reason = "recovery-hold", reason
	key := "recovery:" + inc.Culprit + ":ambiguous-head"
	if !result.Shadow && !o.DryRun {
		sent, e := loadSentKeys(filepath.Join(s.state(r.Name), "watch-reported"), 127)
		if e != nil {
			return e
		}
		if !sent.has(key) {
			row := struct {
				Decision  string `json:"decision"`
				Culprit   string `json:"culprit"`
				CulpritPR int    `json:"culprit_pr"`
				Reason    string `json:"reason"`
			}{"hold-conflicting-head", inc.Culprit, inc.CulpritPR, reason}
			if e := s.audit(r.Name, auditRecoveryConflictHead, row, false); e != nil {
				return e
			}
		}
	}
	return s.reportWatch(ctx, r, result, key, o)
}

// recoverHeadCulprit resolves an incident whose culprit is the current head.
// An active latch still owns the revert PR, so it keeps the recovery path.
func (s *watchStream) recoverHeadCulprit(ctx context.Context, r config.Repo, p policy.Policy, head string, checks []string, result watchResult, o Options, inc recoveryIncident) error {
	active, e := s.GH.RecoveryActive(ctx, r.Name)
	if e != nil {
		return e
	}
	if active {
		return s.recovery(ctx, r, p, head, checks, result, o)
	}
	return s.recoverIncident(ctx, r, p, head, checks, result, o, inc)
}

// recoverIncident resolves an open incident from its persisted state before any
// bisect runs. The recorded confirmation is applied as it stands: a re-run that
// changes the CI picture cannot move the incident's culprit or green boundary,
// and a re-run that passes at the culprit is recorded as flaky and told to the
// design lane once instead of blaming a later commit.
func (s *watchStream) recoverIncident(ctx context.Context, r config.Repo, p policy.Policy, head string, checks []string, result watchResult, o Options, st recoveryIncident) error {
	acting := !result.Shadow && !o.DryRun
	result.Culprit, result.PR = st.Culprit, st.CulpritPR
	if st.CulpritPR != 0 {
		result.Candidates = []int{st.CulpritPR}
	}
	// The culprit and the window stay, but the head the fix is named against
	// moves with main, unless the incident is held for a changed check set.
	if st.Head != head && !s.checkSetChanged(p, st) {
		st.Head = head
		if acting {
			if e := s.saveRecovery(r.Name, st); e != nil {
				return e
			}
		}
	}
	st, confirmed, reason, needsDesk, e := s.confirmRecovery(ctx, r, p, st, acting, acting)
	if e != nil {
		return e
	}
	if !confirmed {
		result.Action = "recovery-confirming"
		result.Reason = reason
		if needsDesk {
			return s.reportWatch(ctx, r, result, "recovery:"+st.Culprit+":confirm:"+reason, o)
		}
		return s.audit(r.Name, auditWatch, result, o.DryRun)
	}
	if s.blocked {
		return s.audit(r.Name, auditWatch, result, o.DryRun)
	}
	if st.RevertPR != 0 {
		result.Action = "recovery-hold"
		result.Reason = fmt.Sprintf("revert PR #%d exists without a recovery latch", st.RevertPR)
		return s.reportWatch(ctx, r, result, "recovery:"+strconv.Itoa(st.RevertPR)+":unlatched", o)
	}
	origin, e := s.GH.Pull(ctx, r.Name, st.CulpritPR)
	if e != nil {
		return e
	}
	task := st.Task
	if task == "" {
		task = r.Task
	}
	return s.openRevert(ctx, r, head, checks, st.Culprit, origin, task, result, o)
}

// operatorLatchNotice tells the design lane once per latch episode that the
// latch is left for a person: its revert PR is merged or closed, or none is
// open. A revert PR's episode key names the PR; a latch with no PR is keyed on
// the commit the latch was created at, so each latch episode notifies once.
// Only a red head on the watch checks notifies. A pending or unreadable head
// is not yet a failure to report; watch's own merge lands as a pending head.
// A revert merged into the watched branch notifies only once its merge commit is
// on the red head, so a head read before the merge does not send a notice that
// the merge later makes stale. A revert merged into another branch never reaches
// the red head, so it notifies at once. The notice's event ID names the episode,
// so two episodes on one red head each reach the notifier.
func (s *watchStream) operatorLatchNotice(ctx context.Context, r config.Repo, latch recoveryLatchGH, pr *github.Pull, head string, checks []string, result watchResult, o Options) error {
	ci, e := s.GH.Check(ctx, r.Name, head, checks)
	if e != nil && !errors.Is(e, github.ErrAmbiguousCheck) {
		return e
	}
	if e != nil || ci != github.Red {
		return s.audit(r.Name, auditWatch, result, o.DryRun)
	}
	episode, state := "", ""
	if pr != nil {
		episode = strconv.Itoa(pr.Number)
		state = fmt.Sprintf("revert PR #%d is closed without merging", pr.Number)
		if pr.MergedAt != nil {
			// A merge into another branch never reaches the watched head, so
			// there is no merge commit to wait for: notify at once.
			if pr.Base.Ref == r.Branch {
				if pr.MergeCommitSHA == "" {
					return s.audit(r.Name, auditWatch, result, o.DryRun)
				}
				if head != pr.MergeCommitSHA {
					contains, e := s.GH.Ancestor(ctx, r.Name, pr.MergeCommitSHA, head)
					if e != nil {
						return e
					}
					if !contains {
						return s.audit(r.Name, auditWatch, result, o.DryRun)
					}
				}
			}
			state = fmt.Sprintf("revert PR #%d is merged", pr.Number)
			if pr.Base.Ref != r.Branch {
				state = fmt.Sprintf("revert PR #%d is merged into %s, not %s", pr.Number, pr.Base.Ref, r.Branch)
			}
		}
	} else {
		sha, e := latch.RecoveryLatchSHA(ctx, r.Name)
		if e != nil {
			return e
		}
		if sha == "" {
			// The latch is gone, so there is nothing for a person to clear:
			// audit the pass and store no episode key.
			return s.audit(r.Name, auditWatch, result, o.DryRun)
		}
		episode = "none:" + sha
		state = "no revert PR is open"
	}
	what := "main is still red at " + short7(head)
	if s.deploy {
		what = "the deploy checks are still red at " + short7(head)
	}
	result.Reason = fmt.Sprintf("%s and %s, so the recovery latch is left for a person; inspect recovery, then remove the mergewake-recovery-latch tag and any mergewake/recovery branch", what, state)
	return s.reportWatchEpisode(ctx, r, result, "recovery:"+episode+":operator-required", episode, o)
}

// recovery handles a red main while a recovery latch is active. It resolves the
// revert PR the latch belongs to, waits out the fix window and an open fix PR,
// and merges the exact revert only when every condition holds. A condition that
// forbids an automatic merge holds and tells the design lane once. A latch that
// is not an open revert watch can reason about keeps its old operator hold.
func (s *watchStream) recovery(ctx context.Context, r config.Repo, p policy.Policy, head string, checks []string, result watchResult, o Options) error {
	latch, ok := s.GH.(recoveryLatchGH)
	if !ok {
		result.Action = "operator-required-recovery-latch"
		return s.audit(r.Name, auditWatch, result, o.DryRun)
	}
	pr, e := latch.RecoveryRevert(ctx, r.Name)
	if e != nil {
		return e
	}
	if pr == nil || pr.MergedAt != nil || pr.State != "open" {
		result.Action = "operator-required-recovery-latch"
		return s.operatorLatchNotice(ctx, r, latch, pr, head, checks, result, o)
	}
	acting := !result.Shadow && !o.DryRun
	st, found, e := s.loadRecovery(r.Name)
	if e != nil {
		return e
	}
	if !found || st.RevertPR != pr.Number {
		// The revert exists but watch has no incident for it: a latch a person
		// created, or a lost state file. Start the window now rather than merge
		// a revert whose culprit watch cannot attest.
		st = s.freshRevertIncident(pr, head, strings.Join(p.BisectChecks(), ","))
		if acting {
			if e = s.saveRecovery(r.Name, st); e != nil {
				return e
			}
		}
	}
	// A pending unknown-outcome merge of the revert settles before anything
	// else reads the incident. Content that landed on main is recorded once, on
	// the pass that first sees it. Later red passes hold per head: the revert is
	// never merged again while its PR is open, and a new failure is not
	// diagnosed silently behind the landed revert.
	if acting {
		redNote := "main red at " + short7(head)
		landed, e := s.readLanded(r.Name, pr.Number)
		if e != nil {
			return e
		}
		if landed != nil {
			if e = s.recordMerged(ctx, r, st, pr.Number, head, settlement{Kind: settleLanded, Commit: landed.Commit}, redNote); e != nil {
				return e
			}
			result.Action = "recovery-hold"
			result.Reason = fmt.Sprintf("revert PR #%d content is already on %s as %s and GitHub left the PR open; a person closes it, and automatic recovery is held", pr.Number, r.Branch, short7(landed.Commit))
			return s.reportWatch(ctx, r, result, "recovery:"+strconv.Itoa(pr.Number)+":landed:"+head, o)
		}
		kind, e := s.settlePendingRevert(ctx, r, *pr, st, head, redNote)
		if e != nil {
			return e
		}
		if kind != settleNone {
			result.Action = "recovery-merged"
			result.Reason = fmt.Sprintf("pending merge of revert PR #%d settled", pr.Number)
			return s.audit(r.Name, auditWatch, result, o.DryRun)
		}
	}
	// A green commit between the recorded head and this red means main was
	// fixed and broke again while no poll saw it: the revert belongs to the old
	// failure, so hold rather than merge it.
	if st.Culprit != "" && st.Baseline != "" {
		current, e := s.incidentCurrent(ctx, r, p, head, st)
		if e != nil {
			return e
		}
		if !current {
			result.Action = "recovery-hold"
			result.Reason = "main was green after the incident; rediagnose before reverting"
			return s.reportWatch(ctx, r, result, "recovery:"+strconv.Itoa(pr.Number)+":stale-incident", o)
		}
	}
	// The culprit and the window stay, but the red head moves: a fix PR names
	// the current head, not the one the incident started at, unless the incident
	// is held for a changed check set.
	if st.Head != head && !s.checkSetChanged(p, st) {
		st.Head = head
		if acting {
			if e = s.saveRecovery(r.Name, st); e != nil {
				return e
			}
		}
	}
	if !st.Confirmed {
		var confirmed, needsDesk bool
		var reason string
		var ce error
		st, confirmed, reason, needsDesk, ce = s.confirmRecovery(ctx, r, p, st, acting, acting)
		if ce != nil {
			return ce
		}
		if !confirmed {
			result.Action = "recovery-confirming"
			result.Reason = reason
			if needsDesk {
				return s.reportWatch(ctx, r, result, "recovery:"+strconv.Itoa(pr.Number)+":confirm:"+reason, o)
			}
			return s.audit(r.Name, auditWatch, result, o.DryRun)
		}
	}
	// A fix PR is named and put first in the review queue from the poll that
	// sees it, inside the initial window too: the window is when it is needed.
	fix, e := s.fixPR(ctx, r, st, head)
	if e != nil {
		return e
	}
	if fix != nil && s.now().Sub(st.RedSince) >= 2*fixWindow {
		fix = nil
	}
	// The recorded fix PR number does not prove the urgent mark was written: a
	// failed write is retried until the mark reads back.
	if fix != nil && (st.FixPR != fix.Number || acting && !s.urgentFix(r.Name, fix.Number)) {
		st.FixPR = fix.Number
		if acting {
			if e = s.saveRecovery(r.Name, st); e != nil {
				return e
			}
			if e = s.markUrgent(r.Name, fix.Number); e != nil {
				return e
			}
			fixMarkedUrgent(ctx, r.Name, fix.Number)
		}
		priority := s.ReviewPriority(ctx, r, *fix)
		row := struct {
			PR       int    `json:"pr"`
			Head     string `json:"head"`
			Priority int    `json:"priority"`
			Source   string `json:"priority_source"`
		}{fix.Number, fix.Head.SHA, priority.Value, priority.Source}
		if e = s.audit(r.Name, auditRecoveryFixPR, row, o.DryRun); e != nil {
			return e
		}
	}
	if remaining := fixWindow - s.now().Sub(st.RedSince); remaining > 0 {
		result.Action = "recovery-fix-window"
		result.Reason = "fix window: " + remaining.Round(time.Minute).String() + " remaining"
		return s.audit(r.Name, auditWatch, result, o.DryRun)
	}
	if fix != nil {
		result.Action = "recovery-fix-pr"
		result.Reason = fmt.Sprintf("fix PR #%d is open; the revert waits", fix.Number)
		return s.reportWatch(ctx, r, result, "recovery-fix:"+strconv.Itoa(pr.Number)+":"+strconv.Itoa(fix.Number), o)
	}
	if result.Shadow || o.DryRun {
		result.Action = "would-merge-revert"
		result.Reason = "fix window elapsed and the failure is confirmed"
		return s.audit(r.Name, auditWatch, result, o.DryRun)
	}
	prChecks := checks
	if s.deploy && len(p.RequiredChecks) > 0 {
		prChecks = p.RequiredChecks
	}
	if reason := s.revertMergeBlocker(ctx, r, p, prChecks, s.targetHead(head), *pr, st); reason != "" {
		result.Action = "recovery-hold"
		result.Reason = reason
		return s.reportWatch(ctx, r, result, "recovery:"+strconv.Itoa(pr.Number)+":"+reason, o)
	}
	return s.mergeRevert(ctx, r, head, checks, *pr, st, result, o)
}

// revertMergeBlocker names the first condition that forbids merging the revert,
// or "" when the merge may proceed. It re-reads the evidence a merge depends on.
func (s *watchStream) revertMergeBlocker(ctx context.Context, r config.Repo, p policy.Policy, checks []string, head string, pr github.Pull, st recoveryIncident) string {
	if st.Culprit == "" || st.CulpritPR == 0 || st.Baseline == "" {
		return "recovery state cannot attest the culprit"
	}
	if st.Checks != "" && st.Checks != strings.Join(p.BisectChecks(), ",") {
		return "the confirmation check set changed; rediagnose"
	}
	if !st.Confirmed {
		return "the failure is not confirmed 2/2"
	}
	if pr.Base.Ref != r.Branch {
		return "revert PR targets " + pr.Base.Ref + ", not " + r.Branch
	}
	descends, e := s.GH.Ancestor(ctx, r.Name, st.Culprit, head)
	if e != nil {
		return "ancestry check failed: " + integrations.Detail(e)
	}
	if !descends {
		return "main head is not a descendant of the culprit"
	}
	if pr.Mergeable != nil && !*pr.Mergeable || pr.MergeableState == "dirty" {
		return "revert PR has conflicts"
	}
	ci, e := s.GH.Check(ctx, r.Name, pr.Head.SHA, checks)
	if e != nil {
		return "revert CI check failed: " + integrations.Detail(e)
	}
	if ci != github.Green {
		return "revert PR CI is " + string(ci)
	}
	culprit, e := s.GH.Commit(ctx, r.Name, st.Culprit)
	if e != nil {
		return "culprit commit unreadable: " + integrations.Detail(e)
	}
	if len(culprit.Parents) != 1 {
		return "automatic revert requires a single-parent commit"
	}
	parent, e := s.GH.Commit(ctx, r.Name, culprit.Parents[0].SHA)
	if e != nil {
		return "culprit parent unreadable: " + integrations.Detail(e)
	}
	files, e := s.GH.Files(ctx, r.Name, st.CulpritPR)
	if e != nil {
		return "culprit files unreadable: " + integrations.Detail(e)
	}
	revertFiles, e := s.GH.Files(ctx, r.Name, pr.Number)
	if e != nil {
		return "revert files unreadable: " + integrations.Detail(e)
	}
	if e = s.exactRevert(ctx, r, culprit, parent, pr.Head.SHA, head, files, revertFiles); e != nil {
		return e.Error()
	}
	return ""
}

// exactRevert proves the revert's diff is the reverse of the culprit's: both
// touch exactly the same paths, main still holds the culprit's post-image on
// each, and the revert head holds the culprit parent's pre-image.
func (s *Service) exactRevert(ctx context.Context, r config.Repo, culprit, parent github.Commit, revertHead, head string, culpritFiles, revertFiles []policy.File) error {
	trees, ok := s.GH.(treeReader)
	if !ok {
		return errors.New("GitHub client cannot verify the revert's tree")
	}
	paths := diffPaths(culpritFiles)
	if !samePaths(paths, diffPaths(revertFiles)) {
		return errors.New("revert does not touch exactly the culprit's paths")
	}
	red, e := s.GH.Commit(ctx, r.Name, head)
	if e != nil {
		return errors.New("main head unreadable: " + integrations.Detail(e))
	}
	revert, e := s.GH.Commit(ctx, r.Name, revertHead)
	if e != nil {
		return errors.New("revert head unreadable: " + integrations.Detail(e))
	}
	for _, path := range sortedKeys(paths) {
		pre, e := trees.Entry(ctx, r.Name, parent.Commit.Tree.SHA, path)
		if e != nil {
			return errors.New("culprit parent tree unreadable: " + integrations.Detail(e))
		}
		post, e := trees.Entry(ctx, r.Name, culprit.Commit.Tree.SHA, path)
		if e != nil {
			return errors.New("culprit tree unreadable: " + integrations.Detail(e))
		}
		now, e := trees.Entry(ctx, r.Name, red.Commit.Tree.SHA, path)
		if e != nil {
			return errors.New("main tree unreadable: " + integrations.Detail(e))
		}
		back, e := trees.Entry(ctx, r.Name, revert.Commit.Tree.SHA, path)
		if e != nil {
			return errors.New("revert tree unreadable: " + integrations.Detail(e))
		}
		if !sameTreeEntry(now, post) {
			return fmt.Errorf("main changed %s after the culprit; not an exact revert", path)
		}
		if !sameTreeEntry(back, pre) {
			return fmt.Errorf("revert does not restore %s to its pre-culprit state", path)
		}
	}
	return nil
}

func diffPaths(files []policy.File) map[string]bool {
	paths := map[string]bool{}
	for _, f := range files {
		for _, p := range []string{f.Path, f.Previous} {
			if p != "" {
				paths[p] = true
			}
		}
	}
	return paths
}

func samePaths(a, b map[string]bool) bool {
	if len(a) != len(b) {
		return false
	}
	for p := range a {
		if !b[p] {
			return false
		}
	}
	return true
}

func sameTreeEntry(a, b github.TreeEntry) bool {
	return a.Mode == b.Mode && a.Type == b.Type && a.SHA == b.SHA
}

func sortedKeys(m map[string]bool) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// mergeRevert merges the revert PR at its current head once the evidence has
// not changed, records the outcome and tells the design lane once. The merge
// lock is taken before the fresh reads and held through settle, the checks and
// the PUT, as mergePinned does: a merge by another caller moves main, and the
// checks must read main after it. Reporting and announcing run after the lock
// is released, so a slow hub never blocks another caller's Land or merge.
func (s *watchStream) mergeRevert(ctx context.Context, r config.Repo, head string, checks []string, pr github.Pull, st recoveryIncident, result watchResult, o Options) error {
	// Earlier reads in this pass are memoized, and a same-sha re-run can settle
	// since. The merge turns on the PR, the head and main's CI, so read them
	// fresh rather than from the pass snapshot.
	freshCtx := github.FreshEvidence(ctx)
	// mergeRevert runs only for a live pass (a dry run returns before it), so
	// the lock is always taken.
	unlock, e := s.lockMerges(freshCtx, r.Name)
	if e != nil {
		return e
	}
	fresh, e := s.GH.Pull(freshCtx, r.Name, pr.Number)
	if e != nil {
		unlock()
		return e
	}
	// An unknown-outcome merge of this revert settles first: a merged revert is
	// recorded as merged, and content already on main holds it. The lock is held
	// here, so settle without taking it again.
	settled, e := s.settleMerge(freshCtx, r, fresh, o.DryRun)
	if e != nil {
		unlock()
		return e
	}
	switch settled.Kind {
	case settleMerged:
		result.Action = "recovery-merged"
		unlock()
		return s.recordRevertMerged(ctx, r, st, pr.Number, head, result, o)
	case settleLanded:
		result.Action = "recovery-merged"
		result.Reason = fmt.Sprintf("pending merge of revert PR #%d settled", pr.Number)
		unlock()
		if e := s.recordLanded(ctx, r, st, pr.Number, head, settled.Commit, "main red at "+short7(head)); e != nil {
			return e
		}
		return s.audit(r.Name, auditWatch, result, o.DryRun)
	}
	if fresh.State != "open" || fresh.MergedAt != nil || fresh.Head.SHA != pr.Head.SHA {
		result.Action = "recovery-hold"
		result.Reason = "revert PR changed during recovery"
		unlock()
		return s.reportWatch(ctx, r, result, "recovery:"+strconv.Itoa(pr.Number)+":changed", o)
	}
	main, e := s.GH.Head(freshCtx, r.Name, r.Branch)
	if e != nil {
		unlock()
		return e
	}
	if main != s.targetHead(head) {
		result.Action = "recovery-hold"
		result.Reason = "main changed during recovery"
		unlock()
		return s.reportWatch(ctx, r, result, "recovery:"+strconv.Itoa(pr.Number)+":main-moved", o)
	}
	if s.deploy {
		mainCI, err := s.GH.Check(freshCtx, r.Name, main, s.mainChecks)
		if err != nil || mainCI != github.Green {
			result.Action = "recovery-hold"
			result.Reason = "main CI is not green; deploy recovery waits"
			unlock()
			return s.reportWatch(ctx, r, result, "deploy:main-not-green", o)
		}
	}
	ci, e := s.GH.Check(freshCtx, r.Name, head, checks)
	if e != nil {
		result.Action = "recovery-hold"
		result.Reason = "main CI check failed before the merge: " + integrations.Detail(e)
		unlock()
		return s.reportWatch(ctx, r, result, "recovery:"+strconv.Itoa(pr.Number)+":main-ci-failed", o)
	}
	if ci != github.Red {
		result.Action = "recovery-hold"
		result.Reason = "main CI is " + string(ci) + " on the watch checks; revert held"
		unlock()
		return s.reportWatch(ctx, r, result, "recovery:"+strconv.Itoa(pr.Number)+":main-ci-"+string(ci), o)
	}
	if e = s.mergeOnce(ctx, r, pr.Number, pr.Head.SHA, main, mergeRoleWatch); e != nil {
		unlock()
		return e
	}
	unlock()
	return s.recordRevertMerged(ctx, r, st, pr.Number, head, result, o)
}

// recordRevertMerged audits a revert merged on main and sends its design-lane line.
func (s *watchStream) recordRevertMerged(ctx context.Context, r config.Repo, st recoveryIncident, revertPR int, head string, result watchResult, o Options) error {
	result.Action = "recovery-merged"
	if e := s.audit(r.Name, auditWatch, result, o.DryRun); e != nil {
		return e
	}
	return s.recordMerged(ctx, r, st, revertPR, head, settlement{Kind: settleMerged}, "")
}

// revertMergedRecord is the recovery-merged audit row for a revert on main.
type revertMergedRecord struct {
	Culprit   string    `json:"culprit"`
	CulpritPR int       `json:"culprit_pr"`
	RevertPR  int       `json:"revert_pr"`
	RedSince  time.Time `json:"red_since"`
	Head      string    `json:"head"`
}

func revertMergedRow(st recoveryIncident, revertPR int, head string) revertMergedRecord {
	return revertMergedRecord{Culprit: st.Culprit, CulpritPR: st.CulpritPR, RevertPR: revertPR, RedSince: st.RedSince, Head: head}
}

// revertLanded is the durable record that a revert's squash landed on main
// while GitHub left its PR open. The merge attempt stays pending for as long as
// the PR is open, so later passes read this record instead of settling again.
type revertLanded struct {
	PR     int    `json:"pr"`
	Commit string `json:"commit"`
}

func (s *Service) landedFile(repo string, n int) string {
	return filepath.Join(s.state(repo), fmt.Sprintf("pr-%d-revert-landed.json", n))
}

func (s *Service) readLanded(repo string, n int) (*revertLanded, error) {
	var l revertLanded
	ok, e := fsutil.ReadJSON(s.landedFile(repo, n), &l)
	if e != nil || !ok {
		return nil, e
	}
	return &l, nil
}

func (s *Service) writeLanded(repo string, n int, commit string) error {
	return fsutil.WriteJSON(s.landedFile(repo, n), revertLanded{PR: n, Commit: commit})
}

// settlePendingRevert settles the revert PR's pending unknown-outcome merge,
// if there is one, and records what it settled to. A merged or landed revert is
// never merged, closed as fix-won or reverted again. It returns settleNone when
// nothing settled. The caller audits its own watch row. mainNote says where
// main stands for the notice.
func (s *watchStream) settlePendingRevert(ctx context.Context, r config.Repo, pr github.Pull, st recoveryIncident, head, mainNote string) (settleKind, error) {
	settled, e := s.settleLocked(ctx, r, pr, false, false)
	if e != nil {
		return settleNone, e
	}
	switch settled.Kind {
	case settleMerged:
		return settleMerged, s.recordMerged(ctx, r, st, pr.Number, head, settled, mainNote)
	case settleLanded:
		return settleLanded, s.recordLanded(ctx, r, st, pr.Number, head, settled.Commit, mainNote)
	}
	return settleNone, nil
}

// recordLanded records a landed revert: the durable landing record first, then
// the keyed row and the one notice.
func (s *watchStream) recordLanded(ctx context.Context, r config.Repo, st recoveryIncident, revertPR int, head, commit, mainNote string) error {
	if e := s.writeLanded(r.Name, revertPR, commit); e != nil {
		return e
	}
	return s.recordMerged(ctx, r, st, revertPR, head, settlement{Kind: settleLanded, Commit: commit}, mainNote)
}

// settleLatchRevert runs settlePendingRevert for the revert PR the latch
// belongs to, on a green main, before fixWon could close that PR as no longer
// needed.
func (s *watchStream) settleLatchRevert(ctx context.Context, r config.Repo, head string) (bool, error) {
	latch, ok := s.GH.(recoveryLatchGH)
	if !ok {
		return false, nil
	}
	active, e := s.GH.RecoveryActive(ctx, r.Name)
	if e != nil || !active {
		return false, e
	}
	pr, e := latch.RecoveryRevert(ctx, r.Name)
	if e != nil || pr == nil {
		return false, e
	}
	st, found, e := s.loadRecovery(r.Name)
	if e != nil {
		return false, e
	}
	// A stored incident that names another revert PR is not this revert's
	// incident: rebuild it the way recovery() does, so the row and the notice
	// carry a real time and the retry guard below matches this revert. No task
	// was reopened on this path, so the notice must not claim one.
	// The rebuilt incident is saved before anything reads it, as recovery() does,
	// so a notice retried on a later pass keeps this red_since.
	// With no stored incident there is nothing to match: a pending merge
	// attempt or a landed record for this revert still rebuilds and saves one
	// before any settle or record, for the same real time and retry. With
	// neither, the zero value stays unsaved: a revert merged earlier with
	// nothing pending writes no recovery-merged row and no notice, and the
	// latch-clear path below still owns the record.
	landed, e := s.readLanded(r.Name, pr.Number)
	if e != nil {
		return false, e
	}
	if found && st.RevertPR != pr.Number {
		st = s.freshRevertIncident(pr, head, "")
		st.TaskReopen = "none"
		if e := s.saveRecovery(r.Name, st); e != nil {
			return false, e
		}
	} else if !found {
		var pending *mergeAttempt
		if landed == nil {
			pending, e = s.readMergeAttempt(r.Name, pr.Number)
			if e != nil {
				return false, e
			}
		}
		if landed != nil || pending != nil {
			st = s.freshRevertIncident(pr, head, "")
			st.TaskReopen = "none"
			if e := s.saveRecovery(r.Name, st); e != nil {
				return false, e
			}
			found = true
		}
	}
	if st.Culprit == "" {
		st.Culprit, st.CulpritPR = culpritFromRevertBody(pr.Body)
	}
	greenNote := "main green at " + short7(head)
	if landed != nil {
		if e = s.recordMerged(ctx, r, st, pr.Number, head, settlement{Kind: settleLanded, Commit: landed.Commit}, greenNote); e != nil {
			return true, e
		}
		if pr.State != "open" {
			// A person closed the landed revert as the notice asked: the latch
			// ends here, without a fix-won record for a revert that landed.
			return true, latch.ClearRecovery(ctx, r.Name)
		}
		return true, nil
	}
	kind, e := s.settlePendingRevert(ctx, r, *pr, st, head, greenNote)
	if e != nil {
		return false, e
	}
	if kind != settleNone {
		return true, nil
	}
	// A merged revert whose record failed on an earlier pass is recorded now.
	// Its keyed row and notice make this a no-op once they are written. A
	// rebuilt mismatched or missing incident names this revert, so the guard
	// matches it; with no stored incident and nothing pending the latch-clear
	// path below still owns the record.
	if pr.MergedAt != nil && found && st.RevertPR == pr.Number {
		return true, s.recordMerged(ctx, r, st, pr.Number, head, settlement{Kind: settleMerged}, greenNote)
	}
	return false, nil
}

// recordMerged records a revert whose content is on main, once per revert PR.
// The row and the notice have their own keys: a notice that failed to send is
// retried on a later pass without writing the row a second time.
func (s *watchStream) recordMerged(ctx context.Context, r config.Repo, st recoveryIncident, revertPR int, head string, settled settlement, mainNote string) error {
	sent, e := loadSentKeys(filepath.Join(s.state(r.Name), "watch-reported"), 127)
	if e != nil {
		return e
	}
	rowKey := "recovery-merged-row:" + strconv.Itoa(revertPR)
	if !sent.has(rowKey) {
		if e = s.audit(r.Name, auditRecoveryMerged, revertMergedRow(st, revertPR, head), false); e != nil {
			return e
		}
		if e = sent.add(rowKey); e != nil {
			return e
		}
	}
	if settled.Kind == settleLanded {
		return s.announceLanded(ctx, r, st, revertPR, settled.Commit, mainNote)
	}
	return s.announceRevert(ctx, r, st, revertPR)
}

// announceLanded sends the one design-lane line for a revert whose content is
// on main while GitHub left its PR open. mainNote says where main stands.
func (s *watchStream) announceLanded(ctx context.Context, r config.Repo, st recoveryIncident, revertPR int, commit, mainNote string) error {
	sent, e := loadSentKeys(filepath.Join(s.state(r.Name), "watch-reported"), 127)
	if e != nil {
		return e
	}
	key := "recovery-merged-open:" + st.Culprit + ":" + strconv.Itoa(revertPR)
	if sent.has(key) {
		return nil
	}
	stage := "main"
	if s.deploy {
		stage = "deploy"
	}
	text := fmt.Sprintf("%s %s revert PR #%d content already on %s as %s while %s; GitHub left the PR open, so a person closes it",
		r.Name, stage, revertPR, r.Branch, short7(commit), mainNote)
	reportCtx, cancel := reportContext(ctx)
	defer cancel()
	if e = s.Notifier.Notify(reportCtx, integrations.Event{
		ID:   fmt.Sprintf("mergewake-recovery-merged-open-%s-%d", r.Name, revertPR),
		Text: text,
		Lane: s.ownerLane(r),
		Type: "info",
	}); e != nil {
		return e
	}
	return sent.add(key)
}

// announceRevert sends the one design-lane line for a merged revert.
func (s *watchStream) announceRevert(ctx context.Context, r config.Repo, st recoveryIncident, revertPR int) error {
	sent, e := loadSentKeys(filepath.Join(s.state(r.Name), "watch-reported"), 127)
	if e != nil {
		return e
	}
	key := "recovery-merged:" + st.Culprit + ":" + strconv.Itoa(revertPR)
	if sent.has(key) {
		return nil
	}
	task := st.Task
	if task == "" {
		task = "-"
	}
	window := strconv.Itoa(int(fixWindow/time.Minute)) + "m"
	stage := "main"
	if s.deploy {
		stage = "deploy"
	}
	taskNote := "task " + task + " reopened"
	switch st.TaskReopen {
	case "failed":
		taskNote = "task " + task + " reopen failed"
	case "none":
		taskNote = "no task to reopen"
	}
	text := fmt.Sprintf("%s %s red since %s by PR #%d; reverted by PR #%d after %s; %s",
		r.Name, stage, st.RedSince.UTC().Format(time.RFC3339), st.CulpritPR, revertPR, window, taskNote)
	reportCtx, cancel := reportContext(ctx)
	defer cancel()
	if e = s.Notifier.Notify(reportCtx, integrations.Event{
		ID:   fmt.Sprintf("mergewake-recovery-merged-%s-%d", r.Name, revertPR),
		Text: text,
		Lane: s.ownerLane(r),
		Type: "info",
	}); e != nil {
		return e
	}
	return sent.add(key)
}

// fixWon runs on a green main: a revert PR the latch belongs to that never
// merged is no longer needed. It closes the PR with a comment, clears the latch
// and records the outcome once.
func (s *watchStream) fixWon(ctx context.Context, r config.Repo, head string) error {
	active, e := s.GH.RecoveryActive(ctx, r.Name)
	if e != nil || !active {
		return e
	}
	latch, ok := s.GH.(recoveryLatchGH)
	if !ok {
		return nil
	}
	// Only a PR the latch provably belongs to is closed, and only then is the
	// latch cleared. recovery.json's revert PR number does not prove it: after
	// a replaced latch or a force-pushed recovery branch it names a PR the
	// current latch is not for. Such a latch stays for an operator.
	pr, e := latch.RecoveryRevert(ctx, r.Name)
	if e != nil || pr == nil {
		return e
	}
	if pr.MergedAt != nil || pr.Merged {
		return nil
	}
	sent, e := loadSentKeys(filepath.Join(s.state(r.Name), "watch-reported"), 127)
	if e != nil {
		return e
	}
	// Keys are per revert PR: a later incident's revert must still be closed
	// and recorded. The comment has its own key, so a close that failed after
	// the comment does not post it twice.
	outcome := "recovery-fix-won:" + strconv.Itoa(pr.Number)
	commentKey := outcome + ":comment"
	reportCtx, cancel := reportContext(ctx)
	defer cancel()
	if pr.State == "open" && !sent.has(commentKey) {
		comment := "main is green again at " + head + "; revert not needed"
		if e = s.GH.PostIssueComment(reportCtx, r.Name, pr.Number, comment); e != nil {
			return e
		}
		if e = sent.add(commentKey); e != nil {
			return e
		}
	}
	if pr.State == "open" {
		closer, ok := s.GH.(revertCloser)
		if !ok {
			return nil
		}
		if e = closer.ClosePull(reportCtx, r.Name, pr.Number); e != nil {
			return e
		}
	}
	if !sent.has(outcome) {
		culprit, culpritPR := culpritFromRevertBody(pr.Body)
		row := struct {
			Culprit   string `json:"culprit,omitempty"`
			CulpritPR int    `json:"culprit_pr,omitempty"`
			RevertPR  int    `json:"revert_pr"`
			Head      string `json:"head"`
		}{Culprit: culprit, CulpritPR: culpritPR, RevertPR: pr.Number, Head: head}
		if e = s.audit(r.Name, auditRecoveryFixWon, row, false); e != nil {
			return e
		}
		if e = sent.add(outcome); e != nil {
			return e
		}
	}
	return latch.ClearRecovery(ctx, r.Name)
}
