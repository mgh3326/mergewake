package pipeline

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"github.com/mgh3326/mergewake/internal/prstatus"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/mgh3326/mergewake/internal/config"
	"github.com/mgh3326/mergewake/internal/daemon"
	"github.com/mgh3326/mergewake/internal/fsutil"
	"github.com/mgh3326/mergewake/internal/github"
	"github.com/mgh3326/mergewake/internal/integrations"
)

var laneName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$`)

// NotifyPR acts on the merge-gate verdict for a PR head once it becomes ready
// or blocked: READY once every required check is green, no review thread is
// unresolved, the review -done marker exists, the PR is mergeable and, when
// GitHub requires an up-to-date branch, the base is an ancestor of the head;
// BLOCKED with the closed-vocabulary reasons that hold it. Pending checks do
// nothing. BLOCKED is sent as one lane event; READY is only recorded (its sent
// key, the READY clock ready_too_long counts from, and a pr-notify decision
// marked "record only"), because mergewake merges on its own gate and no lane
// has anything to do with it. Each (PR, head, verdict) is handled once across
// restarts. A failed check's run is part of the verdict, so a check that fails
// again on the same head in a newer run is told again. A READY is never
// repeated: there are no READY reminders. A merged or closed PR is never
// notified here.
//
// A conflict is told by its ESC (EscalateConflict), sent first, drafts
// included; the BLOCKED event carries only the verdict's other reasons and is
// not sent when the conflict is the whole verdict.
//
// The pr role notifies under shadow too — telling a lane is not merging — while
// dry-run only prints the decision and writes no keys or events.
func (s *Service) NotifyPR(ctx context.Context, r config.Repo, n int, o Options) (retErr error) {
	defer func() {
		if retErr != nil {
			retErr = errors.Join(retErr, s.audit(r.Name, auditPRNotifyError, map[string]any{"pr": n, "error": integrations.Detail(retErr)}, o.DryRun))
		}
	}()
	if !s.Config.Daemon.PR.Notify.On() {
		return nil
	}
	ctx = WithAuthorScan(ctx)
	started := s.now()
	ctx, trace := withNotifyTrace(ctx)
	defer func() { trace.logIfSlow(s.Log, r.Name, n, s.now().Sub(started)) }()
	defer daemon.PhasesOf(ctx).Notify()()
	end := notifyStart(ctx, "pull")
	pr, e := s.GH.Pull(ctx, r.Name, n)
	end()
	if e != nil {
		return e
	}
	// The ESC never holds up the verdict: its error is returned with the rest.
	escErr := notifyStep(ctx, "conflict_esc", func() error { return s.EscalateConflict(ctx, r, pr, o) })
	defer func() { retErr = errors.Join(retErr, escErr) }()
	if pr.State != "open" || pr.Base.Ref != r.Branch {
		return nil
	}
	if pr.Draft {
		// A draft is the author's deliberate hold, not a wait to report: no
		// gate and no clock here. The hold is recorded so leaving draft does
		// not count it against the head (overdue.go noteDraftHold).
		if !o.Reporting() {
			return nil
		}
		return s.noteDraftHold(r, pr)
	}
	if o.Reporting() {
		// The pass saw the PR open. Record it before the reads below, which can
		// fail: a draft a later pass sees must not hold time this pass saw open
		// (overdue.go noteOpenPass). The clocks are a side record, so an error
		// is audited and the verdict still goes out.
		if e := s.noteOpenPass(r, pr); e != nil {
			_ = s.audit(r.Name, auditMergeOverdueError, map[string]any{"pr": n, "head": pr.Head.SHA, "error": integrations.Detail(e)}, false)
		}
		if e := notifyStep(ctx, "idle", func() error { return s.notifyPRIdle(ctx, r, pr) }); e != nil {
			if err := s.stallClockError(ctx, r, pr, prIdleCause, e); err != nil {
				return err
			}
		}
	}
	end = notifyStart(ctx, "head")
	baseSHA, e := s.GH.Head(ctx, r.Name, r.Branch)
	end()
	if e != nil {
		return e
	}
	end = notifyStart(ctx, "policy")
	p, e := s.Policy(ctx, r, baseSHA)
	end()
	if e != nil {
		return e
	}
	end = notifyStart(ctx, "gate")
	v, e := s.mergeGateWithOptions(ctx, r, pr, p, baseSHA, o)
	end()
	if e != nil {
		// mergeGate hands back the verdict it had reached. A persisted hold still
		// needs its decision sent when a later gate read fails. Outside findings
		// settled before the failure are audited the same way; recordStatus
		// needs a finished verdict and waits for the next pass.
		if slices.Contains(v.Reasons, "round_hold") {
			notifyStep(ctx, "round_hold", func() error { s.notifyRoundHold(ctx, r, pr, v, o); return nil })
		}
		if !o.DryRun {
			if ae := s.auditOutsideFindings(r, pr, v); ae != nil {
				return errors.Join(e, ae)
			}
		}
		return e
	}
	var baseDropSince time.Time
	if o.Reporting() {
		if unverifiedBaseDrop(v.Reasons) != "" {
			baseDropSince, e = s.baseDropWaitSince(r, pr)
		} else {
			e = s.clearBaseDropWait(r, pr)
		}
		if e != nil {
			return e
		}
	}
	if o.Reporting() {
		if e := notifyStep(ctx, "stalls", func() error { return s.notifyPRStalls(ctx, r, pr, p) }); e != nil {
			if err := s.stallClockError(ctx, r, pr, prCheckRedCause, e); err != nil {
				return err
			}
		}
	}
	if slices.Contains(v.Reasons, "round_hold") {
		notifyStep(ctx, "round_hold", func() error { s.notifyRoundHold(ctx, r, pr, v, o); return nil })
	}
	if !o.DryRun {
		s.recordStatus(r, pr, v, started)
		// Joined in a defer so a later return cannot drop the audit error;
		// it still lands in the pr-notify-error audit below.
		if e := s.auditOutsideFindings(r, pr, v); e != nil {
			defer func() { retErr = errors.Join(retErr, e) }()
		}
	}
	record := struct {
		PR              int      `json:"pr"`
		Head            string   `json:"head"`
		State           string   `json:"state"`
		Reasons         []string `json:"reasons,omitempty"`
		ChecksCancelled []string `json:"checks_cancelled,omitempty"`
		ChecksSkipped   []string `json:"checks_skipped,omitempty"`
		ReviewBlock     string   `json:"review_block,omitempty"`
		BaseBehind      bool     `json:"base_behind,omitempty"`
		Lane            string   `json:"lane,omitempty"`
		Via             string   `json:"via,omitempty"`
		FailedHosts     []string `json:"failed_hosts,omitempty"`
		Sent            bool     `json:"sent"`
		Deduped         bool     `json:"deduped,omitempty"`
		Suppressed      string   `json:"suppressed,omitempty"`
		Error           string   `json:"error,omitempty"`
		BaseDropError   string   `json:"base_drop_error,omitempty"`
	}{PR: n, Head: pr.Head.SHA, State: v.State, Reasons: v.Reasons, ChecksCancelled: v.Review.ChecksCancelled, ChecksSkipped: v.Review.ChecksSkipped, ReviewBlock: v.Review.Block, BaseBehind: v.Review.BaseBehind, BaseDropError: v.BaseDropError}
	if !o.Reporting() {
		return s.audit(r.Name, auditPRNotify, record, o.DryRun)
	}
	s.mergeOverdue(ctx, r, pr, p, v)
	if e := notifyStep(ctx, "age_check", func() error { return s.ageCheckFailures(ctx, r, pr, v.Reasons) }); e != nil {
		return e
	}
	if v.State == prstatus.Pending {
		return s.audit(r.Name, auditPRNotify, record, false)
	}
	summary := pr.Title
	// identity is the summary as it was before the conflict ESC took the
	// conflict out of the BLOCKED text: the sent key and event id still carry
	// the conflict, so a verdict that gains or loses it is a new verdict.
	identity := ""
	conflicted := false
	findingsBlocked := len(v.Holds) > 0 || slices.ContainsFunc(v.Reasons, func(reason string) bool {
		return strings.HasPrefix(reason, "blocking_findings:") || strings.HasPrefix(reason, "triage_unanswered:")
	})
	if v.State == prstatus.Blocked {
		reasons, waiting := splitInternalWaits(v.Reasons, v.Review.Block)
		all := reasons
		// The conflict went out as its ESC; the BLOCKED carries the rest.
		conflicted = slices.Contains(reasons, "conflict")
		reasons = slices.DeleteFunc(slices.Clone(reasons), func(reason string) bool { return reason == "conflict" })
		if waiting {
			if unverifiedBaseDrop(v.Reasons) != "" {
				cause := strings.TrimPrefix(unverifiedBaseDrop(v.Reasons), baseDropUnverifiedPrefix)
				lane, via, sent, e := s.baseDropStalled(ctx, r, pr, cause, v.BaseDropError, baseDropSince)
				if e != nil {
					if !errors.Is(e, errNotifyDelivery) {
						return e
					}
					record.Via, record.Error = "delivery-failed", e.Error()
					return s.audit(r.Name, auditPRNotify, record, false)
				}
				if sent {
					record.Reasons, record.Lane, record.Via, record.Sent = []string{unverifiedBaseDrop(v.Reasons)}, lane, via, true
				}
			}
			if len(reasons) == 0 && !conflicted {
				if unverifiedBaseDrop(v.Reasons) != "" {
					return s.audit(r.Name, auditPRNotify, record, false)
				}
				since, e := s.reviewWaitSince(r, pr)
				if e != nil {
					return e
				}
				// Only mergewake's own queue holds the head: nothing for any
				// session to do until the wait outlasts reviewStallAfter.
				end := notifyStart(ctx, "review_stalled")
				lane, via, sent, e := s.reviewStalled(ctx, r, pr, s.reviewState(r, pr, v), "", since)
				end()
				if e != nil {
					if !errors.Is(e, errNotifyDelivery) {
						return e
					}
					record.Via, record.Error = "delivery-failed", e.Error()
					return s.audit(r.Name, auditPRNotify, record, false)
				}
				if !sent {
					return nil
				}
				record.Reasons, record.Lane, record.Via, record.Sent = []string{"review_stalled"}, lane, via, true
				return s.audit(r.Name, auditPRNotify, record, false)
			}
		}
		if conflicted && len(reasons) == 0 {
			record.Suppressed = "conflict ESC"
			return s.audit(r.Name, auditPRNotify, record, false)
		}
		cancelled := make(map[string]bool, len(v.Review.ChecksCancelled))
		for _, name := range v.Review.ChecksCancelled {
			cancelled["check_cancelled:"+name] = true
		}
		failedRuns, current, e := s.failedRuns(ctx, r, pr, all)
		if e != nil {
			return e
		}
		if !current {
			// A failed check moved on after the gate read it: a rerun started.
			// The next pass judges the head again.
			return nil
		}
		blockedSummary := func(reasons []string) string {
			annotated := make([]string, 0, len(reasons))
			skipped := false
			for _, reason := range reasons {
				if cancelled[reason] {
					reason += " (rerun it)"
				} else if run := failedRuns[reason]; run != "" {
					// Part of the identity too, so each failed run is told once.
					reason += " (" + run + ")"
				} else if strings.HasPrefix(reason, "check_skipped:") {
					reason += " (push a commit or reopen the PR)"
					skipped = true
				}
				annotated = append(annotated, reason)
			}
			out := strings.Join(annotated, "; ")
			if v.Review.Block != "" {
				out = strings.Replace(out, "review_missing", "review_missing ("+v.Review.Block+")", 1)
			}
			if skipped {
				out += " | a push or a reopen starts a new run, rerunning a run whose event said draft skips again"
			}
			return out
		}
		summary, identity = blockedSummary(reasons), blockedSummary(all)
		if text := outsideBlockedText(v.Outside); text != "" {
			findingsBlocked = true
			// The open outside-diff findings are named so the author can
			// answer each; a changed set is a changed verdict.
			summary += " | " + text
			identity += " | " + text
		}
		if detail := baseChangeDropNotice(v, r.Branch); detail != "" {
			summary += " | " + detail
			identity += " | " + detail
		}
	}
	if n := len(v.Review.ChecksSkipped); v.State == prstatus.Ready && n > 0 {
		summary += fmt.Sprintf(" | %d required check(s) skipped: %s", n, strings.Join(v.Review.ChecksSkipped, ", "))
	}
	if n := v.Review.Findings.DismissedBlocking; v.State == prstatus.Ready && n > 0 {
		// A dismissed critical/high no longer holds the gate; the desk still
		// checks the dismissal's evidence before merging.
		summary += fmt.Sprintf(" | %d critical/high dismissed: check the evidence", n)
	}
	// A mixed verdict keeps the route its conflict gave it: the author's.
	designDispute := v.State == prstatus.Blocked && !conflicted && hasOutsideDispute(v.Outside)
	author := v.State == prstatus.Blocked && !designDispute && (conflicted || authorAction(summary))
	var notice func(room int) string
	if v.State == prstatus.Blocked {
		notice = func(room int) string { return holdingNotice(v, pr.Head.SHA, room) }
	}
	if identity == "" {
		identity = summary
	}
	end = notifyStart(ctx, "verdict")
	lane, via, sent, e := s.verdictEvent(ctx, r, pr, v.State, summary, identity, v.Review.BaseBehind, author, designDispute, findingsBlocked, notice)
	end()
	if e != nil {
		if !errors.Is(e, errNotifyDelivery) {
			return e
		}
		// The decision to stop retrying a failing delivery is logged once per
		// (PR, head, verdict): laneEvent dedupes further attempts.
		record.Via, record.Error = "delivery-failed", e.Error()
		return s.audit(r.Name, auditPRNotify, record, false)
	}
	if lane == "" && via == "" {
		// A skip or failure decision for this verdict was already logged.
		return nil
	}
	record.Lane, record.Via, record.Sent, record.Deduped = lane, via, sent, !sent
	if len(authorScanFailures(ctx)) > 0 {
		record.FailedHosts = authorScanFailures(ctx)
	}
	return s.audit(r.Name, auditPRNotify, record, false)
}

// failedRuns gives, for each check_failed reason, the link of the run that
// failed. It reads the evidence the gate has just judged. current is false when
// one of those checks no longer reads failed. A check without a link has no
// entry, and its reason stays bare.
func (s *Service) failedRuns(ctx context.Context, r config.Repo, pr github.Pull, reasons []string) (runs map[string]string, current bool, err error) {
	var names []string
	for _, reason := range reasons {
		if name, ok := strings.CutPrefix(reason, "check_failed:"); ok {
			names = append(names, name)
		}
	}
	if len(names) == 0 {
		return nil, true, nil
	}
	evidence, e := s.GH.CheckEvidence(ctx, r.Name, pr.Head.SHA, names)
	if e != nil {
		return nil, false, e
	}
	runs = make(map[string]string, len(names))
	for _, ev := range evidence {
		if ev.State != github.Red {
			return nil, false, nil
		}
		if ev.URL != "" {
			runs["check_failed:"+ev.Name] = ev.URL
		}
	}
	return runs, true, nil
}

func baseChangeDropNotice(v gateVerdict, branches ...string) string {
	branch := "main"
	if len(branches) > 0 {
		branch = branches[0]
	}
	if branch == "" {
		branch = "main"
	}
	if len(v.BaseChangesDropped) > 0 {
		shown := v.BaseChangesDropped
		extra := len(shown) - 5
		if extra > 0 {
			shown = shown[:5]
		}
		detail := "dropped base commit(s): " + strings.Join(shown, ", ")
		if extra > 0 {
			detail += fmt.Sprintf(" and %d more", extra)
		}
		return detail + "; an edit of a base line made in a merge resolution counts as a drop: make the intentional edit in a regular commit after the merge; ask the desk to rebuild the faulty merge from origin/" + branch + " while preserving PR changes after review"
	}
	return ""
}

// errNotifyDelivery marks a lane event the notifier refused. The first
// failure is logged with the captured stderr and recorded so the loop does
// not retry — and re-log — the same verdict every pass.
var errNotifyDelivery = errors.New("notify delivery failed")

// laneEvent resolves the owning lane and emits one deduped lane event for the
// verdict: BLOCKED is sent, MERGED goes once to the PR's design lane (see
// mergedEvent), and READY is only recorded (below). The sent key covers the state, PR, head
// and summary so a changed reason set re-notifies while an identical verdict
// stays quiet. A PR with no owning lane routes to the configured fallback
// lane; a delivery the notifier fails is retried once on that lane, then
// parked with one logged decision per (PR, head, verdict) instead of failing
// every loop. An empty via means a decision was already logged and the
// caller stays silent.
//
// READY is never sent: mergewake merges on its own gate, so no lane has
// anything to do with it. It is recorded instead (see recordOnlyEvent), which
// keeps the sent key and the READY clock.
func (s *Service) laneEvent(ctx context.Context, r config.Repo, pr github.Pull, state, summary string) (string, string, bool, error) {
	return s.verdictEvent(ctx, r, pr, state, summary, summary, false, state == "blocked" && authorAction(summary), false, false, nil)
}

// verdictEvent is laneEvent for a verdict whose gate result is known: a
// recorded READY carries baseBehind into its decision row. author routes a
// BLOCKED the author acts on through findingsRoute; NotifyPR decides it on
// the whole reason set, which may hold a conflict the summary leaves to the
// ESC. identity stands for summary in a BLOCKED's sent key and event id:
// the reason set with the conflict the text leaves out.
// notice, when set, renders the BLOCKED notice into the text with the room the
// rest of the text leaves under findingsLaneText.
func (s *Service) verdictEvent(ctx context.Context, r config.Repo, pr github.Pull, state, summary, identity string, baseBehind, author, designDispute, findingsBlocked bool, notice func(room int) string) (string, string, bool, error) {
	if state == "merged" {
		return s.queueMerged(ctx, r, pr, summary)
	}
	var lane, via string
	var resolvedAuthor bool
	var e error
	switch {
	case state == "ready" || state == "merged":
		// Recorded or sent below, once the sent key is known; each resolves its own lane.
	case state == "blocked" && designDispute:
		end := notifyStart(ctx, "merged_lane")
		lane, via, e = s.mergedLane(ctx, r, pr)
		end()
		if e != nil {
			return "", "", false, e
		}
		if lane != "" && via == "notify-lane trailer" {
			routeEnd := notifyStart(ctx, "findings_route")
			route, routeErr := s.findingsRoute(ctx, r, pr)
			routeEnd()
			if routeErr != nil {
				return "", "", false, routeErr
			}
			// Only a route that resolved an author shows the trailer names it: with
			// none, the route falls back to the same trailer, so equality proves nothing.
			if route.resolvedAuthor && route.lane == lane {
				lane, via = s.ownerLane(r), "outside-finding dispute; author destination sent to owner"
			}
		}
		if lane == "" {
			lane, via = s.ownerLane(r), "outside-finding dispute"
		} else {
			via = "outside-finding dispute via " + via
		}
	case state == "blocked" && author:
		end := notifyStart(ctx, "findings_route")
		route, err := s.findingsRoute(ctx, r, pr)
		end()
		if err != nil {
			return "", "", false, err
		}
		lane, via, resolvedAuthor = route.lane, route.via, route.resolvedAuthor
	default:
		end := notifyStart(ctx, "lane")
		lane, via, e = s.notifyLane(ctx, r, pr)
		end()
	}
	if e != nil {
		return "", "", false, e
	}
	if state == "blocked" && findingsBlocked {
		st, err := s.readRoundRuleState(r.Name, pr.Number)
		if err != nil {
			return "", "", false, err
		}
		ownerDestination := s.knownOwnerDestination(r, lane)
		holding := st.ladderHoldActive(s.now())
		if !ownerDestination && holding && !designDispute {
			// Leave both keys untouched so release can notify the current author.
			return "", "", false, nil
		}
		if ownerDestination && st.ladderHoldStarted() && (!resolvedAuthor || holding) {
			// Keep the author verdict owed if release precedes the binding.
			identity += " | ladder owner " + lane
		}
	}
	textFor := func(l, v string) string {
		shown := l
		if shown == "" {
			shown = "-"
		}
		head := fmt.Sprintf("[mergewake] %s %s#%d head=%s | %s",
			strings.ToUpper(state), r.Name, pr.Number, short7(pr.Head.SHA), summary)
		tail := fmt.Sprintf(" | lane=%s via %s", shown, v)
		if notice != nil {
			// The notice gets the room the rest of this lane's text leaves under
			// findingsLaneText; " | " is its separator.
			if n := notice(findingsLaneText - len(head) - len(tail) - len(" | ")); n != "" {
				head += " | " + n
			}
		}
		return head + tail
	}
	sent, e := loadSentKeys(filepath.Join(s.state(r.Name), "pr-notify-sent"), 255)
	if e != nil {
		return "", "", false, e
	}
	// The verdict key dedupes per (PR, head, verdict): a BLOCKED reason set is
	// part of the verdict, while a retitled READY is the same verdict.
	// readyClocksFile holds each READY under this key; the overdue notice
	// counts ready_too_long from it.
	key := verdictKey(state, pr.Number, pr.Head.SHA)
	if state == "blocked" {
		key += " " + identity
	}
	if sent.has(key) {
		return lane, via, false, nil
	}
	if state == "ready" {
		return s.recordOnlyEvent(ctx, r, pr, state, summary, key, baseBehind, sent)
	}
	if sent.has("decided " + key) {
		return "", "", false, nil
	}
	reportCtx, cancel := reportContext(ctx)
	defer cancel()
	// A changed BLOCKED reason set is a new verdict under the same head: fold
	// the summary into the event ID so a notifier deduping on ID cannot drop it
	// while the sent key records delivery.
	id := fmt.Sprintf("mergewake-%s-%s-%d-%s", state, r.Name, pr.Number, pr.Head.SHA)
	if state == "blocked" {
		sum := sha256.Sum256([]byte(identity))
		id += "-" + hex.EncodeToString(sum[:4])
	}
	end := notifyStart(ctx, "emit")
	e = s.Notifier.Notify(reportCtx, integrations.Event{
		ID:   id,
		Text: textFor(lane, via),
		Lane: lane,
		Type: verdictType(state, via),
	})
	end()
	if e != nil {
		fallback := s.Config.Notifier.FallbackLane
		// An author-action BLOCKED never falls back to the desk: it is parked
		// with the decided key.
		if fallback != "" && fallback != lane && !(state == "blocked" && author) {
			// The resolved lane may not exist on this host; the fallback lane
			// gets one try under a distinct ID before the verdict is parked.
			if fb := s.Notifier.Notify(reportCtx, integrations.Event{
				ID:   id + "-fallback",
				Text: textFor(fallback, via+"+fallback"),
				Lane: fallback,
				Type: verdictType(state, via),
			}); fb == nil {
				if ae := sent.add(key); ae != nil {
					return "", "", false, ae
				}
				return fallback, via + "+fallback", true, nil
			}
		}
		if ae := sent.add("decided " + key); ae != nil {
			return "", "", false, errors.Join(e, ae)
		}
		return "", "", false, fmt.Errorf("%w: %s", errNotifyDelivery, integrations.Detail(e))
	}
	if e = sent.add(key); e != nil {
		return "", "", false, e
	}
	return lane, via, true, nil
}

// verdictKey is the sent and READY-clock key of one (PR, head, verdict).
func verdictKey(state string, n int, head string) string {
	return fmt.Sprintf("%s %d %s", state, n, head)
}

// workerLane resolves the PR author's worker lane: the job hk bound to its
// task, taken over by a live author pane when there is one, else the author
// pane's job, else for a finished author the lane the PR names explicitly
// (see findingsRoute and explicitLane). Empty when none gives a lane. A read
// error retries rather than reroutes.
func (s *Service) workerLane(ctx context.Context, r config.Repo, pr github.Pull) (string, string, error) {
	task, e := s.prTask(ctx, r, pr)
	if e != nil {
		return "", "", e
	}
	al, e := s.boundAuthorLane(ctx, r, pr, task)
	if e != nil {
		return "", "", e
	}
	if al.lane != "" {
		return al.lane, al.via, nil
	}
	pane, ok, e := s.routePane(ctx, r, pr)
	if e != nil {
		return "", "", e
	}
	if ok {
		return pane.lane, pane.via, nil
	}
	if al.finished != "" {
		return s.explicitLane(ctx, r, pr, task, s.deskLane())
	}
	return "", "", nil
}

// recordOnlyEvent records a READY without sending it. The decision
// is recorded as if it had been sent — the sent key so it is not retried every
// pass, and the READY clock so ready_too_long still counts from the verdict —
// with one logged pr-notify row naming the author worker lane the event would
// have gone to, if any. The empty lane tells the caller the decision was
// already logged.
func (s *Service) recordOnlyEvent(ctx context.Context, r config.Repo, pr github.Pull, state, summary, key string, baseBehind bool, sent *sentKeys) (string, string, bool, error) {
	workerLane, workerVia, e := s.workerLane(ctx, r, pr)
	if e != nil {
		return "", "", false, e
	}
	if e = sent.add(key); e != nil {
		return "", "", false, e
	}
	if state == "ready" {
		if e = s.startReadyClock(r, key, workerLane); e != nil {
			return "", "", false, e
		}
	}
	record := struct {
		PR          int      `json:"pr"`
		Head        string   `json:"head"`
		State       string   `json:"state"`
		Summary     string   `json:"summary,omitempty"`
		BaseBehind  bool     `json:"base_behind,omitempty"`
		Lane        string   `json:"lane,omitempty"`
		Via         string   `json:"via,omitempty"`
		FailedHosts []string `json:"failed_hosts,omitempty"`
		Sent        bool     `json:"sent"`
		Suppressed  string   `json:"suppressed"`
	}{PR: pr.Number, Head: pr.Head.SHA, State: state, Summary: summary, BaseBehind: baseBehind, Lane: workerLane, Via: workerVia, FailedHosts: authorScanFailures(ctx), Suppressed: "record only"}
	if e = s.audit(r.Name, auditPRNotify, record, false); e != nil {
		return "", "", false, e
	}
	return "", "", false, nil
}

// mergedRecord is the pr-notify row of one MERGED decision.
type mergedRecord struct {
	PR         int    `json:"pr"`
	Head       string `json:"head"`
	State      string `json:"state"`
	Summary    string `json:"summary,omitempty"`
	Lane       string `json:"lane,omitempty"`
	Via        string `json:"via,omitempty"`
	Sent       bool   `json:"sent"`
	Suppressed string `json:"suppressed,omitempty"`
}

// mergedEvent sends one MERGED per (PR, head) to its design lane and keeps the
// pending record until both delivery (or suppression) and audit are durable.
func (s *Service) mergedEvent(ctx context.Context, r config.Repo, pr github.Pull, summary string, sent *sentKeys, alreadySent bool) (string, string, bool, error) {
	lane, via, e := s.mergedLane(ctx, r, pr)
	if e != nil {
		return "", "", false, e
	}
	record := mergedRecord{PR: pr.Number, Head: pr.Head.SHA, State: "merged", Summary: summary}
	if lane == "" {
		record.Suppressed = "no design lane"
	} else if !alreadySent {
		merge := ""
		if pr.MergeCommitSHA != "" {
			merge = " merge=" + short7(pr.MergeCommitSHA)
		}
		text := fmt.Sprintf("[mergewake] MERGED %s#%d head=%s%s | %s | lane=%s via %s", r.Name, pr.Number, short7(pr.Head.SHA), merge, summary, lane, via)
		reportCtx, cancel := reportContext(ctx)
		defer cancel()
		if e = s.Notifier.Notify(reportCtx, integrations.Event{ID: fmt.Sprintf("mergewake-merged-%s-%d-%s", r.Name, pr.Number, pr.Head.SHA), Text: clip(text, findingsLaneText), Lane: lane, Type: verdictType("merged", via)}); e != nil {
			return "", "", false, fmt.Errorf("%w: %s", errNotifyDelivery, integrations.Detail(e))
		}
	}
	if lane != "" {
		record.Lane, record.Via, record.Sent = lane, via, true
	}
	return lane, via, lane != "", nil
}

func (s *Service) queueMerged(ctx context.Context, r config.Repo, pr github.Pull, summary string) (string, string, bool, error) {
	key := verdictKey("merged", pr.Number, pr.Head.SHA)
	sent, e := loadSentKeys(filepath.Join(s.state(r.Name), "pr-notify-sent"), 255)
	if e != nil {
		return "", "", false, e
	}
	if sent.has(key) {
		return "", "", false, nil
	}
	pending, e := loadMergedPending(s.state(r.Name))
	if e != nil {
		return "", "", false, e
	}
	entry := mergedPending{PR: pr.Number, Head: pr.Head.SHA, MergedAt: mergedAtFor(pr, s.now()), Summary: summary, Body: pr.Body, MergeCommitSHA: pr.MergeCommitSHA}
	if e = pending.put(entry); e != nil {
		return "", "", false, e
	}
	for _, stored := range pending.entries() {
		if stored.key() == key {
			return s.retryMerged(ctx, r, stored, stored.Notified)
		}
	}
	return "", "", false, errors.New("MERGED pending entry disappeared after write")
}

// mergedAtFor is the PR's merge time when it names one that is not after now,
// else now: the 24-hour retry window of a new pending entry runs from it.
func mergedAtFor(pr github.Pull, now time.Time) time.Time {
	if pr.MergedAt != nil {
		if at, e := time.Parse(time.RFC3339, *pr.MergedAt); e == nil && !at.After(now) {
			return at.UTC()
		}
	}
	return now.UTC()
}

// RetryMergedPending retries every durable MERGED candidate once per repo pass.
func (s *Service) RetryMergedPending(ctx context.Context, r config.Repo) error {
	if !s.Config.Daemon.PR.Notify.On() {
		return nil
	}
	pending, e := loadMergedPending(s.state(r.Name))
	if e != nil {
		return e
	}
	entries := pending.entries()
	var errs []error
	for _, entry := range entries {
		if _, _, _, e = s.retryMerged(ctx, r, entry, entry.Notified); e != nil {
			errs = append(errs, fmt.Errorf("PR %d head %s: %w", entry.PR, entry.Head, e))
		}
	}
	return errors.Join(errs...)
}

func (s *Service) retryMerged(ctx context.Context, r config.Repo, entry mergedPending, alreadySent bool) (string, string, bool, error) {
	pending, e := loadMergedPending(s.state(r.Name))
	if e != nil {
		return "", "", false, e
	}
	sent, e := loadSentKeys(filepath.Join(s.state(r.Name), "pr-notify-sent"), 255)
	if e != nil {
		return "", "", false, e
	}
	key := verdictKey("merged", entry.PR, entry.Head)
	if sent.has(key) {
		return "", "", false, pending.remove(entry.key())
	}
	// A delivered notice is never recorded as given up; it finishes as sent below.
	if !entry.Notified && s.now().Sub(entry.MergedAt) > 24*time.Hour {
		record := mergedRecord{PR: entry.PR, Head: entry.Head, State: "merged", Summary: entry.Summary, Sent: false, Suppressed: "gave up after 24 hours"}
		if e = s.audit(r.Name, auditPRNotify, record, false); e != nil {
			return "", "", false, e
		}
		if e = sent.add(key); e != nil {
			return "", "", false, e
		}
		return "", "", false, pending.remove(entry.key())
	}
	pr := github.Pull{Number: entry.PR, Head: github.Ref{SHA: entry.Head}, Title: entry.Summary, Base: github.Ref{Ref: r.Branch}}
	// Land/evaluation call sites may supply refreshed PR details through the pending record.
	pr.Body, pr.MergeCommitSHA = entry.Body, entry.MergeCommitSHA
	lane, via, delivered := entry.Lane, entry.Via, entry.Notified
	if !entry.Resolved {
		lane, via, delivered, e = s.mergedEvent(ctx, r, pr, entry.Summary, sent, alreadySent || entry.Notified)
		if e != nil {
			_ = pending.put(entry)
			return "", "", false, e
		}
		entry.Resolved, entry.Lane, entry.Via = true, lane, via
		if lane == "" {
			entry.Suppressed = "no design lane"
		}
	}
	if delivered {
		entry.Notified = true
	}
	if e = pending.put(entry); e != nil {
		return lane, via, delivered, e
	}
	record := mergedRecord{PR: entry.PR, Head: entry.Head, State: "merged", Summary: entry.Summary, Lane: lane, Via: via, Sent: delivered, Suppressed: entry.Suppressed}
	if record.Suppressed == "" && lane == "" {
		record.Suppressed = "no design lane"
	}
	if e = s.audit(r.Name, auditPRNotify, record, false); e != nil {
		return lane, via, delivered, e
	}
	if e = sent.add(key); e != nil {
		return lane, via, delivered, e
	}
	return lane, via, delivered, pending.remove(entry.key())
}

// ObserveMergedCandidate queues a recently merged PR read by the evaluator.
func (s *Service) ObserveMergedCandidate(ctx context.Context, r config.Repo, pr github.Pull) error {
	if !s.Config.Daemon.PR.Notify.On() || !pr.Merged || pr.Base.Ref != r.Branch || pr.MergedAt == nil {
		return nil
	}
	at, err := time.Parse(time.RFC3339, *pr.MergedAt)
	if err != nil || s.now().Sub(at) > 24*time.Hour || at.After(s.now()) {
		return nil
	}
	if pr.Head.SHA == "" {
		return errors.New("merged PR has no head SHA")
	}
	_, _, _, err = s.queueMerged(ctx, r, pr, pr.Title)
	return err
}

// RetryMergedCandidate adds the known gated head and attempts its MERGED.
func (s *Service) RetryMergedCandidate(ctx context.Context, r config.Repo, pr github.Pull, summary string) error {
	if !s.Config.Daemon.PR.Notify.On() {
		return nil
	}
	_, _, _, err := s.queueMerged(ctx, r, pr, summary)
	return err
}

// mergedLane is the design lane a MERGED goes to: a valid Mergewake-Notify-Lane
// trailer (the PR body, then the head commit), else the repo's valid lane. Empty
// when neither names one.
func (s *Service) mergedLane(ctx context.Context, r config.Repo, pr github.Pull) (string, string, error) {
	notify, e := s.prTrailer(ctx, r, pr, "Mergewake-Notify-Lane", func(v string) bool { return laneName.MatchString(v) })
	if e != nil {
		return "", "", e
	}
	if laneName.MatchString(notify) {
		return notify, "notify-lane trailer", nil
	}
	if laneName.MatchString(r.Lane) {
		return r.Lane, "repo lane", nil
	}
	return "", "", nil
}

// eventType is the panewire notification type a verdict is declared with, so
// a BLOCKED stays unread on the receiving lane until it is acked. READY is
// recorded rather than sent, so its type is only named here.
func eventType(state string) string {
	switch state {
	case "ready", "blocked", "merged":
		return state
	}
	return ""
}

// readyClock is when a READY verdict was recorded, the worker lane it would
// have gone to, and a reminder count that no longer advances: no READY
// reminder is sent.
type readyClock struct {
	Lane    string    `json:"lane"`
	First   time.Time `json:"first"`
	Last    time.Time `json:"last"`
	Repeats int       `json:"repeats"`
}

func (s *Service) readyClocksFile(repo string) string {
	return filepath.Join(s.state(repo), "pr-ready-renotify.json")
}

func (s *Service) loadReadyClocks(repo string) (map[string]readyClock, error) {
	clocks := map[string]readyClock{}
	if found, e := fsutil.ReadJSON(s.readyClocksFile(repo), &clocks); found && e != nil {
		return nil, fmt.Errorf("%s: %w", s.readyClocksFile(repo), e)
	} else if e != nil {
		return nil, e
	}
	return clocks, nil
}

// saveReadyClocks keeps the clocks touched in the last week.
func (s *Service) saveReadyClocks(repo string, clocks map[string]readyClock) error {
	cutoff := s.now().Add(-7 * 24 * time.Hour)
	for k, c := range clocks {
		if c.Last.Before(cutoff) {
			delete(clocks, k)
		}
	}
	return fsutil.WriteJSON(s.readyClocksFile(repo), clocks)
}

// startReadyClock records the first READY for key; nothing is sent.
//
// It rereads the file under its lock, so a clock another PR's pass of the
// repository recorded since is kept, not overwritten.
func (s *Service) startReadyClock(r config.Repo, key, lane string) error {
	defer lockPath(s.readyClocksFile(r.Name))()
	clocks, e := s.loadReadyClocks(r.Name)
	if e != nil {
		return e
	}
	now := s.now().UTC()
	clocks[key] = readyClock{Lane: lane, First: now, Last: now}
	return s.saveReadyClocks(r.Name, clocks)
}

// notifyRoundHold sends the round-hold decision for a verdict that holds the
// PR. A feedback read failure is logged and a refused notify is audited; either
// way the event stays unsent for a later pass.
func (s *Service) notifyRoundHold(ctx context.Context, r config.Repo, pr github.Pull, v gateVerdict, o Options) {
	fb, fbErr := s.GH.ReviewFeedback(ctx, r.Name, pr.Number)
	if fbErr != nil {
		if s.Log != nil {
			s.Log.Warn("round-hold review feedback failed", "pr", pr.Number, "error", fbErr)
		}
		return
	}
	if err := s.sendRound5Decision(ctx, r, pr, fb, v.Review.Rounds, o); err != nil {
		s.roundHoldNotifyFailed(r, pr, v.Review.Rounds, err, o)
	}
}

// notifyLane resolves the destination lane without guessing: the PR's author
// pane when its task names no bound job (see authorPane), the handoffkeep
// task's lane via a Mergewake-Task trailer (PR body, then head commit message),
// an explicit Mergewake-Notify-Lane trailer in the same order, then the
// configured notifier lane. The returned rule names the choosing source and is
// recorded in the event text; a sink read error retries rather than reroutes.
func (s *Service) notifyLane(ctx context.Context, r config.Repo, pr github.Pull) (string, string, error) {
	end := notifyStart(ctx, "task")
	task, e := s.prTask(ctx, r, pr)
	end()
	if e != nil {
		return "", "", e
	}
	// A task with a bound job keeps the rules below; the author pane stands in
	// only where the task names no job, as for FINDINGS.
	if len(s.Config.Hosts) > 0 {
		end = notifyStart(ctx, "bound_job")
		bound, _, e := s.boundJobLane(ctx, task)
		end()
		if e != nil {
			return "", "", e
		}
		if bound == "" {
			end = notifyStart(ctx, "author_scan")
			pane, ok, e := s.routePane(ctx, r, pr)
			end()
			if e != nil {
				return "", "", e
			}
			if ok {
				return pane.lane, pane.via, nil
			}
		}
	}
	if task != "" {
		if l, ok := s.Sink.(interface {
			Lane(context.Context, string) (string, error)
		}); ok {
			end = notifyStart(ctx, "task_lane")
			lane, e := l.Lane(ctx, task)
			end()
			if e != nil {
				return "", "", e
			}
			if laneName.MatchString(lane) {
				return lane, "task " + task, nil
			}
		}
	}
	end = notifyStart(ctx, "trailer")
	notify, e := s.prTrailer(ctx, r, pr, "Mergewake-Notify-Lane", nil)
	end()
	if e != nil {
		return "", "", e
	}
	if laneName.MatchString(notify) {
		return notify, "notify-lane trailer", nil
	}
	if laneName.MatchString(r.Lane) {
		return r.Lane, "repo lane", nil
	}
	fallback := s.Config.Notifier.FallbackLane
	if fallback == "" {
		fallback = s.Config.Notifier.Lane
	}
	if fallback != "" {
		return fallback, "fallback", nil
	}
	return "", "no-lane", nil
}

// authorAction reports whether summary holds a reason the PR's author fixes:
// a conflict, findings, a failed, cancelled, skipped or absent check, or a review blocked on a
// detail only the author can add (NotifyPR renders it "review_missing (detail)").
func authorAction(summary string) bool {
	for _, reason := range strings.Split(summary, "; ") {
		if strings.HasPrefix(reason, baseDropUnverifiedPrefix) {
			continue
		}
		if reason == "conflict" || strings.HasPrefix(reason, "review_missing (") {
			return true
		}
		for _, prefix := range []string{"blocking_findings:", "fix_unverifiable:", "finding_outside_diff:", "triage_unanswered:", "check_failed:", "check_cancelled:", "check_skipped:", "check_absent:", "base_change_dropped:"} {
			if strings.HasPrefix(reason, prefix) {
				return true
			}
		}
	}
	return false
}

// holdLimit bounds the threads the BLOCKED notice lists. holdReserve is the room
// kept for the list header and the "; and N more" marker.
const (
	holdLimit   = 10
	holdReserve = 48
)

// holdingNotice renders the threads holding head for the BLOCKED notice in at
// most room bytes: the threads that fit, how a block-class thread clears, and
// whether the head's latest review pass is clean. It returns "" when room
// cannot hold the fixed text, so the event is sent without the list rather
// than refused by panewire. It only adds text: reasons, the
// identity and the sent key stay as they were.
func holdingNotice(v gateVerdict, head string, room int) string {
	if len(v.Holds) == 0 {
		return ""
	}
	tail := " | a block-class thread clears when it is resolved, or with a reply of Fixed in <sha> or Dismiss: <evidence>"
	if v.PassClean {
		tail += fmt.Sprintf(" | latest review pass on %s posted no holding finding; the threads above hold from earlier passes", head[:7])
	}
	budget := room - len(tail) - holdReserve
	if budget < 0 {
		return ""
	}
	var items []string
	used := 0
	for _, h := range v.Holds {
		if len(items) == holdLimit {
			break
		}
		sev := h.Severity
		if sev == "" {
			sev = "unrated"
		}
		item := fmt.Sprintf("%d) %s %s %s %s", len(items)+1, h.Ref, h.Author, sev, h.Location)
		if h.ReplyBy != "" {
			item += fmt.Sprintf(", latest reply by %s: %q (reply not accepted)", h.ReplyBy, replyLine(h.ReplyBody))
		} else {
			item += ", no reply"
		}
		// A thread whose posted head left the PR carries its note with its
		// entry, so the budget counts both and the list stays bounded.
		if h.Gone {
			item += " | " + unverifiableNote(h)
		}
		add := len(item)
		if len(items) > 0 {
			add += len("; ")
		}
		if used+add > budget {
			break
		}
		items = append(items, item)
		used += add
	}
	more := ""
	if rest := len(v.Holds) - len(items); rest > 0 {
		more = fmt.Sprintf("; and %d more", rest)
	}
	return fmt.Sprintf("holding threads (%d): %s%s", len(v.Holds), strings.Join(items, "; "), more) + tail
}

// unverifiableNote names a holding thread whose posted head left the PR: a
// fixed line cannot be checked against that head, so the author dismisses it.
func unverifiableNote(h holdingThread) string {
	ref := h.Ref
	if h.Discussion != "" {
		ref = "r" + h.Discussion
	}
	sha := h.Posted
	if len(sha) > 7 {
		sha = sha[:7]
	}
	return fmt.Sprintf("%s: the head it was posted on (%s) is no longer in this PR's history (rebase?), so a fixed line cannot be verified; answer with dismiss and evidence", ref, sha)
}

// replyLine is the first line of a reply, cut to 80 runes.
func replyLine(body string) string {
	line, _, _ := strings.Cut(body, "\n")
	if r := []rune(line); len(r) > 80 {
		return string(r[:80]) + "..."
	}
	return line
}

// ownerLane is the repo's design-session (owner) lane: this repo's
// human-judgment notices and holds go here. An empty repo lane falls back to
// the desk (notifier.fallback_lane, else notifier.lane).
func (s *Service) ownerLane(r config.Repo) string {
	if laneName.MatchString(r.Lane) {
		return r.Lane
	}
	desk := s.Config.Notifier.FallbackLane
	if desk == "" {
		desk = s.Config.Notifier.Lane
	}
	return desk
}

// knownOwnerDestination classifies a route without trusting a PR-supplied lane.
func (s *Service) knownOwnerDestination(r config.Repo, lane string) bool {
	return lane == s.ownerLane(r) || s.isDeskLane(lane)
}

// toolLane is the lane that owns mergewake's own automation
// (notifier.tool_lane): lost review results and exhausted review retries go
// here instead of the desk. Empty means the desk (notifier.fallback_lane,
// else notifier.lane), so nothing changes until it is set.
func (s *Service) toolLane() string {
	if laneName.MatchString(s.Config.Notifier.ToolLane) {
		return s.Config.Notifier.ToolLane
	}
	return s.deskLane()
}

// isDeskLane reports whether lane is the desk lane (notifier.fallback_lane, else
// notifier.lane). An empty lane goes to the notifier's own default, the desk.
func (s *Service) isDeskLane(lane string) bool {
	desk := s.Config.Notifier.FallbackLane
	if desk == "" {
		desk = s.Config.Notifier.Lane
	}
	return lane == "" || lane == desk
}

// verdictType is the panewire type a lane event is declared with. BLOCKED
// interrupts and must be acked. A BLOCKED never reaches here for mergewake's
// own review wait: NotifyPR sends that only as the review-stalled alert.
func verdictType(state, via string) string {
	if state == "blocked" && via == "unknown author; desk" {
		return "decision"
	}
	return eventType(state)
}
