package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/mgh3326/mergewake/internal/prstatus"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/mgh3326/mergewake/internal/config"
	"github.com/mgh3326/mergewake/internal/fleetevent"
	"github.com/mgh3326/mergewake/internal/fsutil"
	"github.com/mgh3326/mergewake/internal/github"
	"github.com/mgh3326/mergewake/internal/integrations"
	"github.com/mgh3326/mergewake/internal/policy"
)

// roundHoldNotifyDetailLimit bounds the detail of a failed decision notify in
// the log and the audit.
const roundHoldNotifyDetailLimit = 512

var errRoundHoldState = errors.New("round hold state persistence failed")

// ladderPendingBound bounds how long a pending (rc 124) escalate-author may
// be retried before the outcome is treated as ended without a successor. A
// deferred call (rc 124 with code=deferred) has no such bound: the hub's lapse
// ends it.
const ladderPendingBound = 2 * time.Hour

const ladderHoldBound = 20 * time.Minute

// ladderHoldBusyBound is the longer hold for an owed step whose last attempt
// was deferred because the author pane was busy: the author is still working
// and panewire cannot land the step until it stops. It is a hard cap.
const ladderHoldBusyBound = 45 * time.Minute

// ladderHubRefusalCodes are the rc 2 codes panewire's hub always relays to the
// owner lane itself (panewire@2b1e4bfe hub_escalate_author.go), so mergewake
// sends no second notice for them. Codes the hub can also return with no owner
// — job_unknown, the stored-submission job_mismatch, the first job_unreadable —
// are left out: the hub then relays nothing, and a duplicate notice is better
// than none (hk 5738). author_kept is relayed as a decision; the close-step
// cancels (pane_busy, pane_not_closed, staged_expired, worktree_*) carry the owner.
var ladderHubRefusalCodes = map[string]bool{
	"no_rung": true, "successor_invalid": true, "job_changed": true,
	"job_not_live": true, "pane_busy": true, "quota_refused": true,
	"pane_unavailable": true, "worktree_unreadable": true, "claim_refused": true,
	"job_not_marked": true, "staged_expired": true, "task_closed": true,
	"pane_not_closed": true, "author_kept": true, "worktree_dirty": true,
	"worktree_locked": true, "worktree_unpushed": true,
}

// escalateExitCode is the exit code of a failed panewire call, or -1 when there
// is none. integrations.Exec wraps the process error with a prefix ("panewire
// failed: exit status 2"), so the code is found anywhere in the message, not
// only at its start.
func escalateExitCode(err error) int {
	var ee interface{ ExitCode() int }
	if errors.As(err, &ee) {
		return ee.ExitCode()
	}
	msg := err.Error()
	if i := strings.LastIndex(msg, "exit status "); i >= 0 {
		var code int
		if _, scanErr := fmt.Sscanf(msg[i:], "exit status %d", &code); scanErr == nil {
			return code
		}
	}
	return -1
}

// ladderNotifiedField matches the trailing notified=owner-lane|none field that
// panewire's hub prints on a refusal (hk 5739): owner-lane when the relay to the
// owner lane was enqueued, none when it was not. An old hub prints no field.
var ladderNotifiedField = regexp.MustCompile(`(?:^|\s+)notified=(owner-lane|none)\s*$`)

// ladderNotified splits the notified field off an rc 2 refusal. It returns the
// field's value ("" when the hub printed none) and the refusal without it.
func ladderNotified(output string) (notified, text string) {
	text = strings.TrimSpace(output)
	if m := ladderNotifiedField.FindStringSubmatch(text); m != nil {
		return m[1], strings.TrimSpace(text[:len(text)-len(m[0])])
	}
	return "", text
}

func ladderRefusal(output string) (code string, hub bool) {
	text := strings.TrimSpace(output)
	text = strings.TrimPrefix(text, "panewire: ")
	if i := strings.IndexByte(text, ':'); i > 0 {
		candidate := strings.TrimSpace(text[:i])
		if ladderHubRefusalCodes[candidate] {
			return candidate, true
		}
	}
	return "", false
}

// ladderCodeField matches the code=<name> field of a panewire answer.
var ladderCodeField = regexp.MustCompile(`(?:^|[\s:])code=([a-z_]+)`)

// ladderDeferredFields matches the key=value fields of a deferred 124 answer:
// "PENDING code=deferred reason=<reason> expires_at=<RFC 3339 UTC>".
var (
	ladderReasonField  = regexp.MustCompile(`(?:^|\s)reason=([a-z_]+)`)
	ladderExpiresField = regexp.MustCompile(`(?:^|\s)expires_at=(\S+)`)
)

// ladderUnlandedEnds are the rc 2 codes that end an owed step without a
// successor. The hub relays one owner event for each, so mergewake sends none
// of its own for them.
var ladderUnlandedEnds = []string{"deferred_expired", "task_closed", "job_mismatch", "job_not_live"}

// ladderDeferredCode reads the deferred code of a panewire answer: "deferred"
// on the rc 124 that the hub holds until the author is idle. Any other answer
// returns "".
func ladderDeferredCode(output string) string {
	text := strings.TrimPrefix(strings.TrimSpace(output), "panewire: ")
	if m := ladderCodeField.FindStringSubmatch(text); m != nil && m[1] == "deferred" {
		return "deferred"
	}
	return ""
}

// ladderDeferredFieldValues returns the reason and expires_at of a deferred
// answer, each "" when absent.
func ladderDeferredFieldValues(output string) (reason, expires string) {
	if m := ladderReasonField.FindStringSubmatch(output); m != nil {
		reason = m[1]
	}
	if m := ladderExpiresField.FindStringSubmatch(output); m != nil {
		expires = m[1]
	}
	return reason, expires
}

// ladderUnlandedEndCode reads an rc 2 answer that ends the step without a
// successor: the leading code of the refusal, or "" when it is not one of the
// ladderUnlandedEnds codes.
func ladderUnlandedEndCode(text string) string {
	text = strings.TrimPrefix(strings.TrimSpace(text), "panewire: ")
	for _, code := range ladderUnlandedEnds {
		if text == code || strings.HasPrefix(text, code+":") || strings.HasPrefix(text, code+" ") {
			return code
		}
	}
	return ""
}

// roundHoldNotifyDetail is a failed notify's error with panewire's stderr,
// redacted, as one line of at most roundHoldNotifyDetailLimit bytes. The
// stderr is the reason panewire refused the event; CommandError keeps it out
// of its own message.
func roundHoldNotifyDetail(err error) string {
	detail := err.Error()
	var ce *integrations.CommandError
	if errors.As(err, &ce) && strings.TrimSpace(ce.Stderr) != "" {
		detail += ": " + fleetevent.Redact(strings.TrimSpace(ce.Stderr))
	}
	return clip(strings.Join(strings.Fields(detail), " "), roundHoldNotifyDetailLimit)
}

// roundHoldNotifyFailed records a decision notify that panewire refused: the
// log and one audit row. The event stays unsent, so a later pass sends it again.
func (s *Service) roundHoldNotifyFailed(r config.Repo, pr github.Pull, rounds int, err error, o Options) {
	detail := roundHoldNotifyDetail(err)
	if s.Log != nil {
		s.Log.Warn("round-hold decision notify failed", "pr", pr.Number, "error", detail)
	}
	if aerr := s.audit(r.Name, auditRoundHoldNotifyFailed, map[string]any{"pr": pr.Number, "round": rounds, "error": detail}, o.DryRun); aerr != nil && s.Log != nil {
		s.Log.Warn("round-hold notify audit failed", "pr", pr.Number, "error", aerr)
	}
}

// Round3Directive is sent to the author when round 3 (or configured consult round) ends without a pass.
const Round3Directive = "stop patching; ask your design lane for a consult one grade above your seat (another family preferred, not required): ESC --type decision to your owner lane with the packet as an hk doc key (every finding so far, ask for the root cause); do not run panewire consult request and do not call any model API yourself"

// RoundDirective is an alias for Round3Directive.
const RoundDirective = Round3Directive

var roundHoldReleaseRegex = regexp.MustCompile(`(?i)\bMergewake-Round-Hold:\s*release\b`)

type ladderRefusalNotice struct {
	ID    string `json:"id"`
	Text  string `json:"text"`
	Round int    `json:"round"`
}

// roundRuleState persists whether consult directive and ladder escalation have run,
// and whether hold and decision event are active or released.
type roundRuleState struct {
	ladderSkippedClosedThisPass   bool
	ladderPreflightFailedThisPass bool
	ladderPreflightErr            error

	// ladderKeptThreads is the exact author batch carried by the findings file
	// from the current rc 0 call. It is transient and never persisted.
	ladderKeptThreads []string
	// Consult
	ConsultDirectiveSent bool      `json:"consult_directive_sent,omitempty"`
	Round3DirectiveSent  bool      `json:"round3_directive_sent,omitempty"` // legacy alias
	ConsultAt            time.Time `json:"consult_at,omitzero"`

	// Hub consult (review.round_rule.hub_consult, hk 4551): one hub consult
	// per PR and head. The stored row fields let a later pass or a restart
	// poll instead of requesting again.
	//
	// Owed marks an outstanding consult and is independent of the current
	// round: it is set when the consult is requested and cleared once its
	// outcome went out with a delivery. Head is the commit the row was requested
	// for — the hub keys consults by (task, repo#pr, head); after a push the
	// row is still followed and its outcome names this head.
	// Posted records that the request may have reached the hub, so an id lost
	// to a failed state write is reconciled from the audit journal instead of
	// a re-POST. Done marks the outcome settled and audited.
	HubConsultOwed bool   `json:"hub_consult_owed,omitempty"`
	HubConsultHead string `json:"hub_consult_head,omitempty"`
	// HubConsultRound is the round the consult was requested at.
	HubConsultRound     int       `json:"hub_consult_round,omitempty"`
	HubConsultPosted    bool      `json:"hub_consult_posted,omitempty"`
	HubConsultID        string    `json:"hub_consult_id,omitempty"`
	HubConsultState     string    `json:"hub_consult_state,omitempty"`
	HubConsultQuestion  string    `json:"hub_consult_question,omitempty"`
	HubConsultAnswerDoc string    `json:"hub_consult_answer_doc,omitempty"`
	HubConsultVerdict   string    `json:"hub_consult_verdict,omitempty"`
	HubConsultSeat      string    `json:"hub_consult_seat,omitempty"`
	HubConsultJob       string    `json:"hub_consult_job,omitempty"`
	HubConsultReason    string    `json:"hub_consult_reason,omitempty"`
	HubConsultAt        time.Time `json:"hub_consult_at,omitzero"`
	HubConsultDone      bool      `json:"hub_consult_done,omitempty"`
	HubConsultCommented bool      `json:"hub_consult_commented,omitempty"`
	// HubConsultCarried records that a push moved the head while the row was
	// outstanding: from then on its POST is never replayed, whatever head the
	// PR is on, since the row may have settled at the hub.
	HubConsultCarried bool `json:"hub_consult_carried,omitempty"`

	// Ladder
	LadderEscalated bool      `json:"ladder_escalated,omitempty"`
	Round3Escalated bool      `json:"round3_escalated,omitempty"` // legacy alias
	LadderOutput    string    `json:"ladder_output,omitempty"`
	LadderAt        time.Time `json:"ladder_at,omitzero"`
	// LadderPendingSince is the first pending (rc 124) outcome; retries stop
	// at ladderPendingBound and the step is treated as ended. A deferred
	// outcome does not set it.
	LadderPendingSince time.Time `json:"ladder_pending_since,omitzero"`
	// LadderOwed marks a started step that no outcome has ended yet (see
	// setEscalated). LadderOwedSince is its first call; the round hold's event
	// names it.
	LadderOwed      bool      `json:"ladder_owed,omitempty"`
	LadderOwedSince time.Time `json:"ladder_owed_since,omitzero"`
	// LadderHeldFindings records the batch count for each head and dedupes
	// the hold audit even if the PR returns to a previously reviewed head.
	LadderHeldFindings map[string]int `json:"ladder_held_findings,omitempty"`
	LadderHoldExpired  bool           `json:"ladder_hold_expired,omitempty"`
	// LadderHoldExtended records the one ladder-hold-extended audit for the PR:
	// the hold passed ladderHoldBound because the author pane was busy.
	LadderHoldExtended bool `json:"ladder_hold_extended,omitempty"`
	// LadderBusy is set when the hub returned a retryable rc 2. The owed step is
	// then asked again once per new done head, not on every evaluation:
	// LadderAttemptHead is the head of that answer.
	LadderBusy        bool   `json:"ladder_busy,omitempty"`
	LadderAttemptHead string `json:"ladder_attempt_head,omitempty"`
	// LadderLanded is set when panewire escalated the author (rc 0); findings
	// kept in that call's file went to the successor, not the old author.
	LadderLanded bool `json:"ladder_landed,omitempty"`
	// LadderNoJobHead is the head whose round wrote the one ladder-no-job row.
	LadderNoJobHead string `json:"ladder_no_job_head,omitempty"`
	// LadderDeferredReason and LadderDeferredExpires are the last deferred
	// answer's reason and expires_at (RFC 3339 UTC); the round hold names them.
	LadderDeferredReason  string `json:"ladder_deferred_reason,omitempty"`
	LadderDeferredExpires string `json:"ladder_deferred_expires,omitempty"`
	// LadderEndedNoSuccessor records an ended or unconfirmed outcome;
	// LadderEndedEventSent marks its one owner-lane decision event delivered.
	LadderEndedNoSuccessor bool `json:"ladder_ended_no_successor,omitempty"`
	LadderEndedEventSent   bool `json:"ladder_ended_event_sent,omitempty"`
	// LadderIntact records a terminal rc 2 refusal: panewire refused the handoff
	// and the author stays, whatever the refusal's code. It releases a queued
	// consult's hold, since no later pass can expire the settled step.
	LadderIntact bool `json:"ladder_intact,omitempty"`
	// LadderSkippedClosed records the one terminal skip when GitHub says the PR
	// closed before an owed author escalation could be sent.
	LadderSkippedClosed    bool   `json:"ladder_skipped_closed,omitempty"`
	LadderPaneBusyCalls    int    `json:"ladder_pane_busy_calls,omitempty"`
	LadderTransientCalls   int    `json:"ladder_transient_calls,omitempty"`
	LadderRefusalCode      string `json:"ladder_refusal_code,omitempty"`
	LadderRefusalText      string `json:"ladder_refusal_text,omitempty"`
	LadderRefusalRound     int    `json:"ladder_refusal_round,omitempty"`
	LadderRefusalEventSent bool   `json:"ladder_refusal_event_sent,omitempty"`

	// Transient refusals can owe notices across several handoff attempts.
	LadderTransientNotices []ladderRefusalNotice `json:"ladder_transient_notices,omitempty"`

	// Hold
	HoldCount              int       `json:"hold_count,omitempty"`
	HoldFirstThreshold     int       `json:"hold_first_threshold,omitempty"`
	HoldCommentWatermark   int64     `json:"hold_comment_watermark,omitempty"`
	HoldRound              int       `json:"hold_round,omitempty"`
	HoldReleaseRound       int       `json:"hold_release_round,omitempty"`
	HoldHeld               bool      `json:"hold_held,omitempty"`
	Round5Held             bool      `json:"round5_held,omitempty"` // legacy alias
	HoldEventSent          bool      `json:"hold_event_sent,omitempty"`
	Round5EventSent        bool      `json:"round5_event_sent,omitempty"` // legacy alias
	HoldReleased           bool      `json:"hold_released,omitempty"`
	Round5Released         bool      `json:"round5_released,omitempty"` // legacy alias
	HoldReleasedBy         string    `json:"hold_released_by,omitempty"`
	Round5ReleasedBy       string    `json:"round5_released_by,omitempty"` // legacy alias
	HoldAt                 time.Time `json:"hold_at,omitzero"`
	Round5At               time.Time `json:"round5_at,omitzero"` // legacy alias
	HoldCommentCount       int       `json:"hold_comment_count,omitempty"`
	Round5CommentCount     int       `json:"round5_comment_count,omitempty"` // legacy alias
	HoldBaselineCaptured   bool      `json:"hold_baseline_captured,omitempty"`
	Round5BaselineCaptured bool      `json:"round5_baseline_captured,omitempty"` // legacy alias
}

func (st *roundRuleState) directiveSent() bool {
	return st.ConsultDirectiveSent || st.Round3DirectiveSent
}

func (st *roundRuleState) setDirectiveSent(v bool, now time.Time) {
	st.ConsultDirectiveSent = v
	st.Round3DirectiveSent = v
	st.ConsultAt = now
}

func (st *roundRuleState) escalated() bool {
	return st.LadderEscalated || st.Round3Escalated || st.LadderSkippedClosed
}

// setEscalated records a terminal outcome: the step is over and no longer owed.
func (st *roundRuleState) setEscalated(v bool, now time.Time, output string) {
	st.LadderEscalated = v
	st.Round3Escalated = v
	st.LadderAt = now
	st.LadderOutput = output
	st.LadderPendingSince = time.Time{}
	st.LadderOwed = false
	st.LadderBusy = false
}

// ladderOwedNow reports whether a started ladder step is still owed. A state
// written before LadderOwed existed counts as owed while its pending bound runs.
func (st roundRuleState) ladderOwedNow() bool {
	return !st.escalated() && (st.LadderOwed || !st.LadderPendingSince.IsZero())
}

// ladderOwedAt also supports pending state written before LadderOwedSince.
func (st roundRuleState) ladderOwedAt() time.Time {
	if st.LadderOwedSince.IsZero() {
		return st.LadderPendingSince
	}
	return st.LadderOwedSince
}

// ladderHoldStarted keeps fallback deliveries distinct after the hold ends.
func (st roundRuleState) ladderHoldStarted() bool {
	return !st.ladderOwedAt().IsZero() || st.LadderHoldExpired || len(st.LadderHeldFindings) > 0
}

// ladderHoldActive applies the hold table: an owed step is held for
// ladderHoldBound, and for ladderHoldBusyBound while its last attempt was
// deferred busy. Any other owed state past ladderHoldBound has expired.
func (st roundRuleState) ladderHoldActive(now time.Time) bool {
	if !st.ladderOwedNow() || st.LadderHoldExpired {
		return false
	}
	age := now.Sub(st.ladderOwedAt())
	if age < ladderHoldBound {
		return true
	}
	return age < ladderHoldBusyBound && st.ladderDeferredBusy()
}

// ladderDeferredBusy reports whether the last ladder attempt ended deferred
// because the author pane was busy (see escalateAuthorLadder, rc 124 deferred).
func (st roundRuleState) ladderDeferredBusy() bool {
	return st.LadderDeferredReason == "busy" || st.LadderDeferredReason == "pane_changed"
}

// holdLadderFindings leaves the batch outside the delivery ledger until the
// ladder ends or the author has waited long enough.
func (s *Service) holdLadderFindings(r config.Repo, pr github.Pull, o Options, st *roundRuleState, round, count int) (bool, error) {
	if !st.ladderOwedNow() || st.LadderHoldExpired {
		return false, nil
	}
	since := st.ladderOwedAt()
	head := pr.Head.SHA
	fields := map[string]any{"pr": pr.Number, "round": round, "owed_since": since}
	if !st.ladderHoldActive(s.now()) {
		if count == 0 && len(st.LadderHeldFindings) == 0 {
			return false, nil
		}
		if err := s.audit(r.Name, auditLadderHoldExpired, fields, o.DryRun); err != nil || !o.Reporting() {
			return false, err
		}
		st.LadderHoldExpired = true
		return false, s.saveRoundRuleState(r.Name, pr.Number, *st)
	}

	// The hold is past ladderHoldBound only because the author pane is busy.
	// Audit that once per PR, and persist the flag when reporting. A pass with
	// nothing held extended nothing, so it does not use up the one audit.
	if !st.LadderHoldExtended && s.now().Sub(since) >= ladderHoldBound && (count > 0 || len(st.LadderHeldFindings) > 0) {
		fields["reason"] = st.LadderDeferredReason
		if err := s.audit(r.Name, auditLadderHoldExtended, fields, o.DryRun); err != nil {
			return true, err
		}
		if o.Reporting() {
			st.LadderHoldExtended = true
			if err := s.saveRoundRuleState(r.Name, pr.Number, *st); err != nil {
				return true, err
			}
		}
	}

	previous, recorded := st.LadderHeldFindings[head]
	if previous == count {
		return count > 0, nil
	}
	if !recorded {
		fields["head"], fields["findings"] = head, count
		if err := s.audit(r.Name, auditLadderHold, fields, o.DryRun); err != nil {
			return true, err
		}
	}
	if o.Reporting() {
		if st.LadderHeldFindings == nil {
			st.LadderHeldFindings = make(map[string]int)
		}
		st.LadderHeldFindings[head] = count
		return count > 0, s.saveRoundRuleState(r.Name, pr.Number, *st)
	}
	return count > 0, nil
}

// ladderCallDue reports whether an owed step is asked again on this pass.
// Pending and deferred answers are asked on every pass. A retryable rc 2
// waits for a new done head, so each review round asks once.
func (st roundRuleState) ladderCallDue(head string, done bool) bool {
	if !st.LadderBusy {
		return true
	}
	return done && head != st.LadderAttemptHead
}

// ladderNoticesOwed reports whether an ended or refused step still owes its
// owner-lane notice.
func (st roundRuleState) ladderNoticesOwed() bool {
	return (st.LadderEndedNoSuccessor && !st.LadderEndedEventSent) || st.ladderRefusalOwed() || len(st.LadderTransientNotices) > 0
}

func (st *roundRuleState) held() bool {
	return st.HoldHeld || st.Round5Held
}

func (st *roundRuleState) setHeld(now time.Time, comments []github.IssueComment) {
	st.HoldHeld = true
	st.Round5Held = true
	st.HoldAt = now
	st.Round5At = now
	st.HoldCommentCount = len(comments)
	st.Round5CommentCount = len(comments)
	st.HoldBaselineCaptured = true
	st.Round5BaselineCaptured = true
	st.HoldCommentWatermark = 0
	for _, comment := range comments {
		st.HoldCommentWatermark = max(st.HoldCommentWatermark, comment.ID)
	}
}

func (st *roundRuleState) released() bool {
	return st.HoldReleased || st.Round5Released
}

func (st *roundRuleState) setReleased(v bool, by string) {
	st.HoldReleased = v
	st.Round5Released = v
	st.HoldReleasedBy = by
	st.Round5ReleasedBy = by
}

func (st *roundRuleState) eventSent() bool {
	return st.HoldEventSent || st.Round5EventSent
}

func (st *roundRuleState) setEventSent(v bool) {
	st.HoldEventSent = v
	st.Round5EventSent = v
}

func (st *roundRuleState) commentCount() int {
	if st.HoldCommentCount > 0 {
		return st.HoldCommentCount
	}
	return st.Round5CommentCount
}

func (st *roundRuleState) baselineCaptured() bool {
	return st.HoldBaselineCaptured || st.Round5BaselineCaptured
}

func (s *Service) roundRuleFile(repo string, pr int) string {
	return filepath.Join(s.state(repo), "round-rules", strconv.Itoa(pr)+".json")
}

// readRoundRuleState reads a PR's round-rule state; a PR without a file has
// the zero state. A file that exists but cannot be read is an error, never the
// zero state: it may record a round hold, and a caller that took it as empty
// would release the hold and then overwrite the record. Callers hold what they
// were deciding until the file is repaired or removed.
func (s *Service) readRoundRuleState(repo string, pr int) (roundRuleState, error) {
	var st roundRuleState
	path := s.roundRuleFile(repo, pr)
	if _, err := fsutil.ReadJSON(path, &st); err != nil {
		return roundRuleState{}, fmt.Errorf("%w: read %s: %w", errRoundHoldState, path, err)
	}
	return st, nil
}

func (s *Service) saveRoundRuleState(repo string, pr int, st roundRuleState) error {
	return fsutil.WriteJSON(s.roundRuleFile(repo, pr), st)
}

// keepRoundRuleState saves st for a caller whose step already happened and
// cannot be undone by a failed write. The failure is audited and logged, since
// the next pass then decides on the older state. It reports whether st is kept.
func (s *Service) keepRoundRuleState(repo string, pr int, st roundRuleState, dry bool) bool {
	if err := s.saveRoundRuleState(repo, pr, st); err != nil {
		s.roundRuleStateError(repo, pr, err, dry)
		return false
	}
	return true
}

// roundRuleStateError reports a round-rule state file that could not be read
// or written, for callers that have no error to return.
func (s *Service) roundRuleStateError(repo string, pr int, err error, dry bool) {
	detail := integrations.Detail(err)
	if s.Log != nil {
		s.Log.Warn("round-rule state unavailable", "repo", repo, "pr", pr, "error", detail)
	}
	if ae := s.audit(repo, auditRoundRuleStateError, map[string]any{"pr": pr, "error": detail}, dry); ae != nil && s.Log != nil {
		s.Log.Warn("round-rule state audit failed", "repo", repo, "pr", pr, "error", ae)
	}
}

// roundEndsWithoutPass reports whether the PR has at least one critical or high
// finding still open after the verdict.
func (s *Service) roundEndsWithoutPass(ctx context.Context, r config.Repo, pr github.Pull, fb github.ReviewFeedback) (bool, []github.ReviewThread, error) {
	verify := s.fixVerifier(ctx, r.Name, pr)
	var blocking []github.ReviewThread
	own := policy.NormalizeAuthor(s.Config.Review.Login)
	for _, t := range fb.Threads {
		if t.IsResolved || len(t.Comments) == 0 {
			continue
		}
		first := t.Comments[0]
		sev := github.ThreadSeverity(first.Author, first.Body)
		if !mustFix(sev) && !aboveLow(sev) {
			continue
		}
		if mustFix(sev) && !disposed(t, own, verify.verified, s.Config.Review.FleetAuthors) {
			blocking = append(blocking, t)
		}
	}
	return len(blocking) > 0, blocking, verify.err
}

// aboveLow reports whether a finding's severity ranks above low for the hub
// consult: medium and up, with the legacy aliases this tool ranks there —
// blocking (high) and major (CodeRabbit's rank above minor). An unrated or
// unknown severity does not count: the tool cannot tell it above low, and a
// blocking path already holds it for triage.
func aboveLow(severity string) bool {
	switch severity {
	case "critical", "high", "blocking", "medium", "major":
		return true
	}
	return false
}

// openFindings lists the threads still open after the verdict — unresolved and
// not disposed by the gate's rule — at the two severity thresholds the round
// rule reads: blocking (critical/high, the must-fix set) and aboveLow (medium
// and up, the hub consult's trigger, operator decision 250: one consult per PR
// and round, none for an all-low round). A thread can be in both.
func (s *Service) openFindings(ctx context.Context, r config.Repo, pr github.Pull, fb github.ReviewFeedback) (blocking, above []github.ReviewThread) {
	verify := s.fixVerifier(ctx, r.Name, pr).verified
	own := policy.NormalizeAuthor(s.Config.Review.Login)
	for _, t := range fb.Threads {
		if t.IsResolved || len(t.Comments) == 0 {
			continue
		}
		first := t.Comments[0]
		sev := github.ThreadSeverity(first.Author, first.Body)
		must := mustFix(sev)
		if !must && !aboveLow(sev) {
			continue
		}
		if disposed(t, own, verify, s.Config.Review.FleetAuthors) {
			continue
		}
		if must {
			blocking = append(blocking, t)
		}
		above = append(above, t)
	}
	return blocking, above
}

type escalateFinding struct {
	Ref      string `json:"ref"`
	Severity string `json:"severity"`
	Path     string `json:"path"`
	Line     int    `json:"line"`
	Title    string `json:"title"`
	Body     string `json:"body"`
}

// findingsFit counts the findings in an escalate-author file: sent ones and
// those left out to keep the file within escalateAuthorFindingsMax.
type findingsFit struct {
	sent, leftOut int
	keptRefs      []string
}

// buildFindingsFile encodes every unresolved thread as an escalateFinding, within
// escalateAuthorFindingsMax. Resolved threads are left out: they no longer need
// the author, and they must not take the bound from open findings. Bodies are
// cut before a finding is left out (see keepFindings); a file that fits
// unchanged is the same bytes as before.
func buildFindingsFile(fb github.ReviewFeedback) ([]byte, findingsFit, error) {
	list := make([]escalateFinding, 0, len(fb.Threads))
	sevs := make([]string, 0, len(fb.Threads))
	for _, t := range fb.Threads {
		if t.IsResolved || len(t.Comments) == 0 {
			continue
		}
		first := t.Comments[0]
		ref := t.ID
		if ref == "" {
			ref = first.URL
		}
		sev := github.ThreadSeverity(first.Author, first.Body)
		if sev == "" {
			sev = "unrated"
		}
		title := firstLine(first.Body)
		if title == "" {
			title = t.Path + ":" + strconv.Itoa(t.Line)
		}
		list = append(list, escalateFinding{
			Ref:      ref,
			Severity: sev,
			Path:     t.Path,
			Line:     t.Line,
			Title:    title,
			Body:     first.Body,
		})
		sevs = append(sevs, sev)
	}
	keep, cut := keepFindings(sevs, escalateAuthorFindingsMax, func(keep []int, cut int) int {
		data, err := findingsJSON(list, keep, cut)
		if err != nil {
			return escalateAuthorFindingsMax + 1 // strings and ints cannot fail to encode
		}
		return len(data)
	})
	data, err := findingsJSON(list, keep, cut)
	refs := make([]string, 0, len(keep))
	for _, i := range keep {
		refs = append(refs, list[i].Ref)
	}
	return data, findingsFit{sent: len(keep), leftOut: len(list) - len(keep), keptRefs: refs}, err
}

// findingsJSON encodes the findings at keep (ascending indices) with each text
// field cut to cut bytes.
func findingsJSON(list []escalateFinding, keep []int, cut int) ([]byte, error) {
	out := make([]escalateFinding, 0, len(keep))
	for _, i := range keep {
		f := list[i]
		f.Title = cutText(f.Title, cut)
		f.Body = cutText(f.Body, cut)
		out = append(out, f)
	}
	return json.Marshal(out)
}

// escalateAuthorRound3 executes `panewire escalate-author` for compatibility.
func (s *Service) escalateAuthorRound3(ctx context.Context, r config.Repo, pr github.Pull, fb github.ReviewFeedback, o Options, st *roundRuleState) {
	s.escalateAuthorLadder(ctx, r, pr, fb, o, 3, true, st)
}

// escalateAuthorLadder executes `panewire escalate-author` for the ladder step
// and acts on its exit code (panewire docs/escalate-author.md): 0 escalated,
// 2 intact, 124 pending or deferred, 1 ended or unconfirmed. Any other code or
// a run error keeps the old behaviour: marked escalated and audited as an error.
// A started step stays owed until one of those outcomes ends it (setEscalated):
// a pending call is retried by a later evaluation, a deferred one until the
// hub ends it, and a retryable rc 2 once per new done head. The whole
// step runs under the round-rule state lock, so two evaluations of the same PR
// cannot call panewire twice for a transient refusal on the same done head.
// It returns whether this call landed a successor.
func (s *Service) escalateAuthorLadder(ctx context.Context, r config.Repo, pr github.Pull, fb github.ReviewFeedback, o Options, ladderRound int, done bool, st *roundRuleState) bool {
	if o.DryRun {
		return false
	}
	file := s.roundRuleFile(r.Name, pr.Number)
	defer lockPath(file)()
	unlock, err := fsutil.Lock(file+".lock", true)
	if err != nil {
		if s.Log != nil {
			s.Log.Warn("round-rule state lock failed", "pr", pr.Number, "error", err)
		}
		return false
	}
	defer unlock()

	// The caller's copy may be stale: another evaluation of this PR can
	// settle between the caller's load and this lock.
	stored, err := s.readRoundRuleState(r.Name, pr.Number)
	if err != nil {
		s.roundRuleStateError(r.Name, pr.Number, err, o.DryRun)
		return false
	}
	*st = stored
	if st.LadderSkippedClosed {
		return false
	}
	s.sendLadderTransientDecisions(ctx, r, pr, o, st)
	if st.escalated() {
		s.sendLadderEndedDecision(ctx, r, pr, o, st)
		s.sendLadderRefusalDecision(ctx, r, pr, ladderRound, o, st)
		return false
	}

	if !st.ladderCallDue(pr.Head.SHA, done) {
		return false
	}

	now := s.now().UTC()
	if st.LadderOwedSince.IsZero() {
		st.LadderOwedSince = st.ladderOwedAt()
		if st.LadderOwedSince.IsZero() {
			st.LadderOwedSince = now
		}
	}
	st.LadderOwed = true

	task, _ := s.prTask(ctx, r, pr)
	job, _, _, _ := s.boundJob(ctx, task)
	if job == "" {
		// Nothing is bound to escalate yet: the step stays owed for a later
		// evaluation, and the round records the gap once. No attempt runs, so a
		// deferred reason from an earlier attempt no longer describes the hold.
		st.LadderDeferredReason, st.LadderDeferredExpires = "", ""
		if st.LadderNoJobHead != pr.Head.SHA {
			st.LadderNoJobHead = pr.Head.SHA
			_ = s.audit(r.Name, auditLadderNoJob, map[string]any{"pr": pr.Number, "round": ladderRound, "head": pr.Head.SHA, "task": task}, o.DryRun)
		}
		s.keepRoundRuleState(r.Name, pr.Number, *st, o.DryRun)
		return false
	}

	jobs := s.Sink.(reapJobs)
	predecessor, predecessorErr := jobs.Job(ctx, job)

	data, fit, err := buildFindingsFile(fb)
	if err != nil {
		_ = s.audit(r.Name, auditEscalateAuthorError, map[string]any{"pr": pr.Number, "error": err.Error()}, o.DryRun)
		return false
	}

	cleanRepo := strings.ReplaceAll(r.Name, "/", "-")
	tmp, err := os.CreateTemp("", fmt.Sprintf("mw-findings-%s-%d-*.json", cleanRepo, pr.Number))
	if err != nil {
		_ = s.audit(r.Name, auditEscalateAuthorError, map[string]any{"pr": pr.Number, "error": err.Error()}, o.DryRun)
		return false
	}
	defer os.Remove(tmp.Name())

	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		_ = s.audit(r.Name, auditEscalateAuthorError, map[string]any{"pr": pr.Number, "error": err.Error()}, o.DryRun)
		return false
	}
	tmp.Close()

	args := []string{
		"escalate-author",
		"--task", task,
		"--job", job,
		"--pr", fmt.Sprintf("%s#%d", r.Name, pr.Number),
		"--round", strconv.Itoa(ladderRound),
		"--findings-file", tmp.Name(),
	}

	cmdCtx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()

	// A pass can take minutes, and its pull may have been memoized while open.
	// Read metadata directly from GitHub immediately before the side effect.
	var fresh github.Pull
	if metadata, ok := s.GH.(interface {
		PullMetadata(context.Context, string, int) (github.Pull, error)
	}); ok {
		fresh, err = metadata.PullMetadata(github.FreshEvidence(cmdCtx), r.Name, pr.Number)
	} else {
		fresh, err = s.GH.Pull(github.FreshEvidence(cmdCtx), r.Name, pr.Number)
	}
	if err != nil {
		st.ladderPreflightFailedThisPass = true
		auditErr := s.audit(r.Name, auditEscalateAuthorError, map[string]any{"pr": pr.Number, "round": ladderRound, "error": err.Error()}, o.DryRun)
		saveErr := s.saveRoundRuleState(r.Name, pr.Number, *st)
		st.ladderPreflightErr = errors.Join(err, auditErr, saveErr)
		return false
	}
	if fresh.State != "open" || fresh.Merged {
		st.LadderSkippedClosed = true
		st.ladderSkippedClosedThisPass = true
		st.LadderOwed = false
		st.LadderOwedSince = time.Time{}
		st.LadderPendingSince = time.Time{}
		st.LadderHeldFindings = nil
		st.LadderHoldExpired = false
		st.LadderBusy = false
		st.LadderDeferredReason, st.LadderDeferredExpires = "", ""
		_ = s.audit(r.Name, auditLadderSkippedClosed, map[string]any{
			"pr": pr.Number, "round": ladderRound, "state": fresh.State, "merged": fresh.Merged,
		}, o.DryRun)
		s.keepRoundRuleState(r.Name, pr.Number, *st, o.DryRun)
		return false
	}

	// Replace the previous deferred outcome only when panewire is about to
	// run; a failed preflight must preserve an existing busy hold.
	st.LadderDeferredReason, st.LadderDeferredExpires = "", ""

	// Run drops stdout on a failed exit; RunWithOutput keeps it, so a refusal
	// that panewire prints there reaches ladderRefusal.
	var out []byte
	if withOutput, ok := s.Runner.(interface {
		RunWithOutput(context.Context, string, []string, string, string) ([]byte, error)
	}); ok {
		out, err = withOutput.RunWithOutput(cmdCtx, "panewire", args, "", "")
	} else {
		out, err = s.Runner.Run(cmdCtx, "panewire", args, "", "")
	}
	outputStr := strings.TrimSpace(string(out))
	now = s.now().UTC()

	if err == nil {
		integrations.ForgetTaskBinding(ctx, task, job)
		newHost := ""
		nextJob, _, bindingErr := jobs.TaskJob(ctx, task)
		if bindingErr == nil && nextJob != "" {
			if successor, err := integrations.RefreshJobRead(ctx, jobs, nextJob); err == nil {
				newHost = successor.Host
			}
		}
		oldHost := ""
		if predecessorErr == nil {
			oldHost = predecessor.Host
		}
		s.invalidateAuthorPanes(ctx, oldHost, newHost)
		st.setEscalated(true, now, outputStr)
		st.LadderLanded = true
		st.ladderKeptThreads = append([]string(nil), fit.keptRefs...)
		s.keepRoundRuleState(r.Name, pr.Number, *st, o.DryRun)
		_ = s.audit(r.Name, auditLadderEscalated, map[string]any{
			"pr":                pr.Number,
			"round":             ladderRound,
			"rc":                0,
			"output":            outputStr,
			"findings_sent":     fit.sent,
			"findings_left_out": fit.leftOut,
		}, o.DryRun)
		if s.Log != nil {
			s.Log.Info("escalate-author escalated", "pr", pr.Number, "output", outputStr)
		}
		return true
	}

	exitCode := escalateExitCode(err)
	var ce *integrations.CommandError
	if errors.As(err, &ce) && outputStr == "" && ce.Stderr != "" {
		outputStr = strings.TrimSpace(ce.Stderr)
	}

	switch exitCode {
	case 2:
		notified, text := ladderNotified(outputStr)
		code, hub := ladderRefusal(text)
		if code == "" {
			if end := ladderUnlandedEndCode(text); end != "" {
				code, hub = end, true
			}
		}
		st.LadderRefusalCode = code
		if code == "pane_busy" || code == "staged_expired" || code == "worktree_unreadable" {
			// Keep the step owed and wait for a new done head before
			// calling again. Notice delivery has its own retry schedule.
			command := auditLadderTransientRetry
			calls := &st.LadderTransientCalls
			if code == "pane_busy" {
				command = auditLadderPaneBusyRetry
				calls = &st.LadderPaneBusyCalls
			}
			(*calls)++
			st.LadderBusy = true
			st.LadderAttemptHead = pr.Head.SHA
			st.LadderOutput = outputStr
			if notified == "none" {
				st.LadderTransientNotices = append(st.LadderTransientNotices, ladderRefusalNotice{
					ID:   fmt.Sprintf("mergewake-ladder-refusal-%s-%d-%d-%d", r.Name, pr.Number, st.LadderPaneBusyCalls, st.LadderTransientCalls),
					Text: text, Round: ladderRound,
				})
			}
			saveErr := s.saveRoundRuleState(r.Name, pr.Number, *st)
			retry := map[string]any{
				"pr": pr.Number, "round": ladderRound, "rc": 2,
				"code": code, "calls": *calls, "output": outputStr,
				"head": pr.Head.SHA,
			}
			if notified != "" {
				retry["notified"] = notified
			}
			_ = s.audit(r.Name, command, retry, o.DryRun)
			if notified == "none" && saveErr == nil {
				notice := st.LadderTransientNotices[len(st.LadderTransientNotices)-1]
				if s.emitLadderRefusalDecision(ctx, r, pr, o, notice) {
					st.LadderTransientNotices = st.LadderTransientNotices[:len(st.LadderTransientNotices)-1]
					s.keepRoundRuleState(r.Name, pr.Number, *st, o.DryRun)
				}
			}
			return false
		}
		// The hub's notified field decides whether the owner already has the
		// refusal: owner-lane means the relay was enqueued, none means it was
		// not. Without the field the code list decides, as before.
		relayed := hub
		if notified != "" {
			relayed = notified == "owner-lane"
		}
		intact := map[string]any{
			"pr":                pr.Number,
			"round":             ladderRound,
			"rc":                2,
			"code":              code,
			"output":            outputStr,
			"findings_sent":     fit.sent,
			"findings_left_out": fit.leftOut,
		}
		if notified != "" {
			intact["notified"] = notified
		}
		st.setEscalated(true, now, outputStr)
		st.LadderIntact = true
		if !relayed {
			// Empty output must still owe the owner a notice: an empty text
			// would skip the send and leave the refusal owed with no retry.
			refusal := text
			if refusal == "" {
				refusal = "panewire exited 2 with no output"
			}
			st.LadderRefusalText = refusal
			st.LadderRefusalRound = ladderRound
			st.LadderRefusalEventSent = false
		}
		s.keepRoundRuleState(r.Name, pr.Number, *st, o.DryRun)
		_ = s.audit(r.Name, auditLadderIntact, intact, o.DryRun)
		if !relayed {
			s.sendLadderRefusalDecision(ctx, r, pr, ladderRound, o, st)
		}
		if s.Log != nil {
			s.Log.Info("escalate-author intact", "pr", pr.Number, "output", outputStr)
		}
	case 124:
		if ladderDeferredCode(outputStr) == "deferred" {
			// A deferred call has no mergewake-side bound: the hub ends it with
			// an rc 2 code (see ladderUnlandedEnds), and until then it stays owed.
			reason, expires := ladderDeferredFieldValues(outputStr)
			st.LadderPendingSince = time.Time{}
			st.LadderBusy = false
			st.LadderDeferredReason = reason
			st.LadderDeferredExpires = expires
			st.LadderOutput = outputStr
			s.keepRoundRuleState(r.Name, pr.Number, *st, o.DryRun)
			_ = s.audit(r.Name, auditLadderDeferred, map[string]any{
				"pr":                pr.Number,
				"round":             ladderRound,
				"rc":                exitCode,
				"code":              "deferred",
				"reason":            reason,
				"expires_at":        expires,
				"output":            outputStr,
				"findings_sent":     fit.sent,
				"findings_left_out": fit.leftOut,
			}, o.DryRun)
			if s.Log != nil {
				s.Log.Info("escalate-author deferred", "pr", pr.Number, "reason", reason, "expires_at", expires)
			}
			return false
		}
		st.LadderBusy = false
		st.LadderDeferredReason, st.LadderDeferredExpires = "", ""
		if st.LadderPendingSince.IsZero() {
			st.LadderPendingSince = now
		}
		if now.Sub(st.LadderPendingSince) < ladderPendingBound {
			s.keepRoundRuleState(r.Name, pr.Number, *st, o.DryRun)
			_ = s.audit(r.Name, auditLadderPending, map[string]any{
				"pr":                pr.Number,
				"round":             ladderRound,
				"rc":                exitCode,
				"output":            outputStr,
				"findings_sent":     fit.sent,
				"findings_left_out": fit.leftOut,
			}, o.DryRun)
			if s.Log != nil {
				s.Log.Info("escalate-author pending", "pr", pr.Number, "output", outputStr)
			}
			return false
		}
		s.ladderEnded(ctx, r, pr, o, st, now, outputStr, ladderRound, exitCode, fit)
	case 1:
		s.ladderEnded(ctx, r, pr, o, st, now, outputStr, ladderRound, exitCode, fit)
	default:
		st.setEscalated(true, now, outputStr)
		s.keepRoundRuleState(r.Name, pr.Number, *st, o.DryRun)
		_ = s.audit(r.Name, auditEscalateAuthorError, map[string]any{
			"pr":                pr.Number,
			"round":             ladderRound,
			"rc":                exitCode,
			"error":             err.Error(),
			"output":            outputStr,
			"findings_sent":     fit.sent,
			"findings_left_out": fit.leftOut,
		}, o.DryRun)
		if s.Log != nil {
			s.Log.Warn("escalate-author error", "pr", pr.Number, "error", err, "output", outputStr)
		}
	}
	return false
}

// sendLadderRefusalDecision tells the owner when CLI preflight prevented the
// ladder step from replacing the author. The event identity is stable across retries.
func (s *Service) sendLadderRefusalDecision(ctx context.Context, r config.Repo, pr github.Pull, ladderRound int, o Options, st *roundRuleState) {
	if st.LadderRefusalText == "" || st.LadderRefusalEventSent || !o.Reporting() {
		return
	}
	round := st.LadderRefusalRound
	if round == 0 {
		round = ladderRound
	}
	notice := ladderRefusalNotice{
		ID:   fmt.Sprintf("mergewake-ladder-refusal-%s-%d-%d", r.Name, pr.Number, round),
		Text: st.LadderRefusalText, Round: round,
	}
	if s.emitLadderRefusalDecision(ctx, r, pr, o, notice) {
		st.LadderRefusalEventSent = true
		s.keepRoundRuleState(r.Name, pr.Number, *st, o.DryRun)
	}
}

func (s *Service) sendLadderTransientDecisions(ctx context.Context, r config.Repo, pr github.Pull, o Options, st *roundRuleState) {
	if len(st.LadderTransientNotices) == 0 || !o.Reporting() {
		return
	}
	pending := st.LadderTransientNotices
	st.LadderTransientNotices = slices.DeleteFunc(pending, func(notice ladderRefusalNotice) bool {
		return s.emitLadderRefusalDecision(ctx, r, pr, o, notice)
	})
	if len(st.LadderTransientNotices) != len(pending) {
		s.keepRoundRuleState(r.Name, pr.Number, *st, o.DryRun)
	}
}

func (s *Service) emitLadderRefusalDecision(ctx context.Context, r config.Repo, pr github.Pull, o Options, notice ladderRefusalNotice) bool {
	lane := s.ladderOwnerLane(ctx, r, pr)
	text := emitSafe(clip(fmt.Sprintf("PR %s#%d round %d: escalate-author was refused before replacing the author: %s", r.Name, pr.Number, notice.Round, strings.TrimPrefix(strings.TrimSpace(notice.Text), "panewire: ")), findingsLaneText))
	ctx, cancel := reportContext(ctx)
	defer cancel()
	if err := s.Notifier.Notify(ctx, integrations.Event{ID: notice.ID, Lane: lane, Type: "decision", Text: text}); err != nil {
		_ = s.audit(r.Name, auditLadderRefusalNotifyFailed, map[string]any{"pr": pr.Number, "round": notice.Round, "error": roundHoldNotifyDetail(err)}, o.DryRun)
		return false
	}
	return true
}

func (st roundRuleState) ladderRefusalOwed() bool {
	return st.LadderRefusalText != "" && !st.LadderRefusalEventSent
}

// ladderEnded records the ended-without-successor outcome: the step is done
// (marked escalated so it is not retried), audited, and the owner lane gets
// one decision event. The caller holds the round-rule state lock.
func (s *Service) ladderEnded(ctx context.Context, r config.Repo, pr github.Pull, o Options, st *roundRuleState, now time.Time, output string, ladderRound, exitCode int, fit findingsFit) {
	st.setEscalated(true, now, output)
	st.LadderEndedNoSuccessor = true
	s.keepRoundRuleState(r.Name, pr.Number, *st, o.DryRun)
	_ = s.audit(r.Name, auditLadderEndedNoSuccessor, map[string]any{
		"pr":                pr.Number,
		"round":             ladderRound,
		"rc":                exitCode,
		"output":            output,
		"findings_sent":     fit.sent,
		"findings_left_out": fit.leftOut,
	}, o.DryRun)
	if s.Log != nil {
		s.Log.Warn("escalate-author ended without successor", "pr", pr.Number, "rc", exitCode, "output", output)
	}
	s.sendLadderEndedDecision(ctx, r, pr, o, st)
}

// sendLadderEndedDecision emits the one decision event owed when the ladder
// ended with no confirmed successor, to the same lane the round-hold decision
// uses. The caller holds the round-rule state lock, so the sent flag and the
// event cannot race a second evaluation; a failed notify stays unsent and a
// later pass retries it.
func (s *Service) sendLadderEndedDecision(ctx context.Context, r config.Repo, pr github.Pull, o Options, st *roundRuleState) {
	if !st.LadderEndedNoSuccessor || st.LadderEndedEventSent || !o.Reporting() {
		return
	}
	lane := s.ladderOwnerLane(ctx, r, pr)
	eventID := fmt.Sprintf("mergewake-ladder-ended-%s-%d", r.Name, pr.Number)
	text := emitSafe(fmt.Sprintf("author ended without successor; PR %s#%d needs a new author", r.Name, pr.Number))

	reportCtx, cancel := reportContext(ctx)
	defer cancel()
	if err := s.Notifier.Notify(reportCtx, integrations.Event{
		ID:   eventID,
		Lane: lane,
		Type: "decision",
		Text: text,
	}); err != nil {
		detail := roundHoldNotifyDetail(err)
		if s.Log != nil {
			s.Log.Warn("ladder-ended decision notify failed", "pr", pr.Number, "error", detail)
		}
		if aerr := s.audit(r.Name, auditLadderEndedNotifyFailed, map[string]any{"pr": pr.Number, "error": detail}, o.DryRun); aerr != nil && s.Log != nil {
			s.Log.Warn("ladder-ended notify audit failed", "pr", pr.Number, "error", aerr)
		}
		return
	}
	st.LadderEndedEventSent = true
	s.keepRoundRuleState(r.Name, pr.Number, *st, o.DryRun)
}

// checkRoundHoldRelease finds the first comment that releases the round hold:
// it matches the release phrase, is not from a bot, and is not a comment
// mergewake generated — those carry a `<!-- mergewake` marker. The review
// login is not skipped: it is also the operator's account, and only its
// mergewake-marked comments are excluded.
func checkRoundHoldRelease(comments []github.IssueComment, watermark int64) (bool, string) {
	for _, c := range comments {
		if watermark > 0 && c.ID <= watermark {
			continue
		}
		if c.User.Type == "Bot" || strings.HasSuffix(c.User.Login, "[bot]") || strings.Contains(c.Body, "<!-- mergewake") {
			continue
		}
		if roundHoldReleaseRegex.MatchString(c.Body) {
			return true, c.User.Login
		}
	}
	return false, ""
}

// ladderOwnerLane accepts an explicit destination when its owner role is known.
func (s *Service) ladderOwnerLane(ctx context.Context, r config.Repo, pr github.Pull) string {
	owner := s.ownerLane(r)
	trailer, err := s.prTrailer(ctx, r, pr, "Mergewake-Notify-Lane", nil)
	if err != nil {
		return owner
	}
	if config.PanewireLane(trailer) && s.knownOwnerDestination(r, trailer) {
		return trailer
	}
	task, err := s.prTask(ctx, r, pr)
	if err != nil || task == "" {
		return owner
	}
	sink, ok := s.Sink.(interface {
		Lane(context.Context, string) (string, error)
	})
	if !ok {
		return owner
	}
	taskLane, err := sink.Lane(ctx, task)
	if err != nil || !config.PanewireLane(taskLane) {
		return owner
	}
	_, job, hasJob, err := s.boundJob(ctx, task)
	if err != nil || !hasJob {
		return owner
	}
	author := jobLane(job)
	if trailer != "" && taskLane == trailer && job.OwnerLane == trailer && trailer != author {
		return trailer
	}
	// An unconfirmed trailer (it names the author, say) does not decide the owner.
	// The task lane still does when the job names it as owner and it is not the
	// author's lane; with no trailer, any task lane that is not the author's counts.
	if trailer != "" {
		if taskLane == job.OwnerLane && taskLane != author {
			return taskLane
		}
		return owner
	}
	if taskLane != author {
		return taskLane
	}
	return owner
}

// designLane returns the PR's design lane for holds that need a person: the
// lane the PR names outright (its Mergewake-Notify-Lane trailer) or its
// task's lane, then the repo's lane. The desk takes it only when no lane
// resolves, i.e. a repo with no design session.
func (s *Service) designLane(ctx context.Context, r config.Repo, pr github.Pull) string {
	desk := s.deskLane()
	if task, err := s.prTask(ctx, r, pr); err == nil {
		if lane, _, err := s.explicitLane(ctx, r, pr, task, desk); err == nil && lane != "" {
			return lane
		}
	}
	return s.ownerLane(r)
}

// emitSafe replaces every control byte and rune (0x00-0x1f, 0x7f-0x9f) with a
// space: panewire's `emit --text` refuses any of them with exit 2 (emit.go:
// 481-491 at panewire 1b4d7b7), so a lane event's text is one line of printable
// runes.
func emitSafe(s string) string {
	return strings.Map(func(r rune) rune {
		if r <= 0x1f || (r >= 0x7f && r <= 0x9f) {
			return ' '
		}
		return r
	}, s)
}

// ladderHoldClause tells the hold's design lane where the ladder step stands:
// owed since its first call (with the deferred reason and expiry while panewire
// defers it), or that the author stepped up. It is "" otherwise.
func ladderHoldClause(st roundRuleState) string {
	switch {
	case st.LadderLanded:
		return "; author stepped up"
	case st.ladderOwedNow():
		clause := "; ladder step owed since " + st.ladderOwedAt().UTC().Format(time.RFC3339)
		if st.LadderDeferredReason != "" || st.LadderDeferredExpires != "" {
			clause += fmt.Sprintf(" (deferred: %s, expires %s)", st.LadderDeferredReason, st.LadderDeferredExpires)
		}
		return clause
	}
	return ""
}

func round5DecisionText(r config.Repo, pr github.Pull, hold, round, step int, open []github.ReviewThread, ladder string) string {
	head := emitSafe(fmt.Sprintf("<!-- mergewake-round-hold --> [mergewake] ESC %s#%d | hold %d at round %d", r.Name, pr.Number, hold, round))
	if hold > 1 && step > 0 {
		head += fmt.Sprintf(" (re-hold every %d rounds after a release)", step)
	}
	head += fmt.Sprintf(" | round %d ended without a pass (%d open finding(s))", round, len(open))
	choices := " | choices: 1) take the part that keeps drawing critical/high findings out of the PR: back to main's behaviour, its own ticket, the rest merges (one redesign of that part inside the PR at most; after it, take it out) or 2) one SS consult on the design | reply with PR comment: Mergewake-Round-Hold: release"
	ladder = clip(emitSafe(ladder), max(0, findingsLaneText-len(head)-len(choices)))

	var details strings.Builder
	for i, t := range open {
		if len(t.Comments) == 0 {
			continue
		}
		first := t.Comments[0]
		sev := github.ThreadSeverity(first.Author, first.Body)
		item := emitSafe(fmt.Sprintf("; finding %d: %s %s:%d %s", i+1, sev, t.Path, t.Line, t.ID))
		if len(head)+details.Len()+len(item)+len(ladder)+len(choices) > findingsLaneText {
			break
		}
		details.WriteString(item)
	}
	return clip(head+details.String()+ladder+choices, findingsLaneText)
}

func (s *Service) issueComments(ctx context.Context, repo string, n int) (comments []github.IssueComment, err error) {
	if s.GH == nil {
		return nil, nil
	}
	defer func() {
		if r := recover(); r != nil {
			comments, err = nil, fmt.Errorf("panic fetching issue comments: %v", r)
		}
	}()
	return s.GH.IssueComments(ctx, repo, n)
}

// refreshRoundHold anchors legacy state and checks for a release. The round
// count is read lazily so an active hold with no release does not need history.
func (s *Service) refreshRoundHold(ctx context.Context, r config.Repo, pr github.Pull, st *roundRuleState, dryRun bool, currentRound func() (int, error)) error {
	legacy := st.HoldCount == 0
	if legacy {
		round, err := currentRound()
		if err != nil {
			return err
		}
		st.HoldCount = 1
		st.HoldRound = round
		if st.released() {
			st.HoldReleaseRound = round
		}
		if !dryRun {
			if err := s.saveRoundRuleState(r.Name, pr.Number, *st); err != nil {
				return fmt.Errorf("%w: anchor legacy round hold: %v", errRoundHoldState, err)
			}
		}
	}
	if st.released() {
		return nil
	}

	comments, err := s.issueComments(ctx, r.Name, pr.Number)
	if err != nil {
		return nil
	}
	if !st.baselineCaptured() {
		st.setHeld(st.HoldAt, comments)
		if !dryRun {
			if err := s.saveRoundRuleState(r.Name, pr.Number, *st); err != nil {
				return fmt.Errorf("%w: save round hold baseline: %v", errRoundHoldState, err)
			}
		}
		return nil
	}
	// Legacy states only recorded a count. An empty baseline also works
	// with count zero: all conversation comments are then eligible.
	if st.HoldCommentWatermark == 0 {
		comments = comments[min(len(comments), st.commentCount()):]
	}
	released, by := checkRoundHoldRelease(comments, st.HoldCommentWatermark)
	if !released {
		return nil
	}
	round := st.HoldRound
	if !legacy {
		round, err = currentRound()
		if err != nil {
			return err
		}
	}
	st.setReleased(true, by)
	st.HoldReleaseRound = round
	if dryRun {
		return nil
	}
	if err := s.saveRoundRuleState(r.Name, pr.Number, *st); err != nil {
		return fmt.Errorf("%w: save round hold release: %v", errRoundHoldState, err)
	}
	_ = s.audit(r.Name, auditRoundHoldRelease, map[string]any{"pr": pr.Number, "by": by, "hold": st.HoldCount}, false)
	return nil
}

// isRoundHoldActive checks whether PR is held under round hold and not
// released. A hold it cannot read or refresh counts as active.
func (s *Service) isRoundHoldActive(ctx context.Context, r config.Repo, pr github.Pull) bool {
	defer lockPath(s.roundRuleFile(r.Name, pr.Number))()
	st, err := s.readRoundRuleState(r.Name, pr.Number)
	if err != nil {
		s.roundRuleStateError(r.Name, pr.Number, err, false)
		return true
	}
	if !st.held() {
		return false
	}
	err = s.refreshRoundHold(ctx, r, pr, &st, false, func() (int, error) {
		history, err := s.GH.ReviewHistory(ctx, r.Name, pr.Number, s.Config.Review.Login)
		if err != nil {
			return 0, err
		}
		counted, err := s.countedHistory(ctx, r, pr, history)
		if err != nil {
			return 0, err
		}
		round, _ := reviewRounds(counted)
		return round, nil
	})
	return err != nil || !st.released()
}

// checkRoundHoldGate evaluates the round hold condition during gate evaluation.
func (s *Service) checkRoundHoldGate(ctx context.Context, r config.Repo, pr github.Pull, fb github.ReviewFeedback, rounds int, reviewed bool, v *gateVerdict, dryRun bool) error {
	defer lockPath(s.roundRuleFile(r.Name, pr.Number))()
	st, err := s.readRoundRuleState(r.Name, pr.Number)
	if err != nil {
		return err
	}
	open, _, err := s.roundEndsWithoutPass(ctx, r, pr, fb)
	if err != nil {
		return err
	}

	threshold := s.Config.Review.RoundRuleHold()
	due := rounds >= threshold
	if st.held() {
		if err := s.refreshRoundHold(ctx, r, pr, &st, dryRun, func() (int, error) { return rounds, nil }); err != nil {
			return err
		}
		due = st.released() && st.reholdDue(rounds, s.Config.Review.RoundRuleReholdEvery())
	}

	if reviewed && open && due {
		comments, err := s.issueComments(ctx, r.Name, pr.Number)
		if err != nil {
			return fmt.Errorf("read round hold release baseline: %w", err)
		}
		if st.HoldCount == 0 {
			// A delayed decision keeps the threshold from when hold 1 began.
			// That suffix is at or below the first hold round and cannot
			// collide with the actual round of a later hold.
			st.HoldFirstThreshold = threshold
		}
		st.setHeld(s.now().UTC(), comments)
		st.setReleased(false, "")
		st.setEventSent(false)
		st.HoldCount++
		st.HoldRound = rounds
		if !dryRun {
			if err := s.saveRoundRuleState(r.Name, pr.Number, st); err != nil {
				return fmt.Errorf("%w: save round hold state: %v", errRoundHoldState, err)
			}
			_ = s.audit(r.Name, auditRoundHold, map[string]any{"pr": pr.Number, "hold": st.HoldCount, "round": rounds}, false)
		}
	}
	if st.held() && !st.released() {
		blockRoundHold(v)
	}
	return nil
}

func (st roundRuleState) reholdDue(rounds, step int) bool {
	return step > 0 && rounds > st.HoldReleaseRound && rounds-st.HoldRound >= step
}

func blockRoundHold(v *gateVerdict) {
	v.Reasons = append(v.Reasons, "round_hold")
	v.Review.Block = "round_hold"
	v.Review.Hold = "round_hold"
	v.State = prstatus.Blocked
}

// sendRound5Decision sends exactly one decision event for compatibility.
func (s *Service) sendRound5Decision(ctx context.Context, r config.Repo, pr github.Pull, fb github.ReviewFeedback, rounds int, o Options) error {
	return s.sendRoundHoldDecision(ctx, r, pr, fb, rounds, o)
}

// sendRoundHoldDecision sends exactly one decision event to the design lane if round hold ends without a pass.
func (s *Service) sendRoundHoldDecision(ctx context.Context, r config.Repo, pr github.Pull, fb github.ReviewFeedback, rounds int, o Options) error {
	defer lockPath(s.roundRuleFile(r.Name, pr.Number))()
	st, err := s.readRoundRuleState(r.Name, pr.Number)
	if err != nil {
		return err
	}
	if st.eventSent() || st.released() {
		return nil
	}
	_, openThreads, err := s.roundEndsWithoutPass(ctx, r, pr, fb)
	if err != nil {
		return err
	}
	if !st.held() {
		return nil
	}

	lane := s.designLane(ctx, r, pr)
	if !config.PanewireLane(lane) {
		// panewire refuses a lane outside its rule; the desk takes the event.
		lane = s.deskLane()
	}
	if st.HoldCount == 0 {
		st.HoldCount = 1
		st.HoldRound = rounds
	}
	idRound := st.HoldRound
	if st.HoldCount == 1 {
		idRound = st.HoldFirstThreshold
		if idRound == 0 {
			idRound = s.Config.Review.RoundRuleHold()
		}
	}
	text := round5DecisionText(r, pr, st.HoldCount, st.HoldRound, s.Config.Review.RoundRuleReholdEvery(), openThreads, ladderHoldClause(st))
	eventID := fmt.Sprintf("mergewake-round-hold-%s-%d-%d", r.Name, pr.Number, idRound)

	if o.Reporting() {
		reportCtx, cancel := reportContext(ctx)
		defer cancel()
		if err := s.Notifier.Notify(reportCtx, integrations.Event{
			ID:   eventID,
			Lane: lane,
			Type: "decision",
			Text: text,
		}); err != nil {
			return err
		}
		st.setEventSent(true)
		return s.saveRoundRuleState(r.Name, pr.Number, st)
	}
	return nil
}
