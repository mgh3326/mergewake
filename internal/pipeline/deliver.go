package pipeline

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/mgh3326/mergewake/internal/config"
	"github.com/mgh3326/mergewake/internal/fsutil"
	"github.com/mgh3326/mergewake/internal/github"
	"github.com/mgh3326/mergewake/internal/integrations"
	"github.com/mgh3326/mergewake/internal/policy"
)

// Review findings go to the job-bound author lane. An unresolved delivery
// reaches the desk only after its configured age or number of distinct heads.
// Inbox acknowledgment stops reminders, while a disposition stops aging.

// findingsLaneText bounds the event text: panewire refuses a lane.event over
// 2048 bytes.
const findingsLaneText = 2000

const ladderOwnerScope = "ladder-owner"

// findingsDelivery is one delivered lane event and how it stands.
type findingsDelivery struct {
	ID   string `json:"id"`
	PR   int    `json:"pr"`
	Head string `json:"head"`
	// Scope is "author" for in-scope findings (ACK tracked) or "owner" for
	// out-of-scope ones handed back once. "ladder-owner" is a copy during a hold.
	Scope       string    `json:"scope"`
	Threads     []string  `json:"threads"`
	Lane        string    `json:"lane"`
	Via         string    `json:"via"`
	Owner       string    `json:"owner"`
	Text        string    `json:"text"`
	SentAt      time.Time `json:"sent_at"`
	ResentAt    time.Time `json:"resent_at,omitzero"`
	ReroutedAt  time.Time `json:"rerouted_at,omitzero"`
	EscalatedAt time.Time `json:"escalated_at,omitzero"`
	AckedAt     time.Time `json:"acked_at,omitzero"`
	// AckBy is "inbox" for a `panewire inbox ack`, "disposition" when every
	// named thread was answered or resolved first.
	AckBy string   `json:"ack_by,omitempty"`
	Heads []string `json:"heads,omitempty"`
}

// pendingFinding is one thread a delivery names.
type pendingFinding struct {
	thread   string
	severity string
	path     string
	line     int
	link     string
	blocking bool
	// note is a refused dispositions line the author is told about in this
	// delivery; noteKey identifies it in the dispositions ledger. A finding
	// with an empty thread is a note alone (see dispositionNote).
	note    string
	noteKey string
}

// findingsRoute is where a PR's findings go: the author lane and the owning
// lane escalations and out-of-scope findings go to.
type findingsRoute struct {
	lane, via      string
	owner          string
	resolvedAuthor bool
	failedHosts    []string
	// ambiguous names the several other live panes on the PR's branch when
	// the bound lane was kept (see boundAuthorLane); the caller audits them.
	ambiguous []string
	// finished names the bound lane when its job is terminal and no host shows
	// a pane for it, whether or not a takeover then won (see boundAuthorLane).
	finished string
	// unknown is set when the bound job's liveness could not be checked on
	// every host, so the bound lane was kept without knowing it is live.
	unknown bool
}

// DeliverFindings sends the PR's undelivered review findings to its author
// lane and follows up deliveries nobody acknowledged. Dry-run records the
// decisions without sending or writing state; shadow still delivers, since
// telling a lane is not merging.
func (s *Service) DeliverFindings(ctx context.Context, r config.Repo, n int, o Options) (retErr error) {
	defer func() {
		if retErr != nil {
			retErr = errors.Join(retErr, s.audit(r.Name, auditFindingsError, map[string]any{"pr": n, "error": integrations.Detail(retErr)}, o.DryRun))
		}
	}()
	if !s.Config.Daemon.PR.Findings.On() {
		return nil
	}
	ctx = WithAuthorScan(ctx)
	pr, e := s.GH.Pull(ctx, r.Name, n)
	if e != nil {
		return e
	}
	if pr.State != "open" || pr.Draft || pr.Base.Ref != r.Branch {
		return nil
	}
	fb, e := s.GH.ReviewFeedback(ctx, r.Name, n)
	if e != nil {
		return e
	}
	// The dispositions blocks in the conversation answer threads as replies
	// do, so the feedback this pass judges carries them folded in.
	rawFB := fb
	fixes := s.fixVerifier(ctx, r.Name, pr)
	check := dispositionCheck{
		fixes: fixes, defers: s.deferTaskRule(ctx, r, pr),
		own: policy.NormalizeAuthor(s.Config.Review.Login), fleet: s.Config.Review.FleetAuthors,
	}
	fb, _, blocks, dispErr := s.foldDispositionsPassWithBlocks(ctx, r, pr, rawFB, check, o.Reporting())
	// Accepted defers on money/order paths notify the design lane after the
	// rest of the pass, independently of an author delivery failure; a failed
	// notice is audited and never fails the pass. A closure observed during
	// the pass stops the notice as it stops delivery.
	noticeClosed := false
	defer func() {
		if o.Reporting() && !noticeClosed {
			s.sendDeferNotices(ctx, r, pr, rawFB, blocks, check, "open", o)
		}
	}()
	done, e := s.GH.ReviewClaimed(ctx, r.Name, n, pr.Head.SHA+"-done")
	if errors.Is(e, github.ErrPollSkipped) {
		done, e = false, nil
	}
	if e != nil {
		return e
	}
	ledger, e := s.loadDeliveries(r.Name)
	if e != nil {
		return e
	}
	verify := fixes.verified
	history, _ := s.GH.ReviewHistory(ctx, r.Name, n, s.Config.Review.Login)
	var rounds int
	counted, roundsErr := s.countedHistory(ctx, r, pr, history)
	roundsVerified := roundsErr == nil
	if roundsVerified {
		rounds, _ = reviewRounds(counted)
	}
	openBlockingThreads, openAboveLowThreads := s.openFindings(ctx, r, pr, fb)
	openBlocking := len(openBlockingThreads) > 0
	var followErr error
	// A head's review outcome is recorded once its review ends, for the
	// head-after-clean row of the next head (head_trail.go). It never holds
	// the deliveries below.
	if done {
		followErr = errors.Join(followErr, s.trackHead(ctx, r, pr, !openBlocking, s.openLowerFindings(fb, verify), o))
	}
	st, e := s.readRoundRuleState(r.Name, n)
	if e != nil {
		return errors.Join(followErr, e)
	}
	consultRound := s.Config.Review.RoundRuleConsult()
	ladderRound := s.Config.Review.RoundRuleLadder()
	// Persist the ladder transition before processing prior deliveries: a
	// resend due on this same pass must observe the hold started by this round.
	startLadder := roundsVerified && done && rounds >= ladderRound && openBlocking && !st.escalated()
	ladderCall := startLadder
	if st.ladderOwedNow() {
		ladderCall = st.ladderCallDue(pr.Head.SHA, done)
	}
	ladderLanded := false
	if ladderCall || st.ladderNoticesOwed() {
		ladderLanded = s.escalateAuthorLadder(ctx, r, pr, fb, o, ladderRound, done, &st)
	}
	// A newly observed closure ends this pass before follow-up resends,
	// consult work, or disposition notes can send findings to the old author.
	if st.ladderSkippedClosedThisPass {
		noticeClosed = true
		return errors.Join(followErr, dispErr)
	}
	if st.ladderPreflightFailedThisPass {
		return errors.Join(followErr, dispErr, st.ladderPreflightErr)
	}
	// A follow-up that cannot read an ACK or send is reported after this
	// pass's new deliveries, so an unreachable hub never holds new findings.
	// ACKs are still read before the active-hold check in followUpDeliveries.
	changed, followErr2 := s.followUpDeliveries(ctx, r, pr, fb, ledger, o, verify, ladderLanded)
	followErr = errors.Join(followErr, followErr2, dispErr)
	inScope, outScope := s.undeliveredFindings(pr, fb, ledger, done, verify)
	// The hub consult (review.round_rule.hub_consult) replaces the author
	// directive: while it is queued or running inside the wait this round's
	// findings stay undelivered; its outcome becomes the delivery's
	// directive line. The step runs on every pass, so an outstanding consult
	// is advanced whatever the current round or done marker says.
	// It is owed on a round that ended with any open finding above low
	// (operator decision 250: no consult for an all-low round), while the
	// OFF path keeps the round rule's blocking bar.
	consultOn := s.Config.Review.RoundRule.HubConsult
	consultOwed, consultThreads := openBlocking, openBlockingThreads
	if consultOn {
		consultOwed, consultThreads = len(openAboveLowThreads) > 0, openAboveLowThreads
	}
	consultDirective := ""
	consultPending := false
	if consultOn {
		// Persisted consults keep advancing through transient round-count
		// failures. An unverified count cannot start a new consult, so present
		// this pass as not done to the trigger check below.
		consultDirective, consultPending = s.hubConsultStep(ctx, r, pr, fb, o, &st, done && roundsVerified, rounds, consultOwed)
	}
	// With the hub consult on, a forced delivery is owed only for an outcome the
	// consult step settled on this pass (a row carried across a push included:
	// it names its head); nothing else leaves a line to say, and the open
	// findings are not re-delivered on every pass.
	forceDirective := done && rounds >= consultRound && consultOwed && !st.directiveSent() && len(inScope) == 0 && !consultPending
	if consultOn {
		forceDirective = forceDirective && consultDirective != ""
	}
	if forceDirective {
		for _, t := range consultThreads {
			first := t.Comments[0]
			inScope = append(inScope, pendingFinding{
				thread:   t.ID,
				severity: github.ThreadSeverity(first.Author, first.Body),
				path:     t.Path,
				line:     t.Line,
				link:     first.URL,
				blocking: true,
			})
		}
	}
	// Refused dispositions lines go to the author with the next delivery, on
	// their thread when it still holds (see dispositionNoteFindings).
	notes, noteErr := s.dispositionNoteFindings(r.Name, pr, fb, verify, policy.NormalizeAuthor(s.Config.Review.Login), o)
	followErr = errors.Join(followErr, noteErr)
	inScope = attachDispositionNotes(inScope, notes)
	var route findingsRoute
	if len(inScope)+len(outScope) > 0 {
		var err error
		route, err = s.findingsRoute(ctx, r, pr)
		if err != nil {
			return errors.Join(followErr, err)
		}
	}
	ownerDestination := s.knownOwnerDestination(r, route.lane)
	holdCount := len(inScope)
	ladderHolding, holdErr := s.holdLadderFindings(r, pr, o, &st, ladderRound, holdCount)
	followErr = errors.Join(followErr, holdErr)
	if ladderHolding && !ownerDestination {
		inScope = nil
	}
	authorScope := "author"
	if ownerDestination && len(inScope) > 0 && !ladderLanded && st.ladderHoldStarted() && (!route.resolvedAuthor || st.ladderHoldActive(s.now())) {
		authorScope = ladderOwnerScope
		inScope = ladderOwnerFindings(pr, route.lane, inScope, ledger)
	}
	if len(inScope)+len(outScope) > 0 {
		followErr = errors.Join(followErr, s.auditAmbiguousRoute(r, pr.Number, route, o))
		for _, batch := range []struct {
			scope    string
			findings []pendingFinding
		}{{authorScope, inScope}, {"owner", outScope}} {
			if len(batch.findings) == 0 {
				continue
			}
			// A consult still queued or running holds this round's findings;
			// they go out with its outcome on a later pass. A refused handoff (rc 2)
			// releases them too: the step is settled, so no later pass expires its hold.
			consultReleased := st.LadderHoldExpired || st.LadderRefusalCode != "" || st.LadderEndedNoSuccessor || st.LadderIntact
			if consultPending && batch.scope == "author" && !consultReleased {
				continue
			}
			// The successor got this batch through escalate-author's findings
			// file: record its threads as delivered, so they are not sent again.
			if ladderLanded && batch.scope == "author" {
				kept, leftOut := ladderFindingSets(batch.findings, st.ladderKeptThreads)
				if len(kept) > 0 {
					ledger = append(ledger, s.handedOverDelivery(r, pr, route, kept))
				}
				// The findings file carries no note, so a refused line on a kept
				// thread goes out as a note alone in the left-out send. Its ledger
				// entry clears only after that send names it.
				for _, f := range kept {
					if f.noteKey != "" {
						leftOut = append(leftOut, pendingFinding{note: f.note, noteKey: f.noteKey})
					}
				}
				changed = true
				// The head's directive went with the handed-over findings: without
				// this, the forced delivery (forceDirective) would send the same
				// threads again with the directive. The handoff file carries no consult
				// outcome, so an owed consult stays owed, with its directive unsent,
				// until a delivery names that outcome.
				if !consultOn || !st.HubConsultOwed {
					st.setDirectiveSent(true, s.now().UTC())
				}
				s.keepRoundRuleState(r.Name, n, st, o.DryRun)
				if len(leftOut) > 0 {
					d, e := s.sendFindings(ctx, r, pr, route, batch.scope, leftOut, o, "", "")
					if e != nil {
						if changed && o.Reporting() {
							e = errors.Join(e, s.saveDeliveries(r.Name, n, ledger))
						}
						return errors.Join(followErr, e)
					}
					ledger = append(ledger, d)
					followErr = errors.Join(followErr, s.clearDispositionNotes(r.Name, n, leftOut, o))
				}
				continue
			}
			directive := ""
			if batch.scope == "author" && !st.directiveSent() {
				if consultOn {
					// A settled consult answers for this head: its answer, or
					// the could-not-be-had line, replaces today's directive.
					directive = consultDirective
				} else if done && rounds >= consultRound && openBlocking {
					directive = RoundDirective
				}
			}
			// The leave rule rides with an author delivery whose head has no
			// open critical/high; a head with one keeps today's delivery.
			rule := ""
			if batch.scope == "author" && !openBlocking {
				rule = leaveRuleLine
			}
			d, e := s.sendFindings(ctx, r, pr, route, batch.scope, batch.findings, o, directive, rule)
			if e != nil {
				// Keep what was already delivered; a retry of the failed batch
				// reuses its event ID, which panewire dedupes.
				if changed && o.Reporting() {
					e = errors.Join(e, s.saveDeliveries(r.Name, n, ledger))
				}
				return errors.Join(followErr, e)
			}
			if directive != "" && o.Reporting() {
				st.setDirectiveSent(true, s.now().UTC())
				if consultOn {
					// The outcome went out with the findings: nothing more is
					// owed for this head.
					st.HubConsultOwed = false
				}
				s.keepRoundRuleState(r.Name, n, st, o.DryRun)
				if consultOn {
					_ = s.audit(r.Name, auditConsultDelivered, map[string]any{"pr": n, "id": st.HubConsultID, "state": st.HubConsultState, "answer_doc": st.HubConsultAnswerDoc}, o.DryRun)
				}
			}
			ledger = append(ledger, d)
			changed = true
			followErr = errors.Join(followErr, s.clearDispositionNotes(r.Name, n, batch.findings, o))
		}
	}
	// A settled consult's task record retries on its own, even after the
	// findings went out: a transient hk failure must not lose it.
	if consultOn {
		s.hubConsultCommentRetry(ctx, r, pr, o)
	}
	if changed && o.Reporting() {
		followErr = errors.Join(followErr, s.saveDeliveries(r.Name, n, ledger))
	}
	return followErr
}

// ladderFindingSets partitions the author batch by the refs actually written
// to the successor's bounded findings file, preserving the original batch order.
func ladderFindingSets(fs []pendingFinding, keptRefs []string) (kept, leftOut []pendingFinding) {
	remaining := make(map[string]int, len(keptRefs))
	for _, ref := range keptRefs {
		remaining[ref]++
	}
	for _, f := range fs {
		if remaining[f.thread] > 0 {
			kept = append(kept, f)
			remaining[f.thread]--
		} else {
			leftOut = append(leftOut, f)
		}
	}
	return kept, leftOut
}

// ladderOwnerFindings copies unresolved threads for the owner while the
// author delivery remains owed, including when the binding is still absent at release. Author disposition notes stay with the author.
func ladderOwnerFindings(pr github.Pull, lane string, pending []pendingFinding, ledger []findingsDelivery) []pendingFinding {
	named := make(map[string]bool)
	for _, d := range ledger {
		if d.Scope == ladderOwnerScope && d.PR == pr.Number && d.Head == pr.Head.SHA && d.Lane == lane {
			for _, thread := range d.Threads {
				named[thread] = true
			}
		}
	}
	var findings []pendingFinding
	for _, f := range pending {
		if f.thread != "" && !named[f.thread] {
			f.note, f.noteKey = "", ""
			findings = append(findings, f)
		}
	}
	return findings
}

// undeliveredFindings lists the unresolved, unanswered findings no delivery
// has named yet. mergewake's own findings on the current head wait for the
// head's -done marker, so one review round goes out as one event.
func (s *Service) undeliveredFindings(pr github.Pull, fb github.ReviewFeedback, ledger []findingsDelivery, headDone bool, verify fixCheck) (inScope, outScope []pendingFinding) {
	named := map[string]bool{}
	for _, d := range ledger {
		if d.PR == pr.Number && d.Scope != ladderOwnerScope {
			for _, t := range d.Threads {
				named[t] = true
			}
		}
	}
	own := policy.NormalizeAuthor(s.Config.Review.Login)
	for _, t := range fb.Threads {
		if len(t.Comments) == 0 || t.IsResolved || t.ID == "" || named[t.ID] {
			continue
		}
		first := t.Comments[0]
		author := policy.NormalizeAuthor(first.Author)
		severity := github.ThreadSeverity(first.Author, first.Body)
		isOwn := own != "" && author == own && strings.Contains(first.Body, "<!-- mergewake-severity:")
		f := pendingFinding{thread: t.ID, severity: severity, path: t.Path, line: t.Line, link: first.URL}
		switch {
		case isOwn:
			if postedOn(first) == pr.Head.SHA && !headDone {
				continue
			}
			f.blocking = severity == "critical" || severity == "high" || severity == "blocking"
		case author == "coderabbitai" && (severity == "critical" || severity == "major"):
			f.blocking = true
		default:
			continue
		}
		if disposed(t, own, verify, s.Config.Review.FleetAuthors) {
			continue
		}
		if severity == "advisory" {
			outScope = append(outScope, f)
		} else {
			inScope = append(inScope, f)
		}
	}
	return inScope, outScope
}

// disposed reports whether finding thread t no longer needs the author: it
// is resolved, or answered by the gate's own rule — a blocking finding
// (mergewake critical/high, CodeRabbit Critical/Major) only by a verified fix
// commit or a reasoned dismissal, any other by any human answer.
func disposed(t github.ReviewThread, own string, verify fixCheck, fleet ...[]string) bool {
	if t.IsResolved {
		return true
	}
	if len(t.Comments) == 0 {
		return false
	}
	first := t.Comments[0]
	isOwn := own != "" && policy.NormalizeAuthor(first.Author) == own
	if mustFix(github.ThreadSeverity(first.Author, first.Body)) {
		return blockDisposition(t, isOwn, verify, fleet...) != ""
	}
	return answered(t, isOwn, fleet...)
}

// mustFix is a severity the author must fix or dismiss with evidence
// (mergewake critical/high, CodeRabbit Critical/Major).
func mustFix(s string) bool {
	return s == "critical" || s == "high" || s == "blocking" || s == "major"
}

// prTask reads the first Mergewake-Task trailer: PR body first, then the head
// commit. Later task lines and Closes hk references do not change it.
func (s *Service) prTask(ctx context.Context, r config.Repo, pr github.Pull) (string, error) {
	return s.prTaskWithCommits(ctx, r, pr, nil)
}

func (s *Service) prTaskWithCommits(ctx context.Context, r config.Repo, pr github.Pull, bySHA map[string]*github.Commit) (string, error) {
	tasks, err := s.prTaskTrailers(ctx, r, pr, bySHA)
	if err != nil || len(tasks) == 0 {
		return "", err
	}
	return tasks[0], nil
}

// terminalJob reports the hk job states after which the author attempt no
// longer writes to the branch.
func terminalJob(state string) bool {
	return state == "completed" || state == "escalated" || state == "lost"
}

// boundJob is the hk job bound to task and its record; ok is false when the
// task has no job. A read error is returned, never read as "no job".
func (s *Service) boundJob(ctx context.Context, task string) (job string, rec integrations.JobRecord, ok bool, err error) {
	jobs, has := s.Sink.(reapJobs)
	if task == "" || !has {
		return "", rec, false, nil
	}
	job, _, e := jobs.TaskJob(ctx, task)
	if e != nil || job == "" {
		return "", rec, false, e
	}
	rec, e = integrations.JobReadOnce(ctx, jobs, job)
	if e != nil {
		if errors.Is(e, integrations.ErrJobNotFound) {
			return "", rec, false, nil
		}
		return "", rec, false, e
	}
	return job, rec, true, nil
}

// jobLane is the first usable lane a job record names; empty when none is.
func jobLane(rec integrations.JobRecord) string {
	for _, l := range []string{rec.HubLane, rec.Lane, rec.Label} {
		if laneName.MatchString(l) {
			return l
		}
	}
	return ""
}

// boundJobLane is the lane of the job hk bound to task, as the job record
// names it; empty when the task has no job or the job no usable lane. A read
// error is returned, never read as "no job". It does not look for a takeover;
// see boundAuthorLane.
func (s *Service) boundJobLane(ctx context.Context, task string) (lane, via string, err error) {
	job, rec, ok, e := s.boundJob(ctx, task)
	if e != nil || !ok {
		return "", "", e
	}
	if lane := jobLane(rec); lane != "" {
		return lane, "task " + task + " job " + job, nil
	}
	return "", "", nil
}

// findingsRoute uses the same task/job binding as reap, without caching an
// open PR's binding. A worker or lead keeps its author lane after completion
// unless another live pane on the PR's branch has taken the PR over (see
// boundAuthorLane). A finished author (terminal job, no pane on any host) has
// no lane of its own, so the route falls through to the author pane, the
// explicit lane (see explicitLane), then the repo's desk. A route whose
// liveness cannot be checked keeps the bound lane and sets unknown. A read
// error retries without guessing.
func (s *Service) findingsRoute(ctx context.Context, r config.Repo, pr github.Pull) (findingsRoute, error) {
	desk := s.deskLane()
	rt := findingsRoute{owner: s.ownerLane(r)}
	// Open PR bindings may change, so share the reap binding interface without
	// its merged-PR cache.
	task, e := s.prTask(ctx, r, pr)
	if e != nil {
		return rt, e
	}
	al, e := s.boundAuthorLane(ctx, r, pr, task)
	if e != nil {
		return rt, e
	}
	rt.failedHosts, rt.finished, rt.unknown = al.failedHosts, al.finished, al.unknown
	if al.lane != "" {
		rt.lane, rt.via, rt.ambiguous, rt.resolvedAuthor = al.lane, al.via, al.candidates, true
		return rt, nil
	}
	pane, ok, e := s.routePane(ctx, r, pr)
	if e != nil {
		return rt, e
	}
	rt.failedHosts = append(rt.failedHosts, pane.failedHosts...)
	if ok {
		rt.lane, rt.via, rt.resolvedAuthor = pane.lane, pane.via, true
		return rt, nil
	}
	lane, via, e := s.explicitLane(ctx, r, pr, task, desk)
	if e != nil {
		return rt, e
	}
	if lane != "" {
		rt.lane, rt.via = lane, via
		return rt, nil
	}
	rt.lane, rt.via = desk, "unknown author; desk"
	return rt, nil
}

// explicitLane is the lane a PR names outright: its Mergewake-Notify-Lane
// trailer, else its task's lane unless that lane is the desk. A repo or desk
// default is not explicit. Empty when neither names a valid lane.
func (s *Service) explicitLane(ctx context.Context, r config.Repo, pr github.Pull, task, desk string) (lane, via string, err error) {
	notify, e := s.prTrailer(ctx, r, pr, "Mergewake-Notify-Lane", nil)
	if e != nil {
		return "", "", e
	}
	if laneName.MatchString(notify) {
		return notify, "notify-lane trailer", nil
	}
	if l, ok := s.Sink.(interface {
		Lane(context.Context, string) (string, error)
	}); task != "" && ok {
		lane, e := l.Lane(ctx, task)
		if e != nil {
			return "", "", e
		}
		if laneName.MatchString(lane) && lane != desk {
			return lane, "task " + task, nil
		}
	}
	return "", "", nil
}

// severityRank orders findings most severe first.
func severityRank(s string) int {
	switch s {
	case "critical":
		return 0
	case "high", "blocking":
		return 1
	case "major":
		return 2
	case "medium":
		return 3
	case "low":
		return 4
	}
	return 5
}

// leaveRuleLine is the rule (operator decision 675) an author delivery carries
// when the head has no open critical/high finding: the medium and low findings
// stay on the PR with no follow-up task, and the PR merges at this head.
const leaveRuleLine = `rule: this head has no open critical/high finding; push nothing more for its medium/low findings and file no follow-up task for them; answer each open medium thread with "r<thread> leave <reason>" in one Mergewake-Dispositions: block; only a data-loss or migration finding goes to one hk task and gets "r<thread> defer hk <id>"; the PR merges at this head once required checks pass, and a failed required check is still fixed in the PR; when you answer without a push, send your owner lane one "panewire emit --type info" event naming the PR and the head, which ends the round`

// findingsText renders one delivery: what was found, what is required and how
// to acknowledge, within the lane event bound. Findings that do not fit are
// counted, not dropped silently.
func findingsText(r config.Repo, pr github.Pull, scope, lane string, fs []pendingFinding, directive, rule string) string {
	tag := "FINDINGS"
	required := `critical/high/Major: fix commit or dismissal evidence (command+output or disproving code line); accepted replies: "Fixed in <sha>", "Dismiss: <evidence>", "Disposition: fixed <sha>", "Disposition: dismiss <evidence>", "Disposition: leave <reason>", or "Disposition: defer <hk task>" (leave and defer only for nonblocking findings); fixes require a commit in the PR after the finding; reply to every other with a disposition. A "Fixed in <sha>" reply names a test that fails on the previous reviewed head and passes on the new one, and claims only what that test shows; when no test can be written (such as for a document line or build file), say so in one clause.`
	if scope == ladderOwnerScope {
		required = "owner copy pending author delivery"
	}
	if scope == "owner" {
		tag = "OUT-OF-SCOPE"
		required = "the reviewer marked these outside the PR's Acceptance contract: the owner decides (dismiss, defer to an hk task, or widen the contract); they do not block"
	}
	named := 0
	for _, f := range fs {
		if f.thread != "" {
			named++
		}
	}
	head := fmt.Sprintf("[mergewake] %s %s#%d head=%s | %d finding(s) for lane %s: ", tag, r.Name, pr.Number, short7(pr.Head.SHA), named, lane)
	tail := " | " + required
	if rule != "" {
		tail = " | " + rule + tail
	}
	if directive != "" {
		tail = " | directive: " + directive + tail
	}
	if scope == "author" {
		tail += fmt.Sprintf(" | ack: panewire inbox list --lane %s --unread; read each item, act on it or record its disposition, then panewire inbox ack <id>; acknowledging does not resolve a finding", lane)
	}
	var b strings.Builder
	b.WriteString(head)
	k := 0
	for i, f := range fs {
		var item string
		if f.thread == "" {
			item = f.note + "; "
		} else {
			k++
			sev := f.severity
			if sev == "" {
				sev = "unrated"
			}
			ref := f.link
			if ref == "" {
				ref = f.thread
			}
			if f.blocking {
				sev += " [blocks merge]"
			}
			item = fmt.Sprintf("%d) %s %s:%d %s; ", k, sev, f.path, f.line, ref)
			if f.note != "" {
				item += f.note + "; "
			}
		}
		more := fmt.Sprintf("+%d more on the PR; ", len(fs)-i)
		if b.Len()+len(item)+len(more)+len(tail) > findingsLaneText {
			b.WriteString(more)
			break
		}
		b.WriteString(item)
	}
	text := strings.TrimSuffix(b.String(), "; ") + tail
	for len(text) > findingsLaneText || !utf8.ValidString(text) {
		text = clip(text, findingsLaneText)
	}
	return text
}

// sendFindings emits one delivery and returns its ledger record. Dry-run
// records the decision only. The event ID keys on the named threads and the
// directive only: the rule line is text, so it never changes a delivery's ID.
func (s *Service) sendFindings(ctx context.Context, r config.Repo, pr github.Pull, rt findingsRoute, scope string, fs []pendingFinding, o Options, directive, rule string) (findingsDelivery, error) {
	slices.SortStableFunc(fs, func(a, b pendingFinding) int {
		if d := severityRank(a.severity) - severityRank(b.severity); d != 0 {
			return d
		}
		if c := strings.Compare(a.path, b.path); c != 0 {
			return c
		}
		return a.line - b.line
	})
	ids := make([]string, 0, len(fs))
	for _, f := range fs {
		if f.thread != "" {
			ids = append(ids, f.thread)
		}
	}
	key := strings.Join(ids, "\n") + "\n" + directive
	// A delivery that names a refused line is a different delivery from one
	// that does not: the note keys make its event ID differ.
	for _, k := range noteKeys(fs) {
		key += "\nnote:" + k
	}
	lane, via := rt.lane, rt.via
	if scope == ladderOwnerScope {
		key += "\n" + pr.Head.SHA + "\n" + lane
	}
	sum := sha256.Sum256([]byte(key))
	d := findingsDelivery{
		ID:      fmt.Sprintf("mergewake-%s-%s-%d-%s", map[string]string{"author": "findings", "owner": "out-of-scope", ladderOwnerScope: "ladder-owner-findings"}[scope], r.Name, pr.Number, hex.EncodeToString(sum[:6])),
		PR:      pr.Number,
		Head:    pr.Head.SHA,
		Scope:   scope,
		Threads: ids,
		Lane:    lane,
		Via:     via,
		Owner:   rt.owner,
		Text:    findingsText(r, pr, scope, lane, fs, directive, rule),
		SentAt:  s.now().UTC(),
		Heads:   []string{pr.Head.SHA},
	}
	typ := "findings"
	if scope == "owner" {
		typ = "info"
	}
	if rt.via == "unknown author; desk" {
		typ = "decision"
	}
	if o.Reporting() {
		reportCtx, cancel := reportContext(ctx)
		defer cancel()
		if e := s.Notifier.Notify(reportCtx, integrations.Event{ID: d.ID, Text: d.Text, Lane: lane, Type: typ}); e != nil {
			return d, fmt.Errorf("findings delivery to %s: %w", lane, e)
		}
	}
	if e := s.audit(r.Name, auditFindingsDelivered, d, o.DryRun); e != nil {
		return d, e
	}
	if len(rt.failedHosts) > 0 || rt.unknown {
		fields := map[string]any{"pr": pr.Number, "failed_hosts": rt.failedHosts, "lane": lane, "via": via, "candidates": rt.ambiguous}
		if rt.unknown {
			fields["liveness"] = "unknown"
		}
		return d, s.audit(r.Name, auditFindingsRoutePartial, fields, o.DryRun)
	}
	return d, nil
}

// handedOverDelivery records an author batch that escalate-author handed to the
// successor through its findings file. The row keeps the threads from a second
// send to the old author: it is acked at once (AckBy "escalate-author"), so no
// re-send follows it. An ESC still follows open threads past the escalation
// window, as for any delivery.
func (s *Service) handedOverDelivery(r config.Repo, pr github.Pull, rt findingsRoute, fs []pendingFinding) findingsDelivery {
	ids := make([]string, len(fs))
	for i, f := range fs {
		ids[i] = f.thread
	}
	sum := sha256.Sum256([]byte(strings.Join(ids, "\n") + "\n" + pr.Head.SHA + "\nescalate-author"))
	now := s.now().UTC()
	return findingsDelivery{
		ID:      fmt.Sprintf("mergewake-handed-over-%s-%d-%s", r.Name, pr.Number, hex.EncodeToString(sum[:6])),
		PR:      pr.Number,
		Head:    pr.Head.SHA,
		Scope:   "author",
		Threads: ids,
		Lane:    rt.lane,
		Via:     "escalate-author",
		Owner:   rt.owner,
		Text:    fmt.Sprintf("[mergewake] findings for %s#%d went to the successor through escalate-author", r.Name, pr.Number),
		SentAt:  now,
		AckedAt: now,
		AckBy:   "escalate-author",
		Heads:   []string{pr.Head.SHA},
	}
}

// ackReader is the notifier side that can tell which events a lane
// acknowledged (integrations.Panewire).
type ackReader interface {
	AckedEvents(ctx context.Context, lane string) (map[string]bool, error)
}

// followUpDeliveries resends an unacknowledged delivery once. Every unresolved
// delivery keeps aging, including one acknowledged in the inbox.
// landed is set on the pass whose escalate-author call landed a successor: the
// successor already holds these findings, so no old-author resend runs on that
// pass, even though the landing ended the owed step's hold.
func (s *Service) followUpDeliveries(ctx context.Context, r config.Repo, pr github.Pull, fb github.ReviewFeedback, ledger []findingsDelivery, o Options, verify fixCheck, landed bool) (bool, error) {
	reader, canRead := s.Notifier.(ackReader)
	window := s.Config.Daemon.PR.Findings.AckWindow()
	now := s.now().UTC()
	threads := map[string]github.ReviewThread{}
	for _, t := range fb.Threads {
		threads[t.ID] = t
	}
	own := policy.NormalizeAuthor(s.Config.Review.Login)
	changed := false
	var errs []error
	// One inbox read per lane per pass, however many deliveries it holds.
	inboxes := map[string]map[string]bool{}
	inboxErr := map[string]error{}
	// The author route is resolved at most once per pass, and only when a
	// re-send needs it, so a re-send follows a takeover (see boundAuthorLane).
	var route findingsRoute
	var routeErr error
	routed := false
	resolve := func() error {
		if !routed {
			route, routeErr = s.findingsRoute(ctx, r, pr)
			routed = true
			if routeErr == nil {
				errs = append(errs, s.auditAmbiguousRoute(r, pr.Number, route, o))
			}
		}
		return routeErr
	}
	for i := range ledger {
		d := &ledger[i]
		if d.PR != pr.Number || d.Scope != "author" || d.AckBy == "disposition" || !d.EscalatedAt.IsZero() {
			continue
		}
		// A delivery that names no thread (a refused line with no thread to
		// name) is answered only by its author's ACK, not by a vacuous disposition.
		done := len(d.Threads) > 0
		for _, id := range d.Threads {
			if t, ok := threads[id]; ok && !disposed(t, own, verify, s.Config.Review.FleetAuthors) {
				done = false
				break
			}
		}
		if done {
			d.AckedAt, d.AckBy, changed = now, "disposition", true
			continue
		}
		owner := s.ownerLane(r)
		if d.Owner != owner {
			d.Owner = owner
			changed = true
		}
		if len(d.Heads) == 0 {
			d.Heads = []string{d.Head}
			changed = true
		}
		if !slices.Contains(d.Heads, pr.Head.SHA) {
			d.Heads = append(d.Heads, pr.Head.SHA)
			changed = true
		}
		aged := now.Sub(d.SentAt) >= s.Config.Daemon.PR.Findings.EscalationWindow() || (s.Config.Daemon.PR.Findings.EscalationRounds() > 0 && len(d.Heads) >= s.Config.Daemon.PR.Findings.EscalationRounds())
		if aged {
			text := fmt.Sprintf("[mergewake] ESC %s#%d | findings still open after %d head rounds and %s | %s", r.Name, pr.Number, len(d.Heads), now.Sub(d.SentAt).Round(time.Minute), d.Text)
			if o.Reporting() && d.Owner != "" && d.Owner != d.Lane {
				nctx, cancel := reportContext(ctx)
				e := s.Notifier.Notify(nctx, integrations.Event{ID: d.ID + "-escalated", Text: clip(text, findingsLaneText), Lane: d.Owner, Type: "decision"})
				cancel()
				if e != nil {
					errs = append(errs, e)
					continue
				}
			}
			d.EscalatedAt, changed = now, true
			errs = append(errs, s.audit(r.Name, auditFindingsEscalated, map[string]any{"pr": d.PR, "id": d.ID, "lane": d.Lane, "owner": d.Owner}, o.DryRun))
			continue
		}
		if !d.AckedAt.IsZero() || !canRead {
			continue
		}
		inbox, read := inboxes[d.Lane]
		if !read && inboxErr[d.Lane] == nil {
			var e error
			if inbox, e = reader.AckedEvents(ctx, d.Lane); e != nil {
				inboxErr[d.Lane] = e
				errs = append(errs, s.audit(r.Name, auditFindingsAckUnavailable, map[string]any{"pr": d.PR, "lane": d.Lane, "error": integrations.Detail(e)}, o.DryRun))
			} else {
				inboxes[d.Lane] = inbox
			}
		}
		if inboxErr[d.Lane] != nil {
			// Without an ACK reading, re-sending or escalating would guess.
			continue
		}
		acked := inbox[d.ID] || inbox[d.ID+"-resend"] || inbox[d.ID+"-reroute"]
		switch {
		case acked:
			d.AckedAt, d.AckBy, changed = now, "inbox", true
			errs = append(errs, s.audit(r.Name, auditFindingsAcked, map[string]any{"pr": d.PR, "id": d.ID, "lane": d.Lane, "head": d.Head}, o.DryRun))
		case d.ResentAt.IsZero() && now.Sub(d.SentAt) >= window:
			if landed {
				continue
			}
			if st, err := s.readRoundRuleState(r.Name, pr.Number); err != nil {
				errs = append(errs, err)
				continue
			} else if st.ladderHoldActive(now) {
				continue
			}
			if err := resolve(); err != nil {
				// A route read error retries the re-send; it never reroutes it.
				errs = append(errs, err)
				continue
			}
			to, text, typ := d.Lane, d.Text, "findings"
			moved := route.lane != d.Lane
			if moved {
				to, text = route.lane, retargetLane(d.Text, d.Lane, route.lane)
				if route.via == "unknown author; desk" {
					typ = "decision"
				}
			}
			if o.Reporting() {
				reportCtx, cancel := reportContext(ctx)
				e := s.Notifier.Notify(reportCtx, integrations.Event{ID: d.ID + "-resend", Text: resendText(text, window), Lane: to, Type: typ})
				cancel()
				if e != nil {
					errs = append(errs, fmt.Errorf("findings re-send to %s: %w", to, e))
					continue
				}
			}
			if moved {
				errs = append(errs, s.audit(r.Name, auditFindingsRouteChanged, map[string]any{"pr": d.PR, "from": d.Lane, "to": to, "via": route.via}, o.DryRun))
				d.Lane, d.Via, d.Text = to, route.via, text
			}
			d.ResentAt, changed = now, true
			errs = append(errs, s.audit(r.Name, auditFindingsResent, map[string]any{"pr": d.PR, "id": d.ID, "lane": d.Lane}, o.DryRun))
		case !d.ResentAt.IsZero() && d.ReroutedAt.IsZero():
			if landed {
				continue
			}
			if st, err := s.readRoundRuleState(r.Name, pr.Number); err != nil {
				errs = append(errs, err)
				continue
			} else if st.ladderHoldActive(now) {
				continue
			}
			// The author this delivery went to has finished and left no pane:
			// send it once to the lane the route names now.
			if err := resolve(); err != nil {
				errs = append(errs, err)
				continue
			}
			if route.finished != d.Lane || route.lane == "" || route.lane == d.Lane {
				continue
			}
			text, typ := retargetLane(d.Text, d.Lane, route.lane), "findings"
			if route.via == "unknown author; desk" {
				typ = "decision"
			}
			if o.Reporting() {
				reportCtx, cancel := reportContext(ctx)
				e := s.Notifier.Notify(reportCtx, integrations.Event{ID: d.ID + "-reroute", Text: resendText(text, window), Lane: route.lane, Type: typ})
				cancel()
				if e != nil {
					errs = append(errs, fmt.Errorf("findings reroute to %s: %w", route.lane, e))
					continue
				}
			}
			errs = append(errs, s.audit(r.Name, auditFindingsRouteChanged, map[string]any{"pr": d.PR, "from": d.Lane, "to": route.lane, "via": route.via}, o.DryRun))
			d.Lane, d.Via, d.Text, d.ReroutedAt, changed = route.lane, route.via, text, now, true
		}
	}
	return changed, errors.Join(errs...)
}

// auditAmbiguousRoute records one findings-route-ambiguous row when the route
// kept its bound lane while several other live panes sat on the PR's branch.
func (s *Service) auditAmbiguousRoute(r config.Repo, pr int, rt findingsRoute, o Options) error {
	if len(rt.ambiguous) == 0 {
		return nil
	}
	return s.audit(r.Name, auditFindingsRouteAmbiguous, map[string]any{"pr": pr, "candidates": rt.ambiguous}, o.DryRun)
}

// retargetLane names the new lane in a stored FINDINGS text: the lane in its
// header and in its ack command.
func retargetLane(text, from, to string) string {
	text = strings.Replace(text, "for lane "+from+":", "for lane "+to+":", 1)
	return strings.ReplaceAll(text, "--lane "+from+" ", "--lane "+to+" ")
}

// resendText marks a re-send in the event text, within the lane event bound.
func resendText(text string, window time.Duration) string {
	marked := strings.Replace(text, "[mergewake] FINDINGS", fmt.Sprintf("[mergewake] FINDINGS (re-sent: no ack in %s)", window), 1)
	if len(marked) > findingsLaneText {
		return text
	}
	return marked
}

func (s *Service) deliveriesFile(repo string) string {
	return filepath.Join(s.state(repo), "findings-deliveries.json")
}

func (s *Service) loadDeliveries(repo string) ([]findingsDelivery, error) {
	var ds []findingsDelivery
	if found, e := fsutil.ReadJSON(s.deliveriesFile(repo), &ds); found && e != nil {
		return nil, fmt.Errorf("%s: %w", s.deliveriesFile(repo), e)
	} else if e != nil {
		return nil, e
	}
	return ds, nil
}

// saveDeliveries writes PR n's deliveries from ledger into the file. A pass
// loads the file, sends over the network and only then saves, so another PR's
// pass of the same repository may have saved in between: the save rereads the
// file under its lock and replaces only PR n's entries, keeping every other
// PR's as the file now holds them. It keeps the deliveries of the last 30 days,
// newest 1000 at most.
func (s *Service) saveDeliveries(repo string, n int, ledger []findingsDelivery) error {
	defer lockPath(s.deliveriesFile(repo))()
	stored, e := s.loadDeliveries(repo)
	if e != nil {
		return e
	}
	mine := map[string]findingsDelivery{}
	var order []string
	for _, d := range ledger {
		if d.PR == n {
			if _, dup := mine[d.ID]; !dup {
				order = append(order, d.ID)
			}
			mine[d.ID] = d
		}
	}
	ds := make([]findingsDelivery, 0, len(stored)+len(order))
	for _, d := range stored {
		if m, ok := mine[d.ID]; ok && d.PR == n {
			ds = append(ds, m)
			delete(mine, d.ID)
			continue
		}
		ds = append(ds, d)
	}
	for _, id := range order {
		if d, ok := mine[id]; ok {
			ds = append(ds, d)
		}
	}
	cutoff := s.now().Add(-30 * 24 * time.Hour)
	ds = slices.DeleteFunc(ds, func(d findingsDelivery) bool { return d.SentAt.Before(cutoff) })
	if len(ds) > 1000 {
		ds = ds[len(ds)-1000:]
	}
	return fsutil.WriteJSON(s.deliveriesFile(repo), ds)
}
