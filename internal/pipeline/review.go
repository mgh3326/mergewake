package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/mgh3326/mergewake/internal/config"
	"github.com/mgh3326/mergewake/internal/daemon"
	"github.com/mgh3326/mergewake/internal/github"
	"github.com/mgh3326/mergewake/internal/integrations"
	"github.com/mgh3326/mergewake/internal/outcomes"
	"github.com/mgh3326/mergewake/internal/tracing"
)

var ErrReviewUnavailable = errors.New("review unavailable")

// ErrReviewRateLimited reports a review post wait with no completed review.
// The daemon must leave the PR unsettled until the retry deadline.
var ErrReviewRateLimited = errors.New("review rate limited")

// ErrReviewHeld reports an evaluation that ended held: the round hold keeps
// its review back. Nothing failed, but no review completed, so the PR must be
// evaluated again once the hold clears, not settled as unchanged.
var ErrReviewHeld = errors.New("review held")

// ErrReviewQuotaStopped reports an evaluation whose only outcome was a quota
// stop: panewire stopped its reviewer on an exhausted pool before it produced
// a result. Nothing failed, but no review completed, so the retry waits for
// the pool's reset and the PR must not be settled as unchanged.
var ErrReviewQuotaStopped = errors.New("review quota stopped")

// ErrReviewPending reports an evaluation that produced no result because a
// reviewer is still running or another host holds the pass claim. Nothing
// failed, but no review completed, so the PR must not be settled as unchanged
// and its revisit timers stay armed for the reviewer's finish or deadline.
var ErrReviewPending = errors.New("review pending")

const familyRequired = "author family required via --author-family, a Mergewake-Author-Family trailer in the PR body or head commit, or a known commit author"

var familyValue = regexp.MustCompile(`^[a-zA-Z0-9_-]+$`)

var coAuthorTrailer = regexp.MustCompile(`(?im)^Co-Authored-By:\s*([^<>\r\n]+?)\s*<([^<>\r\n]*)>`)

var lensFocus = map[string]string{
	"correctness": "correctness and regressions: logic errors, broken edge cases, and behaviour the diff changes without covering evidence",
	"state-risk":  "state, migration, security and deploy risk: irreversible mutations, data loss, secret or auth exposure, unsafe rollout and recovery gaps",
}

// singleLens names the lens of a pass in a repo that runs one pass: it covers
// the whole review, so it has no narrower focus than the other lenses.
const singleLens = "default"

// claimRef names the server-side ref claiming one pass for one head. Pass 1
// keeps the original layout; the completion marker is <sha>-done.
func claimRef(n int, sha string, pass int) string {
	base := fmt.Sprintf("mergewake/reviews/%d/%s", n, sha)
	if pass > 1 {
		base += "-p" + strconv.Itoa(pass)
	}
	return base
}
func doneRef(n int, sha string) string { return fmt.Sprintf("mergewake/reviews/%d/%s-done", n, sha) }

// A minute beyond the configured invocation timeout allows posting/cleanup to
// finish before another host may take over an interrupted pass.
func (s *Service) reviewLeaseTTL() (time.Duration, error) {
	timeout, err := config.Duration(s.Config.Review.Timeout)
	return timeout + time.Minute, err
}

// familyFromIdentity maps a commit identity's name and email to a canonical
// model family by matching alias tokens (claude → anthropic, devin →
// cognition, ...). Human identities hold no listed token and return "".
func familyFromIdentity(name, email string) string {
	for _, tok := range strings.FieldsFunc(name+" "+email, func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsDigit(r)
	}) {
		if f, ok := config.FamilyToken(tok); ok {
			return f
		}
	}
	return ""
}

// inferAuthorFamily classifies the head commit when neither the PR body nor
// its commit message declares a family: Co-Authored-By trailers first
// (agent-authored commits name the tool there), then the author and committer
// identities.
func inferAuthorFamily(c github.Commit) string {
	for _, m := range coAuthorTrailer.FindAllStringSubmatch(c.Commit.Message, -1) {
		if f := familyFromIdentity(m[1], m[2]); f != "" {
			return f
		}
	}
	if f := familyFromIdentity(c.Commit.Author.Name, c.Commit.Author.Email); f != "" {
		return f
	}
	return familyFromIdentity(c.Commit.Committer.Name, c.Commit.Committer.Email)
}

type passPlan struct {
	pass         int
	lens         string
	sameFamily   bool
	replacements int
	// label is the reviewer label of the pass, once one is placed or resumed.
	label string
	// supersedes is the label of a dead reviewer this run replaces (replaceDeadSpawn);
	// the new label must differ from it.
	supersedes string
	// replaced are the reviewers this pass replaced for a lost result; the
	// replacement's record carries them, so their late result can still complete the pass.
	replaced []replacedReviewer
	// givenUp is the quota give-up this pass is replacing, set only until its
	// replacement spawn is decided: if no placement candidate is left even
	// without the stopped pool, the pass waits for that pool's reset instead of
	// dropping the review (hk 6023, hk 6027).
	givenUp *reviewQuotaStopped
}

// passFailure is a pass that did not post, with the pass number and the
// reviewer label RetryReview writes to the failure row.
type passFailure struct {
	pass  int
	label string
	err   error
}

func (f *passFailure) Error() string { return f.err.Error() }
func (f *passFailure) Unwrap() error { return f.err }

// Review runs the required diff-only passes for the PR head: one for routine
// changes, two for blocking paths. Panewire runs each pass in a reviewer pane. A pass the executor did not produce fails the run with
// ErrReviewUnavailable; RetryReview backs off and runs the review again.
func (s *Service) Review(ctx context.Context, r config.Repo, n int, family string, o Options) error {
	run := &reviewRun{s: s, r: r, n: n, family: family, o: o}
	unlock, e := s.lockReview(ctx, r.Name, n)
	if e != nil {
		return e
	}
	defer unlock()
	run.pr, e = s.GH.Pull(ctx, r.Name, n)
	if e != nil {
		return e
	}
	if !o.Observed {
		if e = s.AuditObserveError(r, run.pr, s.ObservePR(ctx, r, run.pr, o), o); e != nil {
			return e
		}
	}
	if run.pr.State != "open" || run.pr.Draft {
		return errors.New("review requires an open, ready PR")
	}
	// Closes a replaced reviewer still owes from an earlier pass: a close that
	// did not land is retried here, whether or not reap is enabled. Only a
	// cancelled run stops the review.
	if e = (&panewireExecutor{s: s, repo: r, pr: run.pr}).retryReplacedCloses(ctx); e != nil && ctx.Err() != nil {
		return e
	}
	if s.isRoundHoldActive(ctx, r, run.pr) {
		return ErrReviewHeld
	}
	needed, settled, e := s.reviewPassesNeeded(ctx, r, run.pr)
	if e != nil {
		return e
	}
	if !settled {
		// changed_files and the files list disagree just after a push: no
		// usable data this round. The retry loop treats this sentinel as a
		// skip, not a failure.
		daemon.PhasesOf(ctx).Settling("review_files_settling")
		return fmt.Errorf("PR file list is settling: %w", github.ErrPollSkipped)
	}
	history, e := s.GH.ReviewHistory(ctx, r.Name, n, s.Config.Review.Login)
	if e != nil {
		return e
	}
	receipts := passesFor(history, run.pr.Head.SHA)
	if end := run.inheritReview(ctx, needed, history, receipts); end != nil {
		return end.err
	}
	if end := run.identifyAuthor(ctx, needed, receipts); end != nil {
		return end.err
	}
	if end := run.findMissing(ctx, needed, receipts); end != nil {
		return end.err
	}
	timeout, e := config.Duration(s.Config.Review.Timeout)
	if e != nil {
		return e
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	if end := run.planPasses(ctx, needed, history); end != nil {
		return end.err
	}
	if end := run.prepareRound(ctx, history, timeout); end != nil {
		return end.err
	}
	// The review event is posted when the run ends, before the deadline above is
	// cancelled, so a slow hk never spends the reviewers' deadline.
	defer run.postEvent(ctx)
	return run.runPasses(ctx, needed)
}

// inheritReview completes a head whose patch an earlier head was reviewed at.
// It runs no pass.
func (run *reviewRun) inheritReview(ctx context.Context, needed int, history []github.ReviewedPass, receipts []github.PassReceipt) *stepEnd {
	var e error
	// A review covers a patch, not a SHA. A head whose patch id equals a
	// reviewed head's, such as the same patch after the base was merged into it,
	// inherits that review: it gets its completion marker and no pass is
	// scheduled. An unreadable diff leaves the patch unknown, which equals
	// nothing, so the head is reviewed on its own.
	if _, own := distinctPasses(receipts, needed); !own {
		var diffErr error
		if run.src, diffErr = run.s.reviewDiff(ctx, run.r, run.pr); diffErr == nil && run.src.text != "" {
			run.diff = run.src.text
			run.patch = run.s.rememberPatch(patchKey(run.r.Name, run.n, run.pr.Head.SHA), reviewPatchID(run.diff))
		}
		from, inherited, ok := inheritedPasses(history, run.patch, run.pr.Head.SHA, needed)
		if !ok {
			from, inherited, ok, e = run.s.cleanBaseMergePasses(ctx, run.r, run.pr, history, needed)
			if e != nil {
				return endStep(e)
			}
		}
		if ok {
			if e = run.s.recordReviewBlock(run.r.Name, run.n, run.pr.Head.SHA, "", run.o.DryRun); e != nil {
				return endStep(e)
			}
			// The counted passes are the inherited head's: same_family is
			// computed over them alone.
			if e = run.s.recordHeadSameFamily(run.r.Name, run.n, run.pr.Head.SHA, inherited, run.o.DryRun); e != nil {
				return endStep(e)
			}
			if run.o.Acting() {
				if e = run.s.markDone(ctx, run.r.Name, run.n, run.pr.Head.SHA); e != nil {
					return endStep(e)
				}
			}
			return endStep(run.s.Print(map[string]any{"action": "inherited-review", "head": run.pr.Head.SHA, "inherited_from": from, "patch_id": run.patch, "needed": needed}))
		}
	}
	return nil
}

// identifyAuthor settles the author's family, which a missing pass needs, and
// stops a blocked review.
func (run *reviewRun) identifyAuthor(ctx context.Context, needed int, receipts []github.PassReceipt) *stepEnd {
	var e error
	run.familySource = "flag"
	// A completed head needs no author identity; missing passes do.
	_, complete := distinctPasses(receipts, needed)
	if !complete {
		if b, blocked := run.s.reviewBlockFor(ctx, run.r, run.pr); blocked {
			return endStep(run.s.blockReview(ctx, run.r, run.pr, b, run.o))
		}
		state, err := run.s.ledger().Read()
		if err != nil {
			return endStep(err)
		}
		if state.Latest[outcomes.Key(run.r.Name, run.n)].ReviewBlocked[run.pr.Head.SHA] == blockSecretLike {
			return endStep(run.s.blockReview(ctx, run.r, run.pr, secretLikeBlock, run.o))
		}
	}
	if e = run.s.recordReviewBlock(run.r.Name, run.n, run.pr.Head.SHA, "", run.o.DryRun); e != nil {
		return endStep(e)
	}
	if !complete {
		if run.family == "" {
			f, e := run.s.prTrailer(ctx, run.r, run.pr, "Mergewake-Author-Family", familyValue.MatchString)
			if e != nil {
				return endStep(e)
			}
			if f != "" {
				run.family, run.familySource = f, "trailer"
			}
		}
		profileTrailer, e := run.s.prTrailer(ctx, run.r, run.pr, "Mergewake-Author-Profile", nil)
		if e != nil {
			return endStep(e)
		}
		author := strings.SplitN(profileTrailer, "@", 2)
		if len(author) == 2 {
			if profile, ok := run.s.Config.Review.Profiles[author[0]]; ok {
				if run.family != "" && config.CanonicalFamily(run.family) != config.CanonicalFamily(profile.Family) {
					if run.familySource != "trailer" {
						// A --family flag is the operator's to fix, not the PR author's.
						return endStep(errors.New("author family conflicts with configured profile"))
					}
					return endStep(run.s.blockReview(ctx, run.r, run.pr, familyConflictBlock(run.pr, run.family, author[0], profile.Family), run.o))
				}
				run.family, run.familySource = profile.Family, "profile"
			}
		}
		if run.family == "" {
			c, e := run.s.headCommit(ctx, run.r, run.pr)
			if e != nil {
				return endStep(e)
			}
			if inferred := inferAuthorFamily(c); inferred != "" {
				run.family, run.familySource = inferred, "commit"
			}
		}
		if run.family == "" && run.s.Config.Review.DefaultFamily != "" {
			run.family, run.familySource = run.s.Config.Review.DefaultFamily, "default"
		}
		run.family = config.CanonicalFamily(run.family)
		if run.family == "" {
			if run.s.fleetAuthor(run.pr.User.Login) {
				return endStep(run.s.blockReview(ctx, run.r, run.pr, reviewBlock{blockUnknownFamily, "Add `Mergewake-Author-Family: <family>` to the PR body. The head commit trailer also works."}, run.o))
			}
			return endStep(fmt.Errorf("%w: %s", ErrReviewUnavailable, familyRequired))
		}
	}
	return nil
}

// findMissing sorts the unposted passes into those to run and those another run
// holds. A head with none to run ends here.
func (run *reviewRun) findMissing(ctx context.Context, needed int, receipts []github.PassReceipt) *stepEnd {
	var e error
	run.posted = map[int]github.PassReceipt{}
	for _, receipt := range receipts {
		run.posted[receipt.Pass] = receipt
	}
	// runReceipts is every receipt the head carries once this run ends: the
	// passes already posted plus the ones this run produces. The outcome's
	// same_family is computed over it when the run completes.
	run.runReceipts = maps.Clone(run.posted)
	run.missing, run.pending = []int{}, []int{}
	for i := 1; i <= needed; i++ {
		if _, ok := run.posted[i]; ok {
			continue
		}
		ttl, e := run.s.reviewLeaseTTL()
		if e != nil {
			return endStep(e)
		}
		leaseSHA, claimed, e := run.s.GH.ReviewLease(ctx, run.r.Name, claimRef(run.n, run.pr.Head.SHA, i), ttl)
		if e != nil {
			return endStep(e)
		}
		if claimed {
			x := &panewireExecutor{s: run.s, repo: run.r, pr: run.pr}
			job, own, err := x.ownReviewerJob(i)
			if err != nil {
				return endStep(err)
			}
			if own && job.LeaseSHA != "" && job.LeaseSHA == leaseSHA {
				run.missing = append(run.missing, i)
				continue
			}
			run.pending = append(run.pending, i)
		} else {
			run.missing = append(run.missing, i)
		}
	}
	if len(run.missing) == 0 {
		action := "review-pending"
		if len(run.pending) == 0 {
			action = "already-reviewed"
			round := 0
			for _, receipt := range run.posted {
				round = max(round, receipt.Round)
			}
			run.s.notifyCompletedLateRound(ctx, run.r, run.pr, round, run.posted, nil)
			if e = run.s.recordHeadSameFamily(run.r.Name, run.n, run.pr.Head.SHA, slices.Collect(maps.Values(run.posted)), run.o.DryRun); e != nil {
				return endStep(e)
			}
			if run.o.Acting() {
				if e = run.s.markDone(ctx, run.r.Name, run.n, run.pr.Head.SHA); e != nil {
					return endStep(e)
				}
			}
		}
		return endStep(run.s.Print(map[string]any{"action": action, "head": run.pr.Head.SHA, "passes": len(run.posted), "needed": needed}))
	}
	return nil
}

// planPasses settles the grade and each pass's lens. A dry run ends with the
// plan.
func (run *reviewRun) planPasses(ctx context.Context, needed int, history []github.ReviewedPass) *stepEnd {
	var e error
	run.grade = run.s.Config.Review.DefaultGrade
	if run.grade == "" {
		run.grade = "B"
	}
	g, e := run.s.prTrailer(ctx, run.r, run.pr, "Mergewake-Grade", nil)
	if e != nil {
		return endStep(e)
	}
	if g != "" {
		run.grade = g
	}
	if !config.ValidGrade(run.grade) {
		return endStep(errors.New("invalid PR review grade"))
	}
	// Round one asks for a reviewer a grade up from config: what it misses is
	// merged, because later rounds read only the delta. Every later round asks
	// at the PR grade, as before.
	run.firstRound = firstReviewRound(history, run.pr.Head.SHA)
	run.gradeAsked = run.s.firstRoundGrade(run.grade, run.firstRound)

	for _, pass := range run.missing {
		run.plans = append(run.plans, &passPlan{pass: pass})
	}
	run.lens = func(plan *passPlan) string {
		if needed == 2 {
			if plan.pass == 1 {
				return "correctness"
			}
			return "state-risk"
		}
		return singleLens
	}

	if !run.o.Acting() {
		out := []map[string]any{}
		for _, plan := range run.plans {
			plan.lens = run.lens(plan)
			row := map[string]any{"pass": plan.pass, "lens": plan.lens, "executor": "panewire"}
			out = append(out, row)
		}
		plan := map[string]any{"action": "review", "head": run.pr.Head.SHA, "grade": run.grade, "grade_asked": run.gradeAsked, "first_round": run.firstRound, "needed": needed, "pending_claims": run.pending, "passes": out, "dry_run": true}
		return endStep(run.s.Print(plan))
	}
	return nil
}

// prepareRound reads the diff and builds the context the reviewers of this
// round share.
func (run *reviewRun) prepareRound(ctx context.Context, history []github.ReviewedPass, timeout time.Duration) *stepEnd {
	var e error
	if run.diff == "" {
		if run.src, e = run.s.reviewDiff(ctx, run.r, run.pr); e != nil {
			return endStep(e)
		}
		run.diff = run.src.text
		if run.diff != "" {
			run.patch = run.s.rememberPatch(patchKey(run.r.Name, run.n, run.pr.Head.SHA), reviewPatchID(run.diff))
		}
	}
	if len(run.diff) == 0 || len(run.diff) > reviewDiffBudget {
		return endStep(errors.New("empty or oversized diff; manual review required"))
	}
	// Findings already answered on this PR, and its operator decisions, keep the
	// reviewer from re-flagging settled points. The context is best effort: a
	// feedback read that fails costs the context, not the review.
	//
	// The round decides what the reviewer sees: the whole diff in round one, the
	// interdiff since the last reviewed head afterwards.
	run.rp = run.s.planRound(ctx, run.r, run.pr, run.diff)

	if run.rp.contract, run.rp.contractSource, run.contractErr = run.s.acceptance(ctx, run.r, run.pr); run.contractErr != nil {
		// Without the contract every finding stays in scope, as before.
		run.rp.contract, run.rp.contractSource = "", ""
	}
	// The read runs on its own short deadline, a child of ctx, so a slow or
	// paginating read cannot spend the time the gate and reviewer need.
	feedbackCtx, cancelFeedback := context.WithTimeout(ctx, feedbackTimeout(timeout))
	run.feedback, run.contextErr = run.s.GH.ReviewFeedback(feedbackCtx, run.r.Name, run.n)
	cancelFeedback()
	if run.contextErr != nil {
		run.feedback = github.ReviewFeedback{}
	}
	// The outside-findings read gets the same short child deadline as the
	// feedback read: a slow comment list must not spend the reviewers' time.
	// Its error is ignored inside, leaving the list empty — the safer side.
	outsideCtx, cancelOutside := context.WithTimeout(ctx, feedbackTimeout(timeout))
	outside := run.s.outsideForPrompt(outsideCtx, run.r, run.pr, history, run.patch)
	cancelOutside()
	run.prContext = buildRoundContext(run.pr.Body, run.feedback, run.rp, run.s.Config.Review.Login, resolveDecisions(ctx, run.pr.Body, integrations.Handoffkeep{}), outside...)
	// Findings already on the PR, and those posted by earlier passes of this
	// run, are never posted again.
	run.known = knownThreads(run.feedback)
	run.x = &panewireExecutor{s: run.s, repo: run.r, pr: run.pr, diff: run.rp.diff, fullDiff: run.diff, delta: run.rp.base != "" && !run.rp.empty, round: run.rp.round, context: run.prContext.text, spawnGrade: raisedGrade(run.grade, run.gradeAsked), routing: &reviewRouting{PRGrade: run.grade, GradeAsked: run.gradeAsked, FirstRound: run.firstRound}, authorFamily: run.family, opts: run.o}
	return nil
}

// postEvent posts the review event of a run whose review started.
func (run *reviewRun) postEvent(ctx context.Context) {
	if run.reviewStarted != nil {
		// The passes finish in any order; the event lists them by pass.
		slices.SortStableFunc(run.reviews, func(a, b integrations.ReviewRecord) int { return a.Pass - b.Pass })
		run.s.postTaskEventWith(ctx, run.r, run.pr, integrations.SourceReview, nil, *run.reviewStarted, run.reviews)
	}
}

// markStarted notes when the first pass of this run started.
func (run *reviewRun) markStarted() {
	run.mu.Lock()
	defer run.mu.Unlock()
	if run.reviewStarted == nil {
		now := run.s.now()
		run.reviewStarted = &now
	}
}

// runOne runs one missing pass and posts its findings.
func (run *reviewRun) runOne(ctx context.Context, plan *passPlan) error {
	passStarted := run.s.now()
	passCtx, passSpan := tracing.Span(ctx, "mergewake.review.pass")
	tracing.Data(passSpan, "pass", plan.pass)
	out, e := run.x.runPass(passCtx, plan, func() (string, bool, error) { return run.claimPass(ctx, plan) })
	if e == nil && out.reviewer != "" {
		run.markStarted()
	}
	privateNames := []string{run.s.Config.Notifier.Lane, run.s.Config.Notifier.FallbackLane, run.s.Config.Review.Panewire.Lane, run.s.Config.Review.Panewire.Owner}
	for _, repo := range run.s.Config.Repos {
		privateNames = append(privateNames, repo.Lane)
	}
	tracing.Reviewer(passSpan, out.reviewer, privateNames...)
	tracing.Finish(passSpan)
	if e != nil {
		return run.passFailed(ctx, plan, out, e)
	}
	skips := out.skips
	// The whole review shares one deadline: a pass nobody produced by then is
	// a deadline, not a missing reviewer.
	if out.reviewer == "" && ctx.Err() != nil {
		run.s.reviewerEvents(run.r.Name, run.n, plan.pass, skips)
		run.s.noteSpawnCauses(ctx, run.r, run.pr, plan.pass, skips)
		run.s.reviewMissingEvent(run.r.Name, run.n, plan.pass, "review_deadline", skips, "")
		return errors.Join(withErrorDetail(fmt.Errorf("%w: no reviewer produced pass %d (%s)", ErrReviewUnavailable, plan.pass, describeSkips(skips)), skipsDetail(skips)), ctx.Err())
	}
	run.s.reviewerEvents(run.r.Name, run.n, plan.pass, skips)
	run.s.noteSpawnCauses(ctx, run.r, run.pr, plan.pass, skips)
	selected := out.reviewer
	if selected == "" {
		run.s.reviewMissingEvent(run.r.Name, run.n, plan.pass, "review_missing", skips, "")
		e = run.s.audit(run.r.Name, auditReviewSkipped, map[string]any{"pr": run.n, "head": run.pr.Head.SHA, "pass": plan.pass, "skipped": skips}, false)
		return errors.Join(withErrorDetail(fmt.Errorf("%w: no reviewer produced pass %d (%s)", ErrReviewUnavailable, plan.pass, describeSkips(skips)), skipsDetail(skips)), e)
	}
	// A finding the other pass kept first is dropped here, as when the
	// passes ran one after the other.
	run.mu.Lock()
	shape := shapeFindings(out.findings, run.rp, run.known)
	findings := shape.kept
	run.known = append(run.known, knownFromFindings(findings)...)
	run.mu.Unlock()
	findingFacts := roundFindingFacts(findings, run.feedback.Threads, run.rp, run.contextErr == nil, run.pr.User.Login, run.s.Config.Review.Login)
	// same_family is a fact only when both families are known: an
	// unnamed reviewer family is unknown, never the author's.
	plan.sameFamily = out.family != "" && run.family != "" && out.family == run.family
	receipt := github.PassReceipt{Pass: plan.pass, Lens: plan.lens, Reviewer: selected, Family: out.family, SameFamily: plan.sameFamily, AuthorFamily: run.family, AnsweredContext: run.prContext.answered, OutsideShown: strings.Join(run.prContext.outside, " "), Executor: out.executor, Fallback: out.fallback, Round: run.rp.round, Delta: run.rp.base, Quiet: run.rp.quiet, Patch: run.patch, DiffSource: run.src.source, DiffSummarized: strings.Join(run.src.summarized, "\n")}
	run.mu.Lock()
	run.runReceipts[plan.pass] = receipt
	run.mu.Unlock()
	if e = run.s.auditRoundFindingFacts(run.r.Name, run.n, run.pr.Head.SHA, plan.pass, run.rp.round, findingFacts); e != nil {
		return e
	}
	if e = run.s.recordReview(run.r.Name, run.n, run.pr.Head.SHA, findings, receipt, run.o.DryRun); e != nil {
		return e
	}
	fresh, e := run.s.GH.Pull(ctx, run.r.Name, run.n)
	if e != nil {
		return e
	}
	if fresh.Head.SHA != run.pr.Head.SHA {
		return errors.New("PR head changed during review; run once for the new head")
	}
	current, e := run.s.GH.ReviewPasses(ctx, run.r.Name, run.n, run.pr.Head.SHA, run.s.Config.Review.Login)
	if e != nil {
		return e
	}
	alreadyPosted := false
	for _, p := range current {
		if p.Pass == plan.pass {
			alreadyPosted = true
			// Another run posted this pass while this one worked: its
			// receipt counts for the head's same_family like any other.
			run.mu.Lock()
			run.runReceipts[p.Pass] = p
			run.mu.Unlock()
			break
		}
	}
	if alreadyPosted {
		_ = run.s.dropReviewerJob(run.r.Name, run.n, plan.pass)
		return nil
	}
	if e = run.s.GH.PostReview(ctx, run.r.Name, run.n, run.pr.Head.SHA, findings, receipt); e != nil {
		// A review GitHub stored before the call failed is a posted pass: a
		// later run finds its receipt and skips it, so the event of this run
		// is the only one that can carry its record.
		if stored, readErr := run.s.GH.ReviewPasses(ctx, run.r.Name, run.n, run.pr.Head.SHA, run.s.Config.Review.Login); readErr == nil && slices.ContainsFunc(stored, func(p github.PassReceipt) bool { return p.Pass == plan.pass }) {
			run.mu.Lock()
			run.reviews = append(run.reviews, passRecord(run.pr, receipt, findings, run.rp.contractSource, passStarted, run.s.now()))
			run.mu.Unlock()
		}
		return e
	}
	run.mu.Lock()
	run.reviews = append(run.reviews, passRecord(run.pr, receipt, findings, run.rp.contractSource, passStarted, run.s.now()))
	run.roundFacts = append(run.roundFacts, findingFacts...)
	run.mu.Unlock()
	// The pass is posted: its reviewer job record, if any, is spent. A
	// record left behind is never resumed, since a posted pass is not run
	// again for this head.
	_ = run.s.dropReviewerJob(run.r.Name, run.n, plan.pass)
	return run.auditPass(plan, out, receipt, len(findings), shape)
}

// claimPass takes the pass's lease: a GitHub ref claims this PR head across
// hosts before any reviewer is invoked. One claim covers every candidate of the
// pass.
func (run *reviewRun) claimPass(ctx context.Context, plan *passPlan) (string, bool, error) {
	ttl, e := run.s.reviewLeaseTTL()
	if e != nil {
		return "", false, e
	}
	ref := claimRef(run.n, run.pr.Head.SHA, plan.pass)
	claimer, ok := run.s.GH.(interface {
		ClaimReviewWithSHA(context.Context, string, string, string, time.Duration) (string, bool, error)
	})
	if !ok {
		return "", false, errors.New("GitHub client cannot return review lease identity")
	}
	sha, acquired, e := claimer.ClaimReviewWithSHA(ctx, run.r.Name, ref, run.pr.Head.SHA, ttl)
	if e != nil {
		return "", false, e
	}
	if acquired {
		run.markStarted()
		return sha, true, nil
	}
	sha, active, e := run.s.GH.ReviewLease(ctx, run.r.Name, ref, ttl)
	if e != nil {
		return "", false, e
	}
	if !active {
		return "", false, nil
	}
	return sha, false, nil
}

// passFailed records why a pass ended without findings and returns its error.
func (run *reviewRun) passFailed(ctx context.Context, plan *passPlan, out passOutcome, e error) error {
	if errors.Is(e, errSecretLikeBrief) {
		return errors.Join(run.s.blockReview(ctx, run.r, run.pr, secretLikeBlock, run.o), e)
	}
	var lost *reviewResultLost
	if errors.As(e, &lost) {
		auditErr := run.s.audit(run.r.Name, auditReviewResultLost, map[string]any{"pr": run.n, "head": run.pr.Head.SHA, "pass": plan.pass, "lens": plan.lens, "label": lost.label, "record": lost.record, "profile": lost.profile, "report": lost.report, "collect_error": lost.cause.Error()}, false)
		noticeErr := run.s.notifyReviewResultLost(ctx, run.r, run.pr, plan, lost)
		return errors.Join(e, auditErr, noticeErr)
	}
	// A reviewer cut off by the review deadline is recorded like a
	// pass nobody produced.
	if ctx.Err() != nil || errors.Is(e, context.DeadlineExceeded) {
		run.s.reviewerEvents(run.r.Name, run.n, plan.pass, out.skips)
		run.s.noteSpawnCauses(ctx, run.r, run.pr, plan.pass, out.skips)
		run.s.reviewMissingEvent(run.r.Name, run.n, plan.pass, "review_deadline", out.skips, "")
	}
	if errors.Is(e, errPassPending) {
		return errPassPending
	}
	return e
}

// auditPass writes the review row of a posted pass.
func (run *reviewRun) auditPass(plan *passPlan, out passOutcome, receipt github.PassReceipt, posted int, shape shaped) error {
	event := map[string]any{"pr": run.n, "head": run.pr.Head.SHA, "pass": plan.pass, "lens": plan.lens, "reviewer": out.reviewer, "family": out.family, "same_family": plan.sameFamily, "findings": posted, "author_family": run.family, "answered_context": run.prContext.answered}
	if run.prContext.truncated {
		event["context_truncated"] = true
	}
	event["round"] = run.rp.round
	event["pr_grade"], event["grade_asked"], event["first_round"] = run.grade, run.gradeAsked, run.firstRound
	// A pass whose reviewer job recorded its decision is audited with that
	// decision, not the policy of this run.
	if out.routing != nil {
		event["pr_grade"], event["grade_asked"], event["first_round"] = out.routing.PRGrade, out.routing.GradeAsked, out.routing.FirstRound
	}
	event["seat"] = "unknown"
	if out.seat != "" {
		event["seat"] = out.seat
	}
	if out.pool != "" {
		event["pool"] = out.pool
	}
	if run.rp.base != "" {
		event["delta_base"] = run.rp.base
	}
	if run.rp.quiet {
		event["quiet"] = true
	}
	if run.rp.note != "" {
		event["round_note"] = run.rp.note
	}
	if run.prContext.prior > 0 {
		event["prior_context"] = run.prContext.prior
	}
	if run.rp.contract != "" {
		event["contract"] = run.rp.contractSource
	}
	if run.contractErr != nil {
		event["contract_error"] = run.contractErr.Error()
	}
	if shape.duplicates > 0 {
		event["duplicates_dropped"] = shape.duplicates
	}
	if shape.advisory > 0 {
		event["advisory"] = shape.advisory
	}
	if shape.budget > 0 {
		event["budget_dropped"] = shape.budget
	}
	if run.contextErr != nil {
		event["context_error"] = run.contextErr.Error()
	}
	if out.executor != "" {
		event["executor"] = out.executor
	}
	if receipt.Fallback != "" {
		event["fallback"] = receipt.Fallback
	}
	if run.src.source != "" {
		event["diff_source"] = run.src.source
	}
	if len(run.src.summarized) > 0 {
		event["diff_summarized"] = len(run.src.summarized)
	}
	if run.familySource == "commit" || run.familySource == "default" {
		event["author_family_inferred"] = run.familySource
	}
	if len(out.skips) > 0 {
		event["skipped"] = out.skips
	}
	return run.s.audit(run.r.Name, auditReview, event, false)
}

// runPasses runs the missing passes at once and completes the head when every
// pass has posted.
func (run *reviewRun) runPasses(ctx context.Context, needed int) error {
	for _, plan := range run.plans {
		plan.lens = run.lens(plan)
	}
	// Every missing pass of the head runs at once: no pass reads another's
	// result, and each owns its claim ref, reviewer job record and outcome.
	errs := make([]error, len(run.plans))
	var wg sync.WaitGroup
	for i, plan := range run.plans {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs[i] = run.runOne(ctx, plan)
		}()
	}
	wg.Wait()
	// Each pass's outcome stands alone: a pass that failed does not undo a
	// pass that posted, and the passes that did not post are retried. A pass
	// still held by its reviewer or another host is not a failure.
	var failed []error
	held := -1
	for i, e := range errs {
		switch {
		case errors.Is(e, errPassPending):
			if held < 0 {
				held = i
			}
		case e != nil:
			failed = append(failed, &passFailure{run.plans[i].pass, run.plans[i].label, e})
		}
	}
	switch {
	case len(failed) == 1:
		return failed[0]
	case len(failed) > 1:
		return errors.Join(failed...)
	case held >= 0:
		return run.s.Print(map[string]any{"action": "review-pending", "head": run.pr.Head.SHA, "pass": run.plans[held].pass})
	}
	if len(run.posted)+len(run.plans) >= needed {
		run.mu.Lock()
		facts := slices.Clone(run.roundFacts)
		run.mu.Unlock()
		run.s.notifyCompletedLateRound(ctx, run.r, run.pr, run.rp.round, run.runReceipts, facts)
		if e := run.s.recordHeadSameFamily(run.r.Name, run.n, run.pr.Head.SHA, slices.Collect(maps.Values(run.runReceipts)), run.o.DryRun); e != nil {
			return e
		}
		return run.s.markDone(ctx, run.r.Name, run.n, run.pr.Head.SHA)
	}
	return nil
}

// reviewRun is one review of a PR head: what its steps and passes share.
type reviewRun struct {
	s            *Service
	r            config.Repo
	n            int
	family       string
	o            Options
	pr           github.Pull
	diff         string
	patch        string
	src          diffResult
	familySource string
	posted       map[int]github.PassReceipt
	missing      []int
	pending      []int
	grade        string
	firstRound   bool
	gradeAsked   string
	plans        []*passPlan
	lens         func(plan *passPlan) string
	prContext    reviewContext
	rp           roundPlan
	contractErr  error
	feedback     github.ReviewFeedback
	contextErr   error
	x            *panewireExecutor

	// mu guards what the passes of this run share, which follows it.
	mu            sync.Mutex
	reviewStarted *time.Time
	reviews       []integrations.ReviewRecord // each pass this run posted, for the event
	known         []knownThread
	runReceipts   map[int]github.PassReceipt
	roundFacts    []integrations.ReviewFindingRecord
}

// feedbackReadLimit caps the optional thread read; a quarter of the review
// timeout applies when that is shorter. A var so tests can shorten it.
var feedbackReadLimit = 20 * time.Second

func feedbackTimeout(review time.Duration) time.Duration {
	return min(feedbackReadLimit, review/4)
}

// reviewSkip records a candidate that did not produce the pass, and why.
type reviewSkip struct {
	Reviewer string `json:"reviewer"`
	Reason   string `json:"reason"`
	Reset    string `json:"reset,omitempty"`
	Note     string `json:"note,omitempty"`
	// Host is where the reviewer ran (headless) or was asked to run (panewire).
	Host string `json:"host,omitempty"`
	// Profile is the launch profile the reviewer ran as: the reviewer's hk job
	// record names it for a spawned panewire pane, the configured name for a
	// headless reviewer. Empty before any profile was chosen.
	Profile string `json:"profile,omitempty"`
	// ExitCode, StderrTail and Cause say why a reviewer process failed; see
	// withCause. StderrTail is redacted and bounded.
	ExitCode   *int   `json:"exit_code,omitempty"`
	StderrTail string `json:"stderr_tail,omitempty"`
	Cause      string `json:"cause,omitempty"`
	// Detail is the redacted, bounded stderr of a git command that failed a
	// PR-head checkout. The reason keeps the command's bare exit; Detail holds
	// what git said and stays in the local audit rows.
	Detail string `json:"detail,omitempty"`
}

func describeSkips(skips []reviewSkip) string {
	parts := make([]string, 0, len(skips))
	for _, sk := range skips {
		part := sk.Reviewer + ": " + sk.Reason
		if sk.Reset != "" {
			part += " until " + sk.Reset
		}
		parts = append(parts, part)
	}
	return strings.Join(parts, "; ")
}

// markDone creates the completion ref once every required pass is posted; the
// daemon skips only done heads. A lost create race is tolerated when the ref
// exists on recheck.
func (s *Service) markDone(ctx context.Context, repo string, n int, sha string) error {
	done, e := s.GH.ReviewClaimed(ctx, repo, n, sha+"-done")
	if e != nil && !errors.Is(e, github.ErrPollSkipped) {
		return e
	}
	if done {
		return nil
	}
	if e = s.GH.CreateRef(ctx, repo, doneRef(n, sha), sha); e != nil {
		exists, check := s.GH.ReviewClaimed(ctx, repo, n, sha+"-done")
		if check != nil || !exists {
			return errors.Join(e, check)
		}
	}
	return nil
}

var hunk = regexp.MustCompile(`^@@ -[0-9]+(?:,[0-9]+)? \+([0-9]+)(?:,[0-9]+)? @@`)

// parseFindings validates a reviewer's result. A malformed document (not JSON,
// an unknown top-level field, more than 50 findings, an invalid severity)
// rejects the whole result. Unknown keys in a finding are ignored. A single bad
// finding does not: an empty or over-long body is dropped
// and reported, and every other finding is kept with the anchor GitHub can
// give it: its line when that is a new-side line of the diff, else its file
// when the path is in the diff, else the review body.
func parseFindings(b []byte, diff string) ([]github.Finding, []droppedFinding, error) {
	// Summary is the job result's short summary that workers write on
	// completion (hk job result summary); it carries no findings and is not
	// used here, but its presence must not make a finished review look lost.
	var document struct {
		Findings json.RawMessage `json:"findings"`
		Summary  string          `json:"summary"`
	}
	if e := configJSON(b, &document); e != nil {
		return nil, nil, e
	}
	var findings []github.Finding
	if len(document.Findings) != 0 {
		if e := json.Unmarshal(document.Findings, &findings); e != nil {
			return nil, nil, e
		}
	}
	if findings == nil || len(findings) > 50 {
		return nil, nil, errors.New("review must contain a findings array of at most 50 items")
	}
	valid := map[string]map[int]bool{}
	file := ""
	line := 0
	inside := false
	for _, s := range strings.Split(diff, "\n") {
		if strings.HasPrefix(s, "diff --git ") {
			inside = false
			file = ""
			continue
		}
		if !inside && strings.HasPrefix(s, "+++ ") {
			file = strings.TrimPrefix(s, "+++ ")
			if strings.HasPrefix(file, `"`) {
				v, e := strconv.Unquote(file)
				if e != nil {
					return nil, nil, e
				}
				file = v
			}
			file = strings.TrimPrefix(file, "b/")
			valid[file] = map[int]bool{}
			continue
		}
		if m := hunk.FindStringSubmatch(s); len(m) == 2 {
			line, _ = strconv.Atoi(m[1])
			inside = true
			continue
		}
		if inside && len(s) > 0 && (s[0] == '+' || s[0] == ' ') {
			valid[file][line] = true
			line++
		}
	}
	var kept []github.Finding
	var dropped []droppedFinding
	for _, f := range findings {
		switch f.Severity {
		case "", "blocking", "major", "minor", "critical", "high", "medium", "low":
		default:
			return nil, nil, errors.New("invalid finding severity")
		}
		// A bad body costs that finding, not the pass.
		switch {
		case strings.TrimSpace(f.Body) == "":
			dropped = append(dropped, droppedFinding{f.Path, f.Line, "empty body"})
			continue
		case len(f.Body) > maxFindingBody:
			dropped = append(dropped, droppedFinding{f.Path, f.Line, "body over 4000 bytes"})
			continue
		}
		// GitHub holds a review comment only on a line of the diff; any other
		// finding is listed in the review body.
		if valid[f.Path][f.Line] {
			f.Anchor = github.AnchorLine
		} else {
			f.Anchor = github.AnchorOutside
		}
		kept = append(kept, f)
	}
	return kept, dropped, nil
}

// maxFindingBody is the longest finding body a pass accepts.
const maxFindingBody = 4000

// droppedFinding is a finding parseFindings left out of the pass.
type droppedFinding struct {
	Path   string
	Line   int
	Reason string
}

func configJSON(b []byte, v any) error {
	d := json.NewDecoder(strings.NewReader(string(b)))
	d.DisallowUnknownFields()
	if e := d.Decode(v); e != nil {
		return e
	}
	var extra any
	if e := d.Decode(&extra); e != io.EOF {
		return errors.New("trailing data after JSON")
	}
	return nil
}

// notifyReviewResultLost counts a lost reviewer result by its cause; the gate in
// notice_cause.go decides whether a notice goes out. When the pass had already
// replaced a reviewer, the daemon has run out of replacements for this head and
// the owner is told as well (rule 1 of notice_cause.go).
func (s *Service) notifyReviewResultLost(ctx context.Context, r config.Repo, pr github.Pull, plan *passPlan, lost *reviewResultLost) error {
	cause := lostCause(lost.cause.Error())
	err := s.noteCause(ctx, r, causeEvent{
		Cause: cause, Lost: true, PR: pr.Number, Head: pr.Head.SHA, Pass: plan.pass,
		Detail: reviewErrorText(fmt.Errorf("reviewer=%s: %w", lost.label, lost.cause)),
	})
	if plan.replacements < 1 {
		return err
	}
	return errors.Join(err, s.notifyLostReviewOwner(ctx, r, pr, plan, cause))
}

// notifyLostReviewOwner tells the owner that the daemon has given up on this
// head after a lost reviewer result. It goes once per head and cause; every
// event that reaches here is recorded as a notice-cause row either way.
func (s *Service) notifyLostReviewOwner(ctx context.Context, r config.Repo, pr github.Pull, plan *passPlan, cause string) error {
	sent, err := loadSentKeys(filepath.Join(s.state(r.Name), "review-lost-owner-sent"), 1023)
	if err != nil {
		return err
	}
	key := fmt.Sprintf("%d %s %s", pr.Number, pr.Head.SHA, cause)
	if sent.has(key) {
		return s.noteGaveUp(r, pr, plan.pass, false, "owner already told for this head and cause")
	}
	event := integrations.Event{
		ID:   fmt.Sprintf("mergewake-review-lost-owner-%s-%d-%s-%s", r.Name, pr.Number, pr.Head.SHA, strings.ReplaceAll(cause, ":", "-")),
		Lane: s.ownerLane(r), Type: "automation-failed",
		Text: fmt.Sprintf("[mergewake] review retries are exhausted after a reviewer result was lost for %s#%d head=%s pass=%d lens=%s cause=%s", r.Name, pr.Number, pr.Head.SHA, plan.pass, plan.lens, cause),
	}
	if err := s.Notifier.Notify(ctx, event); err != nil {
		return errors.Join(err, s.noteGaveUp(r, pr, plan.pass, false, "owner notice refused"))
	}
	return errors.Join(sent.add(key), s.noteGaveUp(r, pr, plan.pass, true, "retries exhausted after a lost reviewer result"))
}
