package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/mgh3326/mergewake/internal/config"
	"github.com/mgh3326/mergewake/internal/crashreport"
	"github.com/mgh3326/mergewake/internal/daemon"
	"github.com/mgh3326/mergewake/internal/github"
	"github.com/mgh3326/mergewake/internal/github/webhookstate"
	"github.com/mgh3326/mergewake/internal/integrations"
	"github.com/mgh3326/mergewake/internal/pipeline"
	"github.com/mgh3326/mergewake/internal/tracing"
)

type lockedWriter struct {
	mu  sync.Mutex
	out io.Writer
}

func (w *lockedWriter) Write(b []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.out.Write(b)
}

// runDaemon runs the daemon with crash output armed: a fatal panic in any of
// its goroutines reaches Sentry on the next start (see crashreport.Run).
func runDaemon(ctx context.Context, s *pipeline.Service, gh *github.Client, repo string, o pipeline.Options, stderr io.Writer) error {
	ctx, stop := crashreport.StartContext(ctx, s.Config.StateDir, "mergewake", version, stderr)
	err := runDaemonLoops(ctx, s, gh, repo, o, stderr)
	stop()
	return err
}

func runDaemonLoops(ctx context.Context, s *pipeline.Service, gh *github.Client, repo string, o pipeline.Options, stderr io.Writer) error {
	log := slog.New(slog.NewJSONHandler(stderr, nil))
	loops := []daemon.Loop{}
	// d is assigned below, before any loop runs; a pr pass that merges a PR
	// wakes the reap role through it.
	var d daemon.Daemon
	// Skipping unchanged PRs needs the webhook receiver: its per-PR marks are
	// what tells a quiet PR from one whose review thread was just resolved.
	var dirty *daemon.Dirty
	var skips *prSkips
	if s.Config.Daemon.Webhook.Enabled {
		dirty = &daemon.Dirty{}
		skips = &prSkips{Dirty: dirty, Log: log}
	}
	var repos []config.Repo
	releaseWakeEnabled := false
	for _, r := range s.Config.Repos {
		releaseWakeEnabled = releaseWakeEnabled || r.ReleaseWake != nil
		if repo == "" || r.Name == repo {
			repos = append(repos, r)
		}
	}
	releaseWakeRole := ""
	if releaseWakeEnabled {
		switch {
		case s.Config.Daemon.PR.Loop.Enabled:
			releaseWakeRole = "pr"
		case s.Config.Daemon.Watch.Enabled:
			releaseWakeRole = "watch"
		case s.Config.Reap.Enabled:
			releaseWakeRole = "reap"
		}
	}
	// The pr role evaluates one PR per event through a queue; its loop is the
	// sweep that puts every open PR on it. The queue exists only while the role
	// is enabled, so no event evaluates a PR for a daemon that does not run it.
	var engine *prEngine
	if s.Config.Daemon.PR.Loop.Enabled {
		engine = newPREngine(s, gh, o, repos, skips, log, func(string, int) { d.Trigger("reap") })
	}
	// Each role owns one goroutine. The pr role runs its repositories at once;
	// the other roles visit them in config order.
	for _, entry := range []struct {
		role string
		cfg  config.Loop
	}{{"pr", s.Config.Daemon.PR.Loop}, {"watch", s.Config.Daemon.Watch},
		{"reap", config.Loop{Enabled: s.Config.Reap.Enabled, Interval: s.Config.PollInterval}}} {
		if !entry.cfg.Enabled {
			continue
		}
		interval, err := config.Duration(entry.cfg.Interval)
		if err != nil {
			return err
		}
		role := entry.role
		var requests []github.RequestCount
		loops = append(loops, daemon.Loop{Role: role, Interval: interval, Requests: func() any { return requests }, Run: func(ctx context.Context) error {
			ctx, transaction := tracing.Pass(ctx, role)
			defer tracing.Finish(transaction)
			if role == "reap" {
				// Every repository of this pass reuses one scan of each host.
				ctx = pipeline.WithReapPassHosts(ctx)
			}
			ctx, counts := github.CountRequests(ctx, role)
			defer func() {
				requests = counts.Snapshot()
				total := 0
				for _, request := range requests {
					total += request.Count
				}
				tracing.Data(transaction, "github_requests", total)
				cache := counts.CacheStats()
				state := gh.ChangeCounts()
				reviews := gh.HKReviewStats()
				// The sweep's own requests are the ones above; the evaluations it
				// queued run on their own and report what they cost here.
				var queue []any
				if role == "pr" {
					depth, wait, evaluated, evalRoutes := engine.queueTotals()
					queue = []any{"queue_depth", depth, "queue_wait_max", wait.String(), "eval_requests", evaluated, "eval_routes", evalRoutes[:min(len(evalRoutes), 10)]}
				}
				// hk requests are counted per route for the life of the process:
				// the journal's difference between two lines is the interval's rate.
				log.Info("hk requests", "role", role, "routes", integrations.HKRouteCounts())
				log.Info("github requests", append(queue, "hk_state_writes", state.Writes, "hk_state_stale", state.Stale, "hk_state_rejected", state.Rejected, "hk_state_unavailable", state.Unavailable, "hk_state_merged_skipped", state.Skipped, "hk_state_unchanged", state.Unchanged, "role", role, "total", total, "cache_hits", cache.Hits, "cache_misses", cache.Misses, "memo_hits", cache.MemoHits, "not_modified", cache.NotModified, "by_credential", counts.ByCredential(), "rate_remaining", gh.RateRemaining(), "gate_wait_ms", counts.GateWaitMax().Milliseconds(), "hk_review_hits", reviews.Hits, "hk_review_misses", reviews.Misses, "hk_review_mismatches", reviews.Mismatches, "routes", requests[:min(len(requests), 10)])...)
				// The object cache store is judged after each pass, once its breaker
				// has had its say (see pipeline.Service.ObserveStore).
				if err := s.ObserveStore(ctx); err != nil {
					log.Warn("object cache store alert", "role", role, "error", err.Error())
				}
			}()
			// The pr role runs every repository at once: a pass is as long as
			// its slowest repository, not their sum, so no repository starves
			// behind the others when the daemon restarts often.
			// The reap pass's own accounting: each repository's stages, and the
			// legacy sweep, add up to one pass summary row.
			var reapPass *pipeline.ReapPass
			passStarted := time.Now()
			if role == "reap" {
				reapPass = pipeline.NewReapPass()
			}
			var passSkips reapPassSkips
			err := forRepos(ctx, repos, role == "pr", func(ctx context.Context, r config.Repo) error {
				repoCtx, repoSpan := tracing.Span(ctx, "mergewake.repo")
				tracing.Tag(repoSpan, "repo", r.Name)
				var err error
				func() {
					defer tracing.Finish(repoSpan)
					ctx := repoCtx
					if role == releaseWakeRole {
						if err := s.ReleaseWakePass(ctx, r, o); err != nil {
							log.Error("release wake failed", "repo", r.Name, "error", err)
						}
					}
					switch role {
					case "pr":
						err = engine.sweepBounded(ctx, r)
						engine.passLine(r.Name)
					case "watch":
						checkCtx, span := tracing.Span(ctx, "mergewake.watch")
						if engine != nil {
							// A fix PR watch marks urgent may already wait in the review
							// queue under the priority it had when it arrived.
							checkCtx = pipeline.WithUrgentHook(checkCtx, engine.q.Refresh)
						}
						err = s.Watch(checkCtx, r, o)
						tracing.Finish(span)
					case "reap":
						sweepCtx, span := tracing.Span(ctx, "mergewake.reap")
						sweepCtx, telemetry := pipeline.WithReapTelemetry(sweepCtx)
						telemetry.SetGitHub(counts.RequestTimeTotal, func() int { return requestTotal(counts.Snapshot()) })
						started := time.Now()
						githubBefore := counts.RequestTimeTotal()
						githubCallsBefore := requestTotal(counts.Snapshot())
						err = s.Reap(sweepCtx, r, 0, o)
						reapPass.Add(telemetry)
						elapsed := time.Since(started)
						githubMS := (counts.RequestTimeTotal() - githubBefore).Milliseconds()
						githubCalls := requestTotal(counts.Snapshot()) - githubCallsBefore
						times, callCounts := telemetry.Snapshot()
						attrs := []any{"repo", r.Name, "total_ms", elapsed.Milliseconds(), "git_ms", times["git"], "github_ms", githubMS, "hosts_ms", times["hosts"], "panewire_ms", times["panewire"], "hk_ms", times["hk"], "git_calls", callCounts["git"], "github_calls", githubCalls, "hosts_calls", callCounts["hosts"], "panewire_calls", callCounts["panewire"], "hk_calls", callCounts["hk"]}
						tracing.Finish(span)
						// A host whose node is unreachable is skipped, not failed: it is
						// logged once per pass below, and the repository is only an error
						// for its other failures.
						budgetStop, skips, rest := pipeline.SplitReapRepoError(err)
						passSkips.add(skips)
						var skipped []any
						if len(skips) > 0 {
							skipped = []any{"skipped_hosts", hostSkipNames(skips)}
						}
						switch {
						case budgetStop != nil && rest != nil:
							log.Error("repository reap stopped on budget with errors", append(attrs, "left", budgetStop.Left, "error", rest.Error())...)
							err = rest
						case budgetStop != nil:
							// a budget stop alone is a completed, resumable repository pass
							log.Warn("repository reap stopped on budget", append(append(attrs, "left", budgetStop.Left), skipped...)...)
							err = nil
						case err != nil && rest != nil:
							log.Error("repository reap failed", append(attrs, "error", rest.Error())...)
							err = rest
						case err != nil:
							log.Info("repository reap completed", append(attrs, skipped...)...)
							err = nil
						default:
							log.Info("repository reap completed", attrs...)
						}
					}
				}()
				return err
			})
			if hosts := passSkips.names(); len(hosts) > 0 {
				// Once per pass: every repository reported these same host scans.
				log.Warn("reap skipped unreachable hosts", "skipped_hosts", hosts)
			}
			if role == "reap" && ctx.Err() == nil {
				// The legacy sweep has an interval of its own
				// (reap.legacy_every), so this pass only asks whether it is
				// due. Its failure is audited by ReapLegacy and logged here,
				// never failing the role or the next regular reap.
				legacyCtx, span := tracing.Span(ctx, "mergewake.reap-legacy")
				legacyCtx, legacy := pipeline.WithReapTelemetry(legacyCtx)
				legacy.SetGitHub(counts.RequestTimeTotal, func() int { return requestTotal(counts.Snapshot()) })
				legacy.Stage("legacy sweep", nil)
				if e := s.ReapLegacyScheduled(legacyCtx, repos, o); e != nil {
					log.Error("legacy sweep", "error", e)
				}
				reapPass.Add(legacy)
				tracing.Finish(span)
			}
			if reapPass != nil {
				log.Info("reap pass summary", "summary", reapPass.Summary(time.Since(passStarted), gh.RateWait()))
			}
			return err
		}})
	}
	if len(s.Config.Repos) == 0 {
		return errors.New("daemon requires configured repositories")
	}
	d = daemon.Daemon{StateDir: s.Config.StateDir, Host: s.Config.Host, Log: log, RateWait: gh.RateWait}
	// With the handoffkeep sink the daemon calls hk over HTTP; say at start
	// which of its credential keys the environment lacks.
	d.StartupCheck = func() error { return integrations.HKEndpointCheck(s.Config) }
	if s.Config.Discord.Enabled {
		s.Feed = pipeline.NewFeed(s.Config, log)
		s.Feed.Now = s.Now
		feedCtx, stop := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() {
			defer close(done)
			s.Feed.Run(feedCtx)
		}()
		defer func() {
			stop()
			<-done
		}()
	}
	if wc := s.Config.Daemon.Webhook; wc.Enabled {
		known := map[string]bool{}
		for _, r := range s.Config.Repos {
			known[r.Name] = true
		}
		secret := os.Getenv(wc.SecretEnv)
		if secret == "" {
			return errors.New("daemon.webhook.secret_env is unset or empty")
		}
		state := webhookstate.Open(s.Config.StateDir)
		state.Log = log
		gh.Webhook = state
		receipts := &daemon.Receipts{Dir: filepath.Join(s.Config.StateDir, "webhook-receipts"), Log: log}
		d.Webhook = &daemon.Webhook{Listen: wc.Listen, Path: wc.Path, Secret: []byte(secret), Repos: known, Invalidate: gh.InvalidateEvidence, Dirty: dirty, State: state, Applied: gh.WebhookDelivery, Receipts: receipts}
		if s.Config.GitHubApp != nil {
			d.Webhook.Check = &daemon.DeliveryCheck{Source: gh, Receipts: receipts, StatePath: filepath.Join(s.Config.StateDir, "webhook-delivery-check.json"), Log: log}
		}
		if engine != nil {
			branches := map[string]string{}
			for _, r := range repos {
				branches[r.Name] = r.Branch
			}
			d.Webhook.Queue, d.Webhook.Branches = engine.q, branches
		}
		gap, err := config.Duration(wc.MinGap)
		if err != nil {
			return err
		}
		d.WakeGap = gap
	}
	// A finished reviewer job wakes the pr role without waiting for the
	// webhook gap; the watch reads hk job records only.
	d.Reviewers = &daemon.ReviewerWatch{
		Dirty: dirty,
		Jobs: func() []daemon.WatchedJob {
			var jobs []daemon.WatchedJob
			for _, r := range s.Config.Repos {
				if repo == "" || r.Name == repo {
					jobs = append(jobs, s.RecordedReviewerJobs(r.Name)...)
				}
			}
			return jobs
		},
		Read:     s.ReviewerJobView,
		NotFound: pipeline.IsJobNotFound,
	}
	if engine != nil {
		d.Reviewers.Enqueue = func(repo string, pr int) { engine.q.EnqueueNamed(daemon.SourceReviewer, repo, pr, "") }
	}
	if url := os.Getenv("MERGEWAKE_HEALTHCHECK_URL"); url != "" {
		d.Healthy = healthcheck(url)
	}
	// One publisher sends the outcomes to the shared store, off the paths that
	// review and merge PRs. It runs while the pr role does, as the flushes it
	// replaces did, and it stops with the daemon: a publish in flight ends with
	// its context.
	if s.Config.Daemon.PR.Loop.Enabled {
		// The timer is poll_interval; a config that set none (one not read
		// through config.Load) gets its default, a minute.
		interval := time.Minute
		if s.Config.PollInterval != "" {
			var err error
			if interval, err = config.Duration(s.Config.PollInterval); err != nil {
				return err
			}
		}
		var names []string
		for _, r := range repos {
			names = append(names, r.Name)
		}
		publisher := s.NewOutcomePublisher(names, interval)
		s.OutcomesChanged = publisher.Nudge
		publishCtx, stopPublisher := context.WithCancel(ctx)
		published := make(chan struct{})
		go func() {
			defer close(published)
			publisher.Run(publishCtx)
		}()
		defer func() {
			stopPublisher()
			<-published
		}()
	}
	// Closed-row outcome reconcile left the pr sweep: it has a loop of its own
	// beside the pr role's, at its interval, and stops with the daemon.
	if engine != nil {
		interval, err := config.Duration(s.Config.Daemon.PR.Loop.Interval)
		if err != nil {
			return err
		}
		reconcileCtx, stopReconcile := context.WithCancel(ctx)
		reconciled := make(chan struct{})
		go func() {
			defer close(reconciled)
			runReconcileLoop(reconcileCtx, s, engine.openPRs, repos, interval, o, log)
		}()
		defer func() {
			stopReconcile()
			<-reconciled
		}()
	}
	// hk's unreconciled PR rows get a loop of their own: a PR merged outside
	// mergewake's pass is never written as merged by the sweep, and its row
	// keeps the hk tasks waiting on it from settling. It runs with the
	// handoffkeep sink and a real change-state writer, at its own interval.
	if every, on := changeSyncEnabled(s.Config, gh.Changes != nil); on {
		changes := newChangeSync(gh, repos, log)
		syncCtx, stopSync := context.WithCancel(ctx)
		synced := make(chan struct{})
		go func() {
			defer close(synced)
			runChangeSyncLoop(syncCtx, changes, every)
		}()
		defer func() {
			stopSync()
			<-synced
		}()
	}
	// The queue runs until the daemon stops, and the daemon waits for the
	// evaluations in flight, as a pass used to wait for its reviews.
	if engine != nil {
		queueCtx, stopQueue := context.WithCancel(ctx)
		engine.q.Start(queueCtx)
		defer func() {
			stopQueue()
			engine.q.Wait()
		}()
	}
	return d.Run(ctx, loops)
}

func requestTotal(requests []github.RequestCount) int {
	total := 0
	for _, request := range requests {
		total += request.Count
	}
	return total
}

// forRepos runs fn for each repository and joins the errors in config order,
// each prefixed with its repository. A cancelled ctx starts no further
// repository. With parallel, every repository runs in its own goroutine and
// the call returns when all of them have.
func forRepos(ctx context.Context, repos []config.Repo, parallel bool, fn func(context.Context, config.Repo) error) error {
	errs := make([]error, len(repos))
	var running sync.WaitGroup
	for i, r := range repos {
		if ctx.Err() != nil {
			break
		}
		run := func() {
			if err := fn(ctx, r); err != nil {
				errs[i] = fmt.Errorf("%s: %w", r.Name, err)
			}
		}
		if !parallel {
			run()
			continue
		}
		running.Add(1)
		go func() {
			defer running.Done()
			run()
		}()
	}
	running.Wait()
	return errors.Join(errs...)
}

// healthcheck returns the fail-open ping run after a clean loop. The request
// is a bare GET with a bounded timeout; errors never embed the URL, which is a
// secret (forge-able ping endpoint) that must not reach the daemon logs.
func healthcheck(endpoint string) func(context.Context) error {
	client := &http.Client{Timeout: 5 * time.Second}
	return func(ctx context.Context) error {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
		if err != nil {
			return errors.New("invalid healthcheck URL")
		}
		resp, err := client.Do(req)
		if err != nil {
			var ue *url.Error
			if errors.As(err, &ue) {
				return ue.Err
			}
			return err
		}
		defer resp.Body.Close()
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<10))
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return fmt.Errorf("healthcheck ping: HTTP %d", resp.StatusCode)
		}
		return nil
	}
}

// dirtyFirst moves the PRs a fresh status read marked for re-evaluation to the
// front, keeping the order inside each group, so any priority order the list
// already has still decides among them.
func dirtyFirst(prs []github.Pull, dirty map[int]bool) []github.Pull {
	if len(dirty) == 0 {
		return prs
	}
	out := make([]github.Pull, 0, len(prs))
	for _, pr := range prs {
		if dirty[pr.Number] {
			out = append(out, pr)
		}
	}
	for _, pr := range prs {
		if !dirty[pr.Number] {
			out = append(out, pr)
		}
	}
	return out
}

// reviewPR runs one PR's review, then settles it under settling unless the
// caller already settled its reviewed head. A review the retry reran there is
// settled by the next evaluation of the PR. A review that ran nothing — held,
// quota-stopped, pending or a skipped poll — sends only the review-stall
// check: findings delivery and Land stay off that path.
func reviewPR(ctx context.Context, s *pipeline.Service, r config.Repo, pr github.Pull, o pipeline.Options, settle bool) (errs []error, clean, reviewed, unreviewed, held bool) {
	clean = true
	reviewCtx, reviewSpan := tracing.Span(ctx, "mergewake.review")
	e := s.RetryReview(reviewCtx, r, pr, o)
	tracing.Finish(reviewSpan)
	// A review that failed for any reason but an unavailable reviewer may not
	// have reached its reviewers. A held, quota-stopped or pending review
	// produced no result: it is no failure, it counts as no review, and the
	// head must not be settled.
	// A skipped poll is a wait: no review ran, and the head must not be settled.
	unreviewed = errors.Is(e, pipeline.ErrReviewHeld) || errors.Is(e, pipeline.ErrReviewQuotaStopped) || errors.Is(e, pipeline.ErrReviewRateLimited) || errors.Is(e, pipeline.ErrReviewPending) || errors.Is(e, github.ErrPollSkipped)
	// A pending pass did reach its reviewer and asked for its timer, so the
	// timers it did not ask for belong to reviewers it dropped or replaced.
	reviewed = e == nil || errors.Is(e, pipeline.ErrReviewUnavailable) || errors.Is(e, pipeline.ErrReviewPending)
	if e != nil {
		switch {
		case unreviewed:
			// No failure and nothing to settle: the round-hold,
			// review-quota-stopped or review-pending audit row already records it.
		case errors.Is(e, pipeline.ErrReviewUnavailable):
			clean = false
			if printErr := s.Print(map[string]any{"action": "review-unavailable", "repo": r.Name, "pr": pr.Number, "reason": e.Error()}); printErr != nil {
				errs = append(errs, printErr)
			}
		default:
			clean = false
			errs = append(errs, fmt.Errorf("PR %d review: %w", pr.Number, e))
		}
	}
	// A held, quota-stopped, rate-limited or pending review posts nothing, and a skipped poll
	// read nothing, so none may settle either: running DeliverFindings,
	// NotifyPR or Land for them would report and act on a review that did not
	// happen. They can still stall: a head that has waited out
	// reviewStallAfter is told to its owner lane once, naming this wait, and
	// only the stall check runs here.
	if unreviewed {
		if stallErr := s.NotifyReviewStall(ctx, r, pr, o, e); stallErr != nil {
			errs = append(errs, fmt.Errorf("PR %d review stall: %w", pr.Number, stallErr))
		}
	}
	if !settle || unreviewed {
		return errs, clean, reviewed, unreviewed, false
	}
	ph := daemon.PhasesOf(ctx)
	ph.Enter(daemon.PhaseSettle)
	settleErrs, settleHeld := settlePR(ctx, s, r, pr.Number, o)
	return append(errs, settleErrs...), clean && len(settleErrs) == 0, reviewed, unreviewed, settleHeld
}

// settlePR delivers findings to the author lane before the verdict, so the
// author fixes them without the desk relaying anything, then notifies the
// verdict and lands the PR. It takes no repository lock: each ledger the
// delivery and the notice write has its own, and Land takes the merge lock.
// It reports a deliberate hold separately from errors: a held PR is shown on
// every pass but is neither a failure nor a clean settle, so the skip rule
// must not remember it.
func settlePR(ctx context.Context, s *pipeline.Service, r config.Repo, n int, o pipeline.Options) (errs []error, held bool) {
	ctx, span := tracing.Span(ctx, "mergewake.settle")
	defer tracing.Finish(span)
	// FINDINGS and READY for this PR share one author-pane scan.
	ctx = pipeline.WithAuthorScan(ctx)
	deliverCtx, deliver := tracing.Span(ctx, "mergewake.deliver")
	e := s.DeliverFindings(deliverCtx, r, n, o)
	tracing.Finish(deliver)
	if e != nil {
		errs = append(errs, fmt.Errorf("PR %d findings: %w", n, e))
	}
	notifyCtx, notify := tracing.Span(ctx, "mergewake.notify")
	e = s.NotifyPR(notifyCtx, r, n, o)
	tracing.Finish(notify)
	if e != nil {
		errs = append(errs, fmt.Errorf("PR %d notify: %w", n, e))
	}
	landCtx, land := tracing.Span(ctx, "mergewake.land")
	e = s.Land(landCtx, r, n, o)
	tracing.Finish(land)
	var heldErr *pipeline.MergeHeldError
	var waitingErr *pipeline.WaitingOnWatchError
	switch {
	case errors.As(e, &heldErr), errors.As(e, &waitingErr):
		// A deliberate hold is a verdict, not a failure: it is shown on every
		// pass, but it counts neither toward the role's failures nor toward the
		// clean-loop healthcheck, and the skip rule must not remember it as
		// a clean settle.
		held = true
		reason := ""
		if heldErr != nil {
			reason = heldErr.Reason
		} else {
			reason = waitingErr.Error()
		}
		if pe := s.Print(map[string]any{"action": "land-held", "repo": r.Name, "pr": n, "reason": reason}); pe != nil {
			errs = append(errs, fmt.Errorf("PR %d land held: %w", n, pe))
		}
	case e != nil:
		errs = append(errs, fmt.Errorf("PR %d land: %w", n, e))
	}
	return errs, held
}

// skipBotPulls drops PRs opened by bot accounts when skip is set.
func skipBotPulls(prs []github.Pull, skip bool) []github.Pull {
	if !skip {
		return prs
	}
	out := make([]github.Pull, 0, len(prs))
	for _, pr := range prs {
		if pr.User.Type != "Bot" {
			out = append(out, pr)
		}
	}
	return out
}
