package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/mgh3326/mergewake/internal/config"
	"github.com/mgh3326/mergewake/internal/daemon"
	"github.com/mgh3326/mergewake/internal/github"
	"github.com/mgh3326/mergewake/internal/integrations"
	"github.com/mgh3326/mergewake/internal/outcomes"
	"github.com/mgh3326/mergewake/internal/pipeline"
	"github.com/mgh3326/mergewake/internal/server/store"
)

var version = "dev"
var commit = "unknown"

func configureGitHubClient(gh *github.Client) {
	gh.ContentPostInterval = config.DefaultGitHubContentPostInterval
	gh.SecondaryLimitInitial = config.DefaultGitHubSecondaryLimitWait
	gh.SecondaryLimitMaximum = config.DefaultGitHubSecondaryLimitMax
}

const usage = `mergewake: the after-merge pipeline for your agent fleet

Usage: mergewake <command> [flags]
  land       Run the merge gate for a PR and squash-merge the gated head (shadow until policy opts in)
  review     Run one independent diff-only review per PR head
  watch      Watch main CI and open one recovery PR (shadow until opt in)
  daemon     Run enabled pipeline roles (shadow by default)
  server     Migrate or check the durable PR server store
  reap       Close merged-PR sessions and clean old worktrees (needs reap.enabled)
  reap-balance Print the per-host reviewer checkout balance (read-only)
  liveness   Print or answer the daily automatic-loop liveness checks (hk 5109)
  archive-jobs  Move old job dirs to the Drive archive and record them in hk (needs reap.archive.enabled)
  report     Report review latency from state and GitHub
  outcomes   Report or sync the shadow-safe model outcomes ledger
  ci-policy  Check that each configured repo follows the fleet main-CI default (read-only)
  pr-status  Print a PR's last-pass merge-gate snapshot from local state, with no GitHub call unless --fresh
  round-rule-stats  Count round-ladder calls per ISO week from local decisions (read-only)
  round-reach-stats Count reviewed PRs reaching rounds 3, 5 and 7 by week and segment
  status     Read the daemon's loop status (status --daemon)

All commands accept --help. Acting commands accept --dry-run.
Config defaults to ~/.config/mergewake/config.yaml.
`

func main() {
	// SIGHUP (a closed pane or terminal) cancels too: children run in their own
	// process groups, so the terminal's signal would never reach them.
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM, syscall.SIGHUP)
	defer cancel()
	if e := run(ctx, os.Args[1:], os.Stdout, os.Stderr); e != nil {
		fmt.Fprintln(os.Stderr, "mergewake:", e)
		os.Exit(1)
	}
}

// ownFlagCommands parse their own flags and do not take the shared
// --config/--apply/--repo set.
var ownFlagCommands = map[string]func(context.Context, []string, io.Writer, io.Writer) error{
	"report":            runReport,
	"outcomes":          runOutcomes,
	"archive-jobs":      runArchiveJobs,
	"pr-status":         runPRStatus,
	"round-rule-stats":  runRoundRuleStats,
	"round-reach-stats": runRoundReachStats,
	"ci-policy":         runCIPolicy,
	"server":            runServerStore,
	"liveness":          runLivenessCLI,
}

// shadowMode decides, in one place, whether a shared-flag command only
// observes. Without --apply every command observes, and --shadow always
// forces it. land and watch are the exceptions: their opt-in is repository
// policy, so --apply does not matter and only --shadow forces observation.
// The daemon also observes until daemon.act is set. reap.act, checked inside
// Reap, is reap's own acting gate on top of this.
func shadowMode(command string, apply, forced, daemonAct bool) bool {
	switch command {
	case "land", "watch":
		return forced
	case "daemon":
		return !apply || forced || !daemonAct
	}
	return !apply || forced
}

func run(ctx context.Context, args []string, out, stderr io.Writer) error {
	if len(args) == 0 || args[0] == "--help" || args[0] == "help" {
		_, e := fmt.Fprint(out, usage)
		return e
	}
	if args[0] == "--version" || args[0] == "version" {
		_, e := fmt.Fprintln(out, version)
		return e
	}
	if args[0] == "commit" {
		_, err := fmt.Fprintln(out, commit)
		return err
	}
	if sub, ok := ownFlagCommands[args[0]]; ok {
		return sub(ctx, args[1:], out, stderr)
	}
	command := args[0]
	switch command {
	case "land", "review", "watch", "daemon", "status", "reap", "reap-balance":
	default:
		return fmt.Errorf("unknown command %q", command)
	}
	fs := flag.NewFlagSet(command, flag.ContinueOnError)
	fs.SetOutput(stderr)
	cfg := fs.String("config", "~/.config/mergewake/config.yaml", "host YAML config")
	apply := fs.Bool("apply", false, "allow acting review, reap or daemon (daemon also needs daemon.act; reap also needs reap.act)")
	daemonStatus := fs.Bool("daemon", false, "read loop status (status only)")
	dry := fs.Bool("dry-run", false, "print planned actions without mutations or model execution")
	repo := fs.String("repo", "", "configured owner/name (required except daemon, status)")
	var pr *int
	var family *string
	var shadow, once, legacy *bool
	var legacyHost *string
	var balanceDay *string
	switch command {
	case "land", "review", "reap":
		pr = fs.Int("pr", 0, "pull request number (reap scans merged PRs when omitted)")
		if command == "review" {
			family = fs.String("author-family", "", "PR author model family (or PR body trailer)")
		} else if command == "reap" {
			shadow = fs.Bool("shadow", false, "force observation mode")
			legacy = fs.Bool("legacy", false, "sweep worktrees whose PR merged at least 14 days ago, past the daemon's scan window, now (every configured repo unless --repo; plans unless --apply)")
			legacyHost = fs.String("host", "", "with --legacy: sweep one configured host only")
		} else {
			shadow = fs.Bool("shadow", false, "force decision-only mode")
		}
	case "daemon":
		shadow = fs.Bool("shadow", false, "force all roles into shadow mode")
	case "watch":
		shadow = fs.Bool("shadow", false, "force decision-only mode")
		once = fs.Bool("once", false, "inspect once instead of polling")
	case "reap-balance":
		balanceDay = fs.String("day", "", "UTC day YYYY-MM-DD (default yesterday)")
	}
	if e := fs.Parse(args[1:]); e != nil {
		if errors.Is(e, flag.ErrHelp) {
			return nil
		}
		return e
	}
	if fs.NArg() != 0 {
		return errors.New("unexpected positional arguments")
	}
	if command == "reap" {
		switch {
		case !*legacy && *legacyHost != "":
			return errors.New("--host needs --legacy")
		case *legacy && *pr != 0:
			return errors.New("--legacy looks at every PR; it does not take --pr")
		case *legacy && *apply && *dry:
			return errors.New("--apply and --dry-run are exclusive")
		}
	}
	c, e := config.Load(config.Expand(*cfg))
	if e != nil {
		return e
	}
	r := config.Repo{}
	sweepAll := (legacy != nil && *legacy && *repo == "") || (command == "reap-balance" && *repo == "")
	if (command != "status" && command != "daemon" && !sweepAll) || *repo != "" {
		if *repo == "" {
			return errors.New("--repo is required")
		}
		r, e = c.Repo(*repo)
		if e != nil {
			return e
		}
	}
	if command == "status" {
		if !*daemonStatus {
			return errors.New("status reads the daemon's loop status: use status --daemon")
		}
		return daemon.ReadStatus(c.StateDir, out)
	}
	if command == "daemon" {
		out = &lockedWriter{out: out}
		stderr = &lockedWriter{out: stderr}
	}
	exec := integrations.Exec{}
	sink, notifier := integrations.New(c, exec, out)
	token, e := resolveToken(ctx, exec, c.TokenEnv)
	if e != nil {
		return e
	}
	gh := github.New(token)
	configureGitHubClient(gh)
	if !*dry {
		gh.Changes = integrations.NewChangeWriter(nil, c.StateDir)
		gh.ChangeLogin = c.Review.Login
		defer func() {
			wait, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			gh.WaitChanges(wait)
		}()
	}
	integrations.AttachReviewHistory(gh, sink)

	if c.GitHubApp != nil {
		key, e := c.GitHubApp.Key()
		if e != nil {
			return e
		}
		gh.EnableApp(c.GitHubApp.AppID, key)
	}
	if command != "daemon" {
		var counts *github.RequestCounts
		ctx, counts = github.CountRequests(ctx, command)
		defer func() {
			requests := counts.Snapshot()
			total := 0
			for _, request := range requests {
				total += request.Count
			}
			cache := counts.CacheStats()
			wait, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			gh.WaitChanges(wait)
			cancel()
			state := gh.ChangeCounts()
			reviews := gh.HKReviewStats()
			_ = json.NewEncoder(stderr).Encode(map[string]any{"msg": "github requests", "hk_state_writes": state.Writes, "hk_state_stale": state.Stale, "hk_state_rejected": state.Rejected, "hk_state_unavailable": state.Unavailable, "hk_state_merged_skipped": state.Skipped, "hk_state_unchanged": state.Unchanged, "role": command, "total": total, "cache_hits": cache.Hits, "cache_misses": cache.Misses, "memo_hits": cache.MemoHits, "not_modified": cache.NotModified, "by_credential": counts.ByCredential(), "rate_remaining": gh.RateRemaining(), "gate_wait_ms": counts.GateWaitMax().Milliseconds(), "routes": requests, "hk_review_hits": reviews.Hits, "hk_review_misses": reviews.Misses, "hk_review_mismatches": reviews.Mismatches})
		}()
	}
	gh.Stderr = stderr
	// The object cache exists only when a database DSN is configured; the
	// database is dialled on first use, never here.
	if objects := store.NewObjects(os.Getenv); objects != nil {
		gh.Objects = objects
		defer objects.Close()
	}
	// Only looping commands honour X-Poll-Interval; one-shot commands must not
	// stall on an interval recorded by an earlier request.
	gh.Polling = command == "daemon" || command == "watch"
	s := pipeline.Service{Config: c, GH: gh, Runner: exec, Sink: sink, Notifier: notifier, Out: out}
	// The daemon's warnings go to its JSON log on stderr. A dry run writes
	// nothing, and a host without a GitHub App keeps no logger for it.
	if command == "daemon" && !*dry && c.GitHubApp != nil {
		s.Log = slog.New(slog.NewJSONHandler(stderr, nil))
	}
	o := pipeline.Options{DryRun: *dry, Shadow: shadowMode(command, *apply, shadow != nil && *shadow, c.Daemon.Act)}
	if pr != nil && (command == "reap" && *pr < 0 || command != "reap" && *pr <= 0) {
		return errors.New("--pr must be positive")
	}
	switch command {
	case "daemon":
		return runDaemon(ctx, &s, gh, *repo, o, stderr)
	case "land":
		return landCommandResult(s.Land(ctx, r, *pr, o))
	case "review":
		return s.Review(ctx, r, *pr, *family, o)
	case "watch":
		return poll(ctx, c.PollInterval, *once || *dry, func(ctx context.Context) error { return s.Watch(ctx, r, o) }, stderr)
	case "reap":
		if !c.Reap.Enabled {
			return errors.New("reap requires reap.enabled")
		}
		// reap.act (checked inside Reap) is the acting gate; daemon.act only
		// applies when the daemon drives the role.
		o.Shadow = o.Shadow || *shadow
		if *legacy {
			return runReapLegacy(ctx, &s, c, *repo, *legacyHost, o)
		}
		return s.Reap(ctx, r, *pr, o)
	case "reap-balance":
		return runReapBalance(ctx, &s, c, *repo, *balanceDay)
	}
	return nil
}

func landCommandResult(err error) error {
	var waiting *pipeline.WaitingOnWatchError
	if errors.As(err, &waiting) {
		return nil
	}
	return err
}

// runReapBalance prints one UTC day's reviewer-checkout balance across --repo
// or, without it, every configured repo. It never writes audit rows or sends
// notices: the daemon's reap role writes and notices once a day (hk 5090).
func runReapBalance(ctx context.Context, s *pipeline.Service, c config.Config, repo, day string) error {
	_ = ctx
	repos := c.Repos
	if repo != "" {
		r, err := c.Repo(repo)
		if err != nil {
			return err
		}
		repos = []config.Repo{r}
	}
	if day == "" {
		now := time.Now().UTC()
		day = time.Date(now.Year(), now.Month(), now.Day()-1, 0, 0, 0, 0, time.UTC).Format("2006-01-02")
	}
	return s.PrintReapBalance(repos, day)
}

// runLivenessCLI prints or acknowledges the daily automatic-loop liveness checks (hk 5109).
func runLivenessCLI(ctx context.Context, args []string, out, stderr io.Writer) error {
	_ = ctx
	cfgPath := "~/.config/mergewake/config.yaml"
	if len(args) > 0 && args[0] == "ack" {
		fs := flag.NewFlagSet("liveness ack", flag.ContinueOnError)
		fs.SetOutput(stderr)
		cfg := fs.String("config", cfgPath, "host YAML config")
		reason := fs.String("reason", "", "reason for acknowledging the stall (required)")
		var positional []string
		var flagArgs []string
		for i := 0; i < len(args[1:]); i++ {
			a := args[1:][i]
			if strings.HasPrefix(a, "-") {
				flagArgs = append(flagArgs, a)
				if !strings.Contains(a, "=") && (a == "--reason" || a == "-reason" || a == "--config" || a == "-config") {
					if i+1 < len(args[1:]) {
						i++
						flagArgs = append(flagArgs, args[1:][i])
					}
				}
			} else {
				positional = append(positional, a)
			}
		}
		if err := fs.Parse(flagArgs); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				return nil
			}
			return err
		}
		if len(positional) != 1 {
			return errors.New("usage: mergewake liveness ack <mechanism> --reason \"<text>\"")
		}
		mech := positional[0]
		if *reason == "" {
			return errors.New("--reason is required for liveness ack")
		}
		c, err := config.Load(config.Expand(*cfg))
		if err != nil {
			return err
		}
		s := pipeline.Service{Config: c, Out: out}
		return s.AckLiveness(mech, *reason)
	}

	fs := flag.NewFlagSet("liveness", flag.ContinueOnError)
	fs.SetOutput(stderr)
	cfg := fs.String("config", cfgPath, "host YAML config")
	day := fs.String("day", "", "UTC day YYYY-MM-DD (default yesterday)")
	mech := fs.String("mechanism", "", "inspect one mechanism only")
	repo := fs.String("repo", "", "limit inspection to one configured repo")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 0 {
		return errors.New("unexpected positional arguments")
	}
	c, err := config.Load(config.Expand(*cfg))
	if err != nil {
		return err
	}
	repos := c.Repos
	if *repo != "" {
		r, err := c.Repo(*repo)
		if err != nil {
			return err
		}
		repos = []config.Repo{r}
	}
	dayStr := *day
	if dayStr == "" {
		now := time.Now().UTC()
		dayStr = time.Date(now.Year(), now.Month(), now.Day()-1, 0, 0, 0, 0, time.UTC).Format("2006-01-02")
	}
	s := pipeline.Service{Config: c, Out: out}
	return s.PrintLiveness(repos, dayStr, *mech)
}

// runReapLegacy runs the legacy sweep by hand over --repo or, without it,
// every configured repo. The daemon runs the same sweep on reap.legacy_every.
func runReapLegacy(ctx context.Context, s *pipeline.Service, c config.Config, repo, host string, o pipeline.Options) error {
	var errs []error
	for _, r := range c.Repos {
		if repo != "" && r.Name != repo {
			continue
		}
		if e := s.ReapLegacy(ctx, r, host, o); e != nil {
			errs = append(errs, fmt.Errorf("%s: %w", r.Name, e))
		}
	}
	return errors.Join(errs...)
}

// poll runs fn once per interval, each iteration as its own pass: the read memo
// and the object-cache breaker never carry over, while request counts run on.
func poll(ctx context.Context, interval string, once bool, fn func(context.Context) error, stderr io.Writer) error {
	d, e := config.Duration(interval)
	if e != nil {
		return e
	}
	for {
		e = fn(github.NewPass(ctx))
		if once {
			return e
		}
		if e != nil {
			fmt.Fprintln(stderr, e)
		}
		timer := time.NewTimer(d)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-timer.C:
		}
	}
}
func runOutcomes(ctx context.Context, args []string, out, stderr io.Writer) error {
	if len(args) == 0 || (args[0] != "report" && args[0] != "sync") {
		return errors.New("usage: mergewake outcomes report|sync [--config PATH] [--since DATE|RFC3339|DURATION] [--source local|hk]")
	}
	fs := flag.NewFlagSet("outcomes "+args[0], flag.ContinueOnError)
	fs.SetOutput(stderr)
	cfg := fs.String("config", "~/.config/mergewake/config.yaml", "host YAML config")
	sinceArg := fs.String("since", "", "include PRs opened since this date, timestamp or duration ago")
	source := fs.String("source", "local", "report source: local or hk (via reps CLI)")
	if err := fs.Parse(args[1:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 0 {
		return errors.New("unexpected positional arguments")
	}
	c, err := config.Load(config.Expand(*cfg))
	if err != nil {
		return err
	}
	ledger := outcomes.Ledger{Dir: c.StateDir}
	reps := outcomes.CLI{Command: c.Outcomes.Command, Runner: integrations.Exec{}}
	if args[0] == "sync" {
		return ledger.Flush(ctx, reps, "")
	}
	var since time.Time
	if *sinceArg != "" {
		since, err = time.Parse(time.RFC3339, *sinceArg)
		if err != nil {
			since, err = time.Parse("2006-01-02", *sinceArg)
		}
		if err != nil {
			var d time.Duration
			d, err = time.ParseDuration(*sinceArg)
			if err == nil && d > 0 {
				since = time.Now().Add(-d)
			} else {
				return errors.New("invalid --since; use YYYY-MM-DD, RFC3339 or a positive duration")
			}
		}
	}
	values := []outcomes.Outcome{}
	switch *source {
	case "local":
		state, e := ledger.Read()
		if e != nil {
			return e
		}
		for _, v := range state.Latest {
			values = append(values, v)
		}
	case "hk":
		values, err = reps.Read(ctx)
		if err != nil {
			return err
		}
	default:
		return errors.New("source must be local or hk")
	}
	return json.NewEncoder(out).Encode(outcomes.Report(values, since))
}
