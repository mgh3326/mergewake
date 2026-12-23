package pipeline

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/mgh3326/mergewake/internal/config"
	"github.com/mgh3326/mergewake/internal/fsutil"
	"github.com/mgh3326/mergewake/internal/github"
	"github.com/mgh3326/mergewake/internal/integrations"
)

type mergedDeferNoticeGH struct {
	*fakeGH
	closed                                 []github.Pull
	closedCalls, reviewCalls, commentCalls int
}

func (g *mergedDeferNoticeGH) ClosedPulls(context.Context, string, string) ([]github.Pull, error) {
	g.closedCalls++
	return g.closed, nil
}

func (g *mergedDeferNoticeGH) ReviewFeedback(ctx context.Context, repo string, n int) (github.ReviewFeedback, error) {
	g.reviewCalls++
	return g.fakeGH.ReviewFeedback(ctx, repo, n)
}

func (g *mergedDeferNoticeGH) IssueComments(ctx context.Context, repo string, n int) ([]github.IssueComment, error) {
	g.commentCalls++
	return g.fakeGH.IssueComments(ctx, repo, n)
}

func closeDeferNoticePull(g *mergedDeferNoticeGH, at time.Time) {
	stamp := at.Format(time.RFC3339)
	g.pull.State, g.pull.Merged, g.pull.MergedAt = "closed", true, &stamp
	g.closed = []github.Pull{g.pull}
}

func mergedDeferNoticeSetup(t *testing.T) (*Service, *mergedDeferNoticeGH, *ackNotifier, config.Repo, *time.Time) {
	t.Helper()
	s, g, n, _, r, now := deferNoticeSetup(t, "money/**")
	fake := &mergedDeferNoticeGH{fakeGH: g}
	s.GH = fake
	g.feedback.Threads = []github.ReviewThread{deferThreadAt("101", "money/order.go", "low", 3)}
	closeDeferNoticePull(fake, now.Add(-10*time.Minute))
	return s, fake, n, r, now
}

func TestDeferNoticeMergedFirstSweep(t *testing.T) {
	for _, resolved := range []bool{false, true} {
		name := "unresolved"
		if resolved {
			name = "resolved"
		}
		t.Run(name, func(t *testing.T) {
			s, g, n, r, now := mergedDeferNoticeSetup(t)
			comment := deferBlock(501, "r101 defer hk 101")
			comment.CreatedAt = now.Add(-time.Minute)
			g.issueComments = []github.IssueComment{comment}
			g.feedback.Threads[0].IsResolved = resolved
			s.Config.Discord.Kinds = map[string]string{"pr": "pr"}
			s.Feed = NewFeed(s.Config, nil)
			s.FeedPRs(context.Background(), r, nil, Options{})
			ev := deferNoticeEvents(n)
			if len(ev) != 1 || !strings.Contains(ev[0].Text, "(merged)") {
				t.Fatalf("events=%+v, want one merged notice", ev)
			}
			led, err := loadDeferNoticeLedger(s.deferNoticeLedgerFile(r.Name, 7))
			if err != nil || !led.Swept || (led.Watch == nil) != resolved {
				t.Fatalf("ledger=%+v, error=%v", led, err)
			}
			if led.Watch != nil && (!led.Watch.Until.Equal(now.Add(7*24*time.Hour-10*time.Minute)) || !led.Watch.NextAt.Equal(now.Add(15*time.Minute))) {
				t.Fatalf("watch=%+v", led.Watch)
			}
			if _, err := os.Stat(s.dispositionLedgerFile(r.Name, 7)); !os.IsNotExist(err) {
				t.Fatalf("dispositions ledger written: %v", err)
			}
			if g.closedCalls != 1 {
				t.Fatalf("closed listing called %d times with the feed enabled", g.closedCalls)
			}
		})
	}
}

func TestDeferNoticeMergedKeepsOpenKeys(t *testing.T) {
	s, g, n, r, now := mergedDeferNoticeSetup(t)
	g.pull.State = "open"
	g.issueComments = []github.IssueComment{deferBlock(501, "r101 defer hk 101")}
	deliver(t, s, r)
	closeDeferNoticePull(g, now.Add(-10*time.Minute))
	s.FeedPRs(context.Background(), r, nil, Options{})
	if ev := deferNoticeEvents(n); len(ev) != 1 || !strings.Contains(ev[0].Text, "(open)") {
		t.Fatalf("events=%+v, want only the open notice", ev)
	}
}

func TestDeferNoticeMergedWatch(t *testing.T) {
	s, g, n, r, now := mergedDeferNoticeSetup(t)
	merged := now.Add(-10 * time.Minute)
	s.FeedPRs(context.Background(), r, nil, Options{})
	*now = merged.Add(48*time.Hour + time.Minute)
	// The PR has fallen off the listing. Its watch is sufficient to find it.
	g.closed = nil
	thread := &g.feedback.Threads[0]
	thread.Comments = append(thread.Comments, deferReplyAt("9001", "Disposition: defer hk 101", merged.Add(48*time.Hour)))
	s.FeedPRs(context.Background(), r, nil, Options{})
	s.FeedPRs(context.Background(), r, nil, Options{})
	if ev := deferNoticeEvents(n); len(ev) != 1 || !strings.Contains(ev[0].Text, "via thread reply") {
		t.Fatalf("events=%+v, want one watch notice", ev)
	}
	if g.pullCalls != 2 || g.reviewCalls != 2 || g.commentCalls != 2 || g.closedCalls != 2 {
		t.Fatalf("reads: pull=%d review=%d comments=%d closed=%d", g.pullCalls, g.reviewCalls, g.commentCalls, g.closedCalls)
	}
	thread.IsResolved = true
	*now = now.Add(15 * time.Minute)
	s.FeedPRs(context.Background(), r, nil, Options{})
	led, err := loadDeferNoticeLedger(s.deferNoticeLedgerFile(r.Name, 7))
	if err != nil || led.Watch != nil || !led.Swept {
		t.Fatalf("resolved ledger=%+v, error=%v", led, err)
	}
}

func TestDeferNoticeMergedExpiryAndIneligible(t *testing.T) {
	t.Run("expired watch", func(t *testing.T) {
		s, g, _, r, now := mergedDeferNoticeSetup(t)
		s.FeedPRs(context.Background(), r, nil, Options{})
		*now = now.Add(7 * 24 * time.Hour)
		s.FeedPRs(context.Background(), r, nil, Options{})
		led, err := loadDeferNoticeLedger(s.deferNoticeLedgerFile(r.Name, 7))
		if err != nil || led.Watch != nil || !led.Swept || g.pullCalls != 1 || g.reviewCalls != 1 || g.commentCalls != 1 {
			t.Fatalf("expired ledger=%+v, error=%v, PR reads=%d/%d/%d", led, err, g.pullCalls, g.reviewCalls, g.commentCalls)
		}
	})
	for _, name := range []string{"old merge", "unmerged", "no policy key", "empty paths"} {
		t.Run(name, func(t *testing.T) {
			s, g, n, r, now := mergedDeferNoticeSetup(t)
			switch name {
			case "old merge":
				closeDeferNoticePull(g, now.Add(-8*24*time.Hour))
			case "unmerged":
				g.closed[0].MergedAt = nil
			case "no policy key":
				g.policyExtra = gradedPolicy
			case "empty paths":
				g.policyExtra = deferNoticePolicy()
			}
			s.FeedPRs(context.Background(), r, nil, Options{})
			assertNoMergedDeferNotice(t, s, g, n, r)
		})
	}
}

func TestDeferNoticeMergedDryRun(t *testing.T) {
	s, g, n, r, _ := mergedDeferNoticeSetup(t)
	g.issueComments = []github.IssueComment{deferBlock(501, "r101 defer hk 101")}
	s.FeedPRs(context.Background(), r, nil, Options{DryRun: true})
	assertNoMergedDeferNotice(t, s, g, n, r)
	if g.closedCalls != 0 {
		t.Fatalf("dry run listed closed PRs %d times", g.closedCalls)
	}
}

func TestDeferNoticeMergedRetriesWithoutRelisting(t *testing.T) {
	s, g, n, r, now := mergedDeferNoticeSetup(t)
	g.issueComments = []github.IssueComment{deferBlock(501, "r101 defer hk 101")}
	n.failLanes = map[string]error{"repo-design": errors.New("notify down")}
	s.FeedPRs(context.Background(), r, nil, Options{})
	path := s.deferNoticeLedgerFile(r.Name, 7)
	led, err := loadDeferNoticeLedger(path)
	if err != nil || led.Swept || !led.Merged || !led.RetryAt.Equal(now.Add(deferNoticeInterval)) {
		t.Fatalf("after failure: ledger=%+v err=%v", led, err)
	}
	n.failLanes = nil
	*now = now.Add(time.Minute)
	s.FeedPRs(context.Background(), r, nil, Options{})
	if g.pullCalls != 1 || len(deferNoticeEvents(n)) != 0 || g.closedCalls != 1 {
		t.Fatal("backed-off first-sight PR was retried before its retry time")
	}
	*now = led.RetryAt
	// Discovery can fail at the retry interval; the existing listing still
	// lets this unswept PR retry.
	s.sweepMergedDeferNotices(context.Background(), r, func(context.Context) ([]github.Pull, error) {
		return nil, errors.New("listing unavailable")
	}, Options{})
	if len(deferNoticeEvents(n)) != 1 || g.closedCalls != 1 {
		t.Fatalf("retry events=%d, listings=%d", len(deferNoticeEvents(n)), g.closedCalls)
	}
	led, err = loadDeferNoticeLedger(path)
	if err != nil || !led.Swept || led.Watch == nil || !led.RetryAt.IsZero() {
		t.Fatalf("after success: ledger=%+v err=%v", led, err)
	}
}

func assertNoMergedDeferNotice(t *testing.T, s *Service, g *mergedDeferNoticeGH, n *ackNotifier, r config.Repo) {
	t.Helper()
	if ev := deferNoticeEvents(n); len(ev) != 0 || g.pullCalls != 0 || g.reviewCalls != 0 || g.commentCalls != 0 {
		t.Fatalf("events=%+v, PR reads=%d/%d/%d", ev, g.pullCalls, g.reviewCalls, g.commentCalls)
	}
	if _, err := os.Stat(s.deferNoticeLedgerFile(r.Name, 7)); !os.IsNotExist(err) {
		t.Fatalf("ledger written: %v", err)
	}
}

type deferNoticeBudgetNotifier struct {
	deadline time.Time
}

func (n *deferNoticeBudgetNotifier) Notify(ctx context.Context, _ integrations.Event) error {
	n.deadline, _ = ctx.Deadline()
	return context.DeadlineExceeded
}

func TestDeferNoticeMergedPreservesParentDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, g, n, r, now := mergedDeferNoticeSetup(t)
		g.issueComments = []github.IssueComment{deferBlock(501, "r101 defer hk 101")}
		blocked := &deferNoticeBudgetNotifier{}
		s.Notifier = blocked

		deadline := time.Now().Add(deferNoticeEnqueueReserve + 400*time.Millisecond)
		ctx, cancel := context.WithDeadline(context.Background(), deadline)
		defer cancel()
		s.FeedPRs(ctx, r, nil, Options{})
		if !blocked.deadline.After(time.Now()) || !blocked.deadline.Before(deadline) {
			t.Fatalf("notifier deadline=%v, want a live deadline before the parent deadline %v", blocked.deadline, deadline)
		}
		if ctx.Err() != nil || decisionRows(s, r, "defer-notice-failed") != 1 {
			t.Fatalf("parent context error=%v, failure audits=%d", ctx.Err(), decisionRows(s, r, "defer-notice-failed"))
		}
		led, err := loadDeferNoticeLedger(s.deferNoticeLedgerFile(r.Name, 7))
		if err != nil || led.Swept || led.RetryAt.IsZero() {
			t.Fatalf("failed notice ledger=%+v err=%v", led, err)
		}

		nearlyDone, nearCancel := context.WithTimeout(context.Background(), time.Second)
		defer nearCancel()
		s.Notifier = n
		s.FeedPRs(nearlyDone, r, nil, Options{})
		if g.pullCalls != 1 || g.closedCalls != 1 || len(deferNoticeEvents(n)) != 0 {
			t.Fatal("started merged notice work within the enqueue reserve")
		}
		*now = led.RetryAt
		s.FeedPRs(context.Background(), r, nil, Options{})
		if g.pullCalls != 2 || g.closedCalls != 2 || len(deferNoticeEvents(n)) != 1 {
			t.Fatal("unfinished merged notice was not retried from the existing listing")
		}
	})
}

func TestDeferNoticeMergedWatchBacksOffAfterTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, g, n, r, now := mergedDeferNoticeSetup(t)
		notifier := &mergedNoticeNotifier{ackNotifier: n, hang: "-7-"}
		s.Notifier = notifier
		g.issueComments = []github.IssueComment{deferBlock(501, "r101 defer hk 101")}
		path := s.deferNoticeLedgerFile(r.Name, 7)
		watch := &deferNoticeWatch{Until: now.Add(time.Hour), NextAt: *now}
		if err := fsutil.WriteJSON(path, deferNoticeLedger{Swept: true, Watch: watch}); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), deferNoticeEnqueueReserve+400*time.Millisecond)
		defer cancel()
		s.FeedPRs(ctx, r, nil, Options{})
		led, err := loadDeferNoticeLedger(path)
		if err != nil || led.Watch == nil || !led.RetryAt.Equal(now.Add(deferNoticeInterval)) || !led.Watch.NextAt.Equal(led.RetryAt) {
			t.Fatalf("backoff ledger=%+v err=%v", led, err)
		}
		*now = now.Add(time.Minute)
		retryCtx, cancelRetry := context.WithTimeout(context.Background(), deferNoticeEnqueueReserve+400*time.Millisecond)
		defer cancelRetry()
		s.FeedPRs(retryCtx, r, nil, Options{})
		if notifier.hungCalls != 1 {
			t.Fatalf("notifier called %d times, want one attempt during backoff", notifier.hungCalls)
		}
	})
}

func TestDeferNoticeMergedRetryAfterListingDropsPull(t *testing.T) {
	s, g, n, r, now := mergedDeferNoticeSetup(t)
	g.feedback.Threads[0].IsResolved = true
	g.issueComments = []github.IssueComment{deferBlock(501, "r101 defer hk 101")}
	n.failLanes = map[string]error{"repo-design": errors.New("notify down")}
	s.FeedPRs(context.Background(), r, nil, Options{})

	path := s.deferNoticeLedgerFile(r.Name, g.pull.Number)
	failed, err := loadDeferNoticeLedger(path)
	if err != nil || failed.Swept || !failed.RetryAt.Equal(now.Add(deferNoticeInterval)) || len(deferNoticeEvents(n)) != 0 {
		t.Fatalf("after failure: ledger=%+v err=%v events=%d", failed, err, len(deferNoticeEvents(n)))
	}

	n.failLanes = nil
	g.closed = nil
	*now = failed.RetryAt.Add(time.Millisecond)
	s.FeedPRs(context.Background(), r, nil, Options{})
	if events := deferNoticeEvents(n); len(events) != 1 || g.closedCalls != 2 {
		t.Fatalf("retry after listing dropped the PR: events=%d listings=%d", len(events), g.closedCalls)
	}
	merged, err := time.Parse(time.RFC3339, *g.pull.MergedAt)
	if err != nil {
		t.Fatal(err)
	}
	if failed.Watch == nil || !failed.Watch.Until.Equal(merged.Add(deferNoticeWindow)) || !failed.Watch.NextAt.Equal(failed.RetryAt) {
		t.Fatalf("after failure: watch=%+v, retryAt=%v", failed.Watch, failed.RetryAt)
	}
	led, err := loadDeferNoticeLedger(path)
	if err != nil || !led.Swept || led.Watch != nil || !led.RetryAt.IsZero() {
		t.Fatalf("after retry: ledger=%+v err=%v", led, err)
	}
}

type mergedDeferNoticeLister struct {
	*mergedDeferNoticeGH
	list func(context.Context) ([]github.Pull, error)
}

func (g *mergedDeferNoticeLister) ClosedPullsSince(ctx context.Context, _, _ string, _ time.Time) ([]github.Pull, error) {
	return g.list(ctx)
}

func TestDeferNoticeMergedUsesPartialClosedListing(t *testing.T) {
	s, g, n, r, _ := mergedDeferNoticeSetup(t)
	g.issueComments = []github.IssueComment{deferBlock(501, "r101 defer hk 101")}
	s.GH = &mergedDeferNoticeLister{g, func(context.Context) ([]github.Pull, error) {
		return g.closed, errors.New("page two unavailable")
	}}
	s.FeedPRs(context.Background(), r, nil, Options{})

	audit, err := os.ReadFile(filepath.Join(s.state(r.Name), "decisions.jsonl"))
	if err != nil || decisionRows(s, r, "defer-notice-failed") != 1 || !strings.Contains(string(audit), `"key":"closed pulls"`) {
		t.Fatalf("missing closed pulls failure: audit=%s err=%v", audit, err)
	}
	if events := deferNoticeEvents(n); len(events) != 1 {
		t.Fatalf("events=%d, want one merged notice from the partial listing", len(events))
	}
}

func TestDeferNoticeMergedDiscoveryLeavesTimeForDueWatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, g, n, r, now := mergedDeferNoticeSetup(t)
		g.issueComments = []github.IssueComment{deferBlock(501, "r101 defer hk 101")}
		var discoveryErr error
		var discoveryStart time.Time
		var discoveryDeadline time.Time
		var hasDiscoveryDeadline bool
		s.GH = &mergedDeferNoticeLister{g, func(ctx context.Context) ([]github.Pull, error) {
			discoveryStart = time.Now()
			discoveryDeadline, hasDiscoveryDeadline = ctx.Deadline()
			if events := deferNoticeEvents(n); len(events) != 1 {
				t.Errorf("events=%d at discovery start, want the due watch notice already sent", len(events))
			}
			<-ctx.Done()
			discoveryErr = ctx.Err()
			return nil, discoveryErr
		}}
		path := s.deferNoticeLedgerFile(r.Name, g.pull.Number)
		watch := &deferNoticeWatch{Until: now.Add(time.Hour), NextAt: *now}
		if err := fsutil.WriteJSON(path, deferNoticeLedger{Swept: true, Watch: watch}); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), deferNoticeEnqueueReserve+1200*time.Millisecond)
		defer cancel()
		s.FeedPRs(ctx, r, nil, Options{})

		parentDeadline, _ := ctx.Deadline()
		sweepDeadline := parentDeadline.Add(-deferNoticeEnqueueReserve)
		minimumDiscoveryReserve := (sweepDeadline.Sub(discoveryStart) / 4) - 20*time.Millisecond
		if !hasDiscoveryDeadline || !discoveryDeadline.Before(sweepDeadline) || sweepDeadline.Sub(discoveryDeadline) < minimumDiscoveryReserve {
			t.Fatalf("discovery deadline %v leaves %v before sweep deadline %v; want at least %v", discoveryDeadline, sweepDeadline.Sub(discoveryDeadline), sweepDeadline, minimumDiscoveryReserve)
		}
		if !time.Now().Before(parentDeadline.Add(-deferNoticeEnqueueReserve)) {
			t.Fatal("sweep consumed the enqueue reserve")
		}
		if !errors.Is(discoveryErr, context.DeadlineExceeded) {
			t.Fatalf("discovery error=%v, want deadline exceeded", discoveryErr)
		}
		if events := deferNoticeEvents(n); len(events) != 1 {
			t.Fatalf("events=%d after discovery timed out, want one notice from the due watch", len(events))
		}
	})
}

func TestDeferNoticeMergedDiscoveryUsesRemainingBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, g, n, r, _ := mergedDeferNoticeSetup(t)
		g.issueComments = []github.IssueComment{deferBlock(501, "r101 defer hk 101")}
		s.GH = &mergedDeferNoticeLister{g, func(ctx context.Context) ([]github.Pull, error) {
			timer := time.NewTimer(500 * time.Millisecond)
			defer timer.Stop()
			select {
			case <-timer.C:
				return g.closed, nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}}
		ctx, cancel := context.WithTimeout(context.Background(), deferNoticeEnqueueReserve+800*time.Millisecond)
		defer cancel()
		s.FeedPRs(ctx, r, nil, Options{})

		if events := deferNoticeEvents(n); len(events) != 1 {
			t.Fatalf("events=%d, want one first-sight notice in the same sweep", len(events))
		}
	})
}

func TestDeferNoticeMergedPartialListingKeepsUnattemptedPull(t *testing.T) {
	s, g, n, r, now := mergedDeferNoticeSetup(t)
	g.issueComments = []github.IssueComment{deferBlock(501, "r101 defer hk 101")}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var listings int
	s.GH = &mergedDeferNoticeLister{g, func(context.Context) ([]github.Pull, error) {
		listings++
		if listings == 1 {
			// Finish discovery, but leave no sweep budget for the first attempt.
			cancel()
			return g.closed, nil
		}
		other := github.Pull{Number: g.pull.Number + 1}
		return []github.Pull{other}, errors.New("page two unavailable")
	}}
	s.FeedPRs(ctx, r, nil, Options{})
	scan := s.deferNoticeScan(filepath.Join(s.state(r.Name), r.Branch))
	if listings != 1 || !reflect.DeepEqual(scan.pulls, g.closed) {
		t.Fatalf("first listing calls=%d, cached=%+v", listings, scan.pulls)
	}
	assertNoMergedDeferNotice(t, s, g, n, r)

	*now = now.Add(deferNoticeInterval + time.Millisecond)
	s.FeedPRs(context.Background(), r, nil, Options{})
	if events := deferNoticeEvents(n); listings != 2 || g.pullCalls != 1 || len(events) != 1 {
		t.Fatalf("after partial refresh: listings=%d, pull reads=%d, events=%d, want one notice for the cached PR", listings, g.pullCalls, len(events))
	}
}

func TestDeferNoticeMergedPartialListingPrunesCache(t *testing.T) {
	s, g, _, r, now := mergedDeferNoticeSetup(t)
	scan := s.deferNoticeScan(filepath.Join(s.state(r.Name), r.Branch))
	pr := g.closed[0]
	old := now.Add(-deferNoticeWindow - time.Hour).Format(time.RFC3339)
	stale := github.Pull{Number: pr.Number + 1, MergedAt: &old}
	unmerged := github.Pull{Number: pr.Number + 2}
	scan.pulls = []github.Pull{pr, stale, unmerged}
	wantUnchanged := append([]github.Pull(nil), scan.pulls...)

	var partial []github.Pull
	s.GH = &mergedDeferNoticeLister{g, func(context.Context) ([]github.Pull, error) {
		return partial, errors.New("listing unavailable")
	}}
	s.FeedPRs(context.Background(), r, nil, Options{})
	if !reflect.DeepEqual(scan.pulls, wantUnchanged) {
		t.Fatalf("empty failed refresh changed cache: %+v", scan.pulls)
	}

	*now = now.Add(deferNoticeInterval + time.Millisecond)
	fresh := pr
	fresh.Title = "fresh listing title"
	added := github.Pull{Number: pr.Number + 3, MergedAt: pr.MergedAt}
	partial = []github.Pull{fresh, added}
	s.FeedPRs(context.Background(), r, nil, Options{})
	want := map[int]github.Pull{fresh.Number: fresh, added.Number: added}
	if len(scan.pulls) != len(want) {
		t.Fatalf("cache size=%d, want %d after dropping stale and unmerged PRs", len(scan.pulls), len(want))
	}
	for _, cached := range scan.pulls {
		if !reflect.DeepEqual(cached, want[cached.Number]) {
			t.Fatalf("unexpected cached row: %+v", cached)
		}
		delete(want, cached.Number)
	}
}
