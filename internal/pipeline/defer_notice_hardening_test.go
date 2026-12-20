package pipeline

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/mergewake/internal/fsutil"
	"github.com/mgh3326/mergewake/internal/github"
	"github.com/mgh3326/mergewake/internal/integrations"
)

type freshMergedNoticeGH struct {
	*mergedDeferNoticeGH
}

func (g freshMergedNoticeGH) ReviewFeedback(ctx context.Context, repo string, pr int) (github.ReviewFeedback, error) {
	if !github.IsFresh(ctx) {
		thread := g.feedback.Threads[0]
		thread.IsResolved = true
		thread.Comments = thread.Comments[:1]
		return github.ReviewFeedback{Threads: []github.ReviewThread{thread}}, nil
	}
	return g.mergedDeferNoticeGH.ReviewFeedback(ctx, repo, pr)
}

func TestDeferNoticeMergedFreshFeedback(t *testing.T) {
	s, g, n, r, now := mergedDeferNoticeSetup(t)
	thread := &g.feedback.Threads[0]
	thread.Comments = append(thread.Comments, deferReplyAt("9001", "Disposition: defer hk 101", *now))
	s.GH = freshMergedNoticeGH{g}
	s.FeedPRs(context.Background(), r, nil, Options{})
	if events := deferNoticeEvents(n); len(events) != 1 || !strings.Contains(events[0].Text, "via thread reply") {
		t.Fatalf("want one merged reply notice, got %+v", events)
	}
}

type mergedNoticeNotifier struct {
	*ackNotifier
	fail, hang string
	hungCalls  int
}

func (n *mergedNoticeNotifier) Notify(ctx context.Context, e integrations.Event) error {
	if n.fail != "" && strings.Contains(e.Text, n.fail) {
		return errors.New("notification failed")
	}
	if n.hang != "" && strings.Contains(e.ID, n.hang) {
		n.hungCalls++
		<-ctx.Done()
		return ctx.Err()
	}
	return n.ackNotifier.Notify(ctx, e)
}

func TestDeferNoticeMergedPartialSendProtectsKeys(t *testing.T) {
	s, g, n, r, now := mergedDeferNoticeSetup(t)
	g.feedback.Threads = append(g.feedback.Threads, deferThreadAt("102", "money/second.go", "low", 4))
	comments := []github.IssueComment{deferBlock(501, "r101 defer hk 101"), deferBlock(502, "r102 defer hk 102")}
	g.issueComments = comments
	notifier := &mergedNoticeNotifier{ackNotifier: n, fail: "money/second.go"}
	s.Notifier = notifier
	s.FeedPRs(context.Background(), r, nil, Options{})
	path := s.deferNoticeLedgerFile(r.Name, 7)
	partial, err := loadDeferNoticeLedger(path)
	if err != nil || len(partial.Sent) != 1 || partial.Swept {
		t.Fatalf("after partial send: ledger=%+v err=%v", partial, err)
	}

	g.pull.State, g.issueComments = "open", nil
	s.sendDeferNotices(context.Background(), r, g.pull, g.feedback, []dispositionBlock{}, dispositionCheck{}, "open", Options{})
	g.pull.State, g.issueComments = "closed", comments
	notifier.fail = ""
	*now = now.Add(deferNoticeInterval)
	s.FeedPRs(context.Background(), r, nil, Options{})
	if events := deferNoticeEvents(n); len(events) != 2 || !strings.Contains(events[1].Text, "money/second.go") {
		t.Fatalf("want one notice per line across both attempts, got %+v", events)
	}
}

type watchedMergedNoticeGH struct {
	*mergedDeferNoticeGH
}

func (g watchedMergedNoticeGH) Pull(ctx context.Context, repo string, pr int) (github.Pull, error) {
	p, err := g.mergedDeferNoticeGH.Pull(ctx, repo, pr)
	p.Number = pr
	return p, err
}

func TestDeferNoticeMergedAttemptLeavesTimeForNextWatch(t *testing.T) {
	s, g, n, r, now := mergedDeferNoticeSetup(t)
	s.GH = watchedMergedNoticeGH{g}
	s.Notifier = &mergedNoticeNotifier{ackNotifier: n, hang: "-7-"}
	g.issueComments = []github.IssueComment{deferBlock(501, "r101 defer hk 101")}
	for _, pr := range []int{7, 8} {
		watch := &deferNoticeWatch{Until: now.Add(time.Hour), NextAt: *now}
		if err := fsutil.WriteJSON(s.deferNoticeLedgerFile(r.Name, pr), deferNoticeLedger{Swept: true, Watch: watch}); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), deferNoticeEnqueueReserve+400*time.Millisecond)
	defer cancel()
	s.FeedPRs(ctx, r, nil, Options{})
	if events := deferNoticeEvents(n); len(events) != 1 || !strings.Contains(events[0].ID, "-8-") {
		t.Fatalf("want the second watch to send in the same pass, got %+v", events)
	}
}

type pagedMergedNoticeGH struct {
	*mergedDeferNoticeGH
	since      time.Time
	pagedCalls int
}

func (g *pagedMergedNoticeGH) ClosedPullsSince(_ context.Context, _, _ string, since time.Time) ([]github.Pull, error) {
	g.pagedCalls++
	g.since = since
	return append(append([]github.Pull(nil), g.closed...), g.pull), nil
}

func TestDeferNoticeMergedDiscoversPageTwo(t *testing.T) {
	s, g, n, r, now := mergedDeferNoticeSetup(t)
	g.issueComments = []github.IssueComment{deferBlock(501, "r101 defer hk 101")}
	g.closed = make([]github.Pull, 100)
	for i := range g.closed {
		g.closed[i] = github.Pull{Number: 100 + i, State: "closed", UpdatedAt: now.Format(time.RFC3339)}
	}
	paged := &pagedMergedNoticeGH{mergedDeferNoticeGH: g}
	s.GH = paged
	s.FeedPRs(context.Background(), r, nil, Options{})
	if events := deferNoticeEvents(n); len(events) != 1 || !strings.Contains(events[0].ID, "-7-") {
		t.Fatalf("want the page two PR's notice, got %+v", events)
	}
	if paged.pagedCalls != 1 || !paged.since.Equal(now.Add(-deferNoticeWindow)) {
		t.Fatalf("paged calls=%d since=%v", paged.pagedCalls, paged.since)
	}
}

func TestDeferNoticeMergedWatchBacksOffAfterTimeout(t *testing.T) {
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
	s.FeedPRs(context.Background(), r, nil, Options{})
	if notifier.hungCalls != 1 {
		t.Fatalf("notifier called %d times, want one attempt during backoff", notifier.hungCalls)
	}
}
