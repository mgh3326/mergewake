package pipeline

import (
	"context"
	"testing"
	"time"

	"github.com/mgh3326/mergewake/internal/config"
	"github.com/mgh3326/mergewake/internal/github"
)

type rateLimitedReviewGH struct {
	*fakeGH
	clock *clock
	posts int
}

func (g *rateLimitedReviewGH) PostReview(ctx context.Context, repo string, n int, sha string, findings []github.Finding, meta github.PassReceipt) error {
	g.posts++
	if g.posts == 2 || g.posts == 3 || g.posts == 4 {
		return &github.RateLimitedError{Until: g.clock.t.Add(time.Minute), Secondary: true}
	}
	return g.fakeGH.PostReview(ctx, repo, n, sha, findings, meta)
}

func TestReviewPostRateLimitDoesNotCountOrLoseCollectedResults(t *testing.T) {
	runner := &panewireRunner{findings: `{"findings":[]}`, family: "openai", byLabel: map[string]string{"p2t": stateRiskFinding}}
	s, g, r := panewireSetup(t, runner)
	g.blocking = true
	g.diffs = map[string]string{shaA: workflowDiff()}
	c := &clock{t: time.Date(2026, 11, 30, 6, 0, 0, 0, time.UTC)}
	s.Now = c.now
	s.Config.Daemon.PR.ReviewRetry = config.ReviewRetry{Initial: "1m", Maximum: "2m", Failures: 1}
	limited := &rateLimitedReviewGH{fakeGH: g, clock: c}
	s.GH = limited
	for i := 0; i < 3; i++ {
		if err := s.RetryReview(context.Background(), r, g.pull, Options{}); err == nil {
			t.Fatalf("rate-limited attempt %d returned nil", i+1)
		}
		state := retryStateOf(t, s, r)
		if state.Failures != 0 || !state.Next.Equal(c.t.Add(time.Minute)) {
			t.Fatalf("attempt %d state=%+v", i+1, state)
		}
		if err := s.RetryReview(context.Background(), r, g.pull, Options{}); err == nil {
			t.Fatal("poll during rate-limit wait returned nil")
		}
		c.t = state.Next
	}
	if len(runner.spawns) != 2 {
		t.Fatalf("rate-limit retries spawned reviewers again: %d spawns", len(runner.spawns))
	}
	if rows := auditRows(t, s, r, "review-post-rate-limited"); len(rows) != 3 {
		t.Fatalf("rate-limit audit rows=%v", rows)
	}
	if rows := auditRows(t, s, r, "review-failed"); len(rows) != 0 {
		t.Fatalf("review-failed rows=%v", rows)
	}
	if n := s.Notifier.(*fakeNotifier); n.count != 0 {
		t.Fatalf("review failure notices=%v", n.events)
	}
	if err := s.RetryReview(context.Background(), r, g.pull, Options{}); err != nil {
		t.Fatalf("recovered retry: %v", err)
	}
	if g.postCount != 2 || len(runner.spawns) != 2 {
		t.Fatalf("posted=%d spawns=%d, want 2 and no respawn", g.postCount, len(runner.spawns))
	}
}
