package pipeline

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mgh3326/mergewake/internal/github"
)

type skippedSuiteGitHub struct {
	*fakeGH
	checks *github.Client
}

func (g *skippedSuiteGitHub) CheckSnapshot(ctx context.Context, repo, sha string, required []string) (map[string]github.CI, map[string]time.Time, error) {
	return g.checks.CheckSnapshot(ctx, repo, sha, required)
}

func TestMergePinnedRechecksSkippedCheckSuitesUnderLock(t *testing.T) {
	var queued atomic.Bool
	var suiteReads atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/check-runs"):
			fmt.Fprint(w, `{"check_runs":[
				{"id":1,"name":"CI","status":"completed","conclusion":"skipped","app":{"slug":"github-actions"},"check_suite":{"id":1}},
				{"id":2,"name":"Plan","status":"completed","conclusion":"success","app":{"slug":"github-actions"},"check_suite":{"id":2}}
			]}`)
		case strings.HasSuffix(r.URL.Path, "/statuses"):
			fmt.Fprint(w, `[]`)
		case strings.HasSuffix(r.URL.Path, "/check-suites"):
			suiteReads.Add(1)
			suites := `{"id":1,"app":{"slug":"github-actions"},"status":"completed"},
				{"id":2,"app":{"slug":"github-actions"},"status":"completed"}`
			if queued.Load() {
				suites += `,{"id":3,"app":{"slug":"github-actions"},"status":"queued","created_at":"2026-12-03T11:00:00Z"}`
			}
			fmt.Fprint(w, `{"check_suites":[`+suites+`]}`)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)
	client := github.New("placeholder")
	client.BaseURL, client.HTTP = server.URL, server.Client()
	client.Now = func() time.Time { return time.Date(2026, 12, 3, 11, 1, 0, 0, time.UTC) }

	s, g, _, r := notifySetup(t)
	g.enabled = true
	s.GH = &skippedSuiteGitHub{fakeGH: g, checks: client}
	ctx := github.FreshEvidence(github.NewPass(context.Background()))
	p, err := s.Policy(ctx, r, shaB)
	if err != nil {
		t.Fatal(err)
	}
	before, err := s.mergeGate(ctx, r, g.pull, p, shaB)
	if err != nil || before.State != "ready" || suiteReads.Load() != 1 {
		t.Fatalf("before lock: gate = %s, %v with %d suite reads, want ready with one suite read", before.State, err, suiteReads.Load())
	}
	// A suite is queued between the first verdict and the under-lock gate.
	// Its jobs are not visible yet, so the check-run response is identical.
	queued.Store(true)
	err = s.mergePinned(ctx, r, g.pull)
	if err == nil || err.Error() != "gate changed during decision" || g.mergeCount != 0 || suiteReads.Load() != 2 {
		t.Fatalf("under lock: error = %v, merges = %d, suite reads = %d, want gate hold, zero merges and two suite reads",
			err, g.mergeCount, suiteReads.Load())
	}
}
