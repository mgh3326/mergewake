package github

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/mgh3326/mergewake/internal/github/webhookstate"
)

const (
	skippedGateRun = `{"id":1,"name":"PR gate","status":"completed","conclusion":"skipped","app":{"slug":"github-actions"},"check_suite":{"id":1}}`
	neutralGateRun = `{"id":1,"name":"PR gate","status":"completed","conclusion":"neutral","app":{"slug":"github-actions"},"check_suite":{"id":1}}`
	planRun        = `{"id":2,"name":"Plan","status":"completed","conclusion":"success","app":{"slug":"github-actions"},"check_suite":{"id":2}}`
	runningShard   = `{"id":3,"name":"Shard","status":"in_progress","app":{"slug":"github-actions"},"check_suite":{"id":2}}`
	failedGateRun  = `{"id":4,"name":"PR gate","status":"completed","conclusion":"failure","app":{"slug":"github-actions"},"check_suite":{"id":2}}`
	otherAppRun    = `{"id":5,"name":"Other","status":"queued","app":{"slug":"netlify"},"check_suite":{"id":3}}`
	sameSuiteRun   = `{"id":6,"name":"Same suite","status":"queued","app":{"slug":"github-actions"},"check_suite":{"id":1}}`
)

func TestSkippedCheckSuites(t *testing.T) {
	for _, tt := range []struct {
		name, runs, required string
		check, state         CI
	}{
		{"newer suite running", skippedGateRun + "," + planRun + "," + runningShard + "," + otherAppRun, "PR gate", Pending, Pending},
		{"no newer suite", skippedGateRun + "," + sameSuiteRun, "PR gate", Pending, Skipped},
		{"newer suite reported failure", skippedGateRun + "," + planRun + "," + failedGateRun, "PR gate", Red, Red},
		{"newer suite completed without the name", skippedGateRun + "," + planRun, "PR gate", Pending, Skipped},
		{"only other app has a newer suite", skippedGateRun + "," + otherAppRun, "PR gate", Pending, Skipped},
		{"no skipped checks", planRun + "," + runningShard, "Plan", Green, Green},
		{"neutral with a newer suite running", neutralGateRun + "," + runningShard, "PR gate", Pending, Pending},
		{"optional skipped check", skippedGateRun + "," + planRun + "," + runningShard, "Plan", Green, Green},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var runs, statuses, other atomic.Int32
			c := api(t, func(w http.ResponseWriter, r *http.Request) {
				switch {
				case strings.HasSuffix(r.URL.Path, "/check-runs"):
					runs.Add(1)
					fmt.Fprint(w, `{"check_runs":[`+tt.runs+`]}`)
				case strings.HasSuffix(r.URL.Path, "/statuses"):
					statuses.Add(1)
					fmt.Fprint(w, `[]`)
				default:
					other.Add(1)
					http.NotFound(w, r)
				}
			})
			ctx := FreshEvidence(NewPass(context.Background()))
			required := []string{tt.required}
			if got, err := c.Check(ctx, "o/r", testSHA, required); got != tt.check || err != nil {
				t.Errorf("Check = %s, %v, want %s", got, err, tt.check)
			}
			states, err := c.CheckStates(ctx, "o/r", testSHA, required)
			if got := states[tt.required]; got != tt.state || err != nil {
				t.Errorf("CheckStates = %v, %v, want %s %q", states, err, tt.required, tt.state)
			}
			if r, s, o := runs.Load(), statuses.Load(), other.Load(); r != 2 || s != 2 || o != 0 {
				t.Errorf("requests = %d check-run, %d status, %d other, want one check-run and one status request per call", r, s, o)
			}
		})
	}
}

func TestStoredChecksUseSameReadSkippedSuiteRule(t *testing.T) {
	c := api(t, func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("unexpected API request for stored head: %s", r.URL.Path)
		http.NotFound(w, r)
	})
	store := webhookstate.Open(t.TempDir())
	deliverPR(t, store, "d1", testSHA, "2026-11-06T00:01:00Z")
	store.SeedChecks("o/r", testSHA, []webhookstate.Run{
		{ID: 1, Name: "PR gate", Status: "completed", Conclusion: "skipped", App: "github-actions", SuiteID: 1},
		{ID: 2, Name: "Plan", Status: "completed", Conclusion: "success", App: "github-actions", SuiteID: 2},
		{ID: 3, Name: "Shard", Status: "in_progress", App: "github-actions", SuiteID: 2},
	}, nil)
	c.Webhook = store
	c.serveWebhookState = true
	ctx := context.Background()
	states, _, err := c.CheckSnapshot(ctx, "o/r", testSHA, []string{"PR gate"})
	if err != nil || states["PR gate"] != Pending {
		t.Fatalf("CheckSnapshot = %v, %v, want PR gate pending", states, err)
	}
	evidence, err := c.CheckEvidence(ctx, "o/r", testSHA, []string{"Plan"})
	if err != nil || len(evidence) != 1 || evidence[0].State != Green {
		t.Fatalf("CheckEvidence = %v, %v, want Plan green", evidence, err)
	}
}
