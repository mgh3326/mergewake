package github

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/mgh3326/mergewake/internal/github/webhookstate"
)

const (
	skippedGateRun = `{"id":1,"name":"PR gate","status":"completed","conclusion":"skipped","app":{"slug":"github-actions"},"check_suite":{"id":1}}`
	newerJobRun    = `{"id":2,"name":"Plan","status":"completed","conclusion":"success","app":{"slug":"github-actions"},"check_suite":{"id":2}}`
	failedGateRun  = `{"id":3,"name":"PR gate","status":"completed","conclusion":"failure","app":{"slug":"github-actions"},"check_suite":{"id":2}}`
	otherAppRun    = `{"id":4,"name":"Other","status":"queued","app":{"slug":"netlify"},"check_suite":{"id":3}}`
	oldSuite       = `{"id":1,"app":{"slug":"github-actions"},"status":"completed","conclusion":"skipped"}`
	activeSuite    = `{"id":2,"app":{"slug":"github-actions"},"status":"in_progress","conclusion":null}`
	finishedSuite  = `{"id":2,"app":{"slug":"github-actions"},"status":"completed","conclusion":"failure"}`
	otherSuite     = `{"id":3,"app":{"slug":"netlify"},"status":"queued","conclusion":null}`
)

func TestSkippedCheckSuites(t *testing.T) {
	for _, tt := range []struct {
		name, runs, suites    string
		check, state          CI
		readSuites, wantError bool
	}{
		{"newer suite running", skippedGateRun + "," + newerJobRun, oldSuite + "," + activeSuite + "," + otherSuite, Pending, Pending, true, false},
		{"no newer suite", skippedGateRun, oldSuite, Pending, Skipped, false, false},
		{"newer suite reported failure", skippedGateRun + "," + newerJobRun + "," + failedGateRun, oldSuite + "," + finishedSuite, Red, Red, false, false},
		{"newer suite completed without the name", skippedGateRun + "," + newerJobRun, oldSuite + "," + finishedSuite + "," + otherSuite, Pending, Skipped, true, false},
		{"suites read error", skippedGateRun + "," + newerJobRun, "", Pending, "", true, true},
		{"only other app has a newer suite", skippedGateRun + "," + otherAppRun, oldSuite + "," + otherSuite, Pending, Skipped, false, false},
		{"no skipped checks", failedGateRun + "," + newerJobRun, finishedSuite, Red, Red, false, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var suiteReads atomic.Int32
			c := api(t, func(w http.ResponseWriter, r *http.Request) {
				switch {
				case strings.HasSuffix(r.URL.Path, "/check-runs"):
					fmt.Fprint(w, `{"check_runs":[`+tt.runs+`]}`)
				case strings.HasSuffix(r.URL.Path, "/statuses"):
					fmt.Fprint(w, `[]`)
				case strings.HasSuffix(r.URL.Path, "/check-suites"):
					suiteReads.Add(1)
					if tt.wantError {
						http.Error(w, "unavailable", http.StatusInternalServerError)
						return
					}
					fmt.Fprint(w, `{"check_suites":[`+tt.suites+`]}`)
				default:
					http.NotFound(w, r)
				}
			})
			ctx := context.Background()
			required := []string{"PR gate"}
			var wantReads int32
			if tt.readSuites {
				wantReads = 1
			}
			check, err := c.Check(ctx, "o/r", testSHA, required)
			if check != tt.check || !suiteReadErrorMatches(err, tt.wantError) {
				t.Errorf("Check = %s, %v, want %s (suite error: %v)", check, err, tt.check, tt.wantError)
			}
			if got := suiteReads.Swap(0); got != wantReads {
				t.Errorf("Check made %d suite requests, want %d", got, wantReads)
			}
			states, err := c.CheckStates(ctx, "o/r", testSHA, required)
			if states["PR gate"] != tt.state || !suiteReadErrorMatches(err, tt.wantError) {
				t.Errorf("CheckStates = %v, %v, want PR gate %q (suite error: %v)", states, err, tt.state, tt.wantError)
			}
			if got := suiteReads.Load(); got != wantReads {
				t.Errorf("CheckStates made %d suite requests, want %d", got, wantReads)
			}
		})
	}
}

func suiteReadErrorMatches(err error, want bool) bool {
	if want {
		return err != nil && strings.Contains(err.Error(), "HTTP 500")
	}
	return err == nil
}

func TestStoredChecksDeclineSkippedCheckNeedingSuites(t *testing.T) {
	var suiteReads atomic.Int32
	c := api(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/check-runs"):
			fmt.Fprint(w, `{"check_runs":[`+skippedGateRun+","+newerJobRun+`]}`)
		case strings.HasSuffix(r.URL.Path, "/statuses"):
			fmt.Fprint(w, `[]`)
		case strings.HasSuffix(r.URL.Path, "/check-suites"):
			suiteReads.Add(1)
			fmt.Fprint(w, `{"check_suites":[`+oldSuite+","+activeSuite+`]}`)
		default:
			http.NotFound(w, r)
		}
	})
	logs := &logCapture{}
	store := webhookstate.Open(t.TempDir())
	store.Log = slog.New(slog.NewJSONHandler(logs, nil))
	deliverPR(t, store, "d1", testSHA, "2026-11-06T00:01:00Z")
	store.SeedChecks("o/r", testSHA, []webhookstate.Run{
		{ID: 1, Name: "PR gate", Status: "completed", Conclusion: "skipped", App: "github-actions", SuiteID: 1},
		{ID: 2, Name: "Plan", Status: "completed", Conclusion: "success", App: "github-actions", SuiteID: 2},
	}, nil)
	if _, ok, usable := store.Head("o/r", testSHA); !ok || !usable {
		t.Fatal("fixture did not seed a usable head")
	}
	c.Webhook = store
	c.serveWebhookState = true
	states, err := c.CheckStates(context.Background(), "o/r", testSHA, []string{"PR gate"})
	if err != nil || states["PR gate"] != Pending || suiteReads.Load() != 1 {
		t.Fatalf("CheckStates = %v, %v with %d suite reads, want pending with one suite read", states, err, suiteReads.Load())
	}
	if diffs := logs.mismatches(); len(diffs) != 0 {
		t.Fatalf("suite resolution introduced shadow mismatches: %v", diffs)
	}
}

func TestSkippedCheckSuiteCompletesBetweenReads(t *testing.T) {
	for _, aggregate := range []bool{false, true} {
		t.Run(fmt.Sprintf("aggregate=%v", aggregate), func(t *testing.T) {
			var suiteObserved atomic.Bool
			c := api(t, func(w http.ResponseWriter, r *http.Request) {
				switch {
				case strings.HasSuffix(r.URL.Path, "/check-runs"):
					runs := skippedGateRun + "," + newerJobRun
					if suiteObserved.Load() {
						runs += "," + failedGateRun
					}
					fmt.Fprint(w, `{"check_runs":[`+runs+`]}`)
				case strings.HasSuffix(r.URL.Path, "/statuses"):
					fmt.Fprint(w, `[]`)
				case strings.HasSuffix(r.URL.Path, "/check-suites"):
					suiteObserved.Store(true)
					fmt.Fprint(w, `{"check_suites":[`+oldSuite+","+finishedSuite+`]}`)
				default:
					http.NotFound(w, r)
				}
			})
			ctx := FreshEvidence(context.Background())
			required := []string{"PR gate"}
			var got CI
			var err error
			if aggregate {
				got, err = c.Check(ctx, "o/r", testSHA, required)
			} else {
				var states map[string]CI
				states, err = c.CheckStates(ctx, "o/r", testSHA, required)
				got = states["PR gate"]
			}
			if got != Red || err != nil {
				t.Fatalf("got %s, %v, want red from the gate run reported as the suite completed", got, err)
			}
		})
	}
}

func TestSkippedCheckOrderedSuiteEvidence(t *testing.T) {
	const (
		newJob             = `{"id":3,"name":"Other job","status":"in_progress","app":{"slug":"github-actions"},"check_suite":{"id":3}}`
		newerGateSkip      = `{"id":4,"name":"PR gate","status":"completed","conclusion":"skipped","app":{"slug":"github-actions"},"check_suite":{"id":2}}`
		otherGateSkip      = `{"id":5,"name":"Other gate","status":"completed","conclusion":"skipped","app":{"slug":"netlify"},"check_suite":{"id":3}}`
		otherJob           = `{"id":6,"name":"Other job","status":"completed","conclusion":"success","app":{"slug":"netlify"},"check_suite":{"id":4}}`
		otherFinishedSuite = `{"id":4,"app":{"slug":"netlify"},"status":"completed"}`
	)
	for _, tt := range []struct {
		name, initial, suites, confirmed string
		required                         []string
		want                             CI
	}{
		{"failed gate appears after completion", skippedGateRun + "," + newerJobRun, oldSuite + "," + finishedSuite, skippedGateRun + "," + newerJobRun + "," + failedGateRun, []string{"PR gate"}, Red},
		{"suite first seen during confirmation", skippedGateRun + "," + newerJobRun, oldSuite + "," + finishedSuite, skippedGateRun + "," + newerJobRun + "," + newJob, []string{"PR gate"}, Pending},
		{"unlisted suite disappears during confirmation", skippedGateRun + "," + newerJobRun + "," + newJob, oldSuite + "," + finishedSuite, skippedGateRun, []string{"PR gate"}, Pending},
		{"completed suite disappears during confirmation", skippedGateRun + "," + newerJobRun, oldSuite + "," + finishedSuite, skippedGateRun, []string{"PR gate"}, Pending},
		{"new deciding skip is in the active suite", skippedGateRun + "," + newerJobRun + "," + otherGateSkip + "," + otherJob, oldSuite + "," + activeSuite + "," + otherFinishedSuite, skippedGateRun + "," + newerGateSkip + "," + newerJobRun + "," + otherGateSkip + "," + otherJob, []string{"PR gate", "Other gate"}, Skipped},
		{"confirmation loses an observed failure", skippedGateRun + "," + failedGateRun + "," + otherGateSkip + "," + otherJob, oldSuite + "," + finishedSuite + "," + otherFinishedSuite, skippedGateRun + "," + newerJobRun + "," + otherGateSkip + "," + otherJob, []string{"PR gate", "Other gate"}, Pending},
		{"completed suite lacks the check", skippedGateRun + "," + newerJobRun, oldSuite + "," + finishedSuite, skippedGateRun + "," + newerJobRun, []string{"PR gate"}, Skipped},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var suiteReads, runReads atomic.Int32
			c := api(t, func(w http.ResponseWriter, r *http.Request) {
				switch {
				case strings.HasSuffix(r.URL.Path, "/check-runs"):
					runReads.Add(1)
					runs := tt.initial
					if suiteReads.Load() != 0 {
						runs = tt.confirmed
					}
					fmt.Fprint(w, `{"check_runs":[`+runs+`]}`)
				case strings.HasSuffix(r.URL.Path, "/statuses"):
					fmt.Fprint(w, `[]`)
				case strings.HasSuffix(r.URL.Path, "/check-suites"):
					suiteReads.Add(1)
					fmt.Fprint(w, `{"check_suites":[`+tt.suites+`]}`)
				default:
					http.NotFound(w, r)
				}
			})
			states, _, err := c.CheckSnapshot(FreshEvidence(context.Background()), "o/r", testSHA, tt.required)
			if err != nil || states["PR gate"] != tt.want || suiteReads.Load() != 1 || runReads.Load() != 2 {
				t.Fatalf("CheckSnapshot = %v, %v with %d suite and %d run reads, want %s with one suite and two run reads", states, err, suiteReads.Load(), runReads.Load(), tt.want)
			}
		})
	}
}

func TestOptionalSkippedCheckDoesNotReadSuites(t *testing.T) {
	var requests atomic.Int32
	c := api(t, func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		switch {
		case strings.HasSuffix(r.URL.Path, "/check-runs"):
			fmt.Fprint(w, `{"check_runs":[`+skippedGateRun+","+newerJobRun+`]}`)
		case strings.HasSuffix(r.URL.Path, "/statuses"):
			fmt.Fprint(w, `[]`)
		case strings.HasSuffix(r.URL.Path, "/check-suites"):
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
		default:
			http.NotFound(w, r)
		}
	})
	ctx := context.Background()
	if got, err := c.Check(ctx, "o/r", testSHA, []string{"Plan"}); err != nil || got != Green {
		t.Fatalf("Check = %s, %v, want green", got, err)
	}
	if states, _, err := c.CheckSnapshot(ctx, "o/r", testSHA, []string{"Plan"}); err != nil || states["Plan"] != Green {
		t.Fatalf("API CheckSnapshot = %v, %v, want green", states, err)
	}
	store := webhookstate.Open(t.TempDir())
	deliverPR(t, store, "optional", testSHA, "2026-11-06T00:01:00Z")
	store.SeedChecks("o/r", testSHA, []webhookstate.Run{
		{ID: 1, Name: "PR gate", Status: "completed", Conclusion: "skipped", App: "github-actions", SuiteID: 1},
		{ID: 2, Name: "Plan", Status: "completed", Conclusion: "success", App: "github-actions", SuiteID: 2},
	}, nil)
	c.Webhook = store
	c.serveWebhookState = true
	requests.Store(0)
	states, _, err := c.CheckSnapshot(ctx, "o/r", testSHA, []string{"Plan"})
	if err != nil || states["Plan"] != Green || requests.Load() != 0 {
		t.Fatalf("CheckSnapshot = %v, %v with %d requests, want green from stored state", states, err, requests.Load())
	}
}

func TestSkippedCheckDoesNotLoseConfirmedFailure(t *testing.T) {
	const otherSkip = `{"id":5,"name":"Other gate","status":"completed","conclusion":"skipped","app":{"slug":"github-actions"},"check_suite":{"id":1}}`
	const newJob = `{"id":6,"name":"Other job","status":"in_progress","app":{"slug":"github-actions"},"check_suite":{"id":3}}`
	const finishedNewSuite = `{"id":3,"app":{"slug":"github-actions"},"status":"completed","conclusion":"success"}`
	var suiteReads atomic.Int32
	c := api(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/check-runs"):
			runs := skippedGateRun + "," + otherSkip + "," + newerJobRun + "," + newJob
			if suiteReads.Load() == 1 {
				runs += "," + failedGateRun
			}
			fmt.Fprint(w, `{"check_runs":[`+runs+`]}`)
		case strings.HasSuffix(r.URL.Path, "/statuses"):
			fmt.Fprint(w, `[]`)
		case strings.HasSuffix(r.URL.Path, "/check-suites"):
			suites := oldSuite + "," + finishedSuite
			if suiteReads.Add(1) > 1 {
				suites += "," + finishedNewSuite
			}
			fmt.Fprint(w, `{"check_suites":[`+suites+`]}`)
		default:
			http.NotFound(w, r)
		}
	})
	states, _, err := c.CheckSnapshot(FreshEvidence(context.Background()), "o/r", testSHA, []string{"PR gate", "Other gate"})
	if err != nil || states["PR gate"] != Red || states["Other gate"] != Pending || suiteReads.Load() != 1 {
		t.Fatalf("CheckSnapshot = %v, %v with %d suite reads, want PR gate red and Other gate pending after one suite read", states, err, suiteReads.Load())
	}
}
