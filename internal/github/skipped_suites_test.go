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

func TestSkippedCheckDiscoversNewSuiteDuringConfirmation(t *testing.T) {
	for _, tt := range []struct {
		name                      string
		suiteVisible, laggingRuns bool
	}{
		{name: "suite visible on retry", suiteVisible: true},
		{name: "suite still missing"},
		{name: "suite still missing with lagging runs", laggingRuns: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			const newJob = `{"id":3,"name":"Other job","status":"in_progress","app":{"slug":"github-actions"},"check_suite":{"id":3}}`
			const newSuite = `{"id":3,"app":{"slug":"github-actions"},"status":"in_progress"}`
			var suiteReads atomic.Int32
			c := api(t, func(w http.ResponseWriter, r *http.Request) {
				switch {
				case strings.HasSuffix(r.URL.Path, "/check-runs"):
					runs := skippedGateRun + "," + newerJobRun
					if suiteReadCount := suiteReads.Load(); suiteReadCount == 1 || (suiteReadCount > 1 && !tt.laggingRuns) {
						runs += "," + newJob
					}
					fmt.Fprint(w, `{"check_runs":[`+runs+`]}`)
				case strings.HasSuffix(r.URL.Path, "/statuses"):
					fmt.Fprint(w, `[]`)
				case strings.HasSuffix(r.URL.Path, "/check-suites"):
					suites := oldSuite + "," + finishedSuite
					if suiteReads.Add(1) > 1 && tt.suiteVisible {
						suites += "," + newSuite
					}
					fmt.Fprint(w, `{"check_suites":[`+suites+`]}`)
				default:
					http.NotFound(w, r)
				}
			})
			states, _, err := c.CheckSnapshot(FreshEvidence(context.Background()), "o/r", testSHA, []string{"PR gate"})
			if err != nil || states["PR gate"] != Pending || suiteReads.Load() != 2 {
				t.Fatalf("CheckSnapshot = %v, %v with %d suite reads, want pending with two suite reads", states, err, suiteReads.Load())
			}
		})
	}
}

func TestSkippedCheckConfirmsRetainedCandidateAfterSuiteRetry(t *testing.T) {
	const newJob = `{"id":3,"name":"Other job","status":"in_progress","app":{"slug":"github-actions"},"check_suite":{"id":3}}`
	const newSuite = `{"id":3,"app":{"slug":"github-actions"},"status":"completed","conclusion":"failure"}`
	const newGateFailure = `{"id":4,"name":"PR gate","status":"completed","conclusion":"failure","app":{"slug":"github-actions"},"check_suite":{"id":3}}`
	var suiteReads atomic.Int32
	c := api(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/check-runs"):
			runs := skippedGateRun
			switch suiteReads.Load() {
			case 0:
				runs += "," + newerJobRun + "," + newJob
			case 1:
				// The confirmation response has fallen behind the first read.
			default:
				runs += "," + newGateFailure
			}
			fmt.Fprint(w, `{"check_runs":[`+runs+`]}`)
		case strings.HasSuffix(r.URL.Path, "/statuses"):
			fmt.Fprint(w, `[]`)
		case strings.HasSuffix(r.URL.Path, "/check-suites"):
			suites := oldSuite + "," + finishedSuite
			if suiteReads.Add(1) > 1 {
				suites += "," + newSuite
			}
			fmt.Fprint(w, `{"check_suites":[`+suites+`]}`)
		default:
			http.NotFound(w, r)
		}
	})
	states, _, err := c.CheckSnapshot(FreshEvidence(context.Background()), "o/r", testSHA, []string{"PR gate"})
	if err != nil || states["PR gate"] != Red || suiteReads.Load() != 2 {
		t.Fatalf("CheckSnapshot = %v, %v with %d suite reads, want red with two suite reads", states, err, suiteReads.Load())
	}
}
