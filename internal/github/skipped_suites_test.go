package github

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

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
		otherQueuedSuite   = `{"id":4,"app":{"slug":"netlify"},"status":"queued"}`
		oldGateSuccess     = `{"id":1,"name":"PR gate","status":"completed","conclusion":"success","app":{"slug":"github-actions"},"check_suite":{"id":1}}`
		newGateSuccess     = `{"id":7,"name":"PR gate","status":"completed","conclusion":"success","app":{"slug":"github-actions"},"check_suite":{"id":2}}`
	)
	for _, tt := range []struct {
		name, initial, suites, confirmed string
		required                         []string
		wantGate, wantOther              CI
		wantSuiteReads                   int32
	}{
		{"failed gate appears after completion", skippedGateRun + "," + newerJobRun, oldSuite + "," + finishedSuite, skippedGateRun + "," + newerJobRun + "," + failedGateRun, []string{"PR gate"}, Red, "", 1},
		{"suite first seen during confirmation", skippedGateRun + "," + newerJobRun, oldSuite + "," + finishedSuite, skippedGateRun + "," + newerJobRun + "," + newJob, []string{"PR gate"}, Pending, "", 1},
		{"unlisted suite disappears during confirmation", skippedGateRun + "," + newerJobRun + "," + newJob, oldSuite + "," + finishedSuite, skippedGateRun, []string{"PR gate"}, Pending, "", 1},
		{"completed suite disappears during confirmation", skippedGateRun + "," + newerJobRun, oldSuite + "," + finishedSuite, skippedGateRun, []string{"PR gate"}, Pending, "", 1},
		{"new deciding skip is in the active suite", skippedGateRun + "," + newerJobRun + "," + otherGateSkip + "," + otherJob, oldSuite + "," + activeSuite + "," + otherFinishedSuite, skippedGateRun + "," + newerGateSkip + "," + newerJobRun + "," + otherGateSkip + "," + otherJob, []string{"PR gate", "Other gate"}, Skipped, Skipped, 1},
		{"confirmation falls back to older success", oldGateSuccess + "," + failedGateRun + "," + otherGateSkip + "," + otherJob, finishedSuite + "," + otherFinishedSuite, oldGateSuccess + "," + newerJobRun + "," + otherGateSkip + "," + otherJob, []string{"PR gate", "Other gate"}, Red, Skipped, 0},
		{"confirmation reads an older green run", newGateSuccess + "," + otherGateSkip + "," + otherJob, finishedSuite + "," + otherFinishedSuite, oldGateSuccess + "," + newerJobRun + "," + otherGateSkip + "," + otherJob, []string{"PR gate", "Other gate"}, Pending, Skipped, 1},
		{"confirmation drops a required name", newGateSuccess + "," + otherGateSkip + "," + otherJob, finishedSuite + "," + otherFinishedSuite, newerJobRun + "," + otherGateSkip + "," + otherJob, []string{"PR gate", "Other gate"}, Pending, Skipped, 1},
		{"confirmation finds a newer success", oldGateSuccess + "," + otherGateSkip + "," + otherJob, finishedSuite + "," + otherFinishedSuite, newGateSuccess + "," + newerJobRun + "," + otherGateSkip + "," + otherJob, []string{"PR gate", "Other gate"}, Green, Skipped, 1},
		{"unrelated skip has no newer run", skippedGateRun + "," + newerJobRun + "," + otherGateSkip, oldSuite + "," + finishedSuite + "," + otherQueuedSuite, skippedGateRun + "," + newerJobRun + "," + otherGateSkip, []string{"PR gate", "Other gate"}, Skipped, Skipped, 1},
		{"completed suite lacks the check", skippedGateRun + "," + newerJobRun, oldSuite + "," + finishedSuite, skippedGateRun + "," + newerJobRun, []string{"PR gate"}, Skipped, "", 1},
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
			if err != nil || states["PR gate"] != tt.wantGate || states["Other gate"] != tt.wantOther ||
				suiteReads.Load() != tt.wantSuiteReads || runReads.Load() != 1+tt.wantSuiteReads {
				t.Fatalf("CheckSnapshot = %v, %v with %d suite and %d run reads, want gates %s/%s and %d suite reads",
					states, err, suiteReads.Load(), runReads.Load(), tt.wantGate, tt.wantOther, tt.wantSuiteReads)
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

func TestSkippedCheckIgnoresOldQueuedSuiteWithoutRuns(t *testing.T) {
	for _, tt := range []struct {
		name   string
		age    time.Duration
		hasRun bool
		want   CI
	}{
		{"recent queue", time.Minute, false, Pending},
		{"queue at the grace limit", 20 * time.Minute, false, Pending},
		{"old queue without a run", 21 * time.Minute, false, Skipped},
		{"old queue with a run", 21 * time.Minute, true, Pending},
	} {
		t.Run(tt.name, func(t *testing.T) {
			now := time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)
			c := api(t, func(w http.ResponseWriter, r *http.Request) {
				switch {
				case strings.HasSuffix(r.URL.Path, "/check-runs"):
					runs := skippedGateRun + "," + newerJobRun
					if tt.hasRun {
						runs += `,{"id":4,"name":"Second job","status":"queued","app":{"slug":"github-actions"},"check_suite":{"id":3}}`
					}
					fmt.Fprint(w, `{"check_runs":[`+runs+`]}`)
				case strings.HasSuffix(r.URL.Path, "/statuses"):
					fmt.Fprint(w, `[]`)
				case strings.HasSuffix(r.URL.Path, "/check-suites"):
					fmt.Fprintf(w, `{"check_suites":[%s,%s,{"id":3,"app":{"slug":"github-actions"},"status":"queued","created_at":%q}]}`,
						oldSuite, finishedSuite, now.Add(-tt.age).Format(time.RFC3339))
				default:
					http.NotFound(w, r)
				}
			})
			c.Now = func() time.Time { return now }
			states, err := c.CheckStates(context.Background(), "o/r", testSHA, []string{"PR gate"})
			if err != nil || states["PR gate"] != tt.want {
				t.Fatalf("CheckStates = %v, %v, want %s", states, err, tt.want)
			}
		})
	}
}

func TestSkippedChecksShareFreshOrderedReadWithinPass(t *testing.T) {
	var suiteReads, runReads atomic.Int32
	c := api(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/check-runs"):
			runReads.Add(1)
			fmt.Fprint(w, `{"check_runs":[`+skippedGateRun+","+newerJobRun+`]}`)
		case strings.HasSuffix(r.URL.Path, "/statuses"):
			fmt.Fprint(w, `[]`)
		case strings.HasSuffix(r.URL.Path, "/check-suites"):
			suite := activeSuite
			if suiteReads.Add(1) > 1 {
				suite = finishedSuite
			}
			fmt.Fprint(w, `{"check_suites":[`+oldSuite+","+suite+`]}`)
		default:
			http.NotFound(w, r)
		}
	})
	ctx := NewPass(context.Background())
	if _, err := c.HeadCheckSuites(ctx, "o/r", testSHA); err != nil {
		t.Fatal(err)
	}
	required := []string{"PR gate"}
	states, err := c.CheckStates(ctx, "o/r", testSHA, required)
	if err != nil || states["PR gate"] != Skipped {
		t.Fatalf("CheckStates = %v, %v, want skipped based on the fresh completed suite", states, err)
	}
	states, err = c.CheckStates(FreshEvidence(ctx), "o/r", testSHA, required)
	if err != nil || states["PR gate"] != Skipped {
		t.Fatalf("fresh CheckStates = %v, %v, want skipped", states, err)
	}
	if got, err := c.Check(ctx, "o/r", testSHA, required); err != nil || got != Pending {
		t.Fatalf("Check = %s, %v, want aggregate pending for skipped", got, err)
	}
	if suites, runs := suiteReads.Load(), runReads.Load(); suites != 2 || runs != 4 {
		t.Fatalf("made %d suite and %d run reads, want one ordered pair after the primed suite read and three initial run reads", suites, runs)
	}
}

func TestSkippedCheckConfirmationRejectsOlderDecision(t *testing.T) {
	const (
		greenRun   = `{"id":9,"name":"External","status":"completed","conclusion":"success"}`
		oldRun     = `{"id":8,"name":"External","status":"completed","conclusion":"success"}`
		pendingRun = `{"id":10,"name":"External","status":"queued"}`
	)
	for _, tt := range []struct {
		name, initialRun, confirmedRun string
		initialStatus, confirmedStatus string
	}{
		{"older status", "", "", `"id":9,"state":"success"`, `"id":8,"state":"success"`},
		{"switch to older run", greenRun, oldRun, `"id":9,"state":"success"`, `"id":10,"state":"pending"`},
		{"switch to older status", greenRun, pendingRun, `"id":9,"state":"pending"`, `"id":8,"state":"success"`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var suiteObserved atomic.Bool
			c := api(t, func(w http.ResponseWriter, r *http.Request) {
				confirmed := suiteObserved.Load()
				switch {
				case strings.HasSuffix(r.URL.Path, "/check-runs"):
					runs, external := skippedGateRun+","+newerJobRun, tt.initialRun
					if confirmed {
						external = tt.confirmedRun
					}
					if external != "" {
						runs += "," + external
					}
					fmt.Fprint(w, `{"check_runs":[`+runs+`]}`)
				case strings.HasSuffix(r.URL.Path, "/statuses"):
					status := tt.initialStatus
					if confirmed {
						status = tt.confirmedStatus
					}
					fmt.Fprint(w, `[{"context":"External",`+status+`}]`)
				case strings.HasSuffix(r.URL.Path, "/check-suites"):
					suiteObserved.Store(true)
					fmt.Fprint(w, `{"check_suites":[`+oldSuite+","+finishedSuite+`]}`)
				default:
					http.NotFound(w, r)
				}
			})
			states, err := c.CheckStates(context.Background(), "o/r", testSHA, []string{"PR gate", "External"})
			if err != nil || states["PR gate"] != Skipped || states["External"] != Pending {
				t.Fatalf("CheckStates = %v, %v, want skipped for PR gate and pending for the older External verdict", states, err)
			}
		})
	}
}
