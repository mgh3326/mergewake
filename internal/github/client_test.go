package github

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"
)

var testSHA = strings.Repeat("a", 40)

func api(t *testing.T, h http.HandlerFunc) *Client {
	t.Helper()
	server := httptest.NewServer(h)
	t.Cleanup(server.Close)
	c := New("placeholder")
	c.BaseURL = server.URL
	c.UploadURL = server.URL
	c.HTTP = server.Client()
	return c
}
func reply(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}
func TestCheckEvidence(t *testing.T) {
	for _, tt := range []struct {
		name, runs, statuses string
		want                 CI
		fail                 bool
	}{
		{"success", `[{"id":1,"name":"CI","status":"completed","conclusion":"success"}]`, `[]`, Green, false},
		{"failure", `[{"id":1,"name":"CI","status":"completed","conclusion":"failure"}]`, `[]`, Red, false},
		{"missing", `[]`, `[]`, Pending, false},
		{"cancelled", `[{"id":1,"name":"CI","status":"completed","conclusion":"cancelled"}]`, `[]`, Pending, false},
		{"skipped", `[{"id":1,"name":"CI","status":"completed","conclusion":"skipped"}]`, `[]`, Pending, false},
		{"pending", `[{"id":1,"name":"CI","status":"in_progress"}]`, `[]`, Pending, false},
		{"skipped sibling after success", `[{"id":1,"name":"CI","status":"completed","conclusion":"success"},{"id":2,"name":"CI","status":"completed","conclusion":"skipped"}]`, `[]`, Green, false},
		{"skipped sibling before success", `[{"id":2,"name":"CI","status":"completed","conclusion":"skipped"},{"id":1,"name":"CI","status":"completed","conclusion":"success"}]`, `[]`, Green, false},
		{"skipped sibling of a failure", `[{"id":1,"name":"CI","status":"completed","conclusion":"failure"},{"id":2,"name":"CI","status":"completed","conclusion":"skipped"}]`, `[]`, Red, false},
		{"neutral sibling of a pending run", `[{"id":1,"name":"CI","status":"in_progress"},{"id":2,"name":"CI","status":"completed","conclusion":"neutral"}]`, `[]`, Pending, false},
		{"latest status", `[]`, `[{"id":2,"context":"CI","state":"success"},{"id":1,"context":"CI","state":"failure"}]`, Green, false},
		{"ambiguous", `[{"id":1,"name":"CI","status":"completed","conclusion":"success"}]`, `[{"id":2,"context":"CI","state":"failure"}]`, Pending, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c := api(t, func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Authorization") != "Bearer placeholder" {
					t.Error("missing auth")
				}
				if strings.HasSuffix(r.URL.Path, "/check-runs") {
					fmt.Fprint(w, `{"check_runs":`+tt.runs+`}`)
				} else if strings.HasSuffix(r.URL.Path, "/statuses") {
					fmt.Fprint(w, tt.statuses)
				} else {
					http.NotFound(w, r)
				}
			})
			got, e := c.Check(context.Background(), "example/project", testSHA, []string{"CI"})
			if (e != nil) != tt.fail || got != tt.want {
				t.Fatalf("%s %v", got, e)
			}
		})
	}
}

func TestFoldChecksRecordsUnfinishedRuns(t *testing.T) {
	for _, tt := range []struct {
		name string
		run  string
		want bool
	}{
		{"in progress without app slug", `{"id":1,"name":"optional","status":"in_progress"}`, true},
		{"queued", `{"id":2,"name":"other","status":"queued","app":{"slug":"ci"}}`, true},
		{"completed only", `{"id":3,"name":"lint","status":"completed","conclusion":"success"}`, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var run checkRun
			if err := json.Unmarshal([]byte(tt.run), &run); err != nil {
				t.Fatal(err)
			}
			ev, err := foldChecks([]checkRun{run}, nil, true)
			if err != nil || ev.unfinishedRun != tt.want {
				t.Fatalf("unfinishedRun=%v, err=%v; want %v", ev.unfinishedRun, err, tt.want)
			}
		})
	}
}

func TestCheckRunSnapshotWritesRequiredChecksWithFreshEvidence(t *testing.T) {
	writer := &queuedWriter{}
	c := api(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/check-runs"):
			fmt.Fprint(w, `{"check_runs":[{"id":1,"name":"optional","status":"in_progress"},{"id":2,"name":"lint","status":"completed","conclusion":"success"}]}`)
		case strings.HasSuffix(r.URL.Path, "/statuses"):
			fmt.Fprint(w, `[]`)
		default:
			http.NotFound(w, r)
		}
	})
	c.Changes = writer
	c.changeHeads.Store("o/r\x007", testSHA)
	ctx := FreshEvidence(context.Background())
	var states map[string]CI
	var unfinished bool
	var err error
	if snapshotter, ok := any(c).(interface {
		CheckRunSnapshot(context.Context, string, string, []string) (map[string]CI, map[string]time.Time, bool, error)
	}); ok {
		states, _, unfinished, err = snapshotter.CheckRunSnapshot(ctx, "o/r", testSHA, []string{"test", "lint"})
	} else {
		states, _, err = c.CheckSnapshot(ctx, "o/r", testSHA, []string{"test", "lint"})
		if err == nil {
			if runs, ok := any(c).(interface {
				HeadRunsUnfinished(context.Context, string, string) (bool, error)
			}); ok {
				unfinished, err = runs.HeadRunsUnfinished(ctx, "o/r", testSHA)
			}
		}
	}
	if err != nil || states["test"] != Absent || states["lint"] != Green || !unfinished {
		t.Fatalf("snapshot states=%v unfinished=%v err=%v", states, unfinished, err)
	}
	if len(writer.sections) == 0 {
		t.Fatal("no checks section queued")
	}
	checks := writer.sections[len(writer.sections)-1].Value.(map[string]any)["checks"].([]map[string]any)
	if len(checks) != 2 || checks[0]["name"] != "lint" || checks[0]["required"] != true || checks[1]["name"] != "optional" || checks[1]["required"] != false {
		t.Fatalf("last checks section=%v", checks)
	}
}

func TestMergeUsesSHAAndSquash(t *testing.T) {
	c := api(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "PUT" {
			t.Fatal(r.Method)
		}
		var body map[string]any
		if e := json.NewDecoder(r.Body).Decode(&body); e != nil {
			t.Fatal(e)
		}
		if body["sha"] != testSHA || body["merge_method"] != "squash" {
			t.Fatal(body)
		}
		reply(w, map[string]bool{"merged": true})
	})
	if e := c.Merge(context.Background(), "example/project", 7, testSHA); e != nil {
		t.Fatal(e)
	}
}

// A 5xx or a lost answer leaves the merge outcome unknown; a 4xx is a refusal
// GitHub made without merging, and a 200 that says not merged is one too.
func TestMergeOutcomeClassification(t *testing.T) {
	for _, tt := range []struct {
		name    string
		status  int
		body    string
		abort   bool
		unknown bool
	}{
		{"server error", http.StatusInternalServerError, `{"message":"boom"}`, false, true},
		{"bad gateway", http.StatusBadGateway, `{"message":"boom"}`, false, true},
		{"lost connection", 0, "", true, true},
		{"not mergeable", http.StatusMethodNotAllowed, `{"message":"not mergeable"}`, false, false},
		{"head moved", http.StatusConflict, `{"message":"head moved"}`, false, false},
		{"unprocessable", http.StatusUnprocessableEntity, `{"message":"invalid"}`, false, false},
		{"not merged", http.StatusOK, `{"merged":false}`, false, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c := api(t, func(w http.ResponseWriter, r *http.Request) {
				if tt.abort {
					panic(http.ErrAbortHandler)
				}
				w.WriteHeader(tt.status)
				fmt.Fprint(w, tt.body)
			})
			e := c.Merge(context.Background(), "example/project", 7, testSHA)
			if e == nil {
				t.Fatal("merge reported success")
			}
			if IsUnknownOutcome(e) != tt.unknown {
				t.Fatalf("unknown=%v want %v: %v", IsUnknownOutcome(e), tt.unknown, e)
			}
		})
	}
}
func TestReviewResolutionFailsClosed(t *testing.T) {
	for _, tt := range []struct {
		name, body string
		want       int
		fail       bool
	}{
		{"resolved", `{"data":{"repository":{"pullRequest":{"reviewThreads":{"nodes":[{"isResolved":true}],"pageInfo":{"hasNextPage":false}}}}}}`, 0, false},
		{"unresolved", `{"data":{"repository":{"pullRequest":{"reviewThreads":{"nodes":[{"isResolved":false}],"pageInfo":{"hasNextPage":false}}}}}}`, 1, false},
		{"api errors", `{"errors":[{"message":"unavailable"}]}`, 0, true},
		{"missing repository", `{"data":{"repository":null}}`, 0, true},
		{"missing pr", `{"data":{"repository":{"pullRequest":null}}}`, 0, true},
		{"missing fields", `{}`, 0, true},
		{"missing state", `{"data":{"repository":{"pullRequest":{"reviewThreads":{"nodes":[{}],"pageInfo":{"hasNextPage":false}}}}}}`, 0, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c := api(t, func(w http.ResponseWriter, r *http.Request) {
				if strings.HasSuffix(r.URL.Path, "/reviews") {
					fmt.Fprint(w, `[]`)
				} else {
					fmt.Fprint(w, tt.body)
				}
			})
			got, e := c.Unresolved(context.Background(), "example/project", 7)
			if (e != nil) != tt.fail || got != tt.want {
				t.Fatalf("%d %v", got, e)
			}
		})
	}
}
func TestReviewPaginationAndChangesRequested(t *testing.T) {
	pages := 0
	c := api(t, func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/reviews") {
			fmt.Fprint(w, `[{"id":1,"state":"CHANGES_REQUESTED","user":{"login":"reviewer"}},{"id":2,"state":"COMMENTED","user":{"login":"reviewer"}}]`)
			return
		}
		pages++
		var request struct {
			Variables map[string]any `json:"variables"`
		}
		if e := json.NewDecoder(r.Body).Decode(&request); e != nil {
			t.Fatal(e)
		}
		if pages == 1 {
			if request.Variables["cursor"] != nil {
				t.Fatal(request)
			}
			fmt.Fprint(w, `{"data":{"repository":{"pullRequest":{"reviewThreads":{"nodes":[{"isResolved":false}],"pageInfo":{"hasNextPage":true,"endCursor":"next"}}}}}}`)
		} else {
			if request.Variables["cursor"] != "next" {
				t.Fatal(request)
			}
			fmt.Fprint(w, `{"data":{"repository":{"pullRequest":{"reviewThreads":{"nodes":[],"pageInfo":{"hasNextPage":false}}}}}}`)
		}
	})
	count, e := c.Unresolved(context.Background(), "example/project", 7)
	if e != nil || count != 2 || pages != 2 {
		t.Fatalf("%d %d %v", count, pages, e)
	}
}
func TestReviewedRequiresTrustedLoginAndExactHead(t *testing.T) {
	c := api(t, func(w http.ResponseWriter, r *http.Request) {
		reply(w, []map[string]any{{"body": Marker(testSHA) + "\ncomplete", "commit_id": testSHA, "state": "COMMENTED", "user": map[string]string{"login": "review-bot"}}})
	})
	for _, tt := range []struct {
		sha, login string
		want       bool
	}{{testSHA, "review-bot", true}, {testSHA, "someone-else", false}, {strings.Repeat("b", 40), "review-bot", false}} {
		got, e := c.Reviewed(context.Background(), "example/project", 7, tt.sha, tt.login)
		if e != nil || got != tt.want {
			t.Fatalf("%t %v", got, e)
		}
	}
}
func TestReadFileRejectsSymlink(t *testing.T) {
	for _, mode := range []string{"100644", "120000"} {
		t.Run(mode, func(t *testing.T) {
			c := api(t, func(w http.ResponseWriter, r *http.Request) {
				switch {
				case strings.Contains(r.URL.Path, "/commits/"):
					reply(w, map[string]any{"sha": testSHA, "commit": map[string]any{"tree": Ref{SHA: "tree"}}})
				case strings.Contains(r.URL.Path, "/git/trees/"):
					reply(w, map[string]any{"tree": []TreeEntry{{Path: "tool", Type: "blob", Mode: mode, SHA: "blob"}}})
				case strings.Contains(r.URL.Path, "/git/blobs/"):
					reply(w, map[string]any{"encoding": "base64", "size": 7, "content": base64.StdEncoding.EncodeToString([]byte("payload"))})
				default:
					http.NotFound(w, r)
				}
			})
			b, e := c.ReadFile(context.Background(), "example/project", testSHA, "tool")
			if mode == "120000" {
				if e == nil {
					t.Fatal("symlink accepted")
				}
			} else if e != nil || string(b) != "payload" {
				t.Fatalf("%q %v", b, e)
			}
		})
	}
}
func TestReadFileMissingNamesPath(t *testing.T) {
	c := api(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.Contains(r.URL.Path, "/commits/"):
			reply(w, map[string]any{"sha": testSHA, "commit": map[string]any{"tree": Ref{SHA: "tree"}}})
		case strings.Contains(r.URL.Path, "/git/trees/"):
			reply(w, map[string]any{"tree": []TreeEntry{{Path: "other", Type: "blob", Mode: "100644", SHA: "blob"}}})
		default:
			http.NotFound(w, r)
		}
	})
	_, e := c.ReadFile(context.Background(), "example/project", testSHA, ".mergewake/policy.yaml")
	if e == nil || !strings.Contains(e.Error(), "not found") || !strings.Contains(e.Error(), ".mergewake/policy.yaml") || !strings.Contains(e.Error(), "example/project") {
		t.Fatalf("unhelpful missing-source error: %v", e)
	}
}
func TestRevertOverlapAndCASLatch(t *testing.T) {
	for _, tc := range []struct {
		name     string
		overlap  bool
		trailers string
	}{
		{"marker", false, ""},
		{"trailers", false, "Mergewake-Task: 42\nMergewake-Grade: B\nMergewake-Tier: T1\nMergewake-Notify-Lane: team"},
		{"overlap", true, ""},
	} {
		overlap := tc.overlap
		t.Run(tc.name, func(t *testing.T) {
			latched := false
			prs, trees := 0, 0
			c := api(t, func(w http.ResponseWriter, r *http.Request) {
				p := r.URL.Path
				switch {
				case strings.Contains(p, "/commits/"):
					sha := p[strings.LastIndex(p, "/")+1:]
					parent := strings.Repeat("a", 40)
					tree := "before"
					if sha == strings.Repeat("b", 40) {
						tree = "after"
					}
					if sha == strings.Repeat("c", 40) {
						tree = "current"
					}
					reply(w, map[string]any{"sha": sha, "parents": []Ref{{SHA: parent}}, "commit": map[string]any{"tree": Ref{SHA: tree}}})
				case strings.HasSuffix(p, "/pulls/7/files"):
					fmt.Fprint(w, `[{"filename":"tool","status":"modified"}]`)
				case strings.HasSuffix(p, "/pulls/7"):
					reply(w, Pull{ChangedFiles: 1})
				case strings.Contains(p, "/git/trees/"):
					blob := "new"
					if strings.HasSuffix(p, "/before") {
						blob = "old"
					}
					if overlap && strings.HasSuffix(p, "/current") {
						blob = "later"
					}
					reply(w, map[string]any{"tree": []TreeEntry{{Path: "tool", Mode: "100755", Type: "blob", SHA: blob}}})
				case strings.HasSuffix(p, "/git/trees") && r.Method == "POST":
					trees++
					var v struct {
						Tree []TreeEntry `json:"tree"`
					}
					if e := json.NewDecoder(r.Body).Decode(&v); e != nil {
						t.Fatal(e)
					}
					if len(v.Tree) != 1 || v.Tree[0].SHA != "old" {
						t.Fatal(v)
					}
					reply(w, Ref{SHA: "revert-tree"})
				case strings.HasSuffix(p, "/git/commits"):
					reply(w, Ref{SHA: strings.Repeat("d", 40)})
				case strings.HasSuffix(p, "/git/refs"):
					var v map[string]string
					if e := json.NewDecoder(r.Body).Decode(&v); e != nil {
						t.Fatal(e)
					}
					if v["ref"] == "refs/tags/"+RecoveryTag {
						if latched {
							w.WriteHeader(422)
							return
						}
						latched = true
					} else if v["ref"] != "refs/heads/"+RecoveryBranch || !latched {
						t.Fatal("branch before latch", v)
					}
					reply(w, Ref{SHA: strings.Repeat("d", 40)})
				case strings.HasSuffix(p, "/pulls") && r.Method == "POST":
					prs++
					var payload struct {
						Body string `json:"body"`
					}
					if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
						t.Fatal(err)
					}
					want := tc.trailers
					if want == "" {
						want = "Mergewake-Recovery: " + strings.Repeat("b", 40)
					}
					if !strings.HasSuffix(payload.Body, want) {
						t.Fatalf("body: %q", payload.Body)
					}
					reply(w, map[string]string{"html_url": "https://github.com/example/project/pull/8"})
				default:
					t.Error("unexpected", r.Method, p)
					http.NotFound(w, r)
				}
			})
			_, e := c.RevertWithTrailers(context.Background(), "example/project", "main", strings.Repeat("c", 40), strings.Repeat("b", 40), 7, tc.trailers)
			if overlap {
				if e == nil || trees != 0 || prs != 0 {
					t.Fatalf("overlap wrote: %d %d %v", trees, prs, e)
				}
			} else {
				if e != nil || prs != 1 {
					t.Fatal(e)
				}
				if _, e = c.RevertWithTrailers(context.Background(), "example/project", "main", strings.Repeat("c", 40), strings.Repeat("b", 40), 7, tc.trailers); e == nil || prs != 1 {
					t.Fatal("second recovery escaped latch")
				}
			}
		})
	}
}

func TestRecoveryTagSurvivesBranchDeletion(t *testing.T) {
	for _, tt := range []struct {
		name         string
		tag, branch  bool
		status       int
		active, fail bool
	}{
		{name: "persistent tag with deleted branch", tag: true, active: true}, {name: "legacy branch alone", branch: true, active: true}, {name: "no recovery", active: false}, {name: "API refusal", status: 403, fail: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			branchReads := 0
			c := api(t, func(w http.ResponseWriter, r *http.Request) {
				if tt.status != 0 {
					w.WriteHeader(tt.status)
					return
				}
				if strings.Contains(r.URL.Path, "/git/ref/tags/") {
					if tt.tag {
						reply(w, map[string]any{"object": Ref{SHA: testSHA}})
					} else {
						http.NotFound(w, r)
					}
					return
				}
				branchReads++
				if tt.branch {
					reply(w, map[string]any{"object": Ref{SHA: testSHA}})
				} else {
					http.NotFound(w, r)
				}
			})
			active, e := c.RecoveryActive(context.Background(), "example/project")
			if (e != nil) != tt.fail || active != tt.active {
				t.Fatalf("%t %v", active, e)
			}
			if tt.tag && branchReads != 0 {
				t.Fatal("tag latch depended on branch")
			}
		})
	}
}
func TestMergedPullsFiltersBaseAndBoundsScan(t *testing.T) {
	recent := time.Now().UTC().Format(time.RFC3339)
	old := time.Now().Add(-48 * time.Hour).UTC().Format(time.RFC3339)
	pages := 0
	c := api(t, func(w http.ResponseWriter, r *http.Request) {
		pages++
		if pages > 1 {
			t.Fatal("scan did not stop at the first old updated_at")
		}
		reply(w, []Pull{
			{Number: 1, State: "closed", UpdatedAt: recent, Merged: true, MergedAt: &recent, Base: Ref{Ref: "main"}},
			{Number: 2, State: "closed", UpdatedAt: recent, Base: Ref{Ref: "main"}},
			{Number: 3, State: "closed", UpdatedAt: recent, Merged: true, MergedAt: &recent, Base: Ref{Ref: "release"}},
			{Number: 4, State: "closed", UpdatedAt: old, Merged: true, MergedAt: &recent, Base: Ref{Ref: "main"}},
			// Recently touched but merged long ago: merge recency, not update
			// recency, is the bound.
			{Number: 5, State: "closed", UpdatedAt: recent, Merged: true, MergedAt: &old, Base: Ref{Ref: "main"}},
			{Number: 6, State: "closed", UpdatedAt: recent, Merged: true, Base: Ref{Ref: "main"}},
		})
	})
	pulls, e := c.MergedPulls(context.Background(), "example/project", "main", time.Now().Add(-time.Hour))
	if e != nil {
		t.Fatal(e)
	}
	if len(pulls) != 2 || pulls[0].Number != 1 || pulls[1].Number != 4 {
		t.Fatalf("%+v", pulls)
	}
}

func TestAllClosedPullsReadsEveryPageMergedOrNot(t *testing.T) {
	pages := 0
	merged := time.Now().UTC().Format(time.RFC3339)
	c := api(t, func(w http.ResponseWriter, r *http.Request) {
		pages++
		if q := r.URL.Query(); q.Get("state") != "closed" || q.Get("base") != "" {
			t.Errorf("query %v", q)
		}
		if r.URL.Query().Get("page") == "1" {
			batch := make([]Pull, 100)
			for i := range batch {
				batch[i] = Pull{Number: i + 1, State: "closed"}
			}
			reply(w, batch)
			return
		}
		reply(w, []Pull{{Number: 101, State: "closed", MergedAt: &merged, Base: Ref{Ref: "release"}}})
	})
	pulls, e := c.AllClosedPulls(context.Background(), "example/project")
	if e != nil {
		t.Fatal(e)
	}
	if pages != 2 || len(pulls) != 101 || pulls[100].Number != 101 {
		t.Fatalf("pages=%d pulls=%d", pages, len(pulls))
	}
}

func TestAdvisoryFindingGradesAdvisoryAndCriticalNever(t *testing.T) {
	advisory := FindingBody(Finding{Severity: "medium", Body: "style nit", Advisory: true})
	if !strings.Contains(advisory, AdvisoryMarker) || !strings.Contains(advisory, "<!-- mergewake-severity:medium -->") || !strings.Contains(advisory, "**Advisory**") {
		t.Fatal(advisory)
	}
	if got := ThreadSeverity("review-bot", advisory); got != "advisory" {
		t.Fatalf("advisory medium reads %q", got)
	}
	if got := ThreadSeverity("review-bot", FindingBody(Finding{Severity: "medium", Body: "x"})); got != "medium" {
		t.Fatalf("plain medium reads %q", got)
	}
	// A critical finding is never softened, even if the marker is present.
	if got := ThreadSeverity("review-bot", FindingBody(Finding{Severity: "critical", Body: "x", Advisory: true})); got != "critical" {
		t.Fatalf("critical reads %q", got)
	}
}

func TestReviewedHeadsListsDistinctHeadsWithRounds(t *testing.T) {
	shaB := strings.Repeat("b", 40)
	mark := func(sha, receipt string) string {
		return Marker(sha) + "\n<!-- mergewake-pass:" + receipt + " -->\nbody"
	}
	reviews := []Review{
		{ID: 1, CommitID: testSHA, State: "COMMENTED", Body: mark(testSHA, `{"pass":1,"round":1}`)},
		{ID: 2, CommitID: testSHA, State: "COMMENTED", Body: mark(testSHA, `{"pass":2,"round":1}`)},
		{ID: 3, CommitID: shaB, State: "COMMENTED", Body: mark(shaB, `{"pass":1,"round":2}`)},
		{ID: 4, CommitID: strings.Repeat("c", 40), State: "COMMENTED", Body: "someone else's review"},
		{ID: 5, CommitID: strings.Repeat("d", 40), State: "COMMENTED", Body: mark(strings.Repeat("d", 40), `{"pass":1}`)},
	}
	for i := range reviews {
		reviews[i].User.Login = "review-bot"
	}
	reviews[3].User.Login = "someone"
	c := api(t, func(w http.ResponseWriter, r *http.Request) { reply(w, reviews) })
	got, e := c.ReviewedHeads(context.Background(), "example/project", 7, "review-bot")
	if e != nil || len(got) != 3 || got[0] != (ReviewedHead{testSHA, 1}) || got[1] != (ReviewedHead{shaB, 2}) || got[2].Round != 0 {
		t.Fatalf("%+v %v", got, e)
	}
	if _, e = c.ReviewedHeads(context.Background(), "example/project", 7, ""); e == nil {
		t.Fatal("login is required")
	}
}

func TestCompareDiffAndCIStarted(t *testing.T) {
	c := api(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.Contains(r.URL.Path, "/compare/main..."+testSHA):
			if r.Header.Get("Accept") != "application/vnd.github.diff" {
				t.Error("diff media type missing")
			}
			fmt.Fprint(w, "diff --git a/x b/x\n")
		case strings.HasSuffix(r.URL.Path, "/check-runs"):
			fmt.Fprint(w, `{"check_runs":[{"id":1,"name":"CI","status":"queued"}]}`)
		case strings.HasSuffix(r.URL.Path, "/statuses"):
			fmt.Fprint(w, `[]`)
		default:
			http.NotFound(w, r)
		}
	})
	d, e := c.CompareDiff(context.Background(), "example/project", "main", testSHA)
	if e != nil || d != "diff --git a/x b/x\n" {
		t.Fatalf("%q %v", d, e)
	}
	if ok, e := c.CIStarted(context.Background(), "example/project", testSHA); e != nil || !ok {
		t.Fatal(ok, e)
	}
}

func TestUpdateBranch(t *testing.T) {
	c := api(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPut || r.URL.Path != "/repos/example/project/pulls/7/update-branch" {
			t.Errorf("request: %s %s", r.Method, r.URL.Path)
		}
		var body map[string]string
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || len(body) != 1 || body["expected_head_sha"] != testSHA {
			t.Errorf("body=%v err=%v", body, err)
		}
		w.WriteHeader(http.StatusAccepted)
	})
	if err := c.UpdateBranch(context.Background(), "example/project", 7, testSHA); err != nil {
		t.Fatal(err)
	}
}

// The posted review names the local fallback and every file left without
// content, so the record survives outside the pass marker too.
func TestPostReviewNamesLocalDiffFallback(t *testing.T) {
	var sent map[string]any
	c := api(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/repos/example/project/pulls/7/reviews" {
			t.Errorf("request: %s %s", r.Method, r.URL.Path)
		}
		if err := json.NewDecoder(r.Body).Decode(&sent); err != nil {
			t.Error(err)
		}
		fmt.Fprint(w, `{}`)
	})
	meta := PassReceipt{Pass: 1, Lens: "default", DiffSource: "local", DiffSummarized: "a.go\nold.go"}
	if err := c.PostReview(context.Background(), "example/project", 7, testSHA, nil, meta); err != nil {
		t.Fatal(err)
	}
	body, _ := sent["body"].(string)
	for _, want := range []string{"Diff source: local", "a.go\nold.go", PassMarker(meta)} {
		if !strings.Contains(body, want) {
			t.Fatalf("body missing %q:\n%s", want, body)
		}
	}
}

func TestIssueCommentRoutes(t *testing.T) {
	var sent map[string]any
	c := api(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/repos/example/project/issues/7/comments" {
			t.Errorf("request: %s %s", r.Method, r.URL.Path)
		}
		if r.Method == http.MethodPost {
			if err := json.NewDecoder(r.Body).Decode(&sent); err != nil {
				t.Error(err)
			}
			fmt.Fprint(w, `{}`)
			return
		}
		fmt.Fprint(w, `[{"body":"note","user":{"login":"review-bot"}}]`)
	})
	got, err := c.IssueComments(context.Background(), "example/project", 7)
	if err != nil || len(got) != 1 || got[0].Body != "note" || got[0].User.Login != "review-bot" {
		t.Fatalf("%+v %v", got, err)
	}
	if err = c.PostIssueComment(context.Background(), "example/project", 7, "hello"); err != nil {
		t.Fatal(err)
	}
	if sent["body"] != "hello" {
		t.Fatalf("%+v", sent)
	}
}

func TestRecoveryRevertFindsThePRHoldingTheLatchCommit(t *testing.T) {
	latch, older, pushed := strings.Repeat("d", 40), strings.Repeat("1", 40), strings.Repeat("2", 40)
	pull := func(n int, head, body string) map[string]any {
		return map[string]any{"number": n, "body": body, "merged_at": "2026-01-02T00:00:00Z", "merge_commit_sha": strings.Repeat("9", 40),
			"head": map[string]any{"ref": RecoveryBranch, "sha": head, "repo": map[string]any{"full_name": "example/project"}}}
	}
	for _, tt := range []struct {
		name  string
		tag   bool
		pulls []map[string]any
		held  bool
		want  int
	}{
		{"head still at the latch commit", true, []map[string]any{pull(9, latch, "Reverts abc from PR #7.")}, false, 9},
		{"head moved on after review fixes", true, []map[string]any{pull(9, pushed, "Reverts abc from PR #7.")}, true, 9},
		{"an older recovery's PR never holds it", true, []map[string]any{pull(4, older, "Reverts abc from PR #3.")}, false, 0},
		{"a PR a person opened", true, []map[string]any{pull(9, latch, "my own fix")}, false, 0},
		{"branch alone", false, []map[string]any{pull(9, latch, "Reverts abc from PR #7.")}, false, 9},
		{"newest matching PR wins", true, []map[string]any{pull(4, older, "Reverts abc from PR #3."), pull(9, latch, "Reverts abc from PR #7.")}, false, 9},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c := api(t, func(w http.ResponseWriter, r *http.Request) {
				p := r.URL.Path
				switch {
				case strings.Contains(p, "/git/ref/tags/"):
					if tt.tag {
						reply(w, map[string]any{"object": Ref{SHA: latch}})
					} else {
						http.NotFound(w, r)
					}
				case strings.Contains(p, "/git/ref/heads/"):
					reply(w, map[string]any{"object": Ref{SHA: latch}})
				case strings.Contains(p, "/compare/"):
					status := "diverged"
					if tt.held && strings.HasPrefix(p[strings.LastIndex(p, "/")+1:], latch) {
						status = "ahead"
					}
					reply(w, map[string]any{"status": status, "merge_base_commit": Ref{SHA: latch}})
				case strings.HasSuffix(p, "/pulls"):
					reply(w, tt.pulls)
				case strings.Contains(p, "/pulls/"):
					n, _ := strconv.Atoi(p[strings.LastIndex(p, "/")+1:])
					for _, v := range tt.pulls {
						if v["number"] == n {
							reply(w, v)
							return
						}
					}
					http.NotFound(w, r)
				default:
					t.Error("unexpected", r.Method, p)
					http.NotFound(w, r)
				}
			})
			got, e := c.RecoveryRevert(context.Background(), "example/project")
			if e != nil {
				t.Fatal(e)
			}
			if (got == nil) != (tt.want == 0) || got != nil && (got.Number != tt.want || got.MergedAt == nil) {
				t.Fatalf("%+v", got)
			}
		})
	}
}

func TestClearRecoveryTreatsMissingRefsAsDeleted(t *testing.T) {
	for _, tt := range []struct {
		name        string
		tag, branch bool
		missing     int
		fail        bool
	}{
		{"both refs", true, true, 404, false},
		{"tag gone, branch left over", false, true, 404, false},
		{"both gone, 422 for a missing ref", false, false, 422, false},
		{"a ref the rules refuse to delete", true, false, 422, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			deletes := 0
			c := api(t, func(w http.ResponseWriter, r *http.Request) {
				p := r.URL.Path
				isTag := strings.Contains(p, "/tags/")
				exists := (isTag && tt.tag) || (!isTag && tt.branch)
				switch {
				case r.Method == "DELETE":
					deletes++
					if !exists {
						w.WriteHeader(tt.missing)
						return
					}
					if tt.fail {
						w.WriteHeader(422)
						return
					}
					if isTag {
						tt.tag = false
					} else {
						tt.branch = false
					}
					w.WriteHeader(204)
				case exists:
					reply(w, map[string]any{"object": Ref{SHA: testSHA}})
				default:
					http.NotFound(w, r)
				}
			})
			e := c.ClearRecovery(context.Background(), "example/project")
			if (e != nil) != tt.fail || deletes != 2 {
				t.Fatalf("deletes=%d err=%v", deletes, e)
			}
		})
	}
}
