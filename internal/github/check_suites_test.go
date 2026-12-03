package github

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestHeadCheckSuitesPaginationAndPassMemo(t *testing.T) {
	var pageRequests [2]atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/repos/example/project/commits/"+testSHA+"/check-suites" || r.URL.Query().Get("per_page") != "100" {
			t.Errorf("unexpected request: %s %s", r.Method, r.URL.String())
		}
		page := r.URL.Query().Get("page")
		switch page {
		case "1":
			if pageRequests[0].Add(1) > 1 {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			fmt.Fprint(w, `{"check_suites":[`+
				`{"id":127346859800,"app":{"slug":"github-actions"},"status":"in_progress","conclusion":null,"created_at":"2026-11-06T10:00:00Z","updated_at":"2026-11-06T10:37:26Z"},`+
				`{"id":127350413736,"app":{"slug":"github-actions"},"status":"completed","conclusion":"failure","created_at":"2026-11-06T10:40:00Z","updated_at":"2026-11-06T11:05:34Z"}`)
			for i := 3; i <= 100; i++ {
				fmt.Fprintf(w, `,{"id":%d,"app":{"slug":"filler"},"status":"completed","conclusion":"success"}`, i)
			}
			fmt.Fprint(w, `]}`)
		case "2":
			pageRequests[1].Add(1)
			fmt.Fprint(w, `{"check_suites":[{"id":127350413737,"app":{"slug":"another-app"},"status":"queued","conclusion":null}]}`)
		default:
			t.Errorf("unexpected page %q", page)
			http.Error(w, "bad page", http.StatusBadRequest)
		}
	}))
	defer server.Close()
	c := New("placeholder")
	c.BaseURL = server.URL
	c.HTTP = server.Client()

	ctx, counts := CountRequests(context.Background(), "pr")
	got, err := c.HeadCheckSuites(ctx, "example/project", testSHA)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 101 {
		t.Fatalf("got %d suites, want 101", len(got))
	}
	if got[0].ID != 127346859800 || got[0].App != "github-actions" || got[0].Status != "in_progress" || got[0].Conclusion != "" {
		t.Fatalf("in-progress suite not parsed: %+v", got[0])
	}
	if got[1].ID != 127350413736 || got[1].App != "github-actions" || got[1].Status != "completed" || got[1].Conclusion != "failure" {
		t.Fatalf("completed suite not parsed: %+v", got[1])
	}
	if got[0].CreatedAt != time.Date(2026, 11, 6, 10, 0, 0, 0, time.UTC) || got[0].UpdatedAt != time.Date(2026, 11, 6, 10, 37, 26, 0, time.UTC) {
		t.Fatalf("suite timestamps not parsed: %+v", got[0])
	}
	if got[100].ID != 127350413737 || got[100].App != "another-app" || got[100].Status != "queued" || got[100].Conclusion != "" {
		t.Fatalf("queued suite not parsed: %+v", got[100])
	}
	got[0], got[1] = got[1], got[0]
	got[0].Status = "queued"
	again, err := c.HeadCheckSuites(ctx, "example/project", testSHA)
	if err != nil {
		t.Fatal(err)
	}
	if again[0].ID != 127346859800 || again[1].ID != 127350413736 || again[1].Status != "completed" {
		t.Fatalf("caller's changes leaked into the memo: %+v", again[:2])
	}
	if got := [2]int32{pageRequests[0].Load(), pageRequests[1].Load()}; got != [2]int32{1, 1} {
		t.Fatalf("same pass reread suites: page requests %v", got)
	}
	if got := counts.Snapshot(); len(got) != 1 || got[0].Route != "/repos/example/project/commits/{sha}/check-suites" || got[0].Count != 2 {
		t.Fatalf("check suite endpoint missing from request accounting: %+v", got)
	}

	if _, err := c.HeadCheckSuites(NewPass(ctx), "example/project", testSHA); err == nil || !strings.Contains(err.Error(), "HTTP 500") {
		t.Fatalf("new pass did not reread and return the server error: %v", err)
	}
	if got := [2]int32{pageRequests[0].Load(), pageRequests[1].Load()}; got != [2]int32{2, 1} {
		t.Fatalf("new pass request counts %v", got)
	}
}

func TestHeadCheckSuitesNon2xx(t *testing.T) {
	c := api(t, func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "unavailable", http.StatusServiceUnavailable)
	})
	if _, err := c.HeadCheckSuites(context.Background(), "example/project", testSHA); err == nil || !strings.Contains(err.Error(), "HTTP 503") {
		t.Fatalf("HeadCheckSuites error = %v, want HTTP 503", err)
	}
}
