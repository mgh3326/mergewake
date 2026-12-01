package github

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"testing"
)

func TestReleaseWakeReadsLatestReleaseAndTagCommitStatus(t *testing.T) {
	var routes []string
	c := api(t, func(w http.ResponseWriter, r *http.Request) {
		routes = append(routes, r.Method+" "+r.URL.Path)
		switch r.URL.Path {
		case "/repos/example/project/releases/latest":
			fmt.Fprint(w, `{"tag_name":"v1.2.3","draft":false,"prerelease":false,"published_at":"2026-11-30T12:00:00Z","html_url":"https://github.com/example/project/releases/tag/v1.2.3"}`)
		case "/repos/example/project/commits/v1.2.3/status":
			fmt.Fprint(w, `{"state":"success","statuses":[{"context":"deploy-ok","state":"success","updated_at":"2026-11-30T12:01:00Z"}]}`)
		default:
			http.NotFound(w, r)
		}
	})
	release, err := c.LatestRelease(context.Background(), "example/project")
	if err != nil || release.TagName != "v1.2.3" || release.Draft || release.Prerelease || !strings.HasSuffix(release.HTMLURL, "/v1.2.3") {
		t.Fatalf("release=%+v err=%v", release, err)
	}
	statuses, err := c.CommitStatuses(context.Background(), "example/project", release.TagName)
	if err != nil || len(statuses) != 1 || statuses[0].Context != "deploy-ok" || statuses[0].State != "success" {
		t.Fatalf("statuses=%+v err=%v", statuses, err)
	}
	if got := strings.Join(routes, ","); got != "GET /repos/example/project/releases/latest,GET /repos/example/project/commits/v1.2.3/status" {
		t.Fatalf("routes=%s", got)
	}
}

func TestReleaseWakeReadsRequiredStatusOnSecondPage(t *testing.T) {
	var pages []string
	c := api(t, func(w http.ResponseWriter, r *http.Request) {
		pages = append(pages, r.URL.Query().Get("page"))
		statuses := make([]CommitStatus, 100)
		for i := range statuses {
			statuses[i] = CommitStatus{Context: fmt.Sprintf("context-%d", i), State: "success"}
		}
		if r.URL.Query().Get("page") == "2" {
			statuses = []CommitStatus{{Context: "deploy-ok", State: "success"}}
		}
		fmt.Fprintf(w, `{"statuses":%s}`, mustJSON(statuses))
	})
	statuses, err := c.CommitStatuses(context.Background(), "example/project", "v1.2.3")
	if err != nil {
		t.Fatal(err)
	}
	if len(statuses) != 101 || statuses[100].Context != "deploy-ok" || strings.Join(pages, ",") != "1,2" {
		t.Fatalf("statuses=%d last=%+v pages=%v", len(statuses), statuses[len(statuses)-1], pages)
	}
}
