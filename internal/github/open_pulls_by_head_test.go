package github

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestOpenPullsByHeadAsksForTheRepositorysOwnBranch(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if r.URL.Path != "/repos/example/project/pulls" || q.Get("state") != "open" || q.Get("head") != "example:wk/job" || q.Has("base") {
			t.Errorf("request %s", r.URL)
		}
		w.Write([]byte(`[{"number":7}]`))
	}))
	defer server.Close()
	c := New("")
	c.BaseURL = server.URL
	got, err := c.OpenPullsByHead(context.Background(), "example/project", "wk/job")
	if err != nil || len(got) != 1 || got[0].Number != 7 {
		t.Fatalf("%v %v", got, err)
	}
}
