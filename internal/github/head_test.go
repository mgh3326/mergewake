package github

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
)

// A branch head held by the caches can be from before a push: a read past them
// asks GitHub again.
func TestHeadPastTheCachesAsksAgain(t *testing.T) {
	requests := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests++
		if r.URL.EscapedPath() != "/repos/example/project/git/ref/heads/wk%2Fjob" {
			t.Errorf("request %s", r.URL.EscapedPath())
		}
		if r.Header.Get("If-None-Match") != "" {
			t.Errorf("request %d is conditional: a 304 would replay the old head", requests)
		}
		w.Header().Set("ETag", `"one"`)
		fmt.Fprintf(w, `{"ref":"refs/heads/wk/job","object":{"sha":"sha%d"}}`, requests)
	}))
	defer server.Close()
	c := New("")
	c.BaseURL = server.URL
	ctx := NewPass(context.Background())
	first, err := c.Head(ctx, "example/project", "wk/job")
	if err != nil || first != "sha1" || requests != 1 {
		t.Fatalf("first read %q, %v, %d requests", first, err, requests)
	}
	second, err := c.Head(Uncached(ctx), "example/project", "wk/job")
	if err != nil || second != "sha2" || requests != 2 {
		t.Fatalf("second read %q, %v, %d requests", second, err, requests)
	}
}
