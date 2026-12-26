package github

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"testing"
	"time"
)

// The incremental read asks for every base, follows the next link past the
// caches and stops at the page that crosses its cutoff.
func TestClosedPullsUpdatedSince(t *testing.T) {
	for _, tc := range []struct {
		name                         string
		oldPage, lastPage, wantPages int
		truncated                    bool
	}{
		{name: "cutoff", oldPage: 2, lastPage: 4, wantPages: 2},
		{name: "no next page", lastPage: 3, wantPages: 3},
		{name: "page limit", lastPage: 11, wantPages: 10, truncated: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			since := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
			var requests int
			c := api(t, func(w http.ResponseWriter, r *http.Request) {
				requests++
				q := r.URL.Query()
				for k, want := range map[string]string{"state": "closed", "sort": "updated", "direction": "desc", "per_page": "100"} {
					if q.Get(k) != want {
						t.Errorf("query parameter %s = %q, want %q", k, q.Get(k), want)
					}
				}
				if q.Has("base") {
					t.Errorf("query names a base: %v", q)
				}
				if got := r.Header.Get("If-None-Match"); got != "" {
					t.Errorf("revalidated a cached body: %q", got)
				}
				page := 1
				if s := q.Get("page"); s != "" {
					var err error
					if page, err = strconv.Atoi(s); err != nil {
						t.Errorf("invalid page: %v", err)
					}
				}
				rows := make([]Pull, 100)
				for i := range rows {
					rows[i] = Pull{Number: (page-1)*100 + i + 1, UpdatedAt: since.Format(time.RFC3339)}
				}
				if page == tc.oldPage {
					rows[99].UpdatedAt = since.Add(-time.Second).Format(time.RFC3339)
				}
				if page < tc.lastPage {
					next := url.Values(q)
					next.Set("page", strconv.Itoa(page+1))
					w.Header().Set("Link", fmt.Sprintf("<http://%s%s?%s>; rel=\"next\"", r.Host, r.URL.Path, next.Encode()))
				}
				w.Header().Set("ETag", `"`+strconv.Itoa(page)+`"`)
				reply(w, rows)
			})
			for read := 1; read <= 2; read++ {
				pulls, err := c.ClosedPullsUpdatedSince(context.Background(), "example/project", since)
				if (tc.truncated && !errors.Is(err, ErrClosedListingTruncated)) || (!tc.truncated && err != nil) {
					t.Fatalf("error=%v, want truncated=%v", err, tc.truncated)
				}
				want := tc.wantPages * 100
				if len(pulls) != want || pulls[want-1].Number != want || requests != read*tc.wantPages {
					t.Fatalf("read %d: %d pulls in %d requests, want %d pulls", read, len(pulls), requests, want)
				}
			}
		})
	}
}
