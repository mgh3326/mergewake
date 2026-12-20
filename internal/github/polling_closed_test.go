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

func TestClosedPullsSince(t *testing.T) {
	for _, tc := range []struct {
		name                         string
		oldPage, lastPage, wantPages int
		truncated                    bool
	}{
		{name: "cutoff", oldPage: 2, lastPage: 4, wantPages: 2},
		{name: "full final page", lastPage: 2, wantPages: 2},
		{name: "page cap", lastPage: 11, wantPages: 10, truncated: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			since := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
			c := api(t, func(w http.ResponseWriter, r *http.Request) {
				q := r.URL.Query()
				for k, want := range map[string]string{"state": "closed", "sort": "updated", "direction": "desc", "per_page": "100", "base": "release/v2"} {
					if q.Get(k) != want {
						t.Errorf("query parameter %s = %q, want %q", k, q.Get(k), want)
					}
				}
				page, err := strconv.Atoi(q.Get("page"))
				if q.Get("page") == "" {
					page = 1
				} else if err != nil {
					t.Errorf("invalid page: %v", err)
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
				reply(w, rows)
			})
			pulls, err := c.ClosedPullsSince(context.Background(), "example/project", "release/v2", since)
			if (tc.truncated && !errors.Is(err, ErrClosedListingTruncated)) || (!tc.truncated && err != nil) {
				t.Fatalf("error=%v, want truncated=%v", err, tc.truncated)
			}
			want := tc.wantPages * 100
			if len(pulls) != want || pulls[want-1].Number != want {
				t.Fatalf("want %d sequential pulls, got %d pulls", want, len(pulls))
			}
		})
	}
}
