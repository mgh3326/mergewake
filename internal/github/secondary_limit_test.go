package github

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestSecondaryLimitWaitDoublesForUserCredential(t *testing.T) {
	clock := time.Date(2026, 11, 30, 6, 0, 0, 0, time.UTC)
	posts := 0
	c := api(t, func(w http.ResponseWriter, r *http.Request) {
		posts++
		w.WriteHeader(http.StatusForbidden)
		fmt.Fprint(w, `{"message":"You have exceeded a secondary rate limit"}`)
	})
	c.Now = func() time.Time { return clock }
	c.waitUntil = func(_ context.Context, until time.Time) error {
		if until.After(clock) {
			clock = until
		}
		return nil
	}
	for i, want := range []time.Duration{time.Minute, 2 * time.Minute} {
		_, err := c.request(context.Background(), http.MethodPost, "/repos/example/project/issues/7/comments", "application/json", []byte(`{"body":"hello"}`))
		var limited *RateLimitedError
		if !errors.As(err, &limited) || !limited.Secondary {
			t.Fatalf("request %d: want secondary RateLimitedError, got %T %v", i+1, err, err)
		}
		if got := limited.Until.Sub(clock); got != want {
			t.Fatalf("request %d: until delta=%s want %s", i+1, got, want)
		}
		var apiErr *APIError
		if !errors.As(err, &apiErr) || apiErr.Code != http.StatusForbidden || apiErr.Method != http.MethodPost || !strings.HasSuffix(apiErr.Path, "/comments") {
			t.Fatalf("rate limit lost API refusal contract: APIError=%+v err=%T %v", apiErr, err, err)
		}
	}
	if posts != 2 {
		t.Fatalf("posts=%d want 2", posts)
	}
}

func TestRateLimitedMergeRemainsDefiniteRefusal(t *testing.T) {
	c := api(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Retry-After", "1")
		w.WriteHeader(http.StatusForbidden)
		fmt.Fprint(w, `{"message":"You have exceeded a rate limit"}`)
	})
	err := c.Merge(context.Background(), "example/project", 7, testSHA)
	if err == nil || IsUnknownOutcome(err) {
		t.Fatalf("rate-limited merge refusal must remain definite, got %T %v", err, err)
	}
	var apiErr *APIError
	if !errors.As(err, &apiErr) || apiErr.Code != http.StatusForbidden {
		t.Fatalf("merge refusal lost APIError classification: %+v (%v)", apiErr, err)
	}
}

func TestNewClientDoesNotPaceContentPosts(t *testing.T) {
	posts := 0
	c := api(t, func(w http.ResponseWriter, r *http.Request) {
		posts++
		w.WriteHeader(http.StatusCreated)
	})
	waits := 0
	c.waitUntil = func(context.Context, time.Time) error {
		waits++
		return nil
	}
	for range 2 {
		if _, err := c.request(context.Background(), http.MethodPost, "/repos/example/project/issues/7/comments", "application/json", []byte(`{"body":"hello"}`)); err != nil {
			t.Fatal(err)
		}
	}
	if posts != 2 || waits != 0 {
		t.Fatalf("posts=%d sleeper calls=%d; fresh clients should not pace content posts", posts, waits)
	}
}

func TestContentPostsPacedPerCredentialWithFakeClock(t *testing.T) {
	clock := time.Date(2026, 11, 30, 6, 0, 0, 0, time.UTC)
	var starts []time.Time
	c := api(t, func(w http.ResponseWriter, r *http.Request) {
		starts = append(starts, clock)
		w.WriteHeader(http.StatusCreated)
	})
	c.Now = func() time.Time { return clock }
	c.ContentPostInterval = time.Second
	c.waitUntil = func(_ context.Context, until time.Time) error {
		if until.After(clock) {
			clock = until
		}
		return nil
	}
	for i := 0; i < 2; i++ {
		if _, err := c.request(context.Background(), http.MethodPost, "/repos/example/project/issues/7/comments", "application/json", []byte(`{"body":"hello"}`)); err != nil {
			t.Fatal(err)
		}
	}
	if len(starts) != 2 || starts[1].Sub(starts[0]) < time.Second {
		t.Fatalf("content starts=%v; want at least one second apart", starts)
	}
}

func TestOrdinaryForbiddenRemainsAPIError(t *testing.T) {
	c := api(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		fmt.Fprint(w, `{"message":"Resource not accessible by integration"}`)
	})
	_, err := c.request(context.Background(), http.MethodPost, "/repos/example/project/issues/7/comments", "application/json", []byte(`{}`))
	var apiErr *APIError
	if !errors.As(err, &apiErr) {
		t.Fatalf("want *APIError, got %T %v", err, err)
	}
	if strings.Contains(strings.ToLower(apiErr.Message), "secondary rate limit") {
		t.Fatal(apiErr)
	}
}
