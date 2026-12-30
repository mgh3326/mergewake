package reap

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"
)

type deadlineTransport func(*http.Request)

func (f deadlineTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	f(r)
	return nil, errors.New("probe")
}

// The hub client, with no transport of its own, gives every worktree.remove the
// removal's limit and every other call 45 s. The transport only reads the
// deadline, so nothing waits. Not parallel: it replaces the default transport.
func TestHubCallDeadlines(t *testing.T) {
	var left time.Duration
	saved := http.DefaultTransport
	http.DefaultTransport = deadlineTransport(func(r *http.Request) {
		d, ok := r.Context().Deadline()
		if !ok {
			t.Error("no deadline")
		}
		left = time.Until(d)
	})
	t.Cleanup(func() { http.DefaultTransport = saved })
	host := HubHost{Hub: &Hub{URL: "https://hub.example.invalid"}, Machine: "node-a"}
	ctx := context.Background()
	for name, tc := range map[string]struct {
		call func()
		want time.Duration
	}{
		"remove": {func() { _, _ = host.WorktreeRemove(ctx, "/w", "h", "main", nil, true) }, 140 * time.Second},
		"disposable": {func() {
			_, _ = host.WorktreeRemoveDisposable(ctx, "/w", "h", "main", nil, nil, nil, false)
		}, 140 * time.Second},
		"snapshot": {func() { _, _ = host.WorktreeRemoveSnapshot(ctx, "/w", "h", "main", nil, Snapshot{}) }, 140 * time.Second},
		"leftovers": {func() {
			_, _ = host.WorktreeRemoveLeftovers(ctx, "/w", "h", "main", nil, Leftovers{Task: 1, Pull: 1})
		}, 140 * time.Second},
		"untouched": {func() { _, _ = host.WorktreeRemoveUntouched(ctx, "/w", "h", "main", nil, 1) }, 140 * time.Second},
		"inspect":   {func() { _, _ = host.Inspect(ctx, "/w") }, 45 * time.Second},
		"list":      {func() { _, _ = host.WorktreeList(ctx, "/w/.git", "") }, 45 * time.Second},
		"prune":     {func() { _, _ = host.WorktreePrune(ctx, "/w/.git", 1, true) }, 45 * time.Second},
		"agents":    {func() { _, _ = host.AllPanes(ctx) }, 45 * time.Second},
		"consult":   {func() { _, _ = host.Hub.Consult(ctx, "1") }, 45 * time.Second},
	} {
		left = 0
		tc.call()
		if left > tc.want || left < tc.want-5*time.Second {
			t.Errorf("%s: %s left, want %s", name, left, tc.want)
		}
	}
}

// A removal's mutation context has the removal's limit, another mutation keeps
// one minute, and a limit the caller set stays for both.
func TestRemovalContext(t *testing.T) {
	left := func(f func(context.Context) (context.Context, context.CancelFunc), ctx context.Context) time.Duration {
		bounded, cancel := f(ctx)
		defer cancel()
		d, ok := bounded.Deadline()
		if !ok {
			return 0
		}
		return time.Until(d)
	}
	plain := context.Background()
	ctx := WithMutationParent(plain, plain)
	set := WithMutationParent(plain, plain, time.Second)
	for _, tc := range []struct {
		got, want time.Duration
	}{
		{left(RemovalContext, ctx), RemovalTimeout},
		{left(MutationContext, ctx), time.Minute},
		{left(RemovalContext, set), time.Second},
		{left(MutationContext, set), time.Second},
	} {
		if tc.got > tc.want || tc.got < tc.want-time.Second/2 {
			t.Errorf("%s left, want %s", tc.got, tc.want)
		}
	}
	if d := left(RemovalContext, plain); d != 0 {
		t.Errorf("no mutation parent: %s", d)
	}
}
