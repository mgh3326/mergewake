package pipeline

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/mergewake/internal/github"
)

// snapshotAPIGH answers the required checks through a real client reading a
// check-run API, so the run conclusions pass through the client's own fold.
// Everything else is the fake's.
type snapshotAPIGH struct {
	*fakeGH
	api *github.Client
}

func (g snapshotAPIGH) CheckSnapshot(ctx context.Context, repo, sha string, required []string) (map[string]github.CI, map[string]time.Time, error) {
	return g.api.CheckSnapshot(ctx, repo, sha, required)
}

// skipCheckAPI is a real client over an API that answers one head's check runs and
// commit statuses with what runs and statuses return at the time of the request.
func skipCheckAPI(t *testing.T, runs, statuses func() string) *github.Client {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/check-runs"):
			_, _ = io.WriteString(w, `{"check_runs":[`+runs()+`]}`)
		case strings.HasSuffix(r.URL.Path, "/statuses"):
			_, _ = io.WriteString(w, `[`+statuses()+`]`)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)
	c := github.New("placeholder")
	c.BaseURL, c.UploadURL, c.HTTP = server.URL, server.URL, server.Client()
	return c
}

// A push and ready_for_review arrived in the same second: the push's run was
// cancelled before it made any check run, and the other run's event still said
// draft, so every job of it was skipped. Both required checks are only skipped
// on a head whose review passes are complete: nothing merges.
func TestLandSkippedRequiredChecksRealCase(t *testing.T) {
	now := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
	done := now.Add(-3 * time.Minute).Format(time.RFC3339)
	// The check runs of the second suite; the cancelled first suite made none.
	runs := `{"id":2,"name":"plan","status":"completed","conclusion":"skipped","completed_at":"` + done + `","app":{"slug":"github-actions"},"check_suite":{"id":102}},` +
		`{"id":3,"name":"gate","status":"completed","conclusion":"skipped","completed_at":"` + done + `","app":{"slug":"github-actions"},"check_suite":{"id":102}}`
	s, g, _, r := notifySetup(t)
	s.Now = func() time.Time { return now }
	g.enabled = true
	g.required = []string{"plan", "gate"}
	s.GH = snapshotAPIGH{g, skipCheckAPI(t, func() string { return runs }, func() string { return "" })}
	var out bytes.Buffer
	s.Out = &out
	if e := s.Land(context.Background(), r, 7, Options{}); e != nil {
		t.Fatal(e)
	}
	if g.mergeCount != 0 {
		t.Fatalf("merged a head whose required checks were only skipped: %s", out.String())
	}
	for _, want := range []string{`"state":"pending"`, `"check_skipped:plan"`, `"check_skipped:gate"`} {
		if !strings.Contains(out.String(), want) {
			t.Fatalf("land record lacks %s: %s", want, out.String())
		}
	}
}
