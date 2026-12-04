package pipeline

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/mgh3326/mergewake/internal/github"
)

var (
	errBadGateway = errors.New("GET /repos/example/project/actions/runs/1/attempts/1/jobs: 502 Bad Gateway")
	errPullRead   = errors.New("pull read failed")
)

// badGatewayGH answers the outcome ledger's first-CI read with GitHub's 502,
// as during the Actions incident. Every other read is the fake's.
type badGatewayGH struct{ *fakeGH }

func (g *badGatewayGH) FirstPRCI(context.Context, string, github.Pull, []string) (*bool, error) {
	return nil, errBadGateway
}

// observeErrorRows counts the observe-error audit rows of repo.
func observeErrorRows(t *testing.T, s *Service, repo string) int {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(s.state(repo), "decisions.jsonl"))
	if err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	return strings.Count(string(b), `"command":"observe-error"`)
}

// A failed observation is bookkeeping: a ready, reviewed, green PR still
// reaches the gate and merges. A merging land observes twice, before the gate
// and again after the merge, and each failed attempt is audited.
func TestLandSurvivesFailedObservation(t *testing.T) {
	s, g, _, _, r := setup(t)
	s.GH = &badGatewayGH{g}
	g.enabled = true
	markReviewed(g)
	if err := s.Land(context.Background(), r, 7, Options{}); err != nil {
		t.Fatal(err)
	}
	if g.mergeCount != 1 || landAction(t, s, r.Name) != "merge" {
		t.Fatalf("merges=%d action=%s", g.mergeCount, landAction(t, s, r.Name))
	}
	if n := observeErrorRows(t, s, r.Name); n != 2 {
		t.Fatalf("observe-error rows=%d, want 2 (before and after the merge)", n)
	}
}

// The same holds for review: the pass goes on past the observation and spawns
// its reviewer, and the failure is audited once.
func TestReviewSurvivesFailedObservation(t *testing.T) {
	s, g, _, _, r := reviewSetup(t)
	s.GH = &badGatewayGH{g}
	g.enabled = true
	if err := s.Review(context.Background(), r, 7, "openai", Options{}); err != nil {
		t.Fatal(err)
	}
	if calls := s.Runner.(*fakeRunner).calls; calls != 1 {
		t.Fatalf("reviewer spawns=%d, want 1", calls)
	}
	if n := observeErrorRows(t, s, r.Name); n != 1 {
		t.Fatalf("observe-error rows=%d, want 1", n)
	}
}

// One row per pass: each land pass that fails to observe writes its own row.
func TestObserveErrorRowPerPass(t *testing.T) {
	s, g, _, _, r := setup(t)
	s.GH = &badGatewayGH{g}
	for range 2 {
		if err := s.Land(context.Background(), r, 7, Options{Shadow: true}); err != nil {
			t.Fatal(err)
		}
	}
	if n := observeErrorRows(t, s, r.Name); n != 2 {
		t.Fatalf("observe-error rows=%d, want 2", n)
	}
}

// A successful observation writes no observe-error row.
func TestSuccessfulObservationWritesNoObserveErrorRow(t *testing.T) {
	s, g, _, _, r := setup(t)
	s.GH = &outcomeGH{fakeGH: g, first: true}
	g.enabled = true
	markReviewed(g)
	if err := s.Land(context.Background(), r, 7, Options{}); err != nil {
		t.Fatal(err)
	}
	if n := observeErrorRows(t, s, r.Name); n != 0 {
		t.Fatalf("observe-error rows=%d, want 0", n)
	}
}

// The pull read is decided from, so it stays fatal for review and land.
func TestFailedPullReadStillFailsReviewAndLand(t *testing.T) {
	s, g, _, _, r := setup(t)
	s.GH = &badGatewayGH{g}
	g.pullErr = errPullRead
	if err := s.Review(context.Background(), r, 7, "openai", Options{}); !errors.Is(err, errPullRead) {
		t.Fatalf("review err=%v, want pull read", err)
	}
	if err := s.Land(context.Background(), r, 7, Options{}); !errors.Is(err, errPullRead) {
		t.Fatalf("land err=%v, want pull read", err)
	}
	if n := observeErrorRows(t, s, r.Name); n != 0 {
		t.Fatalf("observe-error rows=%d, want 0", n)
	}
}
