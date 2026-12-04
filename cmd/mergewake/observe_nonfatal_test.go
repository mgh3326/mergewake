package main

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/mgh3326/mergewake/internal/config"
	"github.com/mgh3326/mergewake/internal/daemon"
	"github.com/mgh3326/mergewake/internal/pipeline"
)

// GitHub answers 502 for the Actions runs the outcome observation reads. The
// daemon still reviews the PR: the observation failure stays in the pass's
// errors and leaves one observe-error row, and the review does not fail on it.
func TestEngineObservationFailureDoesNotFailReview(t *testing.T) {
	f := newParallelFixture(t, 1, 0)
	f.hub.actionsDown = true
	close(f.runner.release)
	e := newPREngine(f.s, f.gh, pipeline.Options{}, []config.Repo{f.repo}, nil, nil, nil)
	w := daemon.Work{Key: daemon.PRKey{Repo: f.repo.Name, PR: 1}}
	errs, res := e.evaluate(context.Background(), f.repo, w)
	if res.gone {
		t.Fatal("PR 1 left the open evaluation set")
	}
	// The fixture has no merge endpoint, so the daemon's land step reports a
	// 405 of its own; the test counts only the observation's 502.
	bad := 0
	for _, err := range errs {
		if strings.Contains(err.Error(), "502") {
			bad++
		}
	}
	if bad != 1 {
		t.Fatalf("observation errors=%d, want 1: %v", bad, errs)
	}
	f.runner.mu.Lock()
	started := f.runner.started
	f.runner.mu.Unlock()
	if started != 1 {
		t.Fatalf("reviewer spawns=%d, want 1: the review did not go on", started)
	}
	rows, err := os.ReadFile(filepath.Join(f.s.Config.StateDir, f.repo.Name, "decisions.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	if n := strings.Count(string(rows), `"command":"observe-error"`); n != 1 {
		t.Fatalf("observe-error rows=%d, want 1: %s", n, rows)
	}
}
