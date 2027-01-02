package pipeline

import (
	"context"
	"strings"
	"testing"

	"github.com/mgh3326/mergewake/internal/github"
)

// runGH answers CheckEvidence with the link and, when set, the state a test
// gives a check, as a read that lands after the gate's own.
type runGH struct {
	*fakeGH
	urls   map[string]string
	states map[string]github.CI
}

func (g *runGH) CheckEvidence(ctx context.Context, repo, sha string, required []string) ([]github.CheckEvidence, error) {
	out, e := g.fakeGH.CheckEvidence(ctx, repo, sha, required)
	for i := range out {
		out[i].URL = g.urls[out[i].Name]
		if st, ok := g.states[out[i].Name]; ok {
			out[i].State = st
		}
	}
	return out, e
}

func failedRunSetup(t *testing.T) (*runGH, *fakeNotifier, func()) {
	t.Helper()
	s, g, n, r := notifySetup(t)
	g.required = []string{"vet", "test"}
	g.checkNames = map[string]map[string]github.CI{shaA: {"vet": github.Red, "test": github.Green}}
	rg := &runGH{fakeGH: g, urls: map[string]string{"vet": "https://checks.example/runs/1"}, states: map[string]github.CI{}}
	s.GH = rg
	return rg, n, func() {
		t.Helper()
		// A fresh service each time: the sent keys must survive a restart.
		restarted := *s
		if e := restarted.NotifyPR(context.Background(), r, 7, Options{}); e != nil {
			t.Fatal(e)
		}
	}
}

// A required check that fails again on the same head in a newer run is told
// once per run, and the notice names the run.
func TestNotifyFailedCheckOncePerRun(t *testing.T) {
	g, n, poll := failedRunSetup(t)
	poll()
	poll()
	if n.count != 1 || !strings.Contains(lastEvent(t, n), "| check_failed:vet (https://checks.example/runs/1) |") {
		t.Fatalf("first run: %+v", n.events)
	}
	g.checkNames[shaA]["vet"] = github.Pending
	poll()
	if n.count != 1 {
		t.Fatalf("the rerun in progress was told: %+v", n.events)
	}
	g.checkNames[shaA]["vet"] = github.Red
	g.urls["vet"] = "https://checks.example/runs/2"
	poll()
	poll()
	if n.count != 2 || !strings.Contains(lastEvent(t, n), "| check_failed:vet (https://checks.example/runs/2) |") {
		t.Fatalf("second run: %+v", n.events)
	}
	if n.events[0].ID == n.events[1].ID {
		t.Fatalf("both runs share the event id %s: the receiver would drop the second", n.events[0].ID)
	}
	if n.events[0].Lane != n.events[1].Lane || n.events[0].Type != n.events[1].Type {
		t.Fatalf("the second run changed route or type: %+v", n.events)
	}
}

// A check with no link keeps the bare reason and is told once per head.
func TestNotifyFailedCheckWithoutLinkStaysBare(t *testing.T) {
	g, n, poll := failedRunSetup(t)
	g.urls = nil
	poll()
	poll()
	if n.count != 1 || !strings.Contains(lastEvent(t, n), "| check_failed:vet |") {
		t.Fatalf("%+v", n.events)
	}
}

// When the check has moved on since the gate read it, this pass sends nothing
// and keeps no key; the next pass tells the verdict it finds.
func TestNotifyFailedCheckThatMovedOnWaits(t *testing.T) {
	g, n, poll := failedRunSetup(t)
	g.states["vet"] = github.Pending
	poll()
	if n.count != 0 {
		t.Fatalf("a stale failure was told: %+v", n.events)
	}
	delete(g.states, "vet")
	poll()
	if n.count != 1 {
		t.Fatalf("the failure was not told on the next pass: %+v", n.events)
	}
}
