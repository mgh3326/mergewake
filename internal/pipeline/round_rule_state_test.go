package pipeline

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/mgh3326/mergewake/internal/github"
	"github.com/mgh3326/mergewake/internal/policy"
)

// corruptRoundRuleState leaves a file that exists and does not decode, and
// returns a check that nothing replaced it.
func corruptRoundRuleState(t *testing.T, s *Service, repo string, pr int) func() {
	t.Helper()
	const body = `{"hold_count": 1, "round5`
	path := s.roundRuleFile(repo, pr)
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return func() {
		t.Helper()
		if got, err := os.ReadFile(path); err != nil || string(got) != body {
			t.Fatalf("the unreadable state was replaced: %q, %v", got, err)
		}
	}
}

// A state file that cannot be read may hold a round hold. With every finding
// answered nothing else blocks the PR, so reading it as empty would merge it.
func TestUnreadableRoundRuleStateHoldsTheGate(t *testing.T) {
	s, g, _, _, _, r := roundRuleSetup(t, 7)
	p := policy.Policy{ReviewGate: &policy.ReviewGate{Land: "graded"}}
	g.feedback.Threads = nil
	kept := corruptRoundRuleState(t, s, r.Name, g.pull.Number)

	v, err := s.mergeGate(context.Background(), r, g.pull, p, shaB)
	if err == nil {
		t.Fatalf("gate state = %q with an unreadable round state, want an error", v.State)
	}
	if !strings.Contains(err.Error(), s.roundRuleFile(r.Name, g.pull.Number)) {
		t.Fatalf("error does not name the file to repair: %v", err)
	}
	if !s.isRoundHoldActive(context.Background(), r, g.pull) {
		t.Fatal("an unreadable round state let a review start")
	}
	kept()
}

func TestUnreadableRoundRuleStateStopsDelivery(t *testing.T) {
	s, g, n, _, runner, r := roundRuleSetup(t, 7)
	g.feedback.Threads = []github.ReviewThread{ownFinding("T1", "high", 10)}
	kept := corruptRoundRuleState(t, s, r.Name, g.pull.Number)

	if err := s.DeliverFindings(context.Background(), r, g.pull.Number, Options{}); err == nil {
		t.Fatal("DeliverFindings reported no error for an unreadable round state")
	}
	if n.count != 0 {
		t.Fatalf("delivered on an unreadable round state: %+v", n.events)
	}
	var st roundRuleState
	s.escalateAuthorLadder(context.Background(), r, g.pull, g.feedback, Options{}, 5, true, &st)
	if runner.escalateCalls != 0 {
		t.Fatalf("called panewire %d time(s) on an unreadable round state", runner.escalateCalls)
	}
	kept()
}

// A lost write makes the next pass decide on old state, so it is audited.
func TestFailedRoundRuleSaveIsAudited(t *testing.T) {
	s, g, _, _, _, r := roundRuleSetup(t, 7)
	// A directory where the file belongs refuses the write for every user.
	if err := os.MkdirAll(filepath.Join(s.roundRuleFile(r.Name, g.pull.Number), "x"), 0o700); err != nil {
		t.Fatal(err)
	}
	if s.keepRoundRuleState(r.Name, g.pull.Number, roundRuleState{}, false) {
		t.Fatal("a refused write was reported as kept")
	}
	b, err := os.ReadFile(filepath.Join(s.state(r.Name), "decisions.jsonl"))
	if err != nil || !strings.Contains(string(b), `"round-rule-state-error"`) {
		t.Fatalf("no audit row for the failed write: %s, %v", b, err)
	}
}

// loadRoundRuleState reads the state for a test's assertions, where a file that
// does not decode fails whatever the test expects of it.
func (s *Service) loadRoundRuleState(repo string, pr int) roundRuleState {
	st, err := s.readRoundRuleState(repo, pr)
	if err != nil {
		panic(err)
	}
	return st
}
