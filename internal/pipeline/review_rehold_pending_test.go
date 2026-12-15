package pipeline

import (
	"context"
	"errors"
	"testing"

	"github.com/mgh3326/mergewake/internal/github"
	"github.com/mgh3326/mergewake/internal/policy"
)

func TestRoundReholdPendingChecksStillHoldCompletedRound(t *testing.T) {
	s, g, r := releasedRoundHoldAtTen(t)
	g.checkNames = map[string]map[string]github.CI{g.pull.Head.SHA: {"vet": github.Pending}}

	p := policy.Policy{RequiredChecks: []string{"vet"}, ReviewGate: &policy.ReviewGate{Land: "graded"}}
	v, err := s.mergeGate(context.Background(), r, g.pull, p, shaB)
	if err != nil {
		t.Fatal(err)
	}
	if got := v.Status.Checks[0].State; got != "pending" {
		t.Fatalf("required check state = %s, want pending", got)
	}
	if !held(&v) || v.State != "blocked" {
		t.Fatalf("pending check skipped hold at completed round 10: %s %v", v.State, v.Reasons)
	}
	st := s.loadRoundRuleState(r.Name, g.pull.Number)
	if st.HoldCount != 2 || st.HoldRound != 10 || st.released() {
		t.Fatalf("round 10 hold not persisted: hold=%d round=%d released=%v", st.HoldCount, st.HoldRound, st.released())
	}

	pushHead(g, shaC, "patch-11", 11, false)
	if err := s.Review(context.Background(), r, g.pull.Number, "openai", Options{}); !errors.Is(err, ErrReviewHeld) {
		t.Fatalf("next head escaped the round hold: %v", err)
	}
}
