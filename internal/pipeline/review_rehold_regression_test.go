package pipeline

import (
	"context"
	"fmt"
	"testing"

	"github.com/mgh3326/mergewake/internal/github"
)

func TestRoundRehold_D5_RepeatsWithFreshEventAndBaseline(t *testing.T) {
	s, g, notifier, _, _, r := roundRuleSetup(t, 7)
	ctx := context.Background()
	g.feedback.Threads = []github.ReviewThread{ownFinding("T1", "high", 10)}
	release := github.IssueComment{User: github.PullUser{Login: "operator", Type: "User"}, Body: "Mergewake-Round-Hold: release"}
	for baseline, round := range []int{7, 10, 13} {
		var v gateVerdict
		if err := s.checkRoundHoldGate(ctx, r, g.pull, g.feedback, round, true, &v, false); err != nil || !held(&v) {
			t.Fatalf("round %d: expected hold, reasons=%v, error=%v", round, v.Reasons, err)
		}
		if got := s.loadRoundRuleState(r.Name, g.pull.Number).HoldCommentCount; got != baseline {
			t.Fatalf("round %d: baseline=%d, want %d", round, got, baseline)
		}
		for range 2 {
			if err := s.sendRoundHoldDecision(ctx, r, g.pull, g.feedback, round, Options{}); err != nil {
				t.Fatal(err)
			}
		}
		wantID := fmt.Sprintf("mergewake-round-hold-%s-%d-%d", r.Name, g.pull.Number, round)
		if len(notifier.events) != baseline+1 || notifier.events[baseline].ID != wantID ||
			notifier.events[baseline].Type != "decision" {
			t.Fatalf("round %d: expected one decision with ID %s, got %+v", round, wantID, notifier.events)
		}
		g.issueComments = append(g.issueComments, release)
		v = gateVerdict{}
		if err := s.checkRoundHoldGate(ctx, r, g.pull, g.feedback, round, true, &v, false); err != nil || held(&v) {
			t.Fatalf("round %d: expected release, reasons=%v, error=%v", round, v.Reasons, err)
		}
	}
}
