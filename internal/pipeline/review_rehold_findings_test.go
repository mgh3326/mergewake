package pipeline

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/mgh3326/mergewake/internal/config"
	"github.com/mgh3326/mergewake/internal/github"
)

func releasedRoundHoldAtTen(t *testing.T) (*Service, *roundRuleGH, config.Repo) {
	t.Helper()
	s, g, _, _, _, r := roundRuleSetup(t, 10)
	g.feedback.Threads = []github.ReviewThread{ownFinding("T1", "high", 10)}
	g.issueComments = []github.IssueComment{{
		ID: 100, User: github.PullUser{Login: "operator", Type: "User"}, Body: "Mergewake-Round-Hold: release",
	}}
	if err := s.saveRoundRuleState(r.Name, g.pull.Number, roundRuleState{
		HoldHeld: true, HoldReleased: true, HoldEventSent: true, HoldCount: 1, HoldRound: 7, HoldReleaseRound: 7,
	}); err != nil {
		t.Fatal(err)
	}
	return s, g, r
}

func TestRoundReholdReleaseSurvivesDeletedBaselineComment(t *testing.T) {
	s, g, r := releasedRoundHoldAtTen(t)
	oldRelease := g.issueComments[0]
	oldRelease.ID = 99
	g.issueComments = append([]github.IssueComment{oldRelease}, g.issueComments...)
	if v := gateAfterComments(t, s, g, r); !held(v) {
		t.Fatalf("expected hold 2: %v", v.Reasons)
	}
	// Keep an older release around while removing the comment that was last
	// when the hold began. No old release or replacement chatter can lift it.
	g.issueComments = []github.IssueComment{oldRelease, {ID: 101, Body: "unrelated"}}
	if v := gateAfterComments(t, s, g, r); !held(v) {
		t.Fatalf("replacement chatter lifted hold 2: %v", v.Reasons)
	}
	freshRelease := oldRelease
	freshRelease.ID = 102
	g.issueComments = []github.IssueComment{oldRelease, freshRelease}
	if v := gateAfterComments(t, s, g, r); held(v) {
		t.Fatalf("fresh release after deleting the baseline comment was ignored: %v", v.Reasons)
	}
}

func TestRoundReholdDryRunDoesNotCommitPreview(t *testing.T) {
	for _, entry := range []string{"notify", "land"} {
		t.Run(entry, func(t *testing.T) {
			s, g, r := releasedRoundHoldAtTen(t)
			var out bytes.Buffer
			s.Out = &out
			o := Options{DryRun: true}
			run := s.NotifyPR
			if entry == "land" {
				run = s.Land
			}
			if err := run(context.Background(), r, g.pull.Number, o); err != nil {
				t.Fatal(err)
			}
			st := s.loadRoundRuleState(r.Name, g.pull.Number)
			if st.HoldCount != 1 || !st.released() || strings.Contains(out.String(), `"command":"round-hold"`) {
				t.Fatalf("dry run changed the hold or audited its creation: hold=%d released=%v audit=%s", st.HoldCount, st.released(), out.String())
			}
			if v := gateAfterComments(t, s, g, r); !held(v) {
				t.Fatalf("live gate did not apply the re-hold: %v", v.Reasons)
			}
		})
	}
}

func TestRoundHoldDecisionRetryKeepsOriginalThresholdID(t *testing.T) {
	s, g, notifier, _, _, r := roundRuleSetup(t, 7)
	g.feedback.Threads = []github.ReviewThread{ownFinding("T1", "high", 10)}
	if v := gateAfterComments(t, s, g, r); !held(v) {
		t.Fatalf("expected hold 1: %v", v.Reasons)
	}
	s.Config.Review.RoundRule.Hold = 10
	if err := s.NotifyPR(context.Background(), r, g.pull.Number, Options{}); err != nil {
		t.Fatal(err)
	}
	want := fmt.Sprintf("mergewake-round-hold-%s-%d-7", r.Name, g.pull.Number)
	for _, e := range notifier.events {
		if e.Type == "decision" && strings.HasPrefix(e.ID, "mergewake-round-hold-") {
			if e.ID != want {
				t.Fatalf("delayed first decision ID = %s, want %s", e.ID, want)
			}
			return
		}
	}
	t.Fatal("first hold decision missing")
}
