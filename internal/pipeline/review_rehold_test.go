package pipeline

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/mgh3326/mergewake/internal/github"
)

func TestRoundReholdSchedule(t *testing.T) {
	type evaluation struct {
		round      int
		unreviewed bool
		finding    string
		wantHeld   bool
	}
	for _, tt := range []struct {
		name        string
		first       int
		release     int
		step        int
		legacy      bool
		evaluations []evaluation
	}{
		{"D3_NegativeKeepsSingleHold", 7, 7, -1, false, []evaluation{
			{round: 10}, {round: 13}, {round: 20},
		}},
		{"D5_LateFirstHoldUsesActualRound", 8, 8, 0, false, []evaluation{
			{round: 10}, {round: 11, wantHeld: true},
		}},
		{"D5_CustomInterval", 7, 7, 2, false, []evaluation{
			{round: 8}, {round: 9, wantHeld: true},
		}},
		{"D6_WaitsForIntervalAndReviewedRound", 7, 7, 0, false, []evaluation{
			{round: 8}, {round: 9}, {round: 10, unreviewed: true}, {round: 10, wantHeld: true},
		}},
		{"D6_WaitsForRoundAfterRelease", 7, 10, 0, false, []evaluation{
			{round: 10}, {round: 11, wantHeld: true},
		}},
		{"D7_PassAndEmptyFindingsDoNotReset", 7, 7, 0, false, []evaluation{
			{round: 10, finding: "low"}, {round: 11, finding: "none"}, {round: 12, wantHeld: true},
		}},
		{"D9_LegacyReleasedAt15", 15, 15, 0, true, []evaluation{
			{round: 16}, {round: 17}, {round: 18, wantHeld: true}, {round: 19},
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s, g, _, _, _, r := roundRuleSetup(t, tt.first)
			s.Config.Review.RoundRule.ReholdEvery = tt.step
			ctx := context.Background()
			g.feedback.Threads = []github.ReviewThread{ownFinding("T1", "high", 10)}
			evaluate := func(round int, reviewed, wantHeld bool) {
				t.Helper()
				var v gateVerdict
				if err := s.checkRoundHoldGate(ctx, r, g.pull, g.feedback, round, reviewed, &v, false); err != nil || held(&v) != wantHeld {
					t.Fatalf("round %d: held=%v, want %v, reasons=%v, err=%v", round, held(&v), wantHeld, v.Reasons, err)
				}
			}
			release := github.IssueComment{User: github.PullUser{Login: "operator", Type: "User"}, Body: "Mergewake-Round-Hold: release"}
			if tt.legacy {
				if err := s.saveRoundRuleState(r.Name, g.pull.Number, roundRuleState{
					Round5Held: true, Round5Released: true, Round5EventSent: true,
				}); err != nil {
					t.Fatal(err)
				}
			} else {
				evaluate(tt.first, true, true)
			}
			g.issueComments = append(g.issueComments, release)
			evaluate(tt.release, true, false)
			st := s.loadRoundRuleState(r.Name, g.pull.Number)
			if st.HoldCount != 1 || st.HoldRound != tt.first || st.HoldReleaseRound != tt.release {
				t.Fatalf("initial hold and release = %d/%d/%d, want 1/%d/%d", st.HoldCount, st.HoldRound, st.HoldReleaseRound, tt.first, tt.release)
			}
			for _, ev := range tt.evaluations {
				switch ev.finding {
				case "none":
					g.feedback.Threads = nil
				case "low":
					g.feedback.Threads = []github.ReviewThread{ownFinding("T1", "low", 10)}
				default:
					g.feedback.Threads = []github.ReviewThread{ownFinding("T1", "high", 10)}
				}
				evaluate(ev.round, !ev.unreviewed, ev.wantHeld)
				if ev.wantHeld {
					st := s.loadRoundRuleState(r.Name, g.pull.Number)
					if st.HoldCount != 2 || st.HoldRound != ev.round {
						t.Fatalf("re-hold at %d persisted hold %d at round %d", ev.round, st.HoldCount, st.HoldRound)
					}
					g.issueComments = append(g.issueComments, release)
					evaluate(ev.round, true, false)
				}
			}
		})
	}
}

func TestRoundHold_D4_FirstHoldUsesThresholdEventID(t *testing.T) {
	s, g, notifier, _, _, r := roundRuleSetup(t, 8)
	g.feedback.Threads = []github.ReviewThread{ownFinding("T1", "high", 10)}
	ctx := context.Background()
	if err := s.NotifyPR(ctx, r, g.pull.Number, Options{}); err != nil {
		t.Fatal(err)
	}
	wantID := fmt.Sprintf("mergewake-round-hold-%s-%d-7", r.Name, g.pull.Number)
	for _, e := range notifier.events {
		if e.ID == wantID && e.Type == "decision" && strings.Contains(e.Text, "hold 1 at round 8") {
			return
		}
	}
	t.Fatalf("missing first hold event with ID %s and round 8 label: %+v", wantID, notifier.events)
}

func TestRoundRehold_D8_FreshReleaseOnlyAndD12_Audit(t *testing.T) {
	s, g, _, _, _, r := roundRuleSetup(t, 10)
	ctx := context.Background()
	g.feedback.Threads = []github.ReviewThread{ownFinding("T1", "high", 10)}
	var out bytes.Buffer
	s.Out = &out
	evaluate := func(round int, wantHeld bool) {
		t.Helper()
		var v gateVerdict
		if err := s.checkRoundHoldGate(ctx, r, g.pull, g.feedback, round, true, &v, false); err != nil || held(&v) != wantHeld {
			t.Fatalf("round %d: held=%v, want %v, err=%v", round, held(&v), wantHeld, err)
		}
	}
	release := github.IssueComment{User: github.PullUser{Login: "operator", Type: "User"}, Body: "Mergewake-Round-Hold: release"}
	evaluate(7, true)
	g.issueComments = append(g.issueComments, release)
	evaluate(7, false)
	evaluate(10, true)
	evaluate(10, true)
	if !s.isRoundHoldActive(ctx, r, g.pull) {
		t.Fatal("review accepted the release comment from hold 1")
	}
	g.issueComments = append(g.issueComments, release)
	if s.isRoundHoldActive(ctx, r, g.pull) {
		t.Fatal("review did not accept a fresh release for hold 2")
	}
	st := s.loadRoundRuleState(r.Name, g.pull.Number)
	if st.HoldReleaseRound != 10 || !st.Round5Released {
		t.Fatalf("review-path release was not persisted with its round and alias: %+v", st)
	}

	want := []string{
		"round-hold/7/1/7/", "round-hold-release/7/1/0/operator",
		"round-hold/7/2/10/", "round-hold-release/7/2/0/operator",
	}
	var got []string
	for _, line := range strings.Split(strings.TrimSpace(out.String()), "\n") {
		var row struct {
			Command string
			Value   struct {
				PR, Hold, Round int
				By              string
			}
		}
		if err := json.Unmarshal([]byte(line), &row); err != nil {
			t.Fatal(err)
		}
		got = append(got, fmt.Sprintf("%s/%d/%d/%d/%s", row.Command, row.Value.PR, row.Value.Hold, row.Value.Round, row.Value.By))
	}
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("audit rows = %v, want %v", got, want)
	}
}

func TestRoundHoldDecisionText(t *testing.T) {
	s, g, notifier, _, _, r := roundRuleSetup(t, 10)
	ctx := context.Background()
	st := roundRuleState{HoldHeld: true, HoldCount: 2, HoldRound: 10}
	if err := s.saveRoundRuleState(r.Name, g.pull.Number, st); err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct {
		name, path  string
		wantFinding bool
	}{
		{"D10_TakeOutChoiceBeforeConsult", "review.go", true},
		{"D11_DropsDetailsBeforeChoices", strings.Repeat("경", findingsLaneText), false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			g.feedback.Threads = []github.ReviewThread{ownFinding("T1", "high", 10)}
			g.feedback.Threads[0].Path = tt.path
			notifier.events = nil
			if err := s.saveRoundRuleState(r.Name, g.pull.Number, st); err != nil {
				t.Fatal(err)
			}
			if err := s.sendRoundHoldDecision(ctx, r, g.pull, g.feedback, 10, Options{}); err != nil {
				t.Fatal(err)
			}
			if len(notifier.events) != 1 {
				t.Fatalf("got %d events, want 1", len(notifier.events))
			}
			text := notifier.events[0].Text
			const choices = "choices: 1) take the part that keeps drawing critical/high findings out of the PR: back to main's behaviour, its own ticket, the rest merges (one redesign of that part inside the PR at most; after it, take it out) or 2) one SS consult on the design | reply with PR comment: Mergewake-Round-Hold: release"
			if !strings.Contains(text, "hold 2 at round 10 (re-hold every 3 rounds after a release)") ||
				!strings.HasSuffix(text, choices) || len(text) > findingsLaneText ||
				strings.Contains(text, "finding 1:") != tt.wantFinding {
				t.Fatalf("unexpected hold decision (%d bytes): %q", len(text), text)
			}
		})
	}
}
