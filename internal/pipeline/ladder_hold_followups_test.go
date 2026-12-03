package pipeline

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/mergewake/internal/github"
	"github.com/mgh3326/mergewake/internal/integrations"
	"github.com/mgh3326/mergewake/internal/prstatus"
	"github.com/mgh3326/mergewake/internal/reap"
)

func TestLadderHoldStopsAuthorFollowupResends(t *testing.T) {
	s, _, n, _, _, r := roundRuleSetup(t, 4)
	now := s.now()
	s.Now = func() time.Time { return now }
	st := roundRuleState{LadderOwed: true, LadderOwedSince: now.Add(-time.Minute)}
	if err := s.saveRoundRuleState(r.Name, 7, st); err != nil {
		t.Fatal(err)
	}
	ledger := []findingsDelivery{{ID: "prior", PR: 7, Head: shaA, Scope: "author", Threads: []string{"T1"}, Lane: "w-7", SentAt: now.Add(-16 * time.Minute), Text: "[mergewake] FINDINGS for lane w-7:"}}
	changed, err := s.followUpDeliveries(context.Background(), r, github.Pull{Number: 7, Head: github.Ref{SHA: shaA}}, github.ReviewFeedback{Threads: []github.ReviewThread{ownFinding("T1", "high", 1)}}, ledger, Options{}, nil, false)
	if err != nil {
		t.Fatal(err)
	}
	if n.count != 0 {
		t.Fatalf("active hold sent an author resend: changed=%t events=%+v", changed, n.events)
	}
	if n.reads == 0 {
		t.Fatal("active hold skipped ACK reads")
	}
}

func TestLadderFirstOwedPassStopsDueFollowupResend(t *testing.T) {
	s, g, n, _, run, r := roundRuleSetup(t, 5)
	now := s.now()
	s.Now = func() time.Time { return now }
	g.feedback.Threads = []github.ReviewThread{ownFinding("T1", "high", 10)}
	if err := s.saveDeliveries(r.Name, 7, []findingsDelivery{{
		ID: "prior", PR: 7, Head: shaA, Scope: "author",
		Lane: "w-7", Owner: "integrator", Text: "[mergewake] FINDINGS for lane w-7:",
		SentAt: now.Add(-16 * time.Minute), Heads: []string{shaA},
	}}); err != nil {
		t.Fatal(err)
	}
	run.escalateRC = 124
	run.escalateOutput = ladderDeferredPending
	deliver(t, s, r)
	if calls, _, _ := escalateSnapshot(run); calls != 1 {
		t.Fatalf("ladder calls = %d, want first owed call", calls)
	}
	if n.reads == 0 {
		t.Fatal("prior delivery ACK was not processed")
	}
	for _, event := range n.events {
		if event.ID == "prior-resend" {
			t.Fatalf("first ladder pass resent a prior author delivery (%s)", event.ID)
		}
	}
	if !s.loadRoundRuleState(r.Name, 7).ladderOwedNow() {
		t.Fatal("first ladder pass did not persist the owed state before follow-ups")
	}
}

func TestLadderReleasePrecedesPendingConsultForBatch(t *testing.T) {
	s, g, n, _, _, hub, r, now := hubConsultSetup(t, 5)
	g.feedback.Threads = []github.ReviewThread{ownFinding("T1", "high", 10)}
	nowAt := *now
	st := roundRuleState{
		LadderOwed: true, LadderOwedSince: nowAt.Add(-21 * time.Minute),
		LadderBusy: true, LadderAttemptHead: shaA,
		LadderHeldFindings: map[string]int{shaA: 1},
		HubConsultOwed:     true, HubConsultPosted: true, HubConsultID: "c-1", HubConsultHead: shaA,
		HubConsultState: "queued", HubConsultRound: 5, HubConsultAt: nowAt,
	}
	if err := s.saveRoundRuleState(r.Name, 7, st); err != nil {
		t.Fatal(err)
	}
	hub.rows["c-1"] = reapConsultQueued()
	deliver(t, s, r)
	if n.count != 1 || len(mustDeliveries(t, s, r.Name)) != 1 {
		t.Fatalf("released ladder batch stayed behind pending consult: events=%+v ledger=%+v", n.events, mustDeliveries(t, s, r.Name))
	}
	if got := s.loadRoundRuleState(r.Name, 7); !got.HubConsultOwed || got.HubConsultDone {
		t.Fatalf("pending consult outcome was consumed by release: %+v", got)
	}
}

func reapConsultQueued() reap.ConsultRow { return reap.ConsultRow{ID: "c-1", State: "queued"} }

func TestRoundRuleStatsExcludeHoldBookkeepingAndCountTransientRefusal(t *testing.T) {
	for _, command := range []string{"ladder-hold", "ladder-hold-expired", "ladder-hold-extended", "ladder-owner-copy", "ladder-owner-findings"} {
		if isRoundRuleCall(command) {
			t.Errorf("%q counted as a ladder call", command)
		}
	}
	row := RoundRuleStatsRow{RefusedByCode: map[string]int{}}
	countRoundRuleStat(&row, roundRuleStatsLine{Command: "ladder-transient-retry", Value: struct {
		PR   int    `json:"pr"`
		Code string `json:"code"`
	}{PR: 7, Code: "staged_expired"}})
	if row.Calls != 1 || row.Refused != 1 || row.RefusedByCode["staged_expired"] != 1 {
		t.Fatalf("transient retry stats = %+v, want one refusal under staged_expired", row)
	}
}

func TestLadderHoldPreservesKnownDesignDisputeAndRedirectsAuthor(t *testing.T) {
	for _, tc := range []struct{ name, destination, want string }{
		{"design lane", "design-lane", "design-lane"},
		{"author lane", "w-7", "design-lane"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, g, n, _, _, r := roundRuleSetup(t, 4)
			r.Lane = "design-lane"
			g.pull.Body = "Mergewake-Task: 2481\nMergewake-Notify-Lane: " + tc.destination
			now := s.now()
			if err := s.saveRoundRuleState(r.Name, 7, roundRuleState{LadderOwed: true, LadderOwedSince: now.Add(-time.Minute)}); err != nil {
				t.Fatal(err)
			}
			lane, _, sent, err := s.verdictEvent(context.Background(), r, g.pull, "blocked", "outside dispute", "outside dispute", false, false, true, true, nil)
			if err != nil || !sent || lane != tc.want || len(n.events) != 1 || n.events[0].Lane != tc.want {
				t.Fatalf("design dispute route = %q sent=%t err=%v events=%+v; want %q", lane, sent, err, n.events, tc.want)
			}
		})
	}
}

func TestLadderOwnerLaneUsesTaskAndJobOwnershipBeforeRepoFallback(t *testing.T) {
	s, g, _, sink, _, r := roundRuleSetup(t, 4)
	r.Lane = "repo-owner"
	g.pull.Body = "Mergewake-Task: 2481\nMergewake-Notify-Lane: design-lane"
	sink.lanes["2481"] = "design-lane"
	sink.recs["w-7"] = integrations.JobRecord{State: "completed", Role: "worker", Label: "w-7", OwnerLane: "design-lane"}
	if got := s.ladderOwnerLane(context.Background(), r, g.pull); got != "design-lane" {
		t.Fatalf("ladder owner lane = %q, want confirmed design-lane", got)
	}
	g.pull.Body = "Mergewake-Task: 2481\nMergewake-Notify-Lane: w-7"
	if got := s.ladderOwnerLane(context.Background(), r, g.pull); got == "w-7" {
		t.Fatal("accepted a trailer that points to the author")
	}
}

func TestLadderHoldStatusKeepsAuthorPendingCountOnOwnerRoute(t *testing.T) {
	s, g, _, sink, run, r := roundRuleSetup(t, 5)
	now := s.now()
	s.Now = func() time.Time { return now }
	delete(sink.jobs, "2481")
	g.pull.Body = "Mergewake-Task: 2481\nMergewake-Notify-Lane: operator-desk"
	g.feedback.Threads = []github.ReviewThread{ownFinding("T1", "high", 10)}
	run.escalateRC = 124
	run.escalateOutput = "PENDING reason=close binding unavailable"
	deliver(t, s, r)
	st := s.loadRoundRuleState(r.Name, 7)
	if got := st.LadderHeldFindings[shaA]; got != 1 {
		t.Fatalf("pending author findings recorded for owner route = %d, want 1 (state=%+v)", got, st)
	}
	s.recordStatus(r, g.pull, gateVerdict{}, now)
	status, err := prstatus.Read(s.Config.StateDir, r.Name, 7)
	if err != nil || !strings.Contains(strings.Join(status.Reasons, " "), "findings_held:1") {
		t.Fatalf("PR status reasons = %v, error = %v, want findings_held:1", status.Reasons, err)
	}
}
