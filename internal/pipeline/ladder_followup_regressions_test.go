package pipeline

import (
	"context"
	"testing"
	"time"

	"github.com/mgh3326/mergewake/internal/github"
	"github.com/mgh3326/mergewake/internal/integrations"
)

// Regression tests for the deferred ladder findings. They use only identifiers
// that exist on the base commit, so this file runs against base to show which
// tests fail there.

// ladderFindingsTo counts the findings events sent to lane.
func ladderFindingsTo(events []integrations.Event, lane string) int {
	count := 0
	for _, e := range events {
		if e.Type == "findings" && e.Lane == lane {
			count++
		}
	}
	return count
}

// An escalate-author refusal with no recognized code ends the step. Its batch
// must not wait behind the queued consult, since no later pass can expire it.
func TestLadderUnrecognizedRefusalReleasesPendingConsultBatch(t *testing.T) {
	s, g, n, _, run, hub, r, now := hubConsultSetup(t, 5)
	ladder := &roundRuleRunner{fakeRunner: run.inner.(*fakeRunner)}
	run.inner = ladder
	g.feedback.Threads = []github.ReviewThread{ownFinding("T1", "high", 10)}
	nowAt := *now
	if err := s.saveRoundRuleState(r.Name, 7, roundRuleState{
		LadderOwed: true, LadderOwedSince: nowAt.Add(-time.Minute),
		HubConsultOwed: true, HubConsultPosted: true, HubConsultID: "c-1", HubConsultHead: shaA,
		HubConsultState: "queued", HubConsultRound: 5, HubConsultAt: nowAt,
	}); err != nil {
		t.Fatal(err)
	}
	hub.rows["c-1"] = reapConsultQueued()
	ladder.escalateRC, ladder.escalateOutput = 2, "panewire: the step cannot land\n"
	deliver(t, s, r)
	if got := ladderFindingsTo(n.events, "w-7"); got != 1 {
		t.Fatalf("author batch sent %d times after a terminal refusal, want 1 (events=%+v)", got, n.events)
	}
	if got := s.loadRoundRuleState(r.Name, 7); !got.HubConsultOwed || got.HubConsultDone {
		t.Fatalf("pending consult was consumed by the refusal release: %+v", got)
	}
}

// A ladder retry that lands after the hold expired hands the batch to the
// successor. The handoff carries no consult outcome, so the consult still
// queued must stay owed, with its directive unsent, for a later delivery.
func TestLadderLandingKeepsQueuedConsultOwedWhenHoldExpired(t *testing.T) {
	s, g, _, _, run, hub, r, now := hubConsultSetup(t, 5)
	run.inner = &roundRuleRunner{fakeRunner: run.inner.(*fakeRunner)}
	g.feedback.Threads = []github.ReviewThread{ownFinding("T1", "high", 10)}
	nowAt := *now
	if err := s.saveRoundRuleState(r.Name, 7, roundRuleState{
		LadderOwed: true, LadderOwedSince: nowAt.Add(-46 * time.Minute), LadderHoldExpired: true,
		HubConsultOwed: true, HubConsultPosted: true, HubConsultID: "c-1", HubConsultHead: shaA,
		HubConsultState: "queued", HubConsultRound: 5, HubConsultAt: nowAt,
	}); err != nil {
		t.Fatal(err)
	}
	hub.rows["c-1"] = reapConsultQueued()
	deliver(t, s, r)
	got := s.loadRoundRuleState(r.Name, 7)
	if !got.LadderLanded {
		t.Fatalf("escalate-author did not land; state=%+v", got)
	}
	if !got.HubConsultOwed || got.HubConsultDone || got.directiveSent() {
		t.Fatalf("landing consumed the queued consult: owed=%t done=%t directiveSent=%t", got.HubConsultOwed, got.HubConsultDone, got.directiveSent())
	}
}

// A design dispute whose trailer names the design lane stays on that lane when
// no author is bound: the route's fallback to the same trailer proves nothing.
func TestDesignDisputeWithoutBoundAuthorKeepsTrailerLane(t *testing.T) {
	s, g, n, sink, _, r := roundRuleSetup(t, 4)
	r.Lane = "repo-owner"
	g.pull.Body = "Mergewake-Task: 2481\nMergewake-Notify-Lane: design-lane"
	delete(sink.jobs, "2481")
	lane, _, sent, err := s.verdictEvent(context.Background(), r, g.pull, "blocked", "outside dispute", "outside dispute", false, false, true, true, nil)
	if err != nil || !sent || lane != "design-lane" || len(n.events) != 1 || n.events[0].Lane != "design-lane" {
		t.Fatalf("design dispute route = %q sent=%t err=%v events=%+v; want design-lane", lane, sent, err, n.events)
	}
}

// A rejected author trailer must not skip the task lane: with the task lane and
// the job's owner both on design-lane, the owner is design-lane, not the repo lane.
func TestLadderOwnerLaneRejectedTrailerFallsThroughToTaskLane(t *testing.T) {
	s, g, _, sink, _, r := roundRuleSetup(t, 4)
	r.Lane = "repo-owner"
	g.pull.Body = "Mergewake-Task: 2481\nMergewake-Notify-Lane: w-7"
	sink.lanes["2481"] = "design-lane"
	sink.recs["w-7"] = integrations.JobRecord{State: "completed", Role: "worker", Label: "w-7", OwnerLane: "design-lane"}
	if got := s.ladderOwnerLane(context.Background(), r, g.pull); got != "design-lane" {
		t.Fatalf("ladder owner lane = %q after a rejected trailer, want design-lane", got)
	}
}

// A hold-extended audit is written only when findings are held. A pass past
// the bound with nothing held must not use up the one audit per PR.
func TestLadderHoldExtendedNotAuditedWithoutHeldFindings(t *testing.T) {
	s, g, _, _, run, r := roundRuleSetup(t, 5)
	start := *fixedClock(s)
	// An owed step, busy-deferred 25 minutes ago, with nothing held yet.
	if err := s.saveRoundRuleState(r.Name, 7, roundRuleState{
		LadderOwed: true, LadderOwedSince: start.Add(-25 * time.Minute), LadderDeferredReason: "busy",
	}); err != nil {
		t.Fatal(err)
	}
	run.escalateRC, run.escalateOutput = 124, ladderDeferredPending
	deliver(t, s, r)
	if got := auditCount(t, s, r.Name, "ladder-hold-extended"); got != 0 {
		t.Fatalf("extended audits on a pass with nothing held = %d, want 0", got)
	}

	g.feedback.Threads = []github.ReviewThread{ownFinding("T1", "high", 10)}
	deliver(t, s, r)
	if got := auditCount(t, s, r.Name, "ladder-hold-extended"); got != 1 {
		t.Fatalf("extended audits once findings are held = %d, want 1", got)
	}
}

// A pass that lands the successor must not resend the prior delivery to the
// old author: the successor already holds those findings.
func TestLadderLandingPassDoesNotResendToOldAuthor(t *testing.T) {
	s, g, n, _, run, r := roundRuleSetup(t, 5)
	now := fixedClock(s)
	g.feedback.Threads = []github.ReviewThread{ownFinding("T1", "high", 10)}
	if err := s.saveDeliveries(r.Name, 7, []findingsDelivery{{
		ID: "prior", PR: 7, Head: shaA, Scope: "author",
		Lane: "w-7", Owner: "integrator", Text: "[mergewake] FINDINGS for lane w-7:",
		SentAt: now.Add(-16 * time.Minute), Heads: []string{shaA},
	}}); err != nil {
		t.Fatal(err)
	}
	run.escalateRC, run.escalateOutput = 0, ""
	deliver(t, s, r)
	if calls, _, _ := escalateSnapshot(run); calls != 1 {
		t.Fatalf("ladder calls = %d, want the landing call", calls)
	}
	for _, event := range n.events {
		if event.ID == "prior-resend" {
			t.Fatalf("landing pass resent the prior delivery to the old author (lane %s)", event.Lane)
		}
	}
}

// A busy deferral is the reason the hold lasts past ladderHoldBound. When the
// next pass makes no attempt (no job is bound), that stale reason must not keep
// the hold for the rest of the busy bound.
func TestLadderNoJobPassDoesNotKeepStaleBusyHold(t *testing.T) {
	s, g, _, sink, run, r := roundRuleSetup(t, 5)
	now := fixedClock(s)
	g.feedback.Threads = []github.ReviewThread{ownFinding("T1", "high", 10)}
	run.escalateRC, run.escalateOutput = 124, ladderDeferredPending
	deliver(t, s, r)

	*now = now.Add(30 * time.Minute)
	delete(sink.jobs, "2481")
	deliver(t, s, r)
	if st := s.loadRoundRuleState(r.Name, 7); st.ladderHoldActive(*now) {
		t.Fatalf("stale busy reason held the owed step with no attempt made: %+v", st)
	}
}

// The round rule stats count a ladder call, and ladder-no-job is bookkeeping:
// it is not an escalate-author call.
func TestRoundRuleStatsLadderNoJobIsNotACall(t *testing.T) {
	if isRoundRuleCall("ladder-no-job") {
		t.Fatal("ladder-no-job counted as a round ladder call")
	}
}
