package pipeline

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/mgh3326/mergewake/internal/github"
	"github.com/mgh3326/mergewake/internal/integrations"
	"github.com/mgh3326/mergewake/internal/policy"
)

func TestLadderHoldLaterHeadWithOnlyUnansweredTriage(t *testing.T) {
	for _, release := range []string{"expiry", "terminal_refusal"} {
		t.Run(release, func(t *testing.T) {
			s, g, n, _, run, r := roundRuleSetup(t, 5)
			now := fixedClock(s)
			g.enabled = true
			g.policyExtra = gradedPolicy + "blocking:\n  - paths: ['**']\n    reason: effects\n"
			g.files = []policy.File{{Path: "tool", Kind: "modified"}}
			high := ownFinding("high", "high", 10)
			g.feedback.Threads = []github.ReviewThread{high}
			run.escalateRC, run.escalateOutput = 124, ladderDeferredPending
			deliver(t, s, r)

			high.IsResolved = true
			g.pull.Head.SHA = shaB
			g.refs[doneRef(7, shaB)] = true
			triage := ownFinding("triage", "medium", 20)
			triage.Comments[0].CommitSHA, triage.Comments[0].OriginalCommitSHA = shaB, shaB
			g.feedback.Threads = []github.ReviewThread{high, triage}
			p, err := s.Policy(context.Background(), r, shaB)
			if err != nil {
				t.Fatal(err)
			}
			v, err := s.mergeGate(context.Background(), r, g.pull, p, shaB)
			if err != nil || reasons(v) != "triage_unanswered:1" || len(v.Holds) != 0 {
				t.Fatalf("want only unanswered triage with empty holds, got %v, %v", v, err)
			}

			notify := func() {
				t.Helper()
				if err := s.NotifyPR(context.Background(), r, 7, Options{}); err != nil {
					t.Fatal(err)
				}
			}
			deliver(t, s, r)
			notify()
			for _, event := range n.events {
				if event.Lane == "w-7" {
					t.Errorf("worker interrupted during triage-only hold: %s", event.Text)
				}
			}

			if release == "expiry" {
				// Not busy, so the base bound applies; a busy deferral holds longer.
				run.escalateOutput = ladderPendingNotBusy
				*now = now.Add(ladderHoldBound)
			} else {
				run.escalateRC, run.escalateOutput = 2, "panewire: job_not_live: ended notified=owner-lane"
			}
			deliver(t, s, r)
			if rows := mustDeliveries(t, s, r.Name); len(rows) != 1 || rows[0].Lane != "w-7" || rows[0].Scope != "author" || !slices.Equal(rows[0].Threads, []string{"triage"}) {
				t.Fatalf("want one released worker batch for triage, got %+v", rows)
			}
			before := len(n.events)
			notify()
			notify()
			events := n.events[before:]
			if len(events) != 1 || events[0].Lane != "w-7" || !strings.Contains(events[0].Text, "BLOCKED") {
				t.Fatalf("release produced %d new events, want one worker BLOCKED", len(events))
			}
		})
	}
}

func TestLadderHoldClassifiesExplicitDestination(t *testing.T) {
	for _, lane := range []string{"w-7", "owner", "desk"} {
		t.Run(lane, func(t *testing.T) {
			s, g, n, sink, run, r := roundRuleSetup(t, 5)
			r.Lane, s.Config.Notifier.FallbackLane = "owner", "desk"
			g.enabled, g.policyExtra, g.findings = true, gradedPolicy, 1
			g.feedback.Threads = []github.ReviewThread{mwHigh("high", shaA, "https://example.test/pull/7#r1")}
			run.escalateRC, run.escalateOutput = 124, ladderDeferredPending
			deliver(t, s, r)
			delete(sink.jobs, "2481")
			g.pull.Body += "Mergewake-Notify-Lane: " + lane + "\n"
			deliver(t, s, r)
			if err := s.NotifyPR(context.Background(), r, 7, Options{}); err != nil {
				t.Fatal(err)
			}
			if lane == "w-7" {
				if len(n.events) != 0 {
					t.Fatalf("explicit worker received %d findings or verdict events during the hold", len(n.events))
				}
				return
			}
			var batch, verdict bool
			for _, event := range n.events {
				batch = batch || event.Type == "findings"
				verdict = verdict || strings.Contains(event.Text, "BLOCKED")
				if event.Lane != lane {
					t.Fatalf("event went to %q, want %q", event.Lane, lane)
				}
			}
			if !batch || !verdict {
				t.Fatalf("known owner destination received findings=%t and verdict=%t, want both", batch, verdict)
			}
		})
	}
}

type retryLadderNotifier struct {
	*ackNotifier
	attempts []integrations.Event
}

func (n *retryLadderNotifier) Notify(ctx context.Context, event integrations.Event) error {
	if strings.HasPrefix(event.ID, "mergewake-ladder-refusal-") {
		n.attempts = append(n.attempts, event)
		if len(n.attempts) == 1 {
			return errors.New("temporary emit failure")
		}
	}
	return n.ackNotifier.Notify(ctx, event)
}

func TestLadderTransientUnrelayedNoticeRetriesOnSameHead(t *testing.T) {
	for _, code := range []string{"pane_busy", "worktree_unreadable"} {
		t.Run(code, func(t *testing.T) {
			s, g, n, _, run, r := roundRuleSetup(t, 5)
			r.Lane = "owner"
			g.pull.Body += "Mergewake-Notify-Lane: w-7\n"
			g.feedback.Threads = []github.ReviewThread{ownFinding("T1", "high", 10)}
			retry := &retryLadderNotifier{ackNotifier: n}
			s.Notifier = retry
			run.escalateRC, run.escalateOutput = 2, "panewire: "+code+": handoff refused notified=none"

			deliver(t, s, r)
			if len(retry.attempts) != 1 || ladderNoticeCount(n) != 0 {
				t.Errorf("first pass made %d owner notice attempts and accepted %d, want 1 and 0", len(retry.attempts), ladderNoticeCount(n))
			}
			deliver(t, s, r)
			deliver(t, s, r)
			if len(retry.attempts) != 2 || ladderNoticeCount(n) != 1 {
				t.Errorf("same head made %d owner notice attempts and accepted %d, want 2 and 1", len(retry.attempts), ladderNoticeCount(n))
			} else if retry.attempts[0].ID != retry.attempts[1].ID || retry.attempts[1].Lane != "owner" {
				t.Fatalf("notice retry changed identity or missed owner: %+v", retry.attempts)
			}
			if calls, _, _ := escalateSnapshot(run); calls != 1 {
				t.Fatalf("same head made %d handoff calls, want 1", calls)
			}

			g.pull.Head.SHA = shaB
			g.refs[doneRef(7, shaB)] = true
			deliver(t, s, r)
			deliver(t, s, r)
			if calls, _, _ := escalateSnapshot(run); calls != 2 {
				t.Fatalf("new done head made %d total handoff calls, want 2", calls)
			}
			if len(retry.attempts) != 3 || ladderNoticeCount(n) != 2 || retry.attempts[1].ID == retry.attempts[2].ID {
				t.Fatalf("new attempt did not get a distinct notice, attempts=%d accepted=%d", len(retry.attempts), ladderNoticeCount(n))
			}
			if !s.loadRoundRuleState(r.Name, 7).ladderOwedNow() {
				t.Fatal("transient refusal settled the ladder")
			}
		})
	}
}

func TestLadderHoldOwnerCopyLeavesSameHeadAuthorDeliveryOwed(t *testing.T) {
	s, g, n, sink, run, r := roundRuleSetup(t, 5)
	now := fixedClock(s)
	g.enabled, g.policyExtra, g.findings = true, gradedPolicy, 1
	g.feedback.Threads = []github.ReviewThread{mwHigh("high", shaA, "https://example.test/pull/7#r1")}
	run.escalateRC, run.escalateOutput = 124, ladderDeferredPending
	notify := func() {
		t.Helper()
		if err := s.NotifyPR(context.Background(), r, 7, Options{}); err != nil {
			t.Fatal(err)
		}
	}
	deliver(t, s, r)
	job := sink.jobs["2481"]
	delete(sink.jobs, "2481")
	g.pull.Body += "Mergewake-Notify-Lane: " + s.deskLane() + "\n"
	for range 2 {
		deliver(t, s, r)
		notify()
	}
	if len(n.events) != 2 {
		t.Fatalf("desk received %d events, want one findings batch and one verdict", len(n.events))
	}
	for _, event := range n.events {
		n.acked[event.ID] = true
		if event.Lane != s.deskLane() {
			t.Fatal("owner copy missed desk")
		}
	}

	run.escalateOutput = ladderPendingNotBusy
	*now = now.Add(ladderHoldBound)
	deliver(t, s, r)
	notify()
	for _, event := range n.events {
		if event.Lane != s.deskLane() {
			t.Fatal("event missed desk before the binding returned")
		}
		n.acked[event.ID] = true
	}
	beforeRestore := len(n.events)
	sink.jobs["2481"] = job
	for range 2 {
		deliver(t, s, r)
		notify()
	}
	var findings, verdict int
	for _, event := range n.events[beforeRestore:] {
		if event.Lane != job {
			continue
		}
		if event.Type == "findings" {
			findings++
		}
		if event.Type == "blocked" {
			verdict++
		}
		for _, owner := range n.events[:beforeRestore] {
			if event.ID == owner.ID {
				t.Error("author event reused an owner event ID")
			}
		}
	}
	if findings != 1 || verdict != 1 {
		t.Fatalf("released author received %d batches and %d verdicts, want one of each", findings, verdict)
	}
}
