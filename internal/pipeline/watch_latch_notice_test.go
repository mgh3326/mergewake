package pipeline

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/mergewake/internal/github"
)

// A revert PR merged after a pass read its red head is not on that head yet:
// the notice waits for a red head that contains the merge, and the episode key
// stays unused until then.
func TestWatchLatchLeftForPersonStaleHeadWaitsForMerge(t *testing.T) {
	s, g, _, n, r := recoverySetup(t, nil)
	now := time.Date(2026, 11, 7, 10, 0, 0, 0, time.UTC)
	s.Now = func() time.Time { return now }
	seedConfirmed(t, s, r, now)
	if got := recoveryWatch(t, s, r); got.Action != "opened-revert-pr" {
		t.Fatalf("%+v", got)
	}
	const mergeSHA = "1111111111111111111111111111111111111111"
	at := "2026-11-07T10:45:00Z"
	g.revert.State, g.revert.Merged, g.revert.MergedAt = "closed", true, &at
	g.revert.MergeCommitSHA = mergeSHA
	g.fakeGH.notAncestor = map[[2]string]bool{{mergeSHA, shaC}: true}

	// The pass read shaC as its red head; the merge is not on it.
	recoveryWatch(t, s, r)
	if lines := ownerLaneEvents(n); len(lines) != 0 {
		t.Fatalf("stale red head notified the design lane: %v", lines)
	}

	// Main moved to a red commit that contains the merge.
	g.head = mergeSHA
	g.parents[mergeSHA] = shaC
	g.checks[mergeSHA] = github.Red
	now = now.Add(time.Minute)
	recoveryWatch(t, s, r)
	lines := ownerLaneEvents(n)
	if len(lines) != 1 || !strings.Contains(lines[0], "revert PR #9 is merged") {
		t.Fatalf("merged head: %d design-lane lines: %v", len(lines), lines)
	}

	// The episode is noticed once.
	now = now.Add(time.Minute)
	recoveryWatch(t, s, r)
	if len(ownerLaneEvents(n)) != 1 {
		t.Fatalf("repeat pass announced again: %v", ownerLaneEvents(n))
	}
}

// Two no-PR latch episodes, each cleared before the next, each notify once: the
// latch's commit names the episode, so the second one is not swallowed by the
// first one's key.
func TestWatchLatchLeftForPersonNoPRNoticesEachEpisode(t *testing.T) {
	s, g, _, n, r := setup(t)
	s.Config.Sink.Type = "handoffkeep"
	r.Lane = "design-lane"
	latch := &latchGH{fakeGH: g, sha: shaB}
	ws := &watchStream{Service: s}
	pass := func(head string) {
		t.Helper()
		g.checks = map[string]github.CI{head: github.Red}
		res := watchResult{Action: "operator-required-recovery-latch", Head: head}
		if e := ws.operatorLatchNotice(context.Background(), r, latch, nil, head, []string{"CI"}, res, Options{}); e != nil {
			t.Fatal(e)
		}
	}
	pass(shaC)
	pass(shaC)
	if lines := ownerLaneEvents(n); len(lines) != 1 {
		t.Fatalf("first episode: %d design-lane lines: %v", len(lines), lines)
	}

	// The first latch is cleared, and a second one starts at a later red commit.
	latch.sha = advancedHead
	pass(advancedHead)
	pass(advancedHead)
	lines := ownerLaneEvents(n)
	if len(lines) != 2 || !strings.Contains(lines[1], "no revert PR is open") {
		t.Fatalf("second episode: %d design-lane lines: %v", len(lines), lines)
	}
}

// The deploy stream's latch names the deploy checks at its commit: main may be
// green while they are still red.
func TestWatchLatchLeftForPersonDeployStreamNamesDeployChecks(t *testing.T) {
	s, g, _, n, r := setup(t)
	s.Config.Sink.Type = "handoffkeep"
	r.Lane = "design-lane"
	g.checks = map[string]github.CI{shaC: github.Red}
	ws := &watchStream{Service: s, deploy: true}
	res := watchResult{Action: "operator-required-recovery-latch", Head: shaC}
	if e := ws.operatorLatchNotice(context.Background(), r, &latchGH{fakeGH: g, sha: shaB}, nil, shaC, []string{"deploy"}, res, Options{}); e != nil {
		t.Fatal(e)
	}
	lines := ownerLaneEvents(n)
	if len(lines) != 1 || !strings.Contains(lines[0], "the deploy checks are still red at "+short7(shaC)) || strings.Contains(lines[0], "main is still red") {
		t.Fatalf("deploy latch: %v", lines)
	}
}

// Two no-PR latch episodes at the same red head, cleared in between: each
// episode reaches the notifier under its own event ID. The latch's commit names
// the episode, and the event ID carries it, so the second notice is not dropped
// as a duplicate of the first.
func TestWatchLatchLeftForPersonSameHeadEpisodesGetDistinctEventIDs(t *testing.T) {
	s, g, _, n, r := setup(t)
	s.Config.Sink.Type = "handoffkeep"
	r.Lane = "design-lane"
	latch := &latchGH{fakeGH: g, sha: shaB}
	ws := &watchStream{Service: s}
	pass := func() {
		t.Helper()
		g.checks = map[string]github.CI{shaC: github.Red}
		res := watchResult{Action: "operator-required-recovery-latch", Head: shaC}
		if e := ws.operatorLatchNotice(context.Background(), r, latch, nil, shaC, []string{"CI"}, res, Options{}); e != nil {
			t.Fatal(e)
		}
	}
	pass()
	latch.sha = shaA
	pass()
	pass()
	if len(n.events) != 2 {
		t.Fatalf("two episodes on one red head: %d notifier events, want 2", len(n.events))
	}
	if n.events[0].ID == n.events[1].ID {
		t.Fatalf("both episodes sent event ID %q; the second would be dropped as a duplicate", n.events[0].ID)
	}
	for _, e := range n.events {
		if !strings.Contains(e.ID, shaC) {
			t.Fatalf("event ID %q does not name the red head", e.ID)
		}
	}
}

// A revert merged into a branch other than the watched one never reaches the red
// head, so the operator-required notice goes out on the first pass without
// waiting for an ancestry check that can never pass.
func TestWatchLatchLeftForPersonRetargetedMergeNoticesAtOnce(t *testing.T) {
	s, g, _, n, r := setup(t)
	s.Config.Sink.Type = "handoffkeep"
	r.Lane = "design-lane"
	g.checks = map[string]github.CI{shaC: github.Red}
	g.notAncestor = map[[2]string]bool{{shaB, shaC}: true}
	pr := mergedRevert(shaB)
	pr.Base.Ref = "release"
	ws := &watchStream{Service: s}
	res := watchResult{Action: "operator-required-recovery-latch", Head: shaC}
	if e := ws.operatorLatchNotice(context.Background(), r, &latchGH{fakeGH: g, sha: shaA}, pr, shaC, []string{"CI"}, res, Options{}); e != nil {
		t.Fatal(e)
	}
	lines := ownerLaneEvents(n)
	if len(lines) != 1 || !strings.Contains(lines[0], "revert PR #9 is merged into release, not main") {
		t.Fatalf("retargeted merge: %d design-lane lines: %v", len(lines), lines)
	}
}

// A latch that is gone mid-pass leaves nothing for a person to clear: the pass
// sends no notice and stores no episode key, so a latch that later exists at
// the same head is still noticed once.
func TestWatchLatchLeftForPersonGoneLatchNoticeNoKey(t *testing.T) {
	s, g, _, n, r := setup(t)
	s.Config.Sink.Type = "handoffkeep"
	r.Lane = "design-lane"
	g.checks = map[string]github.CI{shaC: github.Red}
	latch := &latchGH{fakeGH: g, sha: ""}
	ws := &watchStream{Service: s}
	res := watchResult{Action: "operator-required-recovery-latch", Head: shaC}
	if e := ws.operatorLatchNotice(context.Background(), r, latch, nil, shaC, []string{"CI"}, res, Options{}); e != nil {
		t.Fatal(e)
	}
	if len(n.events) != 0 {
		t.Fatalf("gone latch notified: %d events", len(n.events))
	}
	latch.sha = shaB
	if e := ws.operatorLatchNotice(context.Background(), r, latch, nil, shaC, []string{"CI"}, res, Options{}); e != nil {
		t.Fatal(e)
	}
	if lines := ownerLaneEvents(n); len(lines) != 1 {
		t.Fatalf("later latch at the same head: %d design-lane lines, want 1: %v", len(lines), lines)
	}
}

// Other watch outcomes keep the head-only event ID, so receivers that dedupe on
// it still match what they saw before the episode suffix existed.
func TestWatchReportEventIDUnchangedForOtherOutcomes(t *testing.T) {
	s, _, _, n, r := setup(t)
	s.Config.Sink.Type = "handoffkeep"
	r.Lane = "design-lane"
	if e := s.reportWatch(context.Background(), r, watchResult{Action: "recovery-hold", Head: shaC}, "pin:key", Options{}); e != nil {
		t.Fatal(e)
	}
	if len(n.events) != 1 || n.events[0].ID != "mergewake-recovery-hold-"+shaC {
		t.Fatalf("other outcome event IDs: %+v", n.events)
	}
}
