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
