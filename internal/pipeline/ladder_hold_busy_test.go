package pipeline

import (
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/mergewake/internal/github"
)

// ladderPendingNotBusy is a rc 124 answer that is neither a deferred busy one.
const ladderPendingNotBusy = "PENDING reason=close binding unavailable"

// ladderPaneBusyRefusal is the rc 2 refusal for a busy author pane.
const ladderPaneBusyRefusal = "panewire: pane_busy: handoff refused notified=owner-lane"

// A deferred busy last attempt holds the owed step's findings to
// ladderHoldBusyBound. Any other last attempt expires the hold at ladderHoldBound.
// The later pass's attempt runs before the hold reads its result.
func TestLadderHoldBusyDeferralBound(t *testing.T) {
	cases := []struct {
		name   string
		after  time.Duration
		rc     int
		output string
		held   bool
	}{
		{"busy at 10 min stays held", 10 * time.Minute, 124, ladderDeferredPending, true},
		{"busy at 25 min stays held", 25 * time.Minute, 124, ladderDeferredPending, true},
		{"busy at 44 min stays held", 44 * time.Minute, 124, ladderDeferredPending, true},
		{"busy at 46 min expires", 46 * time.Minute, 124, ladderDeferredPending, false},
		{"not busy at 25 min expires", 25 * time.Minute, 124, ladderPendingNotBusy, false},
		{"pane busy refusal at 25 min expires", 25 * time.Minute, 2, ladderPaneBusyRefusal, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s, g, _, _, run, r := roundRuleSetup(t, 5)
			now := fixedClock(s)
			g.feedback.Threads = []github.ReviewThread{ownFinding("T1", "high", 10)}
			run.escalateRC, run.escalateOutput = 124, ladderDeferredPending
			deliver(t, s, r)

			*now = now.Add(tc.after)
			run.escalateRC, run.escalateOutput = tc.rc, tc.output
			deliver(t, s, r)

			released := false
			for _, row := range mustDeliveries(t, s, r.Name) {
				if row.Scope == "author" {
					released = true
				}
			}
			if released == tc.held {
				t.Fatalf("author batch released = %v after %v, want held = %v", released, tc.after, tc.held)
			}
		})
	}
}

// The hold passing ladderHoldBound because of a busy deferral is audited once
// per PR, with the deferred reason.
func TestLadderHoldExtendedAuditsOncePerPR(t *testing.T) {
	s, g, _, _, run, r := roundRuleSetup(t, 5)
	now := fixedClock(s)
	g.feedback.Threads = []github.ReviewThread{ownFinding("T1", "high", 10)}
	run.escalateRC, run.escalateOutput = 124, ladderDeferredPending
	deliver(t, s, r)

	*now = now.Add(10 * time.Minute)
	deliver(t, s, r)
	if got := auditCount(t, s, r.Name, "ladder-hold-extended"); got != 0 {
		t.Fatalf("extended audits at 10 min = %d, want 0", got)
	}

	*now = now.Add(15 * time.Minute)
	deliver(t, s, r)
	deliver(t, s, r)
	*now = now.Add(5 * time.Minute)
	deliver(t, s, r)
	if got := auditCount(t, s, r.Name, "ladder-hold-extended"); got != 1 {
		t.Fatalf("extended audits = %d, want one per PR", got)
	}
	for _, line := range auditLines(t, s, r.Name) {
		if strings.Contains(line, `"command":"ladder-hold-extended"`) && strings.Contains(line, `"reason":"busy"`) {
			return
		}
	}
	t.Fatal("ladder-hold-extended row does not carry reason busy")
}
