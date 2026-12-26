package pipeline

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/mergewake/internal/policy"
)

// When both re-runs time out the hold names the same commit on every pass: the
// reason is recorded and keys the notice.
func TestConfirmRecoveryNamesOneTimeoutInOrder(t *testing.T) {
	for range 30 {
		s, _, _, _, now, r := headCulpritChain(t)
		at := now.Add(-2 * policy.DefaultAnyRefTimeout)
		st := recoveryIncident{
			Culprit: shaA, Baseline: shaB,
			Runs:    map[string][]bool{},
			Pending: map[string]time.Time{shaA: at, shaB: at},
		}
		_, _, reason, _, err := (&watchStream{Service: s}).confirmRecovery(context.Background(), r, policy.Policy{WatchChecks: []string{"ci"}}, st, true, false)
		if err != nil {
			t.Fatal(err)
		}
		if want := "timed out on " + short7(min(shaA, shaB)); !strings.HasSuffix(reason, want) {
			t.Fatalf("reason = %q, want it to end in %q", reason, want)
		}
	}
}
