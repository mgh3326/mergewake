package pipeline

import (
	"errors"
	"testing"
	"time"

	"github.com/mgh3326/mergewake/internal/config"
)

// A held head's one retry is spent by whichever request of that retry the hub
// accepts. Here the placement is refused before any request exists, and the
// worker-seat launch that follows is accepted: that request is the retry, so
// the retry is spent. When hk then refuses it for secret-like content, the head
// is not retried again an hour later.
func TestSecretHoldRetrySpentByWorkerSeatLaunch(t *testing.T) {
	f, rj := recordedRequest(t)
	const retry = asyncNextRequestID
	f.s.Runner = secretHoldStatus(f, rj, asyncRequestID, retry)
	f.s.Config.Daemon.PR.ReviewRetry = config.ReviewRetry{Initial: "1h", Maximum: "1h", Failures: 10}
	if err := f.s.RetryReview(f.ctx, f.r, f.g.pull, Options{}); err != nil {
		t.Fatalf("refused brief: %v", err)
	}

	// The retry: the reviewer role is refused before submission, and the
	// worker-seat launch is accepted with the retry's request.
	f.c.t = f.c.t.Add(time.Hour + time.Second)
	expireLease(f.g)
	f.runner.refuse = map[string]int{"reviewer": panewireRefused}
	f.runner.spawnOut = acceptedReceipt("worker", retry)
	if err := f.s.RetryReview(f.ctx, f.r, f.g.pull, Options{}); err != nil && !errors.Is(err, ErrReviewPending) {
		t.Fatalf("retry evaluation: %v", err)
	}
	h, held, err := f.s.readSecretHold(f.r.Name, 7, shaA)
	if err != nil || !held || !h.Retried || !h.Reserved.IsZero() {
		t.Fatalf("hold after the accepted worker-seat retry: %+v held=%v err=%v, want the retry spent and released", h, held, err)
	}

	// hk refuses the accepted retry. The one retry is spent, so no later
	// evaluation spawns for the head, however long after the refusal it runs.
	spawns := len(f.runner.spawns)
	f.c.t = f.c.t.Add(2 * time.Hour)
	expireLease(f.g)
	if err := f.s.RetryReview(f.ctx, f.r, f.g.pull, Options{}); err != nil && !errors.Is(err, ErrReviewBlocked) {
		t.Fatalf("after the refused retry: %v", err)
	}
	if got := len(f.runner.spawns); got != spawns {
		t.Fatalf("spawns %d -> %d: the held head was retried again after its retry was spent", spawns, got)
	}
}
