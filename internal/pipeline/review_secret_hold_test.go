package pipeline

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/mergewake/internal/config"
	"github.com/mgh3326/mergewake/internal/fsutil"
	"github.com/mgh3326/mergewake/internal/integrations"
)

// secretRefusedStatus is `panewire spawn status --json` for a request hk
// refused at admission for secret-like content in the brief.
func secretRefusedStatus(request string) string {
	return fmt.Sprintf(`{"request":%q,"state":"retryable","rc":81,"stage":"placement","reason":"admission_refused: brief upload to briefs/reviewer.md failed: handoffkeep: secret_like_content:bearer_token"}`, request)
}

// secretHoldStatus answers the status reads of the recorded request, and of
// the replacement request when next is set, with a secret-like refusal.
func secretHoldStatus(f *asyncFixture, rj reviewerJob, requests ...string) *spawnStatusReads {
	status := &spawnStatusReads{next: f.runner, replay: rj.Label, exits: map[string]int{}, outputs: map[string]string{}}
	for _, id := range requests {
		status.exits[id] = 81
		status.outputs[id] = secretRefusedStatus(id)
	}
	return status
}

func noticeCount(f *asyncFixture, text string) int {
	n := 0
	for _, e := range f.s.Notifier.(*fakeNotifier).events {
		if strings.Contains(e.Text, text) {
			n++
		}
	}
	return n
}

// (1) A request hk refused for secret-like content holds its head: no failure
// is counted, no respawn follows in the same or the next evaluation, one notice
// names the kind, and the gate shows the hold reason.
func TestSecretHoldEndedRefusalHoldsTheHead(t *testing.T) {
	f, rj := recordedRequest(t)
	f.s.Runner = secretHoldStatus(f, rj, asyncRequestID)
	f.s.Config.Daemon.PR.ReviewRetry = config.ReviewRetry{Initial: "1h", Maximum: "1h", Failures: 10}
	if err := f.s.RetryReview(f.ctx, f.r, f.g.pull, Options{}); err != nil {
		t.Fatalf("refused brief: %v", err)
	}
	if st := retryStateOf(t, f.s, f.r); st.Failures != 0 {
		t.Fatalf("retry state %+v, want no counted failure", st)
	}
	if len(f.runner.spawns) != 1 {
		t.Fatalf("spawns %d, want no respawn for the held head", len(f.runner.spawns))
	}
	if rows := auditRows(t, f.s, f.r, "reviewer-spawn-dead"); len(rows) != 0 {
		t.Fatalf("reviewer-spawn-dead rows %v, want none for a hold", rows)
	}
	holds := auditRows(t, f.s, f.r, "review-blocked-secret-like")
	if len(holds) != 1 || holds[0]["kind"] != "bearer_token" || holds[0]["head"] != shaA {
		t.Fatalf("review-blocked-secret-like rows %v, want one row naming the kind", holds)
	}
	if got := noticeCount(f, "REVIEW HELD"); got != 1 {
		t.Fatalf("hold notices %d, want one", got)
	}
	for _, e := range f.s.Notifier.(*fakeNotifier).events {
		if strings.Contains(e.Text, "REVIEW HELD") && !strings.Contains(e.Text, "bearer_token") {
			t.Fatalf("hold notice %q does not name the kind", e.Text)
		}
	}

	// The next evaluation, within the hour, neither reads nor spawns, and does
	// not check out or brief the held head again.
	before := len(gitCalls(f.runner.panewireRunner, f.r.Root))
	f.c.t = f.c.t.Add(10 * time.Minute)
	expireLease(f.g)
	if err := f.s.RetryReview(f.ctx, f.r, f.g.pull, Options{}); err != nil {
		t.Fatalf("second evaluation: %v", err)
	}
	if len(f.runner.spawns) != 1 || noticeCount(f, "REVIEW HELD") != 1 {
		t.Fatalf("second evaluation: spawns %d notices %d, want one of each", len(f.runner.spawns), noticeCount(f, "REVIEW HELD"))
	}
	if after := len(gitCalls(f.runner.panewireRunner, f.r.Root)); after != before {
		t.Fatalf("git calls %d -> %d: the held head was checked out again", before, after)
	}

	p, e := f.s.Policy(f.ctx, f.r, shaB)
	if e != nil {
		t.Fatal(e)
	}
	v, e := f.s.mergeGate(f.ctx, f.r, f.g.pull, p, shaB)
	if e != nil {
		t.Fatal(e)
	}
	if !slices.Contains(v.Reasons, secretHoldReason) || !slices.Contains(v.Reasons, "review_missing") {
		t.Fatalf("gate reasons %v, want %s with review_missing", v.Reasons, secretHoldReason)
	}
}

// (2) A new head clears the hold and reviews normally.
func TestSecretHoldNewHeadSpawnsAgain(t *testing.T) {
	f, rj := recordedRequest(t)
	f.s.Runner = secretHoldStatus(f, rj, asyncRequestID)
	f.s.Config.Daemon.PR.ReviewRetry = config.ReviewRetry{Initial: "1h", Maximum: "1h", Failures: 10}
	if err := f.s.RetryReview(f.ctx, f.r, f.g.pull, Options{}); err != nil {
		t.Fatalf("refused brief: %v", err)
	}
	f.g.pull.Head.SHA = shaC
	expireLease(f.g)
	if err := f.s.RetryReview(f.ctx, f.r, f.g.pull, Options{}); err != nil && !errors.Is(err, ErrReviewPending) {
		t.Fatalf("new head: %v", err)
	}
	if len(f.runner.spawns) != 2 {
		t.Fatalf("spawns %d, want a reviewer for the new head", len(f.runner.spawns))
	}
}

// (3) One hour after the refusal the same head is tried once more; that retry
// refused again holds the head with no second retry.
func TestSecretHoldRetriesOnceAnHourLater(t *testing.T) {
	f, rj := recordedRequest(t)
	const retry = asyncNextRequestID
	status := secretHoldStatus(f, rj, asyncRequestID, retry)
	f.s.Runner = status
	f.s.Config.Daemon.PR.ReviewRetry = config.ReviewRetry{Initial: "1h", Maximum: "1h", Failures: 10}
	if err := f.s.RetryReview(f.ctx, f.r, f.g.pull, Options{}); err != nil {
		t.Fatalf("refused brief: %v", err)
	}

	f.c.t = f.c.t.Add(time.Hour + time.Second)
	expireLease(f.g)
	f.runner.spawnOut = acceptedReceipt("retry", retry)
	if err := f.s.RetryReview(f.ctx, f.r, f.g.pull, Options{}); err != nil && !errors.Is(err, ErrReviewPending) {
		t.Fatalf("retry evaluation: %v", err)
	}
	if len(f.runner.spawns) != 2 {
		t.Fatalf("spawns %d, want the one retry", len(f.runner.spawns))
	}
	// A queued request (accepted, no pane) spends the retry but is no landing:
	// the hold stays until a pane confirms the head.
	if h, held, err := f.s.readSecretHold(f.r.Name, 7, shaA); err != nil || !held || !h.Retried {
		t.Fatalf("hold after a queued retry: %+v held=%v err=%v, want it kept and spent", h, held, err)
	}

	// The retry was refused too: that refusal holds the head, and no further
	// retry is spawned however long after it the evaluation runs.
	f.c.t = f.c.t.Add(2 * time.Minute)
	expireLease(f.g)
	if err := f.s.RetryReview(f.ctx, f.r, f.g.pull, Options{}); err != nil {
		t.Fatalf("refused retry: %v", err)
	}
	f.c.t = f.c.t.Add(2 * time.Hour)
	expireLease(f.g)
	if err := f.s.RetryReview(f.ctx, f.r, f.g.pull, Options{}); err != nil {
		t.Fatalf("after the retry: %v", err)
	}
	if len(f.runner.spawns) != 2 || noticeCount(f, "REVIEW HELD") != 1 {
		t.Fatalf("spawns %d notices %d, want the retry only and one notice", len(f.runner.spawns), noticeCount(f, "REVIEW HELD"))
	}
	if st := retryStateOf(t, f.s, f.r); st.Failures != 0 {
		t.Fatalf("retry state %+v, want no counted failure", st)
	}
}

// (4) A quota refusal of a request is no secret hold: it still fails the pass
// and counts, as it did before.
func TestSecretHoldQuotaEndedStillRetries(t *testing.T) {
	f, rj := recordedRequest(t)
	status := &spawnStatusReads{next: f.runner, replay: rj.Label, exits: map[string]int{asyncRequestID: panewireQuotaEscalate}, outputs: map[string]string{
		asyncRequestID: fmt.Sprintf(`{"request":%q,"state":"retryable","rc":%d,"stage":"quota","reason":"quota exhausted"}`, asyncRequestID, panewireQuotaEscalate),
	}}
	f.s.Runner = status
	f.s.Config.Daemon.PR.ReviewRetry = config.ReviewRetry{Initial: "1h", Maximum: "1h", Failures: 10}
	err := f.s.RetryReview(f.ctx, f.r, f.g.pull, Options{})
	if err == nil || errors.Is(err, ErrReviewBlocked) {
		t.Fatalf("quota refusal: err %v, want a counted failure", err)
	}
	if st := retryStateOf(t, f.s, f.r); st.Failures != 1 {
		t.Fatalf("retry state %+v, want one counted failure", st)
	}
	if _, err := os.Stat(f.s.secretHoldPath(f.r.Name, 7)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("hold file after a quota refusal: %v", err)
	}
	if got := noticeCount(f, "REVIEW HELD"); got != 0 {
		t.Fatalf("hold notices %d, want none", got)
	}
}

// (5) A reviewer that lands clears the hold, so a later failure of that
// reviewer is an ordinary failure.
func TestSecretHoldClearsWhenAReviewerLands(t *testing.T) {
	f, rj := recordedRequest(t)
	f.s.Runner = secretHoldStatus(f, rj, asyncRequestID)
	f.s.Config.Daemon.PR.ReviewRetry = config.ReviewRetry{Initial: "1h", Maximum: "1h", Failures: 10}
	if err := f.s.RetryReview(f.ctx, f.r, f.g.pull, Options{}); err != nil {
		t.Fatalf("refused brief: %v", err)
	}
	f.c.t = f.c.t.Add(time.Hour + time.Second)
	expireLease(f.g)
	if err := f.s.RetryReview(f.ctx, f.r, f.g.pull, Options{}); err != nil && !errors.Is(err, ErrReviewPending) {
		t.Fatalf("retry evaluation: %v", err)
	}
	if _, held, err := f.s.readSecretHold(f.r.Name, 7, shaA); err != nil || held {
		t.Fatalf("hold after the retry landed: held=%v err=%v, want cleared", held, err)
	}
	var st reviewRetryState
	if ok, err := fsutil.ReadJSON(f.s.secretHoldPath(f.r.Name, 7), &st); err != nil || ok {
		t.Fatalf("hold file present after landing: ok=%v err=%v", ok, err)
	}
}

// secretRefusalKind reads hk's kind and nothing else of the refusal text.
func TestSecretRefusalKind(t *testing.T) {
	for _, tt := range []struct {
		status, kind string
		ok           bool
	}{
		{secretRefusedStatus("r"), "bearer_token", true},
		{`{"reason":"admission_refused: secret_like_content"}`, "unknown", true},
		{`{"reason":"admission_refused: quota exhausted"}`, "", false},
		{`{"reason":"secret_like_content:bearer_token"}`, "", false},
		{"", "", false},
	} {
		kind, ok := secretRefusalKind(tt.status)
		if kind != tt.kind || ok != tt.ok {
			t.Errorf("secretRefusalKind(%q) = %q,%v, want %q,%v", tt.status, kind, ok, tt.kind, tt.ok)
		}
	}
}

// failSpawn refuses every fresh spawn before a request exists, and runs every
// other call through next.
type failSpawn struct {
	next integrations.Runner
}

func (r failSpawn) Run(ctx context.Context, command string, args []string, input, dir string) ([]byte, error) {
	if command == "panewire" && len(args) > 1 && args[0] == "spawn" && args[1] != "status" {
		return nil, panewireExit(panewireConfigRefused)
	}
	return r.next.Run(ctx, command, args, input, dir)
}

// A queued request (accepted, no pane) is no landing: the hold stays, however
// the hk job of the reviewer reads while it is queued.
func TestSecretHoldQueuedLandingKeepsTheHold(t *testing.T) {
	f, rj := recordedRequest(t)
	f.s.Runner = secretHoldStatus(f, rj, asyncRequestID)
	f.s.Config.Daemon.PR.ReviewRetry = config.ReviewRetry{Initial: "1h", Maximum: "1h", Failures: 10}
	if err := f.s.RetryReview(f.ctx, f.r, f.g.pull, Options{}); err != nil {
		t.Fatalf("refused brief: %v", err)
	}
	f.c.t = f.c.t.Add(time.Hour + time.Second)
	expireLease(f.g)
	f.runner.spawnOut = acceptedReceipt("retry", asyncNextRequestID)
	if err := f.s.RetryReview(f.ctx, f.r, f.g.pull, Options{}); err != nil && !errors.Is(err, ErrReviewPending) {
		t.Fatalf("retry evaluation: %v", err)
	}
	f.runner.sink.missing = &integrations.JobRecord{State: "queued"}
	f.c.t = f.c.t.Add(2 * time.Minute)
	expireLease(f.g)
	if err := f.s.RetryReview(f.ctx, f.r, f.g.pull, Options{}); err != nil && !errors.Is(err, ErrReviewPending) {
		t.Fatalf("queued evaluation: %v", err)
	}
	if h, held, err := f.s.readSecretHold(f.r.Name, 7, shaA); err != nil || !held {
		t.Fatalf("hold after a queued reviewer: %+v held=%v err=%v, want it kept", h, held, err)
	}
}

// A retry whose spawn never reached the hub is not spent: the next attempt may
// still take it.
func TestSecretHoldFailedSpawnKeepsTheRetry(t *testing.T) {
	f, rj := recordedRequest(t)
	f.s.Runner = secretHoldStatus(f, rj, asyncRequestID)
	f.s.Config.Daemon.PR.ReviewRetry = config.ReviewRetry{Initial: "1h", Maximum: "1h", Failures: 10}
	if err := f.s.RetryReview(f.ctx, f.r, f.g.pull, Options{}); err != nil {
		t.Fatalf("refused brief: %v", err)
	}
	f.c.t = f.c.t.Add(time.Hour + time.Second)
	expireLease(f.g)
	f.s.Runner = failSpawn{next: f.runner}
	_ = f.s.RetryReview(f.ctx, f.r, f.g.pull, Options{})
	h, held, err := f.s.readSecretHold(f.r.Name, 7, shaA)
	if err != nil || !held || h.Retried || !h.Reserved.IsZero() {
		t.Fatalf("hold after a failed retry spawn: %+v held=%v err=%v, want the retry unspent and released", h, held, err)
	}
}

// Two passes that reach the retry at once reserve it once between them.
func TestSecretHoldReservationIsExclusive(t *testing.T) {
	f, rj := recordedRequest(t)
	f.s.Runner = secretHoldStatus(f, rj, asyncRequestID)
	f.s.Config.Daemon.PR.ReviewRetry = config.ReviewRetry{Initial: "1h", Maximum: "1h", Failures: 10}
	if err := f.s.RetryReview(f.ctx, f.r, f.g.pull, Options{}); err != nil {
		t.Fatalf("refused brief: %v", err)
	}
	f.c.t = f.c.t.Add(time.Hour + time.Second)
	const passes = 8
	got := make(chan bool, passes)
	for range passes {
		go func() {
			ok, err := f.s.reserveSecretRetry(f.ctx, f.r, f.g.pull)
			if err != nil && !errors.Is(err, ErrReviewBlocked) {
				t.Errorf("reserve: %v", err)
			}
			got <- ok
		}()
	}
	won := 0
	for range passes {
		if <-got {
			won++
		}
	}
	if won != 1 {
		t.Fatalf("%d passes reserved the retry, want exactly one", won)
	}
}

// A refused request whose review budget has run out is held, not replaced: no
// hk job exists for it, and a replacement would spawn for the held head.
func TestSecretHoldOverdueRefusalIsHeldNotReplaced(t *testing.T) {
	f, rj := recordedRequest(t)
	f.s.Runner = secretHoldStatus(f, rj, asyncRequestID)
	f.s.Config.Daemon.PR.ReviewRetry = config.ReviewRetry{Initial: "1h", Maximum: "1h", Failures: 10}
	f.c.t = f.c.t.Add(30 * time.Minute)
	expireLease(f.g)
	if err := f.s.RetryReview(f.ctx, f.r, f.g.pull, Options{}); err != nil {
		t.Fatalf("overdue refused request: %v", err)
	}
	if len(f.runner.spawns) != 1 {
		t.Fatalf("spawns %d, want no replacement for the held head", len(f.runner.spawns))
	}
	if _, held, err := f.s.readSecretHold(f.r.Name, 7, shaA); err != nil || !held {
		t.Fatalf("hold after an overdue refusal: held=%v err=%v", held, err)
	}
	if rows := auditRows(t, f.s, f.r, "reviewer-spawn-dead"); len(rows) != 0 {
		t.Fatalf("reviewer-spawn-dead rows %v, want none for a hold", rows)
	}
}
