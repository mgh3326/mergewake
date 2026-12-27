package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/mgh3326/mergewake/internal/config"
	"github.com/mgh3326/mergewake/internal/integrations"
	"github.com/mgh3326/mergewake/internal/reap"
)

// setHubNodeError makes the fake hub's node-a row answer every pane inventory
// read with reason: an unreachable node for the hub's unreachable codes, or a
// plain error for any other code.
func setHubNodeError(hub *fakeReapHub, reason string) {
	hub.mu.Lock()
	defer hub.mu.Unlock()
	hub.agents = map[string]any{
		"machine_id": "node-a", "state": "connected", "error": reason,
		"agents": []any{}, "panes": []any{}, "panes_ok": true,
	}
}

// unreachableReviewerHub installs a fake reap hub whose node-a row answers the
// given hub error code for pane inventory reads.
func unreachableReviewerHub(t *testing.T, s *Service, reason string) *fakeReapHub {
	t.Helper()
	hub := newFakeReapHub()
	setHubNodeError(hub, reason)
	server := hub.serve(t)
	token := filepath.Join(t.TempDir(), "hub.env")
	if err := os.WriteFile(token, []byte("HUB_MACHINE_ID=svc-mergewake\nHUB_TOKEN=svc-token\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	s.Config.Reap.Transport = config.ReapTransportPanewire
	s.Config.Reap.Hub = config.ReapHub{URL: server.URL, TokenFile: token}
	return hub
}

// answerHubReviewerPane makes node-a report the reviewer's pane at status and
// serves result to job.result, as a host that can answer again does.
func answerHubReviewerPane(hub *fakeReapHub, label, status string, result json.RawMessage) {
	hub.mu.Lock()
	defer hub.mu.Unlock()
	pane := map[string]any{"pane_id": "p1", "name": label, "agent_status": status, "cwd": "/repo/" + label}
	hub.agents = map[string]any{
		"machine_id": "node-a", "state": "connected",
		"agents": []any{pane}, "panes": []any{pane}, "panes_ok": true,
	}
	hub.jobResultError = ""
	hub.jobResult = result
}

// herdrPanesFailRunner answers herdr pane list and fails herdr agent list with
// err, so a local reviewer host's AllPanes answers while Panes is unreachable.
type herdrPanesFailRunner struct {
	next      integrations.Runner
	panes     []byte
	agentsErr error
}

func (r *herdrPanesFailRunner) Run(ctx context.Context, command string, args []string, input, dir string) ([]byte, error) {
	if command == "herdr" && len(args) >= 2 {
		switch {
		case args[0] == "pane" && args[1] == "list":
			return r.panes, nil
		case args[0] == "agent" && args[1] == "list":
			return nil, r.agentsErr
		}
	}
	return r.next.Run(ctx, command, args, input, dir)
}

// A resumed async pass whose pane inventory read answers HostUnreachable under
// review.timeout stays pending across repeated retry evaluations: no failure,
// backoff, notice, replacement, review-failed row or new finish/gone stamp,
// and one reviewer-host-waiting row per label and reason.
func TestResumedHostUnreachableStaysPendingUnderBudget(t *testing.T) {
	f := asyncReview(t)
	f.s.Config.Daemon.PR.ReviewRetry = config.ReviewRetry{Initial: "1m", Maximum: "30m", Failures: 3}
	if err := f.review(t); err != nil {
		t.Fatalf("initial review: %v", err)
	}
	old := readReviewerJob(t, f.s, f.r, 1)
	unreachableReviewerHub(t, f.s, "node_timeout")
	for i := 1; i <= 3; i++ {
		f.c.t = f.c.t.Add(time.Minute)
		err := f.s.RetryReview(f.ctx, f.r, f.g.pull, Options{})
		if !errors.Is(err, ErrReviewPending) {
			t.Fatalf("evaluation %d: err=%v, want ErrReviewPending", i, err)
		}
		st := retryStateOf(t, f.s, f.r)
		if st.Failures != 0 || st.Backoffs != 0 || st.Escalated || !st.Next.IsZero() {
			t.Fatalf("evaluation %d: state=%+v, want no failure, backoff or escalation", i, st)
		}
		got := readReviewerJob(t, f.s, f.r, 1)
		if got.Label != old.Label {
			t.Fatalf("evaluation %d: label %q, want %q", i, got.Label, old.Label)
		}
		if got.FinishedSeenAt != nil || got.GoneSeenAt != nil {
			t.Fatalf("evaluation %d: record=%+v, want no finish/gone timestamps", i, got)
		}
	}
	if len(f.runner.spawns) != 1 {
		t.Fatalf("spawns=%d, want the original reviewer only", len(f.runner.spawns))
	}
	if rows := auditRows(t, f.s, f.r, "review-failed"); len(rows) != 0 {
		t.Fatalf("review-failed rows=%v", rows)
	}
	if rows := auditRows(t, f.s, f.r, "review-result-lost"); len(rows) != 0 {
		t.Fatalf("review-result-lost rows=%v", rows)
	}
	if n := f.s.Notifier.(*fakeNotifier); n.count != 0 {
		t.Fatalf("notices=%+v", n.events)
	}
	rows := auditRows(t, f.s, f.r, "reviewer-host-waiting")
	if len(rows) != 1 {
		t.Fatalf("reviewer-host-waiting rows=%v, want one for three polls", rows)
	}
	row := rows[0]
	if row["pr"] != float64(7) || row["head"] != shaA || row["pass"] != float64(1) || row["label"] != old.Label || row["host"] != "node-a" || row["reason"] != "node_timeout" {
		t.Fatalf("reviewer-host-waiting row=%v", row)
	}
}

// The same wait holds when AllPanes answers and Panes is unreachable, and for
// reason hub_draining.
func TestResumedHostUnreachablePanesReadAndDraining(t *testing.T) {
	t.Run("AllPanes hub_draining", func(t *testing.T) {
		f := asyncReview(t)
		f.s.Config.Daemon.PR.ReviewRetry = config.ReviewRetry{Initial: "1m", Maximum: "30m", Failures: 3}
		if err := f.review(t); err != nil {
			t.Fatalf("initial review: %v", err)
		}
		old := readReviewerJob(t, f.s, f.r, 1)
		unreachableReviewerHub(t, f.s, "hub_draining")
		f.c.t = f.c.t.Add(time.Minute)
		if err := f.s.RetryReview(f.ctx, f.r, f.g.pull, Options{}); !errors.Is(err, ErrReviewPending) {
			t.Fatalf("err=%v, want ErrReviewPending", err)
		}
		st := retryStateOf(t, f.s, f.r)
		if st.Failures != 0 || st.Backoffs != 0 || !st.Next.IsZero() {
			t.Fatalf("state=%+v, want no failure or backoff", st)
		}
		if got := readReviewerJob(t, f.s, f.r, 1); got.Label != old.Label {
			t.Fatalf("label=%q, want %q", got.Label, old.Label)
		}
		if len(f.runner.spawns) != 1 || f.s.Notifier.(*fakeNotifier).count != 0 {
			t.Fatalf("spawns=%d notices=%d", len(f.runner.spawns), f.s.Notifier.(*fakeNotifier).count)
		}
		rows := auditRows(t, f.s, f.r, "reviewer-host-waiting")
		if len(rows) != 1 || rows[0]["label"] != old.Label || rows[0]["host"] != "node-a" || rows[0]["reason"] != "hub_draining" {
			t.Fatalf("reviewer-host-waiting rows=%v", rows)
		}
	})
	t.Run("Panes hub_draining", func(t *testing.T) {
		f := asyncReview(t)
		f.s.Config.Daemon.PR.ReviewRetry = config.ReviewRetry{Initial: "1m", Maximum: "30m", Failures: 3}
		if err := f.review(t); err != nil {
			t.Fatalf("initial review: %v", err)
		}
		old := readReviewerJob(t, f.s, f.r, 1)
		f.runner.sink.missing = &integrations.JobRecord{State: "running", Host: "local", PaneID: "p1"}
		panes := []byte(`{"result":{"panes":[{"pane_id":"p1","name":"` + old.Label + `","agent_status":"working","cwd":"/repo/` + old.Label + `"}]}}`)
		f.s.Runner = &herdrPanesFailRunner{
			next:      f.s.Runner,
			panes:     panes,
			agentsErr: &reap.HostUnreachable{Machine: "local", Reason: "hub_draining"},
		}
		for i := 1; i <= 2; i++ {
			f.c.t = f.c.t.Add(time.Minute)
			if err := f.s.RetryReview(f.ctx, f.r, f.g.pull, Options{}); !errors.Is(err, ErrReviewPending) {
				t.Fatalf("evaluation %d: err=%v, want ErrReviewPending", i, err)
			}
		}
		st := retryStateOf(t, f.s, f.r)
		if st.Failures != 0 || st.Backoffs != 0 || st.Escalated || !st.Next.IsZero() {
			t.Fatalf("state=%+v, want no failure or backoff", st)
		}
		if got := readReviewerJob(t, f.s, f.r, 1); got.Label != old.Label {
			t.Fatalf("label=%q, want %q", got.Label, old.Label)
		}
		if len(f.runner.spawns) != 1 || f.s.Notifier.(*fakeNotifier).count != 0 {
			t.Fatalf("spawns=%d notices=%d", len(f.runner.spawns), f.s.Notifier.(*fakeNotifier).count)
		}
		if rows := auditRows(t, f.s, f.r, "review-failed"); len(rows) != 0 {
			t.Fatalf("review-failed rows=%v", rows)
		}
		rows := auditRows(t, f.s, f.r, "reviewer-host-waiting")
		if len(rows) != 1 || rows[0]["label"] != old.Label || rows[0]["host"] != "local" || rows[0]["reason"] != "hub_draining" {
			t.Fatalf("reviewer-host-waiting rows=%v, want one row for two polls", rows)
		}
	})
}

// When the host answers again, the next evaluation collects the finished
// reviewer's result and posts it, without a replacement.
func TestResumedHostUnreachableCollectsWhenHostAnswers(t *testing.T) {
	f := asyncReview(t)
	f.s.Config.Daemon.PR.ReviewRetry = config.ReviewRetry{Initial: "1m", Maximum: "30m", Failures: 3}
	if err := f.review(t); err != nil {
		t.Fatalf("initial review: %v", err)
	}
	old := readReviewerJob(t, f.s, f.r, 1)
	hub := unreachableReviewerHub(t, f.s, "node_timeout")
	f.c.t = f.c.t.Add(time.Minute)
	if err := f.s.RetryReview(f.ctx, f.r, f.g.pull, Options{}); !errors.Is(err, ErrReviewPending) {
		t.Fatalf("unreachable evaluation: err=%v, want ErrReviewPending", err)
	}
	answerHubReviewerPane(hub, old.Label, "done", json.RawMessage(remoteFound))
	f.c.t = f.c.t.Add(time.Minute)
	if err := f.s.RetryReview(f.ctx, f.r, f.g.pull, Options{}); err != nil {
		t.Fatalf("host answered: %v", err)
	}
	if len(f.runner.spawns) != 1 || f.g.postCount != 1 || len(f.g.postedFindings) != 1 || f.g.postedFindings[0].Body != "A concrete bug" {
		t.Fatalf("spawns=%d posts=%d findings=%+v", len(f.runner.spawns), f.g.postCount, f.g.postedFindings)
	}
	if rows := auditRows(t, f.s, f.r, "review-result-lost"); len(rows) != 0 {
		t.Fatalf("review-result-lost rows=%v", rows)
	}
	reviewerJobGone(t, f.s, f.r, 1)
}

// Past review.timeout with the host still unreachable, the pass stays pending
// until twice the budget, then replaces the reviewer once as lost:overdue.
func TestResumedHostUnreachableOverdueReplacesOnce(t *testing.T) {
	f := asyncReview(t)
	f.s.Config.Daemon.PR.ReviewRetry = config.ReviewRetry{Initial: "1m", Maximum: "30m", Failures: 3}
	if err := f.review(t); err != nil {
		t.Fatalf("initial review: %v", err)
	}
	old := readReviewerJob(t, f.s, f.r, 1)
	start := old.budgetStart()
	hub := unreachableReviewerHub(t, f.s, "node_timeout")
	hub.mu.Lock()
	hub.jobResultError = "node_timeout"
	hub.mu.Unlock()
	for _, at := range []time.Duration{26 * time.Minute, 49 * time.Minute} {
		f.c.t = start.Add(at)
		if err := f.s.RetryReview(f.ctx, f.r, f.g.pull, Options{}); !errors.Is(err, ErrReviewPending) {
			t.Fatalf("at +%v: err=%v, want ErrReviewPending", at, err)
		}
		if len(f.v.got) == 0 || !f.v.got[len(f.v.got)-1].at.Equal(start.Add(50*time.Minute+revisitMargin)) {
			t.Fatalf("at +%v: revisits=%v, want a revisit at twice the budget", at, f.v.got)
		}
		if len(f.runner.spawns) != 1 {
			t.Fatalf("at +%v: spawns=%d, want the original reviewer only", at, len(f.runner.spawns))
		}
		if rows := auditRows(t, f.s, f.r, "review-result-lost"); len(rows) != 0 {
			t.Fatalf("at +%v: review-result-lost rows=%v", at, rows)
		}
	}
	f.c.t = start.Add(51 * time.Minute)
	err := f.s.RetryReview(f.ctx, f.r, f.g.pull, Options{})
	if err != nil && !errors.Is(err, ErrReviewPending) {
		t.Fatalf("past twice the budget: err=%v", err)
	}
	if len(f.runner.spawns) != 2 {
		t.Fatalf("spawns=%d, want one replacement", len(f.runner.spawns))
	}
	fresh := readReviewerJob(t, f.s, f.r, 1)
	if fresh.Label == old.Label || fresh.Replacements != 1 || len(fresh.Replaced) != 1 || fresh.Replaced[0].Label != old.Label {
		t.Fatalf("replacement record=%+v", fresh)
	}
	if arg(f.runner.spawns[1], "-l") != fresh.Label {
		t.Fatalf("second spawn %v does not name the replacement %q", f.runner.spawns[1], fresh.Label)
	}
	rows := auditRows(t, f.s, f.r, "review-result-lost")
	if len(rows) != 1 || rows[0]["label"] != old.Label || rows[0]["collect_error"] != lostOverdue {
		t.Fatalf("review-result-lost rows=%v, want one lost:overdue for %s", rows, old.Label)
	}
	if waits := auditRows(t, f.s, f.r, "reviewer-host-waiting"); len(waits) != 1 {
		t.Fatalf("reviewer-host-waiting rows=%v, want one across all polls", waits)
	}
}

// The same two-budget wait holds when job.result answers found:false while
// the pane inventory is unreachable, and the async pass re-arms its timer for
// the second budget.
func TestResumedHostUnreachableFoundFalseWaitsTwoBudgets(t *testing.T) {
	f := asyncReview(t)
	f.s.Config.Daemon.PR.ReviewRetry = config.ReviewRetry{Initial: "1m", Maximum: "30m", Failures: 3}
	if err := f.review(t); err != nil {
		t.Fatalf("initial review: %v", err)
	}
	old := readReviewerJob(t, f.s, f.r, 1)
	start := old.budgetStart()
	hub := unreachableReviewerHub(t, f.s, "node_timeout")
	hub.mu.Lock()
	hub.jobResultError = ""
	hub.jobResult = json.RawMessage(`{"found":false}`)
	hub.mu.Unlock()
	for _, at := range []time.Duration{26 * time.Minute, 49 * time.Minute} {
		f.c.t = start.Add(at)
		if err := f.s.RetryReview(f.ctx, f.r, f.g.pull, Options{}); !errors.Is(err, ErrReviewPending) {
			t.Fatalf("at +%v: err=%v, want ErrReviewPending", at, err)
		}
		if len(f.runner.spawns) != 1 {
			t.Fatalf("at +%v: spawns=%d, want the original reviewer only", at, len(f.runner.spawns))
		}
		if rows := auditRows(t, f.s, f.r, "review-result-lost"); len(rows) != 0 {
			t.Fatalf("at +%v: review-result-lost rows=%v", at, rows)
		}
		if len(f.v.got) == 0 || !f.v.got[len(f.v.got)-1].at.Equal(start.Add(50*time.Minute+revisitMargin)) {
			t.Fatalf("at +%v: revisits=%v, want a revisit at twice the budget", at, f.v.got)
		}
	}
	f.c.t = start.Add(51 * time.Minute)
	err := f.s.RetryReview(f.ctx, f.r, f.g.pull, Options{})
	if err != nil && !errors.Is(err, ErrReviewPending) {
		t.Fatalf("past twice the budget: err=%v", err)
	}
	if len(f.runner.spawns) != 2 {
		t.Fatalf("spawns=%d, want one replacement", len(f.runner.spawns))
	}
	rows := auditRows(t, f.s, f.r, "review-result-lost")
	if len(rows) != 1 || rows[0]["label"] != old.Label || rows[0]["collect_error"] != lostOverdue {
		t.Fatalf("review-result-lost rows=%v, want one lost:overdue for %s", rows, old.Label)
	}
}

// An unreachable-host wait under review.timeout skips the stale-failure path
// even when the record is older than the stale bound.
func TestResumedHostUnreachableUnderBudgetSkipsStale(t *testing.T) {
	f := asyncReview(t)
	f.s.Config.Review.Timeout = "10m"
	f.s.Config.Review.Panewire.StaleAfter = "5m"
	f.s.Config.Daemon.PR.ReviewRetry = config.ReviewRetry{Initial: "1m", Maximum: "30m", Failures: 3}
	if err := f.review(t); err != nil {
		t.Fatalf("initial review: %v", err)
	}
	old := readReviewerJob(t, f.s, f.r, 1)
	unreachableReviewerHub(t, f.s, "node_timeout")
	f.c.t = old.Recorded.Add(6 * time.Minute)
	if err := f.s.RetryReview(f.ctx, f.r, f.g.pull, Options{}); !errors.Is(err, ErrReviewPending) {
		t.Fatalf("err=%v, want ErrReviewPending", err)
	}
	st := retryStateOf(t, f.s, f.r)
	if st.Failures != 0 || st.Backoffs != 0 || st.Escalated || !st.Next.IsZero() {
		t.Fatalf("state=%+v, want no failure, backoff or escalation", st)
	}
	if len(f.runner.spawns) != 1 || f.s.Notifier.(*fakeNotifier).count != 0 {
		t.Fatalf("spawns=%d notices=%d", len(f.runner.spawns), f.s.Notifier.(*fakeNotifier).count)
	}
	if rows := auditRows(t, f.s, f.r, "reviewer-stale"); len(rows) != 0 {
		t.Fatalf("reviewer-stale rows=%v", rows)
	}
	if got := readReviewerJob(t, f.s, f.r, 1); got.Label != old.Label {
		t.Fatalf("label=%q, want %q", got.Label, old.Label)
	}
}

// Any other pane read error still counts as a failure, and three of them still
// send the review-failed notice.
func TestResumedHostErrorStillCountsAndNotifies(t *testing.T) {
	f := asyncReview(t)
	f.s.Config.Daemon.PR.ReviewRetry = config.ReviewRetry{Initial: "1m", Maximum: "2m", Failures: 3}
	if err := f.review(t); err != nil {
		t.Fatalf("initial review: %v", err)
	}
	old := readReviewerJob(t, f.s, f.r, 1)
	unreachableReviewerHub(t, f.s, "invalid_args")
	for i := 1; i <= 3; i++ {
		err := f.s.RetryReview(f.ctx, f.r, f.g.pull, Options{})
		if err == nil || errors.Is(err, ErrReviewPending) || errors.Is(err, errPassPending) {
			t.Fatalf("evaluation %d: err=%v, want a real review failure", i, err)
		}
		st := retryStateOf(t, f.s, f.r)
		if st.Failures != i || st.Backoffs != i || st.Escalated != (i >= 3) {
			t.Fatalf("evaluation %d: state=%+v", i, st)
		}
		f.c.t = st.Next
	}
	if len(f.runner.spawns) != 1 {
		t.Fatalf("spawns=%d, want no replacement", len(f.runner.spawns))
	}
	if got := readReviewerJob(t, f.s, f.r, 1); got.Label != old.Label {
		t.Fatalf("label=%q, want %q", got.Label, old.Label)
	}
	if rows := auditRows(t, f.s, f.r, "reviewer-host-waiting"); len(rows) != 0 {
		t.Fatalf("reviewer-host-waiting rows=%v, want none for a counted error", rows)
	}
	if rows := auditRows(t, f.s, f.r, "review-failed"); len(rows) != 3 {
		t.Fatalf("review-failed rows=%v, want three", rows)
	}
	if _, failed := resultLostNotices(f.s); failed != 1 {
		t.Fatalf("review-failed notices=%d events=%+v, want one", failed, f.s.Notifier.(*fakeNotifier).events)
	}
}

// One reviewer-host-waiting row is written per label and reason across
// repeated polls, and a reviewer job file without the new field still loads.
func TestReviewerHostWaitingAuditOnceAndOldRecordLoads(t *testing.T) {
	f := asyncReview(t)
	f.s.Config.Daemon.PR.ReviewRetry = config.ReviewRetry{Initial: "1m", Maximum: "30m", Failures: 3}
	if err := f.review(t); err != nil {
		t.Fatalf("initial review: %v", err)
	}
	old := readReviewerJob(t, f.s, f.r, 1)
	path := f.s.reviewerJobPath(f.r.Name, 7, 1)
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var raw map[string]any
	if err := json.Unmarshal(b, &raw); err != nil {
		t.Fatal(err)
	}
	delete(raw, "host_waits")
	b, err = json.Marshal(raw)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
	hub := unreachableReviewerHub(t, f.s, "node_timeout")
	for i := 1; i <= 2; i++ {
		f.c.t = f.c.t.Add(time.Minute)
		if err := f.s.RetryReview(f.ctx, f.r, f.g.pull, Options{}); !errors.Is(err, ErrReviewPending) {
			t.Fatalf("node_timeout poll %d: err=%v", i, err)
		}
	}
	rows := auditRows(t, f.s, f.r, "reviewer-host-waiting")
	if len(rows) != 1 || rows[0]["label"] != old.Label || rows[0]["host"] != "node-a" || rows[0]["reason"] != "node_timeout" {
		t.Fatalf("rows after node_timeout=%v, want one", rows)
	}
	setHubNodeError(hub, "hub_draining")
	for i := 1; i <= 2; i++ {
		f.c.t = f.c.t.Add(time.Minute)
		if err := f.s.RetryReview(f.ctx, f.r, f.g.pull, Options{}); !errors.Is(err, ErrReviewPending) {
			t.Fatalf("hub_draining poll %d: err=%v", i, err)
		}
	}
	rows = auditRows(t, f.s, f.r, "reviewer-host-waiting")
	if len(rows) != 2 || rows[1]["label"] != old.Label || rows[1]["host"] != "node-a" || rows[1]["reason"] != "hub_draining" {
		t.Fatalf("rows after reason change=%v, want one more for hub_draining", rows)
	}
	if got := readReviewerJob(t, f.s, f.r, 1); got.Label != old.Label {
		t.Fatalf("label=%q, want %q", got.Label, old.Label)
	}
}
