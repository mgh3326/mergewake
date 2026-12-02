package pipeline

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mgh3326/mergewake/internal/config"
	"github.com/mgh3326/mergewake/internal/github"
	"github.com/mgh3326/mergewake/internal/integrations"
	"github.com/mgh3326/mergewake/internal/policy"
	"github.com/mgh3326/mergewake/internal/prstatus"
)

// The ladder step is owed until its outcome ends it. These tests use only the
// identifiers that exist on the base commit, so the same file runs against
// base to show which of them fail there.

// ladderOrder records the order of escalate-author calls and findings sends.
type ladderOrder struct {
	mu  sync.Mutex
	seq []string
}

func (o *ladderOrder) add(step string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.seq = append(o.seq, step)
}

func (o *ladderOrder) steps() []string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]string(nil), o.seq...)
}

type orderedRunner struct {
	*roundRuleRunner
	order *ladderOrder
}

func (r *orderedRunner) Run(ctx context.Context, command string, args []string, input, dir string) ([]byte, error) {
	if command == "panewire" && len(args) > 0 && args[0] == "escalate-author" {
		r.order.add("escalate")
	}
	return r.roundRuleRunner.Run(ctx, command, args, input, dir)
}

type orderedNotifier struct {
	*ackNotifier
	order *ladderOrder
}

func (n *orderedNotifier) Notify(ctx context.Context, e integrations.Event) error {
	if e.Type == "findings" {
		n.order.add("findings:" + e.Lane)
	}
	return n.ackNotifier.Notify(ctx, e)
}

// ladderNoticeCount counts mergewake's own ladder notices (ended, refusal).
func ladderNoticeCount(n *ackNotifier) int {
	count := 0
	for _, e := range n.events {
		if strings.HasPrefix(e.ID, "mergewake-ladder-") {
			count++
		}
	}
	return count
}

// auditRow returns the first audit line of command, or "".
func auditRow(t *testing.T, s *Service, repo, command string) string {
	t.Helper()
	for _, line := range auditLines(t, s, repo) {
		if strings.Contains(line, `"command":"`+command+`"`) {
			return line
		}
	}
	return ""
}

func auditCount(t *testing.T, s *Service, repo, command string) int {
	t.Helper()
	count := 0
	for _, line := range auditLines(t, s, repo) {
		if strings.Contains(line, `"command":"`+command+`"`) {
			count++
		}
	}
	return count
}

// ladderDeferredPending is panewire's rc 124 answer for a deferred call.
const ladderDeferredPending = "PENDING code=deferred reason=busy expires_at=2026-11-02T09:00:00Z\n"

// Acceptance 1: at the ladder round, escalate-author runs before the author
// batch. On rc 0 the old author gets no batch, and the threads are not sent
// again on a later pass.
func TestLadderLandedBatchGoesToSuccessorOnly(t *testing.T) {
	t.Run("landed_withholds_batch", func(t *testing.T) {
		s, g, n, _, run, r := roundRuleSetup(t, 5)
		order := &ladderOrder{}
		s.Runner = &orderedRunner{roundRuleRunner: run, order: order}
		s.Notifier = &orderedNotifier{ackNotifier: n, order: order}
		g.feedback.Threads = []github.ReviewThread{ownFinding("T1", "high", 10)}
		run.escalateRC = 0

		deliver(t, s, r)
		deliver(t, s, r)

		if calls, _, _ := escalateSnapshot(run); calls != 1 {
			t.Fatalf("escalate-author calls = %d, want 1", calls)
		}
		if got := order.steps(); !slices.Equal(got, []string{"escalate"}) {
			t.Fatalf("call order = %v, want [escalate]: a landed call must not be followed by the author batch", got)
		}
		if st := s.loadRoundRuleState(r.Name, 7); !st.escalated() {
			t.Fatal("rc 0 did not settle the step")
		}
		rows := mustDeliveries(t, s, r.Name)
		if len(rows) != 1 || rows[0].AckBy != "escalate-author" || !slices.Equal(rows[0].Threads, []string{"T1"}) {
			t.Fatalf("no-left-out ledger = %+v, want one handed-over row for T1", rows)
		}
		if len(n.events) != 0 {
			t.Fatalf("no-left-out events = %v, want none", eventIDs(n.events))
		}
	})

	t.Run("unlanded_call_sends_batch_after_it", func(t *testing.T) {
		s, g, n, _, run, r := roundRuleSetup(t, 5)
		order := &ladderOrder{}
		s.Runner = &orderedRunner{roundRuleRunner: run, order: order}
		s.Notifier = &orderedNotifier{ackNotifier: n, order: order}
		g.feedback.Threads = []github.ReviewThread{ownFinding("T1", "high", 10)}
		run.escalateRC = 2
		run.escalateOutput = "panewire: quota_refused: no quota\n"

		deliver(t, s, r)

		if got := order.steps(); !slices.Equal(got, []string{"escalate", "findings:w-7"}) {
			t.Fatalf("call order = %v, want [escalate findings:w-7]", got)
		}
	})
}

func TestLadderLandedLeftOutFindingsGoToAuthor(t *testing.T) {
	s, g, n, _, run, r := roundRuleSetup(t, 5)
	var threads []github.ReviewThread
	path := strings.Repeat("p", 400)
	for i := 0; i < 300; i++ {
		threads = append(threads, boundFinding(fmt.Sprintf("L%03d", i), "low", path, i+1, "nit"))
	}
	threads = append(threads, boundFinding("H1", "high", path, 500, "bad"))
	g.feedback.Threads = threads
	run.escalateRC = 0

	deliver(t, s, r)

	var handoff, author findingsDelivery
	for _, row := range mustDeliveries(t, s, r.Name) {
		if row.AckBy == "escalate-author" {
			handoff = row
		} else if row.Scope == "author" {
			author = row
		}
	}
	if len(handoff.Threads) == 0 || len(author.Threads) == 0 {
		t.Fatalf("handoff threads=%d author threads=%d; expected both kept and left-out deliveries", len(handoff.Threads), len(author.Threads))
	}
	if len(handoff.Threads)+len(author.Threads) != len(threads) {
		t.Fatalf("handoff=%d author=%d total=%d; want all %d threads accounted", len(handoff.Threads), len(author.Threads), len(handoff.Threads)+len(author.Threads), len(threads))
	}
	_, _, file := escalateSnapshot(run)
	kept := map[string]bool{}
	for _, finding := range decodeEscalated(t, file) {
		kept[finding.Ref] = true
	}
	if len(kept) != len(handoff.Threads) {
		t.Fatalf("findings file kept %d threads, handoff ledger names %d", len(kept), len(handoff.Threads))
	}
	for _, id := range handoff.Threads {
		if !kept[id] {
			t.Fatalf("acked handoff contains thread %s absent from findings file", id)
		}
	}
	for _, id := range author.Threads {
		if kept[id] {
			t.Fatalf("left-out author delivery contains thread %s kept in findings file", id)
		}
	}
	findingsEvents := 0
	for _, event := range n.events {
		if event.Type == "findings" {
			findingsEvents++
		}
	}
	if findingsEvents != 1 {
		t.Fatalf("findings events=%d, want one author event for left-out threads", findingsEvents)
	}
}

func TestLadderLandedPriorFindingsDoNotMaskLeftOutBatch(t *testing.T) {
	s, g, _, _, run, r := roundRuleSetup(t, 5)
	path := strings.Repeat("p", 400)
	var threads []github.ReviewThread
	var priorIDs []string
	for i := 0; i < 80; i++ {
		id := fmt.Sprintf("OLD%03d", i)
		threads = append(threads, boundFinding(id, "high", path, i+1, "older unresolved finding"))
		priorIDs = append(priorIDs, id)
	}
	var newIDs []string
	for i := 0; i < 10; i++ {
		id := fmt.Sprintf("NEW%03d", i)
		threads = append(threads, boundFinding(id, "low", path, 200+i, "new finding"))
		newIDs = append(newIDs, id)
	}
	g.feedback.Threads = threads
	prior := findingsDelivery{
		ID: "prior-author-batch", PR: 7, Head: g.pull.Head.SHA, Scope: "author",
		Threads: priorIDs, Lane: "w-7", Via: "author", SentAt: s.now().UTC(),
	}
	if err := s.saveDeliveries(r.Name, 7, []findingsDelivery{prior}); err != nil {
		t.Fatal(err)
	}
	_, fit, err := buildFindingsFile(g.feedback)
	if err != nil {
		t.Fatal(err)
	}
	if fit.leftOut == 0 || fit.sent < len(newIDs) {
		t.Fatalf("fixture fit = sent %d left_out %d; need older findings to crowd out new findings", fit.sent, fit.leftOut)
	}
	keptNew := 0
	for _, ref := range fit.keptRefs {
		if slices.Contains(newIDs, ref) {
			keptNew++
		}
	}
	if keptNew == len(newIDs) {
		t.Fatalf("fixture kept all %d new findings; want at least one crowded out", len(newIDs))
	}
	run.escalateRC = 0

	deliver(t, s, r)

	rows := mustDeliveries(t, s, r.Name)
	var handoff, author *findingsDelivery
	for i := range rows {
		if rows[i].AckBy == "escalate-author" {
			handoff = &rows[i]
		} else if rows[i].Scope == "author" && rows[i].ID != prior.ID {
			author = &rows[i]
		}
	}
	if author == nil {
		t.Fatalf("missing author delivery for left-out new findings: handoff=%v", handoff)
	}
	keptSet := map[string]bool{}
	for _, ref := range fit.keptRefs {
		keptSet[ref] = true
	}
	if handoff != nil {
		for _, id := range handoff.Threads {
			if !keptSet[id] {
				t.Errorf("handed-over row includes %s absent from successor file", id)
			}
		}
	}
	for _, id := range author.Threads {
		if keptSet[id] {
			t.Errorf("author row includes %s present in successor file", id)
		}
	}
	for _, id := range newIDs {
		if keptSet[id] && !slices.Contains(handoff.Threads, id) {
			t.Errorf("kept new finding %s absent from handoff row", id)
		}
		if !keptSet[id] && handoff != nil && slices.Contains(handoff.Threads, id) {
			t.Errorf("left-out new finding %s present in handoff row", id)
		}
		if !keptSet[id] && !slices.Contains(author.Threads, id) {
			t.Errorf("left-out new finding %s absent from author row", id)
		}
	}
}

func mustDeliveries(t *testing.T, s *Service, repo string) []findingsDelivery {
	t.Helper()
	rows, err := s.loadDeliveries(repo)
	if err != nil {
		t.Fatal(err)
	}
	return rows
}

// Acceptance 2: four pane_busy answers on four new done heads make four calls,
// and the step stays owed. A fifth round that lands marks it landed.
func TestLadderPaneBusyOwedOncePerRound(t *testing.T) {
	s, g, _, _, run, r := roundRuleSetup(t, 5)
	g.feedback.Threads = []github.ReviewThread{ownFinding("T1", "high", 10)}
	run.escalateRC = 2
	run.escalateOutput = "panewire: pane_busy: the author pane is busy\n"

	// Round 5 on shaA is the first call; three more done heads each get one
	// pane_busy answer, so four rounds ask four times.
	heads := []string{strings.Repeat("c", 40), strings.Repeat("d", 40), strings.Repeat("e", 40)}
	deliver(t, s, r)
	for _, head := range heads {
		g.pull.Head.SHA = head
		g.refs[doneRef(7, head)] = true
		deliver(t, s, r)
		deliver(t, s, r) // the same done head does not ask again
	}

	if calls, _, _ := escalateSnapshot(run); calls != 4 {
		t.Fatalf("pane_busy calls over four done rounds = %d, want 4", calls)
	}
	if st := s.loadRoundRuleState(r.Name, 7); st.escalated() {
		t.Fatal("pane_busy answers settled the owed step")
	}

	// A fifth done round lands.
	g.pull.Head.SHA = strings.Repeat("f", 40)
	g.refs[doneRef(7, g.pull.Head.SHA)] = true
	run.escalateRC = 0
	run.escalateOutput = ""
	deliver(t, s, r)

	if calls, _, _ := escalateSnapshot(run); calls != 5 {
		t.Fatalf("calls after the landing round = %d, want 5", calls)
	}
	if st := s.loadRoundRuleState(r.Name, 7); !st.escalated() {
		t.Fatal("landing round did not settle the step")
	}
}

// Acceptance 3: a deferred 124 stays owed past the two-hour pending bound with
// no "ended without successor". Its PENDING line is parsed into the reason and
// expires_at on the ladder-deferred row.
func TestLadderDeferredStaysOwedPastPendingBound(t *testing.T) {
	s, g, n, _, run, r := roundRuleSetup(t, 5)
	g.feedback.Threads = []github.ReviewThread{ownFinding("T1", "high", 10)}
	t0 := time.Date(2026, 11, 1, 9, 0, 0, 0, time.UTC)
	s.Now = func() time.Time { return t0 }
	run.escalateRC = 124
	run.escalateOutput = ladderDeferredPending

	deliver(t, s, r)
	row := auditRow(t, s, r.Name, "ladder-deferred")
	if row == "" {
		t.Fatalf("deferred 124 missing ladder-deferred audit: %v", auditLines(t, s, r.Name))
	}
	for _, want := range []string{`"reason":"busy"`, `"expires_at":"2026-11-02T09:00:00Z"`} {
		if !strings.Contains(row, want) {
			t.Fatalf("ladder-deferred row missing %s: %s", want, row)
		}
	}

	s.Now = func() time.Time { return t0.Add(3 * time.Hour) }
	deliver(t, s, r)

	if calls, _, _ := escalateSnapshot(run); calls != 2 {
		t.Fatalf("deferred step asked %d times, want 2 (owed, retried)", calls)
	}
	if st := s.loadRoundRuleState(r.Name, 7); st.escalated() {
		t.Fatal("deferred step ended past the pending bound")
	}
	if auditHas(t, s, r.Name, "ladder-ended-no-successor") {
		t.Fatal("deferred step recorded ended-without-successor")
	}
	if got := ladderNoticeCount(n); got != 0 {
		t.Fatalf("deferred step sent %d ladder notices, want 0: %+v", got, n.events)
	}
}

// Acceptance 3 (end): each rc 2 end without a successor is recorded as
// ladder-intact with its code. The hub relays it, so mergewake sends no notice,
// and no later pass asks again.
func TestLadderUnlandedEndsRecordedWithoutNotice(t *testing.T) {
	for _, code := range []string{"deferred_expired", "task_closed", "job_mismatch", "job_not_live"} {
		t.Run(code, func(t *testing.T) {
			s, g, n, _, run, r := roundRuleSetup(t, 5)
			g.feedback.Threads = []github.ReviewThread{ownFinding("T1", "high", 10)}
			t0 := time.Date(2026, 11, 1, 9, 0, 0, 0, time.UTC)
			s.Now = func() time.Time { return t0 }
			run.escalateRC = 124
			run.escalateOutput = ladderDeferredPending
			deliver(t, s, r)

			s.Now = func() time.Time { return t0.Add(3 * time.Hour) }
			run.escalateRC = 2
			run.escalateOutput = fmt.Sprintf("panewire: %s: the step cannot land\n", code)
			deliver(t, s, r)

			if st := s.loadRoundRuleState(r.Name, 7); !st.escalated() {
				t.Fatalf("%s did not end the step", code)
			}
			row := auditRow(t, s, r.Name, "ladder-intact")
			if !strings.Contains(row, fmt.Sprintf(`"code":"%s"`, code)) {
				t.Fatalf("ladder-intact row lacks code %s: %s", code, row)
			}
			if got := ladderNoticeCount(n); got != 0 {
				t.Fatalf("%s sent %d ladder notices, want 0", code, got)
			}
			deliver(t, s, r)
			if calls, _, _ := escalateSnapshot(run); calls != 2 {
				t.Fatalf("%s: calls after the end = %d, want 2", code, calls)
			}
		})
	}
}

// Acceptance 4: with no bound job, no escalate-author call is made. One
// ladder-no-job row is written for the round, and the step stays owed until a
// later pass has a job.
func TestLadderNoJobMakesNoCall(t *testing.T) {
	s, g, _, sink, run, r := roundRuleSetup(t, 5)
	g.feedback.Threads = []github.ReviewThread{ownFinding("T1", "high", 10)}
	job := sink.jobs["2481"]
	delete(sink.jobs, "2481")
	run.escalateRC = 0

	deliver(t, s, r)
	deliver(t, s, r)

	if calls, _, _ := escalateSnapshot(run); calls != 0 {
		t.Fatalf("no bound job made %d escalate-author calls, want 0", calls)
	}
	if got := auditCount(t, s, r.Name, "ladder-no-job"); got != 1 {
		t.Fatalf("ladder-no-job rows = %d, want 1 for the round", got)
	}
	if st := s.loadRoundRuleState(r.Name, 7); st.escalated() {
		t.Fatal("no bound job settled the step")
	}

	sink.jobs["2481"] = job
	deliver(t, s, r)

	calls, args, _ := escalateSnapshot(run)
	if calls != 1 {
		t.Fatalf("escalate-author calls once a job is bound = %d, want 1", calls)
	}
	if !slices.Contains(args, job) {
		t.Fatalf("escalate-author args %v do not carry job %q", args, job)
	}
	if st := s.loadRoundRuleState(r.Name, 7); !st.escalated() {
		t.Fatal("the later call did not settle the owed step")
	}
}

// Acceptance 5: a round-7 hold with an owed step carries the "ladder step owed
// since" clause, with the deferred reason and expiry; a landed step says
// "author stepped up".
func TestLadderHoldClauseNamesOwedStep(t *testing.T) {
	holdText := func(t *testing.T, s *Service, n *ackNotifier, g *roundRuleGH, r config.Repo) string {
		t.Helper()
		p := policy.Policy{ReviewGate: &policy.ReviewGate{Land: "graded"}}
		if _, err := s.mergeGate(context.Background(), r, g.pull, p, shaB); err != nil {
			t.Fatalf("mergeGate err: %v", err)
		}
		if err := s.NotifyPR(context.Background(), r, 7, Options{}); err != nil {
			t.Fatalf("NotifyPR err: %v", err)
		}
		for _, e := range n.events {
			if e.Type == "decision" && e.Lane == "design-lane" {
				return e.Text
			}
		}
		t.Fatalf("no hold decision event: %+v", n.events)
		return ""
	}

	t.Run("owed_names_since_and_deferral", func(t *testing.T) {
		s, g, n, _, run, r := roundRuleSetup(t, 7)
		g.feedback.Threads = []github.ReviewThread{ownFinding("T1", "high", 10)}
		s.Now = func() time.Time { return time.Date(2026, 11, 1, 9, 0, 0, 0, time.UTC) }
		run.escalateRC = 124
		run.escalateOutput = ladderDeferredPending
		deliver(t, s, r)

		text := holdText(t, s, n, g, r)
		for _, want := range []string{
			"ladder step owed since 2026-11-01T09:00:00Z",
			"(deferred: busy, expires 2026-11-02T09:00:00Z)",
		} {
			if !strings.Contains(text, want) {
				t.Fatalf("hold decision missing %q: %s", want, text)
			}
		}
	})

	t.Run("landed_says_author_stepped_up", func(t *testing.T) {
		s, g, n, _, run, r := roundRuleSetup(t, 7)
		g.feedback.Threads = []github.ReviewThread{ownFinding("T1", "high", 10)}
		run.escalateRC = 0
		deliver(t, s, r)

		text := holdText(t, s, n, g, r)
		if !strings.Contains(text, "author stepped up") {
			t.Fatalf("hold decision after a landed step lacks the clause: %s", text)
		}
	})
}

// A refused dispositions line on a thread the ladder successor was handed is
// named to the author in the next send, not dropped. The handed-over findings
// file has no note field, so the note goes out in the left-out send, and its
// ledger entry is cleared only after that send names it.
func TestLadderLandedRefusalNoteReachesSuccessor(t *testing.T) {
	s, g, n, _, run, r := roundRuleSetup(t, 5)
	g.feedback.Threads = []github.ReviewThread{dispThread("101", "high", 10)}
	g.issueComments = []github.IssueComment{blockAt("dev", dispT0, "r101 defer hk 2481")}
	run.escalateRC = 0

	deliver(t, s, r)
	deliver(t, s, r)

	if calls, _, _ := escalateSnapshot(run); calls != 1 {
		t.Fatalf("escalate-author calls = %d, want 1", calls)
	}
	named := false
	for _, e := range n.events {
		if strings.Contains(e.Text, "disposition refused: r101") {
			named = true
		}
	}
	if !named {
		t.Fatalf("no event names the refused line for the successor; events=%v", eventIDs(n.events))
	}
	led, e := loadDispositionLedger(s.dispositionLedgerFile(r.Name, 7))
	if e != nil {
		t.Fatal(e)
	}
	if len(led.Notes) != 0 {
		t.Fatalf("ledger still holds %d note(s) after the successor was sent the line: %+v", len(led.Notes), led.Notes)
	}
}

func TestLadderHoldsFindingsWhileOwed(t *testing.T) {
	for _, outcome := range []string{"landed", "refused", "expired", "owner"} {
		t.Run(outcome, func(t *testing.T) {
			s, g, n, _, run, r := roundRuleSetup(t, 5)
			now := s.now()
			s.Now = func() time.Time { return now }
			g.feedback.Threads = []github.ReviewThread{ownFinding("T1", "high", 10)}
			run.escalateRC = 124
			run.escalateOutput = "PENDING reason=close binding unavailable"
			if outcome == "expired" {
				run.escalateOutput = ladderDeferredPending
			}
			if outcome == "owner" {
				g.feedback.Threads = append(g.feedback.Threads, finding("T2", "review-bot",
					"<!-- mergewake-severity:medium -->\n<!-- mergewake-advisory -->\n**Advisory** outside the contract", 20))
			}
			deliver(t, s, r)
			for _, row := range mustDeliveries(t, s, r.Name) {
				if row.Scope == "author" {
					t.Fatalf("author batch delivered while ladder owed: threads=%v", row.Threads)
				}
			}
			if outcome == "owner" {
				rows := mustDeliveries(t, s, r.Name)
				if len(rows) != 1 || rows[0].Scope != "owner" || !slices.Equal(rows[0].Threads, []string{"T2"}) {
					t.Fatalf("owner delivery = %+v, want one owner batch for T2", rows)
				}
			}

			deliver(t, s, r)
			if got := auditCount(t, s, r.Name, "ladder-hold"); got != 1 {
				t.Fatalf("hold audits = %d, want one for this head", got)
			}
			switch outcome {
			case "landed":
				run.escalateRC, run.escalateOutput = 0, ""
			case "refused":
				run.escalateRC, run.escalateOutput = 2, "panewire: quota_refused: no quota"
			case "expired":
				run.escalateOutput = ladderPendingNotBusy
				now = now.Add(21 * time.Minute)
			case "owner":
				g.pull.Head.SHA = shaB
				g.refs[doneRef(7, shaB)] = true
				g.feedback.Threads = append(g.feedback.Threads, ownFinding("T3", "high", 30))
				deliver(t, s, r)
				deliver(t, s, r)
				if got := auditCount(t, s, r.Name, "ladder-hold"); got != 2 {
					t.Fatalf("hold audits across two heads = %d, want 2", got)
				}
				s.recordStatus(r, g.pull, gateVerdict{}, now)
				status, err := prstatus.Read(s.Config.StateDir, r.Name, 7)
				if err != nil || !strings.Contains(strings.Join(status.Reasons, " "), "findings_held:2") {
					t.Fatalf("PR status reasons = %v, error = %v, want findings_held:2", status.Reasons, err)
				}
				if rows := mustDeliveries(t, s, r.Name); len(rows) != 1 || rows[0].Scope != "owner" {
					t.Fatalf("held head added a delivery: %+v", rows)
				}
				return
			}

			deliver(t, s, r)
			rows := mustDeliveries(t, s, r.Name)
			if len(rows) != 1 || !slices.Equal(rows[0].Threads, []string{"T1"}) {
				t.Fatalf("released batch = %+v, want one delivery for T1", rows)
			}
			deliver(t, s, r)
			sends := 0
			for _, event := range n.events {
				if event.Type == "findings" {
					sends++
				}
			}
			if outcome == "landed" {
				if rows[0].AckBy != "escalate-author" || sends != 0 {
					t.Fatalf("handoff ack=%q author sends=%d, want escalate-author and zero sends", rows[0].AckBy, sends)
				}
			} else if sends != 1 || rows[0].Scope != "author" {
				t.Fatalf("release scope=%q findings sends=%d, want one author send", rows[0].Scope, sends)
			}
			if outcome == "expired" {
				if got := auditCount(t, s, r.Name, "ladder-hold-expired"); got != 1 {
					t.Fatalf("expiry audits = %d, want one", got)
				}
				if calls, _, _ := escalateSnapshot(run); calls != 4 || !s.loadRoundRuleState(r.Name, 7).ladderOwedNow() {
					t.Fatalf("expired hold stopped the owed ladder: calls=%d, want 4", calls)
				}
			}
		})
	}
}

func TestLadderTransientRefusalRetriesOnNextDoneHead(t *testing.T) {
	for _, code := range []string{"worktree_unreadable", "staged_expired"} {
		t.Run(code, func(t *testing.T) {
			s, g, n, _, run, r := roundRuleSetup(t, 5)
			g.feedback.Threads = []github.ReviewThread{ownFinding("T1", "high", 10)}
			run.escalateRC = 2
			run.escalateOutput = "panewire: " + code + ": staged checkout changed notified=owner-lane"

			deliver(t, s, r)
			if !s.loadRoundRuleState(r.Name, 7).ladderOwedNow() {
				t.Fatal("transient refusal settled the ladder step")
			}
			if len(n.events) != 0 || len(mustDeliveries(t, s, r.Name)) != 0 {
				t.Fatalf("transient refusal sent a notice or findings: %v", eventIDs(n.events))
			}
			row := auditRow(t, s, r.Name, "ladder-transient-retry")
			for _, field := range []string{`"code":"` + code + `"`, `"calls":1`, `"notified":"owner-lane"`} {
				if !strings.Contains(row, field) {
					t.Fatalf("retry audit missing %s: %s", field, row)
				}
			}

			run.escalateRC, run.escalateOutput = 0, ""
			deliver(t, s, r)
			g.pull.Head.SHA = shaB
			deliver(t, s, r)
			if calls, _, _ := escalateSnapshot(run); calls != 1 {
				t.Fatalf("transient refusal retried before a new done head: calls=%d", calls)
			}
			g.refs[doneRef(7, shaB)] = true
			deliver(t, s, r)
			if calls, _, _ := escalateSnapshot(run); calls != 2 {
				t.Fatalf("transient refusal did not retry on the new done head: calls=%d", calls)
			}
			rows := mustDeliveries(t, s, r.Name)
			if len(n.events) != 0 || len(rows) != 1 || rows[0].AckBy != "escalate-author" || !slices.Equal(rows[0].Threads, []string{"T1"}) {
				t.Fatalf("next-head handoff = %+v, events = %v", rows, eventIDs(n.events))
			}
		})
	}
}
