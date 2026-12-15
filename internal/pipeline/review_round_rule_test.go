package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mgh3326/mergewake/internal/config"
	"github.com/mgh3326/mergewake/internal/github"
	"github.com/mgh3326/mergewake/internal/integrations"
	"github.com/mgh3326/mergewake/internal/policy"
)

type roundRuleRunner struct {
	*fakeRunner
	callsMu        sync.Mutex
	escalateCalls  int
	lastArgs       []string
	findingsJSON   string
	escalateRC     int
	escalateErr    error
	escalateOutput string
}

type stopAtLadderIntactWriter struct{}

func (stopAtLadderIntactWriter) Write(p []byte) (int, error) {
	if strings.Contains(string(p), "ladder-intact") {
		panic("simulated stop after ladder state save")
	}
	return len(p), nil
}

func (r *roundRuleRunner) Run(ctx context.Context, command string, args []string, input, dir string) ([]byte, error) {
	if command == "panewire" && len(args) > 0 && args[0] == "escalate-author" {
		r.callsMu.Lock()
		r.escalateCalls++
		r.lastArgs = append([]string(nil), args...)
		for i, a := range args {
			if a == "--findings-file" && i+1 < len(args) {
				if b, err := os.ReadFile(args[i+1]); err == nil {
					r.findingsJSON = string(b)
				}
			}
		}
		rc := r.escalateRC
		err := r.escalateErr
		out := r.escalateOutput
		r.callsMu.Unlock()
		if err != nil {
			return nil, err
		}
		if rc != 0 {
			return []byte(out), &integrations.CommandError{
				Command: "panewire",
				Err:     fmt.Errorf("exit status %d", rc),
				Stderr:  out,
			}
		}
		if out == "" {
			out = "job=w-7 rung=claude-opus@high\n"
		}
		return []byte(out), nil
	}
	return r.fakeRunner.Run(ctx, command, args, input, dir)
}

type roundRuleGH struct {
	*fakeGH
	commentsMu    sync.Mutex
	issueComments []github.IssueComment
	doneErr       map[string]error
	freshMu       sync.Mutex
	freshPull     github.Pull
	freshPullSet  bool
	freshPullErr  error
	freshPulls    int
}

func (g *roundRuleGH) PullMetadata(ctx context.Context, repo string, n int) (github.Pull, error) {
	if !github.IsFresh(ctx) {
		return g.fakeGH.Pull(ctx, repo, n)
	}
	g.freshMu.Lock()
	defer g.freshMu.Unlock()
	g.freshPulls++
	if g.freshPullErr != nil {
		return github.Pull{}, g.freshPullErr
	}
	if g.freshPullSet {
		return g.freshPull, nil
	}
	fakeGHMu.Lock()
	defer fakeGHMu.Unlock()
	return g.fakeGH.pull, nil
}

func (g *roundRuleGH) ReviewClaimed(ctx context.Context, repo string, n int, marker string) (bool, error) {
	if err := g.doneErr[marker]; err != nil {
		return false, err
	}
	return g.fakeGH.ReviewClaimed(ctx, repo, n, marker)
}

type failedAncestorRoundGH struct {
	*roundRuleGH
	err error
}

func (g *failedAncestorRoundGH) Ancestor(context.Context, string, string, string) (bool, error) {
	return false, g.err
}

func (g *roundRuleGH) IssueComments(_ context.Context, _ string, _ int) ([]github.IssueComment, error) {
	g.commentsMu.Lock()
	defer g.commentsMu.Unlock()
	return append([]github.IssueComment(nil), g.issueComments...), nil
}

func (g *roundRuleGH) PostIssueComment(ctx context.Context, repo string, n int, body string) error {
	g.commentsMu.Lock()
	g.issueComments = append(g.issueComments, github.IssueComment{
		Body: body,
		User: github.PullUser{Login: "operator", Type: "User"},
	})
	g.commentsMu.Unlock()
	return g.fakeGH.PostIssueComment(ctx, repo, n, body)
}

func roundRuleSetup(t *testing.T, rounds int) (*Service, *roundRuleGH, *ackNotifier, *jobSink, *roundRuleRunner, config.Repo) {
	t.Helper()
	s, g, n, sink, r, _ := deliverSetup(t)
	run := &roundRuleRunner{fakeRunner: s.Runner.(*fakeRunner)}
	rgh := &roundRuleGH{fakeGH: g}
	s.GH = rgh
	s.Runner = run

	// Set task lane to a dedicated design lane
	sink.lanes["2481"] = "design-lane"

	passes := map[string][]github.PassReceipt{}
	for i := 1; i <= rounds; i++ {
		sha := shaA
		if i < rounds {
			sha = strings.Repeat(string(rune('0'+i)), 40)
		}
		passes[sha] = []github.PassReceipt{{Pass: 1, Patch: "patch-" + string(rune('0'+i)), Round: i}}
		if i < rounds {
			rgh.fakeGH.refs["mergewake/reviews/7/"+sha+"-done"] = true
		}
	}
	rgh.fakeGH.passes = passes
	markReviewed(rgh.fakeGH)

	return s, rgh, n, sink, run, r
}

// (a) round 3 (consult) without a pass gets the directive only;
// round 5 (ladder) without a pass gets one escalate-author call with the right flags and findings file.
func TestRoundRule_a_Round3DirectiveAndEscalateAuthor(t *testing.T) {
	// 1. Round 3 (consult): directive to worker, no panewire escalate-author call
	t.Run("round_3_consult_directive_only", func(t *testing.T) {
		s, g, n, _, run, r := roundRuleSetup(t, 3)
		g.feedback.Threads = []github.ReviewThread{
			ownFinding("T1", "high", 10),
			ownFinding("T2", "medium", 20),
		}

		deliver(t, s, r)

		if n.count != 1 {
			t.Fatalf("want 1 findings delivery event, got %d: %+v", n.count, n.events)
		}
		ev := n.events[0]
		wantDirective := Round3Directive
		if !strings.Contains(ev.Text, wantDirective) {
			t.Fatalf("findings message missing directive: %s", ev.Text)
		}
		if ev.Lane != "w-7" {
			t.Fatalf("findings sent to lane %q, want worker lane w-7", ev.Lane)
		}

		run.callsMu.Lock()
		calls := run.escalateCalls
		run.callsMu.Unlock()

		if calls != 0 {
			t.Fatalf("round 3 must not call escalate-author, got %d calls", calls)
		}

		// Verify nothing was sent to design lane at round 3
		for _, e := range n.events {
			if e.Lane == "design-lane" || e.Lane == "operator-desk" {
				t.Errorf("unexpected event sent to design lane at round 3: %+v", e)
			}
		}
	})

	// 2. Round 5 (ladder): executes panewire escalate-author with --round 5 and findings file
	t.Run("round_5_ladder_escalate_author", func(t *testing.T) {
		s, g, n, _, run, r := roundRuleSetup(t, 5)
		g.feedback.Threads = []github.ReviewThread{
			ownFinding("T1", "high", 10),
			ownFinding("T2", "medium", 20),
		}

		deliver(t, s, r)

		run.callsMu.Lock()
		calls := run.escalateCalls
		args := append([]string(nil), run.lastArgs...)
		findingsJSON := run.findingsJSON
		run.callsMu.Unlock()

		if calls != 1 {
			t.Fatalf("want 1 escalate-author call at round 5, got %d", calls)
		}

		wantArgs := map[string]string{
			"--task":  "2481",
			"--job":   "w-7",
			"--pr":    r.Name + "#7",
			"--round": "5",
		}
		for flag, want := range wantArgs {
			found := false
			for i := 0; i < len(args)-1; i++ {
				if args[i] == flag && args[i+1] == want {
					found = true
					break
				}
			}
			if !found {
				t.Errorf("escalate-author missing flag %s %s, got args: %v", flag, want, args)
			}
		}

		var fs []struct {
			Ref      string `json:"ref"`
			Severity string `json:"severity"`
			Path     string `json:"path"`
			Line     int    `json:"line"`
			Title    string `json:"title"`
			Body     string `json:"body"`
		}
		if err := json.Unmarshal([]byte(findingsJSON), &fs); err != nil {
			t.Fatalf("unmarshal findings file JSON: %v, raw: %s", err, findingsJSON)
		}
		if len(fs) < 2 {
			t.Fatalf("want at least 2 findings in findings file, got %d: %+v", len(fs), fs)
		}
		hasT1 := false
		for _, f := range fs {
			if f.Ref == "T1" {
				hasT1 = true
				if f.Severity != "high" || f.Line != 10 || f.Path != "tool" {
					t.Errorf("T1 finding mismatch: %+v", f)
				}
			}
		}
		if !hasT1 {
			t.Errorf("findings file missing T1: %+v", fs)
		}

		for _, e := range n.events {
			if e.Lane == "design-lane" || e.Lane == "operator-desk" {
				t.Errorf("unexpected event sent to design lane at round 5: %+v", e)
			}
		}
	})
}

// (b) a restart before or after the call does not repeat it.
func TestRoundRule_b_Round3RestartNoDuplicate(t *testing.T) {
	s, g, _, _, run, r := roundRuleSetup(t, 5)
	g.feedback.Threads = []github.ReviewThread{
		ownFinding("T1", "high", 10),
	}

	// First pass
	deliver(t, s, r)

	run.callsMu.Lock()
	calls1 := run.escalateCalls
	run.callsMu.Unlock()
	if calls1 != 1 {
		t.Fatalf("first run calls = %d, want 1", calls1)
	}

	// Simulate restart on same state directory
	restarted := *s
	deliver(t, &restarted, r)

	run.callsMu.Lock()
	calls2 := run.escalateCalls
	run.callsMu.Unlock()
	if calls2 != 1 {
		t.Fatalf("after restart calls = %d, want 1 (must not repeat)", calls2)
	}
}

// (c) rc 2 and a missing command are logged and the review goes on.
func TestRoundRule_c_Round3RC2AndMissingCommandLogged(t *testing.T) {
	// Sub-case 1: rc 2 with no_rung or quota_refused
	t.Run("rc_2", func(t *testing.T) {
		s, g, _, _, run, r := roundRuleSetup(t, 5)
		g.feedback.Threads = []github.ReviewThread{
			ownFinding("T1", "high", 10),
		}
		run.escalateRC = 2
		run.escalateOutput = "no_rung\n"

		if err := s.DeliverFindings(context.Background(), r, 7, Options{}); err != nil {
			t.Fatalf("DeliverFindings should succeed and review go on, got err: %v", err)
		}
	})

	// Sub-case 2: missing command
	t.Run("missing_command", func(t *testing.T) {
		s, g, _, _, run, r := roundRuleSetup(t, 5)
		g.feedback.Threads = []github.ReviewThread{
			ownFinding("T1", "high", 10),
		}
		run.escalateErr = exec.ErrNotFound

		if err := s.DeliverFindings(context.Background(), r, 7, Options{}); err != nil {
			t.Fatalf("DeliverFindings should continue when command missing, got err: %v", err)
		}
	})

	// Sub-case 3: timeout
	t.Run("timeout", func(t *testing.T) {
		s, g, _, _, run, r := roundRuleSetup(t, 5)
		g.feedback.Threads = []github.ReviewThread{
			ownFinding("T1", "high", 10),
		}
		run.escalateErr = context.DeadlineExceeded

		if err := s.DeliverFindings(context.Background(), r, 7, Options{}); err != nil {
			t.Fatalf("DeliverFindings should continue on timeout, got err: %v", err)
		}
	})
}

// (d) a base-only merge head does not count as a round.
func TestRoundRule_d_BaseOnlyMergeHeadNoRound(t *testing.T) {
	history := []github.ReviewedPass{
		{Head: "sha-1", PassReceipt: github.PassReceipt{Pass: 1, Patch: "patch-1", Round: 1}},
		{Head: "sha-2", PassReceipt: github.PassReceipt{Pass: 1, Patch: "patch-2", Round: 2}},
		// sha-3 is a base-only merge of sha-2: patch is identical to patch-2
		{Head: "sha-3", PassReceipt: github.PassReceipt{Pass: 1, Patch: "patch-2", Round: 2}},
	}
	rounds, patches := reviewRounds(history)
	if rounds != 2 {
		t.Fatalf("want 2 rounds for base-only merge head, got %d (patches: %v)", rounds, patches)
	}
}

// (e) round 7 (hold) without a pass holds the PR and sends exactly one decision event
// to the task lane (desk when the task lane is the desk or unknown); a later pass does not send another.
func TestRoundCountMarkerReadErrorDoesNotPersistHold(t *testing.T) {
	for _, tc := range []struct {
		name      string
		err       error
		wantError bool
		wantQuiet bool
	}{
		{name: "read succeeds"},
		{name: "read error", err: errors.New("temporary GitHub failure"), wantError: true},
		{name: "poll skipped", err: github.ErrPollSkipped, wantQuiet: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, g, _, _, _, r := roundRuleSetup(t, 7)
			a, b := strings.Repeat("a", 40), strings.Repeat("b", 40)
			head := strings.Repeat("7", 40)
			g.passes = map[string][]github.PassReceipt{
				a: {{Pass: 1, Round: 1}},
				b: {{Pass: 1, Round: 2}},
				"3333333333333333333333333333333333333333": {{Pass: 1, Round: 3}},
				"4444444444444444444444444444444444444444": {{Pass: 1, Round: 4}},
				"5555555555555555555555555555555555555555": {{Pass: 1, Round: 5}},
				"6666666666666666666666666666666666666666": {{Pass: 1, Round: 6}},
				head: {{Pass: 1, Round: 7}},
			}
			g.pull.Head.SHA = head
			g.refs[doneRef(7, head)] = true
			g.parents2 = map[string][]string{b: {a, shaB}}
			g.refs["mergewake/reviews/7/"+a+"-done"] = true
			g.refs["mergewake/reviews/7/"+b+"-done"] = true
			g.doneErr = map[string]error{a + "-done": tc.err}
			g.feedback = github.ReviewFeedback{HeadSHA: head, PRAuthor: "pr-author", ReviewAuthors: map[string]int{"review-bot": 1}, Threads: []github.ReviewThread{ownFinding("T1", "high", 1)}}
			s.Runner = &mergeRunner{Runner: s.Runner, headTree: "tree-m", mergedTree: "tree-m"}
			p := policy.Policy{ReviewGate: &policy.ReviewGate{Land: "graded"}}
			v, err := s.mergeGate(context.Background(), r, g.pull, p, shaB)
			if tc.wantQuiet {
				if err != nil || (v.State != "pending" && v.State != "blocked") {
					t.Fatalf("verdict = %+v, err=%v", v, err)
				}
			} else if tc.wantError {
				if err == nil {
					t.Fatalf("gate did not return historical marker error: %+v", v)
				}
			} else if err != nil || v.Review.Rounds != 6 || slices.Contains(v.Reasons, "round_hold") {
				t.Fatalf("successful marker verdict = %+v, err=%v", v, err)
			}
			state := s.loadRoundRuleState(r.Name, 7)
			if state.held() {
				t.Fatal("persisted round hold on unverified count")
			}
		})
	}
}

func TestDeliverSkipsRoundEscalationWhenCountIsUnverified(t *testing.T) {
	s, g, _, _, run, r := roundRuleSetup(t, 7)
	a, b, head := strings.Repeat("a", 40), strings.Repeat("b", 40), strings.Repeat("7", 40)
	g.passes = map[string][]github.PassReceipt{
		a: {{Pass: 1, Round: 1}},
		b: {{Pass: 1, Round: 2}},
		"3333333333333333333333333333333333333333": {{Pass: 1, Round: 3}},
		"4444444444444444444444444444444444444444": {{Pass: 1, Round: 4}},
		"5555555555555555555555555555555555555555": {{Pass: 1, Round: 5}},
		"6666666666666666666666666666666666666666": {{Pass: 1, Round: 6}},
		head: {{Pass: 1, Round: 7}},
	}
	g.pull.Head.SHA = head
	g.refs[doneRef(7, head)] = true
	g.parents2 = map[string][]string{b: {a, shaB}}
	g.refs[doneRef(7, a)] = true
	g.refs[doneRef(7, b)] = true
	g.doneErr = map[string]error{a + "-done": errors.New("temporary GitHub failure")}
	g.feedback = github.ReviewFeedback{HeadSHA: head, PRAuthor: "pr-author", ReviewAuthors: map[string]int{"review-bot": 1}, Threads: []github.ReviewThread{ownFinding("T1", "high", 1)}}
	if err := s.DeliverFindings(context.Background(), r, 7, Options{}); err != nil {
		t.Fatal(err)
	}
	if calls, _, _ := escalateSnapshot(run); calls != 0 {
		t.Fatalf("round escalation calls = %d, want 0 for unverified count", calls)
	}
}

func setCountReadFailure(g *roundRuleGH, head string, markerErr error) {
	a, b := strings.Repeat("a", 40), strings.Repeat("b", 40)
	g.passes = map[string][]github.PassReceipt{
		a: {{Pass: 1, Round: 1}},
		b: {{Pass: 1, Round: 2}},
		"3333333333333333333333333333333333333333": {{Pass: 1, Round: 3}},
		"4444444444444444444444444444444444444444": {{Pass: 1, Round: 4}},
		"5555555555555555555555555555555555555555": {{Pass: 1, Round: 5}},
		"6666666666666666666666666666666666666666": {{Pass: 1, Round: 6}},
		head: {{Pass: 1, Round: 7}},
	}
	g.pull.Head.SHA = head
	g.refs[doneRef(7, head)] = true
	g.parents2 = map[string][]string{b: {a, shaB}}
	g.refs[doneRef(7, a)] = true
	g.refs[doneRef(7, b)] = true
	g.doneErr = map[string]error{a + "-done": markerErr}
}

func TestDeliverContinuesOwedLadderWorkWhenRoundCountReadFails(t *testing.T) {
	for _, tc := range []struct {
		name  string
		state roundRuleState
		check func(*testing.T, *ackNotifier, *roundRuleRunner)
	}{
		{
			name:  "ended decision",
			state: roundRuleState{LadderEscalated: true, LadderEndedNoSuccessor: true},
			check: func(t *testing.T, n *ackNotifier, run *roundRuleRunner) {
				if !hasDecisionText(n, "ended without successor") {
					t.Fatal("owed ended decision was not delivered")
				}
				if calls, _, _ := escalateSnapshot(run); calls != 0 {
					t.Fatalf("owed decision re-ran escalation %d times", calls)
				}
			},
		},
		{
			name:  "refusal decision",
			state: roundRuleState{LadderEscalated: true, LadderRefusalText: "preflight refused", LadderRefusalRound: 5},
			check: func(t *testing.T, n *ackNotifier, run *roundRuleRunner) {
				if !hasDecisionText(n, "refused") {
					t.Fatal("owed refusal decision was not delivered")
				}
				if calls, _, _ := escalateSnapshot(run); calls != 0 {
					t.Fatalf("owed refusal re-ran escalation %d times", calls)
				}
			},
		},
		{
			name:  "pending retry",
			state: roundRuleState{LadderPendingSince: time.Date(2026, 11, 1, 9, 0, 0, 0, time.UTC)},
			check: func(t *testing.T, n *ackNotifier, run *roundRuleRunner) {
				if calls, _, _ := escalateSnapshot(run); calls != 1 {
					t.Fatalf("pending ladder retry calls = %d, want 1", calls)
				}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, g, n, _, run, r := roundRuleSetup(t, 7)
			head := strings.Repeat("7", 40)
			setCountReadFailure(g, head, errors.New("temporary GitHub failure"))
			g.feedback = github.ReviewFeedback{HeadSHA: head, PRAuthor: "pr-author", ReviewAuthors: map[string]int{"review-bot": 1}, Threads: []github.ReviewThread{ownFinding("T1", "high", 10)}}
			s.Runner = &mergeRunner{Runner: s.Runner, headTree: "tree-m", mergedTree: "tree-m"}
			if err := s.saveRoundRuleState(r.Name, 7, tc.state); err != nil {
				t.Fatal(err)
			}
			deliver(t, s, r)
			tc.check(t, n, run)
		})
	}
}

func hasDecisionText(n *ackNotifier, text string) bool {
	for _, event := range n.events {
		if event.Type == "decision" && strings.Contains(event.Text, text) {
			return true
		}
	}
	return false
}

func TestRoundRule_e_Round5HoldAndDecisionEvent(t *testing.T) {
	s, g, n, _, _, r := roundRuleSetup(t, 7)
	g.feedback.Threads = []github.ReviewThread{
		ownFinding("T1", "high", 10),
	}

	p := policy.Policy{ReviewGate: &policy.ReviewGate{Land: "graded"}}
	baseSHA := shaB

	// Check merge gate: round 7 without a pass must hold PR
	v, err := s.mergeGate(context.Background(), r, g.pull, p, baseSHA)
	if err != nil {
		t.Fatalf("mergeGate err: %v", err)
	}
	if v.State != "blocked" {
		t.Fatalf("gate state = %q, want blocked", v.State)
	}
	hasRoundHold := false
	for _, reason := range v.Reasons {
		if strings.Contains(reason, "round_hold") {
			hasRoundHold = true
			break
		}
	}
	if !hasRoundHold {
		t.Fatalf("gate reasons missing round_hold: %v", v.Reasons)
	}

	// Review on held PR must report ErrReviewHeld
	if err := s.Review(context.Background(), r, 7, "google", Options{}); !errors.Is(err, ErrReviewHeld) {
		t.Fatalf("Review on held PR want ErrReviewHeld, got: %v", err)
	}

	// NotifyPR / Settle must send exactly one decision event to task lane
	if err := s.NotifyPR(context.Background(), r, 7, Options{}); err != nil {
		t.Fatalf("NotifyPR err: %v", err)
	}

	decisionEvents := 0
	var lastDecision integrations.Event
	for _, e := range n.events {
		if e.Type == "decision" && (e.Lane == "design-lane" || e.Lane == "operator-desk") {
			decisionEvents++
			lastDecision = e
		}
	}
	if decisionEvents != 1 {
		t.Fatalf("want exactly 1 decision event on design lane, got %d: %+v", decisionEvents, n.events)
	}
	if lastDecision.Lane != "design-lane" {
		t.Errorf("decision event went to %q, want design-lane", lastDecision.Lane)
	}
	// Verify content: PR, round count, open findings, choices
	text := lastDecision.Text
	if !strings.Contains(text, "7") || !strings.Contains(text, "round 7") {
		t.Errorf("decision text missing PR / round 7: %s", text)
	}
	if !strings.Contains(text, "take the part that keeps drawing critical/high findings out of the PR") || !strings.Contains(text, "SS consult") {
		t.Errorf("decision text missing choices: %s", text)
	}

	// Later pass does not send another decision event
	if err := s.NotifyPR(context.Background(), r, 7, Options{}); err != nil {
		t.Fatalf("second NotifyPR err: %v", err)
	}
	decisionEvents2 := 0
	for _, e := range n.events {
		if e.Type == "decision" && (e.Lane == "design-lane" || e.Lane == "operator-desk") {
			decisionEvents2++
		}
	}
	if decisionEvents2 != 1 {
		t.Fatalf("later pass sent second decision event: got %d, want 1", decisionEvents2)
	}
}

// (f) the release reply ends the hold.
func TestRoundRule_f_Round5ReleaseEndsHold(t *testing.T) {
	s, g, _, _, _, r := roundRuleSetup(t, 7)
	g.feedback.Threads = []github.ReviewThread{
		ownFinding("T1", "high", 10),
	}
	p := policy.Policy{ReviewGate: &policy.ReviewGate{Land: "graded"}}
	baseSHA := shaB

	// Initially held
	v1, _ := s.mergeGate(context.Background(), r, g.pull, p, baseSHA)
	if v1.State != "blocked" {
		t.Fatalf("initial gate state = %q, want blocked", v1.State)
	}
	hasRoundHold := false
	for _, reason := range v1.Reasons {
		if strings.Contains(reason, "round_hold") {
			hasRoundHold = true
			break
		}
	}
	if !hasRoundHold {
		t.Fatalf("initial gate missing round_hold: %v", v1.Reasons)
	}

	// Post release comment from authorized user
	g.issueComments = []github.IssueComment{
		{
			User: github.PullUser{Login: "operator", Type: "User"},
			Body: "Mergewake-Round-Hold: release",
		},
	}

	// Now hold should be lifted
	v2, err := s.mergeGate(context.Background(), r, g.pull, p, baseSHA)
	if err != nil {
		t.Fatalf("mergeGate err: %v", err)
	}
	for _, reason := range v2.Reasons {
		if strings.Contains(reason, "round_hold") {
			t.Fatalf("gate still has round_hold after release: %v", v2.Reasons)
		}
	}
}

func TestRoundHoldStateWriteFailureDoesNotReturnHoldVerdictOrDecision(t *testing.T) {
	s, g, notifier, _, _, r := roundRuleSetup(t, 7)
	g.feedback.Threads = []github.ReviewThread{ownFinding("T1", "high", 10)}
	if err := os.MkdirAll(filepath.Dir(s.roundRuleFile(r.Name, 7)), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(s.roundRuleFile(r.Name, 7), 0700); err != nil {
		t.Fatal(err)
	}
	err := s.NotifyPR(context.Background(), r, 7, Options{})
	if err == nil {
		t.Fatal("NotifyPR succeeded after the hold state write failed")
	}
	for _, event := range notifier.events {
		if event.Type == "decision" {
			t.Fatalf("decision sent without durable hold and baseline: %+v", event)
		}
	}
}

func TestRoundHoldDecisionSentWhenLaterGateReadFails(t *testing.T) {
	s, g, notifier, _, _, r := roundRuleSetup(t, 7)
	g.feedback.Threads = []github.ReviewThread{ownFinding("T1", "high", 10)}
	s.GH = &failedAncestorRoundGH{roundRuleGH: g, err: errors.New("transient base comparison failure")}
	if err := s.NotifyPR(context.Background(), r, 7, Options{}); err == nil {
		t.Fatal("NotifyPR swallowed the later gate read failure")
	}
	decisions := 0
	for _, event := range notifier.events {
		if event.Type == "decision" {
			decisions++
		}
	}
	if decisions != 1 {
		t.Fatalf("got %d hold decisions after persisted hold and later read failure, want 1; events=%+v", decisions, notifier.events)
	}
}

// (g) a PR that passes in round 3, 5 or 7 gets neither directive/escalate nor hold.
func TestRoundRule_g_PassRound3Or5GetsNeither(t *testing.T) {
	// Passing round 3 (no open blocking findings)
	t.Run("round_3_pass", func(t *testing.T) {
		s, g, n, _, run, r := roundRuleSetup(t, 3)
		g.feedback.Threads = []github.ReviewThread{
			ownFinding("T1", "low", 10),
		}

		deliver(t, s, r)

		run.callsMu.Lock()
		calls := run.escalateCalls
		run.callsMu.Unlock()
		if calls != 0 {
			t.Fatalf("passing round 3 called escalate-author %d times, want 0", calls)
		}
		for _, e := range n.events {
			if strings.Contains(e.Text, "stop patching; ask your design lane") {
				t.Fatalf("passing round 3 carried directive: %s", e.Text)
			}
		}
	})

	// Passing round 5
	t.Run("round_5_pass", func(t *testing.T) {
		s, g, _, _, run, r := roundRuleSetup(t, 5)
		g.feedback.Threads = []github.ReviewThread{
			ownFinding("T1", "low", 10),
		}

		deliver(t, s, r)

		run.callsMu.Lock()
		calls := run.escalateCalls
		run.callsMu.Unlock()
		if calls != 0 {
			t.Fatalf("passing round 5 called escalate-author %d times, want 0", calls)
		}
	})

	// Passing round 7
	t.Run("round_7_pass", func(t *testing.T) {
		s, g, n, _, _, r := roundRuleSetup(t, 7)
		g.feedback.Threads = []github.ReviewThread{
			ownFinding("T1", "low", 10),
		}
		p := policy.Policy{ReviewGate: &policy.ReviewGate{Land: "graded"}}
		v, _ := s.mergeGate(context.Background(), r, g.pull, p, shaB)
		for _, reason := range v.Reasons {
			if strings.Contains(reason, "round_hold") {
				t.Fatalf("passing round 7 held: %v", v.Reasons)
			}
		}
		_ = s.NotifyPR(context.Background(), r, 7, Options{})
		for _, e := range n.events {
			if e.Type == "decision" && (e.Lane == "design-lane" || e.Lane == "operator-desk") {
				t.Fatalf("passing round 7 sent decision event: %+v", e)
			}
		}
	})
}

// (h) quiet mode after round 3 is unchanged.
func TestRoundRule_h_QuietModeAfterRound3Unchanged(t *testing.T) {
	s, _, _, _, r := reviewSetup(t)
	s.Config.Review.BudgetRounds = 3

	heads := []github.ReviewedHead{
		{SHA: "sha-1", Round: 1},
		{SHA: "sha-2", Round: 2},
		{SHA: "sha-3", Round: 3},
	}
	rg := &roundGH{
		fakeGH: s.GH.(*fakeGH),
		heads:  heads,
		old:    patchOne,
		full:   patchTwo,
	}
	s.GH = rg

	// Round 4 (after budget 3) must have quiet: true
	rp := s.planRound(context.Background(), r, rg.pull, patchTwo)
	if rp.round != 4 {
		t.Fatalf("expected round 4, got %d", rp.round)
	}
	if !rp.quiet {
		t.Fatalf("round 4 quiet = false, want true")
	}
}

func TestRoundRule_StaleReleaseCommentDoesNotReleaseNewHold(t *testing.T) {
	s, g, _, _, _, r := roundRuleSetup(t, 7)
	g.feedback.Threads = []github.ReviewThread{
		ownFinding("T1", "high", 10),
	}
	p := policy.Policy{ReviewGate: &policy.ReviewGate{Land: "graded"}}
	baseSHA := shaB

	// Stale release comment posted prior to round hold creation
	g.issueComments = []github.IssueComment{
		{
			User: github.PullUser{Login: "operator", Type: "User"},
			Body: "Mergewake-Round-Hold: release",
		},
	}

	// First evaluation: hold is entered at round 7. The stale comment must NOT release it.
	v1, err := s.mergeGate(context.Background(), r, g.pull, p, baseSHA)
	if err != nil {
		t.Fatalf("mergeGate err: %v", err)
	}
	if v1.State != "blocked" {
		t.Fatalf("gate state = %q, want blocked (stale comment should not release)", v1.State)
	}
	hasRoundHold := false
	for _, reason := range v1.Reasons {
		if strings.Contains(reason, "round_hold") {
			hasRoundHold = true
			break
		}
	}
	if !hasRoundHold {
		t.Fatalf("gate reasons missing round_hold: %v", v1.Reasons)
	}

	// Verify isRoundHoldActive also considers it active
	if !s.isRoundHoldActive(context.Background(), r, g.pull) {
		t.Fatalf("isRoundHoldActive returned false with stale comment, want true")
	}

	// Post a fresh release comment after the hold was created
	g.issueComments = append(g.issueComments, github.IssueComment{
		User: github.PullUser{Login: "operator", Type: "User"},
		Body: "Mergewake-Round-Hold: release",
	})

	// Now hold should be lifted
	v2, err := s.mergeGate(context.Background(), r, g.pull, p, baseSHA)
	if err != nil {
		t.Fatalf("mergeGate err: %v", err)
	}
	for _, reason := range v2.Reasons {
		if strings.Contains(reason, "round_hold") {
			t.Fatalf("gate still has round_hold after fresh release: %v", v2.Reasons)
		}
	}
	if s.isRoundHoldActive(context.Background(), r, g.pull) {
		t.Fatalf("isRoundHoldActive returned true after fresh release, want false")
	}
}

func TestRoundRule_DirectiveEventIDDistinctFromPriorFindings(t *testing.T) {
	s, _, _, _, _, r := roundRuleSetup(t, 3)
	fs := []pendingFinding{
		{thread: "T1", severity: "high", path: "a.go", line: 10},
	}
	route := findingsRoute{lane: "author-lane", via: "author"}

	d1, err := s.sendFindings(context.Background(), r, github.Pull{Number: 7, Head: github.Ref{SHA: shaA}}, route, "author", fs, Options{}, "", "")
	if err != nil {
		t.Fatalf("sendFindings without directive: %v", err)
	}

	d2, err := s.sendFindings(context.Background(), r, github.Pull{Number: 7, Head: github.Ref{SHA: shaA}}, route, "author", fs, Options{}, Round3Directive, "")
	if err != nil {
		t.Fatalf("sendFindings with directive: %v", err)
	}

	if d1.ID == d2.ID {
		t.Fatalf("expected directive delivery to have distinct event ID from earlier findings event, got both = %s", d1.ID)
	}
}

func TestRoundRule_DryRunDoesNotPersistSentFlags(t *testing.T) {
	s, g, _, _, _, r := roundRuleSetup(t, 3)
	g.feedback.Threads = []github.ReviewThread{
		ownFinding("T1", "high", 10),
	}

	// Deliver with DryRun: true at round 3
	if err := s.DeliverFindings(context.Background(), r, 7, Options{DryRun: true}); err != nil {
		t.Fatalf("DeliverFindings dry run err: %v", err)
	}

	st := s.loadRoundRuleState(r.Name, 7)
	if st.directiveSent() {
		t.Fatalf("dry run persisted directiveSent = true")
	}

	// Ladder dry run at round 5
	s5, g5, _, _, run5, r5 := roundRuleSetup(t, 5)
	g5.feedback.Threads = []github.ReviewThread{
		ownFinding("T1", "high", 10),
	}
	if err := s5.DeliverFindings(context.Background(), r5, 7, Options{DryRun: true}); err != nil {
		t.Fatalf("DeliverFindings dry run round 5 err: %v", err)
	}
	st5 := s5.loadRoundRuleState(r5.Name, 7)
	if st5.escalated() {
		t.Fatalf("dry run persisted escalated = true")
	}
	run5.callsMu.Lock()
	calls := run5.escalateCalls
	run5.callsMu.Unlock()
	if calls != 0 {
		t.Fatalf("dry run called escalate-author %d times, want 0", calls)
	}

	// Round 7 decision dry run
	s7, g7, _, _, _, r7 := roundRuleSetup(t, 7)
	g7.feedback.Threads = []github.ReviewThread{
		ownFinding("T1", "high", 10),
	}
	if err := s7.NotifyPR(context.Background(), r7, 7, Options{DryRun: true}); err != nil {
		t.Fatalf("NotifyPR dry run err: %v", err)
	}
	st7 := s7.loadRoundRuleState(r7.Name, 7)
	if st7.eventSent() {
		t.Fatalf("dry run persisted eventSent = true")
	}
}

func TestRoundRule_LegacyHoldBackfillAndSnapshotFailure(t *testing.T) {
	s, g, _, _, _, r := roundRuleSetup(t, 7)
	g.feedback.Threads = []github.ReviewThread{
		ownFinding("T1", "high", 10),
	}
	p := policy.Policy{ReviewGate: &policy.ReviewGate{Land: "graded"}}
	baseSHA := shaB

	// Simulate legacy hold state persisted without baseline
	_ = s.saveRoundRuleState(r.Name, 7, roundRuleState{
		Round5Held: true,
	})

	// Pre-existing release comment in PR history
	g.issueComments = []github.IssueComment{
		{
			User: github.PullUser{Login: "operator", Type: "User"},
			Body: "Mergewake-Round-Hold: release",
		},
	}

	// Legacy hold evaluation: must backfill baseline and remain held
	v, err := s.mergeGate(context.Background(), r, g.pull, p, baseSHA)
	if err != nil {
		t.Fatalf("mergeGate err: %v", err)
	}
	if v.State != "blocked" {
		t.Fatalf("legacy hold unexpectedly unblocked by pre-existing release comment")
	}

	st := s.loadRoundRuleState(r.Name, 7)
	if !st.baselineCaptured() || st.commentCount() != 1 {
		t.Fatalf("expected baseline backfilled with count=1, captured=true, got %+v", st)
	}

	// Post fresh release comment after backfill
	g.issueComments = append(g.issueComments, github.IssueComment{
		User: github.PullUser{Login: "operator", Type: "User"},
		Body: "Mergewake-Round-Hold: release",
	})
	v2, err := s.mergeGate(context.Background(), r, g.pull, p, baseSHA)
	if err != nil {
		t.Fatalf("mergeGate err: %v", err)
	}
	if slices.Contains(v2.Reasons, "round_hold") {
		t.Fatalf("gate still held after fresh post-backfill release comment")
	}
}

// Config override test: setting review.round_rule.consult=2, ladder=4, hold=6 moves all three.
func TestRoundRule_ConfigOverrideMovesAllThree(t *testing.T) {
	override := config.RoundRuleConfig{
		Consult: 2,
		Ladder:  4,
		Hold:    6,
	}

	// 1. Consult at round 2
	t.Run("consult_round_2", func(t *testing.T) {
		s, g, n, _, run, r := roundRuleSetup(t, 2)
		s.Config.Review.RoundRule = override
		g.feedback.Threads = []github.ReviewThread{
			ownFinding("T1", "high", 10),
		}

		deliver(t, s, r)

		if n.count != 1 {
			t.Fatalf("want 1 findings delivery event at round 2, got %d", n.count)
		}
		if !strings.Contains(n.events[0].Text, "stop patching; ask your design lane") {
			t.Fatalf("round 2 findings missing consult directive: %s", n.events[0].Text)
		}
		run.callsMu.Lock()
		calls := run.escalateCalls
		run.callsMu.Unlock()
		if calls != 0 {
			t.Fatalf("consult round 2 must not call escalate-author, got %d calls", calls)
		}
	})

	// 2. Ladder at round 4
	t.Run("ladder_round_4", func(t *testing.T) {
		s, g, _, _, run, r := roundRuleSetup(t, 4)
		s.Config.Review.RoundRule = override
		g.feedback.Threads = []github.ReviewThread{
			ownFinding("T1", "high", 10),
		}

		deliver(t, s, r)

		run.callsMu.Lock()
		calls := run.escalateCalls
		args := append([]string(nil), run.lastArgs...)
		run.callsMu.Unlock()
		if calls != 1 {
			t.Fatalf("ladder round 4 want 1 escalate-author call, got %d", calls)
		}
		foundRound := false
		for i := 0; i < len(args)-1; i++ {
			if args[i] == "--round" && args[i+1] == "4" {
				foundRound = true
				break
			}
		}
		if !foundRound {
			t.Errorf("escalate-author at ladder round 4 missing --round 4 flag: %v", args)
		}
	})

	// 3. Hold at round 6
	t.Run("hold_round_6", func(t *testing.T) {
		s, g, n, _, _, r := roundRuleSetup(t, 6)
		s.Config.Review.RoundRule = override
		g.feedback.Threads = []github.ReviewThread{
			ownFinding("T1", "high", 10),
		}
		p := policy.Policy{ReviewGate: &policy.ReviewGate{Land: "graded"}}
		baseSHA := shaB

		v, err := s.mergeGate(context.Background(), r, g.pull, p, baseSHA)
		if err != nil {
			t.Fatalf("mergeGate err: %v", err)
		}
		if !slices.Contains(v.Reasons, "round_hold") {
			t.Fatalf("round 6 without pass must be held: %v", v.Reasons)
		}

		if err := s.NotifyPR(context.Background(), r, 7, Options{}); err != nil {
			t.Fatalf("NotifyPR err: %v", err)
		}
		foundDecision := false
		for _, e := range n.events {
			if e.Type == "decision" && (e.Lane == "design-lane" || e.Lane == "operator-desk") {
				foundDecision = true
				if !strings.Contains(e.Text, "round 6") {
					t.Errorf("decision event text missing round 6: %s", e.Text)
				}
			}
		}
		if !foundDecision {
			t.Fatalf("round 6 decision event not sent")
		}
	})
}

// auditLines returns the raw decisions.jsonl rows of repo.
func auditLines(t *testing.T, s *Service, repo string) []string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(s.state(repo), "decisions.jsonl"))
	if err != nil {
		t.Fatalf("read decisions.jsonl: %v", err)
	}
	var lines []string
	for _, line := range strings.Split(string(b), "\n") {
		if line != "" {
			lines = append(lines, line)
		}
	}
	return lines
}

func auditHas(t *testing.T, s *Service, repo, command string) bool {
	t.Helper()
	for _, line := range auditLines(t, s, repo) {
		var row struct {
			Command string `json:"command"`
		}
		if err := json.Unmarshal([]byte(line), &row); err == nil && row.Command == command {
			return true
		}
	}
	return false
}

// escalateArgsEqual compares two escalate-author argument vectors ignoring the
// --findings-file value, whose temp path differs per call.
func escalateArgsEqual(a, b []string) bool {
	strip := func(args []string) []string {
		out := make([]string, 0, len(args))
		for i := 0; i < len(args); i++ {
			if args[i] == "--findings-file" {
				i++
				continue
			}
			out = append(out, args[i])
		}
		return out
	}
	return slices.Equal(strip(a), strip(b))
}

func escalateSnapshot(run *roundRuleRunner) (calls int, args []string, findings string) {
	run.callsMu.Lock()
	defer run.callsMu.Unlock()
	return run.escalateCalls, append([]string(nil), run.lastArgs...), run.findingsJSON
}

// (a) rc 124 is pending: the ladder stays un-escalated and the next
// evaluation calls again with the same arguments.
func TestRoundRule_LadderPendingRetries(t *testing.T) {
	s, g, _, _, run, r := roundRuleSetup(t, 5)
	g.feedback.Threads = []github.ReviewThread{
		ownFinding("T1", "high", 10),
	}
	run.escalateRC = 124
	run.escalateOutput = "pending\n"

	deliver(t, s, r)

	if st := s.loadRoundRuleState(r.Name, 7); st.escalated() {
		t.Fatalf("rc 124 marked the ladder escalated")
	}
	calls, args1, findings1 := escalateSnapshot(run)
	if calls != 1 {
		t.Fatalf("want 1 escalate-author call, got %d", calls)
	}
	if !auditHas(t, s, r.Name, "ladder-pending") {
		t.Fatalf("rc 124 missing ladder-pending audit: %v", auditLines(t, s, r.Name))
	}

	deliver(t, s, r)

	calls, args2, findings2 := escalateSnapshot(run)
	if calls != 2 {
		t.Fatalf("pending rc 124 must be retried on the next evaluation, calls = %d", calls)
	}
	if !escalateArgsEqual(args1, args2) {
		t.Fatalf("retry args differ: %v vs %v", args1, args2)
	}
	if findings1 != findings2 {
		t.Fatalf("retry findings file content differs:\n%s\nvs\n%s", findings1, findings2)
	}
}

// (b) rc 1, and rc 124 past the retry bound, end the ladder with no confirmed
// successor: one decision event to the owner lane, none on later passes.
func TestRoundRule_LadderEndedDecisionOnce(t *testing.T) {
	decisionEvents := func(n *ackNotifier) []integrations.Event {
		var out []integrations.Event
		for _, e := range n.events {
			if e.Type == "decision" && strings.HasPrefix(e.ID, "mergewake-ladder-ended-") {
				out = append(out, e)
			}
		}
		return out
	}
	checkEnded := func(t *testing.T, s *Service, n *ackNotifier, run *roundRuleRunner, r config.Repo, wantCalls int) {
		t.Helper()
		if st := s.loadRoundRuleState(r.Name, 7); !st.escalated() {
			t.Fatalf("ended outcome must mark the ladder escalated")
		}
		if !auditHas(t, s, r.Name, "ladder-ended-no-successor") {
			t.Fatalf("ended outcome missing ladder-ended-no-successor audit: %v", auditLines(t, s, r.Name))
		}
		evs := decisionEvents(n)
		if len(evs) != 1 {
			t.Fatalf("want exactly 1 decision event, got %d: %+v", len(evs), n.events)
		}
		if evs[0].Lane != "design-lane" {
			t.Fatalf("decision event lane = %q, want design-lane", evs[0].Lane)
		}
		for _, want := range []string{"author ended without successor", "example/project#7"} {
			if !strings.Contains(evs[0].Text, want) {
				t.Fatalf("decision text missing %q: %s", want, evs[0].Text)
			}
		}
		calls, _, _ := escalateSnapshot(run)
		if calls != wantCalls {
			t.Fatalf("escalate-author calls = %d, want %d", calls, wantCalls)
		}
	}

	t.Run("rc_1", func(t *testing.T) {
		s, g, n, _, run, r := roundRuleSetup(t, 5)
		g.feedback.Threads = []github.ReviewThread{
			ownFinding("T1", "high", 10),
		}
		run.escalateRC = 1
		run.escalateOutput = "rebind_unconfirmed\n"

		deliver(t, s, r)
		deliver(t, s, r)
		checkEnded(t, s, n, run, r, 1)
	})

	t.Run("pending_past_bound", func(t *testing.T) {
		s, g, n, _, run, r := roundRuleSetup(t, 5)
		g.feedback.Threads = []github.ReviewThread{
			ownFinding("T1", "high", 10),
		}
		run.escalateRC = 124
		run.escalateOutput = "pending\n"

		deliver(t, s, r)
		if st := s.loadRoundRuleState(r.Name, 7); st.escalated() {
			t.Fatalf("first rc 124 must not mark the ladder escalated")
		}

		// Move the clock past the pending retry bound; the next rc 124 is
		// treated as ended.
		s.Now = func() time.Time { return time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC) }
		deliver(t, s, r)
		deliver(t, s, r)
		checkEnded(t, s, n, run, r, 2)
	})
}

// (c) rc 0 and rc 2 mark the ladder escalated with their audit and are not
// retried.
func TestRoundRule_LadderTerminalOutcomes(t *testing.T) {
	for _, tt := range []struct {
		name      string
		rc        int
		output    string
		wantAudit string
	}{
		{"rc_0", 0, "", "ladder-escalated"},
		{"rc_2", 2, "quota_refused\n", "ladder-intact"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s, g, _, _, run, r := roundRuleSetup(t, 5)
			g.feedback.Threads = []github.ReviewThread{
				ownFinding("T1", "high", 10),
			}
			run.escalateRC = tt.rc
			run.escalateOutput = tt.output

			deliver(t, s, r)
			deliver(t, s, r)

			if st := s.loadRoundRuleState(r.Name, 7); !st.escalated() {
				t.Fatalf("%s must mark the ladder escalated", tt.name)
			}
			if !auditHas(t, s, r.Name, tt.wantAudit) {
				t.Fatalf("%s missing %s audit: %v", tt.name, tt.wantAudit, auditLines(t, s, r.Name))
			}
			calls, _, _ := escalateSnapshot(run)
			if calls != 1 {
				t.Fatalf("%s must not be retried, calls = %d", tt.name, calls)
			}
		})
	}
}

func TestRoundRule_LadderRc2Refusals(t *testing.T) {
	setup := func(t *testing.T, output string) (*Service, *roundRuleGH, *ackNotifier, *roundRuleRunner, config.Repo) {
		t.Helper()
		s, g, n, _, run, r := roundRuleSetup(t, 5)
		g.feedback.Threads = []github.ReviewThread{ownFinding("T1", "high", 10)}
		run.escalateRC = 2
		run.escalateOutput = output
		return s, g, n, run, r
	}
	refusalEvents := func(n *ackNotifier) []integrations.Event {
		var events []integrations.Event
		for _, event := range n.events {
			if event.ID == "mergewake-ladder-refusal-example/project-7-5" {
				events = append(events, event)
			}
		}
		return events
	}

	t.Run("cli_preflight_not_live_notifies_once", func(t *testing.T) {
		s, _, n, run, r := setup(t, `panewire: job hk5000-dots-answer is not live (state "completed"); nothing to escalate`)
		deliver(t, s, r)
		deliver(t, s, r)
		st := s.loadRoundRuleState(r.Name, 7)
		if !st.escalated() || !st.LadderRefusalEventSent {
			t.Fatalf("CLI refusal state not settled/sent: %+v", st)
		}
		if calls, _, _ := escalateSnapshot(run); calls != 1 {
			t.Fatalf("CLI preflight refusal calls = %d, want 1", calls)
		}
		events := refusalEvents(n)
		if len(events) != 1 {
			t.Fatalf("CLI refusal events = %d, want 1: %+v", len(events), n.events)
		}
		for _, want := range []string{"example/project#7", "round 5", "not live", "did not replace"} {
			if !strings.Contains(events[0].Text, want) && !(want == "did not replace" && strings.Contains(events[0].Text, "before replacing the author")) {
				t.Errorf("refusal notice missing %q: %s", want, events[0].Text)
			}
		}
	})

	t.Run("empty_output_still_notifies_once", func(t *testing.T) {
		s, _, n, run, r := setup(t, "")
		deliver(t, s, r)
		deliver(t, s, r)
		st := s.loadRoundRuleState(r.Name, 7)
		if !st.escalated() || !st.LadderRefusalEventSent {
			t.Fatalf("empty-output refusal not settled/sent: %+v", st)
		}
		if calls, _, _ := escalateSnapshot(run); calls != 1 {
			t.Fatalf("empty-output refusal calls = %d, want 1", calls)
		}
		events := refusalEvents(n)
		if len(events) != 1 {
			t.Fatalf("empty-output refusal events = %d, want 1: %+v", len(events), n.events)
		}
		if !strings.Contains(events[0].Text, "exited 2 with no output") {
			t.Errorf("empty-output refusal notice missing fallback text: %s", events[0].Text)
		}
	})

	t.Run("silent_exit_2_as_integrations_reports_it_notifies_once", func(t *testing.T) {
		// integrations.Exec returns a silent failed exit as a plain error with
		// the process prefix, not a CommandError; exit 2 must still be read.
		s, _, n, run, r := setup(t, "")
		run.escalateErr = fmt.Errorf("panewire failed: exit status 2")
		deliver(t, s, r)
		deliver(t, s, r)
		st := s.loadRoundRuleState(r.Name, 7)
		if !st.escalated() || !st.LadderRefusalEventSent {
			t.Fatalf("silent exit 2 not settled/sent: %+v", st)
		}
		if !strings.Contains(strings.Join(auditLines(t, s, r.Name), "\n"), `"rc":2`) {
			t.Fatalf("silent exit 2 not audited as rc 2: %v", auditLines(t, s, r.Name))
		}
		if calls, _, _ := escalateSnapshot(run); calls != 1 {
			t.Fatalf("silent exit 2 calls = %d, want 1", calls)
		}
		if events := refusalEvents(n); len(events) != 1 {
			t.Fatalf("silent exit 2 events = %d, want 1: %+v", len(events), n.events)
		}
	})

	t.Run("pane_busy_retries_but_hub_job_not_live_does_not", func(t *testing.T) {
		t.Run("pane_busy", func(t *testing.T) {
			// Owed, not capped: the same head asks once, and the step stays
			// unsettled with no notice of mergewake's own.
			s, _, n, run, r := setup(t, "panewire: pane_busy: the author pane is busy")
			deliver(t, s, r)
			deliver(t, s, r)
			if calls, _, _ := escalateSnapshot(run); calls != 1 {
				t.Fatalf("pane_busy calls on one head = %d, want 1", calls)
			}
			st := s.loadRoundRuleState(r.Name, 7)
			if st.LadderRefusalCode != "pane_busy" {
				t.Fatalf("pane_busy code in state = %q", st.LadderRefusalCode)
			}
			if st.escalated() {
				t.Fatal("pane_busy settled the owed step")
			}
			if !strings.Contains(strings.Join(auditLines(t, s, r.Name), "\n"), `"code":"pane_busy"`) {
				t.Fatal("pane_busy code missing from audit")
			}
			if len(refusalEvents(n)) != 0 {
				t.Fatalf("pane_busy sent CLI refusal notice: %+v", n.events)
			}
		})
		t.Run("hub_pane_not_closed", func(t *testing.T) {
			// panewire's hub relays pane_not_closed to the owner lane itself
			// (mergewake#488 round 5 got two notices before this was listed).
			s, _, n, run, r := setup(t, "panewire: pane_not_closed: the author pane could not be closed: pane_changed")
			deliver(t, s, r)
			deliver(t, s, r)
			if calls, _, _ := escalateSnapshot(run); calls != 1 {
				t.Fatalf("hub pane_not_closed calls = %d, want 1", calls)
			}
			if len(refusalEvents(n)) != 0 {
				t.Fatalf("hub pane_not_closed sent a second notice: %+v", n.events)
			}
		})
		t.Run("ownerless_job_unknown_still_notifies", func(t *testing.T) {
			// The hub refuses job_unknown with no owner and relays nothing, so
			// mergewake's own notice is the only one (hk 5738).
			s, _, n, run, r := setup(t, "panewire: job_unknown: no spawn operation for job-x")
			deliver(t, s, r)
			deliver(t, s, r)
			if calls, _, _ := escalateSnapshot(run); calls != 1 {
				t.Fatalf("job_unknown calls = %d, want 1", calls)
			}
			if len(refusalEvents(n)) != 1 {
				t.Fatalf("job_unknown notices = %d, want 1: %+v", len(refusalEvents(n)), n.events)
			}
		})
		t.Run("hub_author_kept", func(t *testing.T) {
			// The hub relays author_kept to the owner as a decision itself.
			s, _, n, _, r := setup(t, "panewire: author_kept: the author was spawned with --keep; its pane is protected")
			deliver(t, s, r)
			if len(refusalEvents(n)) != 0 {
				t.Fatalf("author_kept sent a second notice: %+v", n.events)
			}
		})
		t.Run("hub_job_not_live", func(t *testing.T) {
			s, _, n, run, r := setup(t, "panewire: job_not_live: task is no longer live")
			deliver(t, s, r)
			deliver(t, s, r)
			if calls, _, _ := escalateSnapshot(run); calls != 1 {
				t.Fatalf("hub job_not_live calls = %d, want 1", calls)
			}
			if len(refusalEvents(n)) != 0 {
				t.Fatalf("hub refusal sent CLI refusal notice: %+v", n.events)
			}
			st := s.loadRoundRuleState(r.Name, 7)
			if !st.escalated() {
				t.Fatal("hub refusal did not settle")
			}
			if st.LadderRefusalCode != "job_not_live" {
				t.Fatalf("hub refusal code in state = %q", st.LadderRefusalCode)
			}
			if !strings.Contains(strings.Join(auditLines(t, s, r.Name), "\n"), `"code":"job_not_live"`) {
				t.Fatal("hub refusal code missing from audit")
			}
		})
	})

	// The hub's trailing notified field decides the notice over the code list
	// (hk 5740): owner-lane = already relayed, none = mergewake sends its one.
	t.Run("notified_field_overrides_code_list", func(t *testing.T) {
		t.Run("owner_lane_on_unlisted_code_no_notice", func(t *testing.T) {
			s, _, n, run, r := setup(t, "panewire: job_unknown: no spawn operation for job-x notified=owner-lane")
			deliver(t, s, r)
			deliver(t, s, r)
			if calls, _, _ := escalateSnapshot(run); calls != 1 {
				t.Fatalf("notified=owner-lane calls = %d, want 1", calls)
			}
			if len(refusalEvents(n)) != 0 {
				t.Fatalf("notified=owner-lane sent a second notice: %+v", n.events)
			}
			if !strings.Contains(strings.Join(auditLines(t, s, r.Name), "\n"), `"notified":"owner-lane"`) {
				t.Fatalf("notified value missing from ladder audit: %v", auditLines(t, s, r.Name))
			}
		})
		t.Run("pane_busy_owner_lane_no_notice", func(t *testing.T) {
			// pane_busy is owed whatever the field says; mergewake sends no
			// notice for it, the hub relays its own.
			s, _, n, run, r := setup(t, "panewire: pane_busy: the author pane is busy notified=owner-lane")
			deliver(t, s, r)
			deliver(t, s, r)
			if calls, _, _ := escalateSnapshot(run); calls != 1 {
				t.Fatalf("pane_busy owner-lane calls on one head = %d, want 1", calls)
			}
			if st := s.loadRoundRuleState(r.Name, 7); st.escalated() {
				t.Fatal("pane_busy owner-lane settled the owed step")
			}
			if len(refusalEvents(n)) != 0 {
				t.Fatalf("pane_busy owner-lane sent a notice: %+v", n.events)
			}
		})
		t.Run("none_on_listed_code_notifies_once", func(t *testing.T) {
			s, _, n, run, r := setup(t, "panewire: job_not_live: task is no longer live notified=none")
			deliver(t, s, r)
			deliver(t, s, r)
			if calls, _, _ := escalateSnapshot(run); calls != 1 {
				t.Fatalf("notified=none calls = %d, want 1", calls)
			}
			events := refusalEvents(n)
			if len(events) != 1 {
				t.Fatalf("notified=none notices = %d, want 1: %+v", len(events), n.events)
			}
			if strings.Contains(events[0].Text, "notified=") || !strings.Contains(events[0].Text, "no longer live") {
				t.Errorf("notice must carry the refusal without the field: %s", events[0].Text)
			}
			if st := s.loadRoundRuleState(r.Name, 7); !st.LadderRefusalEventSent {
				t.Fatalf("notified=none refusal not marked sent: %+v", st)
			}
		})
	})
}

func TestRoundRule_LadderRefusalOwedBeforeAudit(t *testing.T) {
	s, n, run, r := func() (*Service, *ackNotifier, *roundRuleRunner, config.Repo) {
		s, g, n, _, run, r := roundRuleSetup(t, 5)
		g.feedback.Threads = []github.ReviewThread{ownFinding("T1", "high", 10)}
		run.escalateRC = 2
		run.escalateOutput = "panewire: job_not_live: task is no longer live notified=none"
		return s, n, run, r
	}()
	s.Out = stopAtLadderIntactWriter{}
	stopped := false
	for i := 0; i < 4 && !stopped; i++ {
		func() {
			defer func() { stopped = recover() != nil }()
			deliver(t, s, r)
		}()
	}
	if !stopped {
		t.Fatal("expected simulated stop at ladder-intact audit")
	}

	// Reload from the persisted file as a process restart would.
	st := s.loadRoundRuleState(r.Name, 7)
	if !st.escalated() || !st.ladderRefusalOwed() {
		t.Fatalf("first save must contain settled state and owed refusal: %+v", st)
	}
	restarted := *s
	restarted.Out = io.Discard
	deliver(t, &restarted, r)
	count := 0
	for _, event := range n.events {
		if event.ID == "mergewake-ladder-refusal-example/project-7-5" {
			count++
		}
	}
	if count != 1 {
		t.Fatalf("reloaded refusal notices = %d, want 1: %+v", count, n.events)
	}
	if st := restarted.loadRoundRuleState(r.Name, 7); !st.LadderRefusalEventSent {
		t.Fatalf("reloaded refusal was not marked sent: %+v", st)
	}
	if calls, _, _ := escalateSnapshot(run); calls != 1 {
		t.Fatalf("reloaded refusal retried escalation %d times, want 1", calls)
	}
}

// A pending (rc 124) call keeps retrying and an ended ladder keeps retrying
// its owed decision after the ladder round has passed: reviewRounds is
// monotonic, so rounds == ladderRound never holds again once a new round is
// recorded.
func TestRoundRule_LadderObligationSurvivesLaterRounds(t *testing.T) {
	ladderEndedEvents := func(n *ackNotifier) int {
		count := 0
		for _, e := range n.events {
			if e.Type == "decision" && strings.HasPrefix(e.ID, "mergewake-ladder-ended-") {
				count++
			}
		}
		return count
	}

	t.Run("pending_retries_after_ladder_round", func(t *testing.T) {
		s, g, n, _, run, r := roundRuleSetup(t, 5)
		g.feedback.Threads = []github.ReviewThread{
			ownFinding("T1", "high", 10),
		}
		run.escalateRC = 124
		run.escalateOutput = "pending\n"

		deliver(t, s, r)
		if calls, _, _ := escalateSnapshot(run); calls != 1 {
			t.Fatalf("first evaluation calls = %d, want 1", calls)
		}

		// Another review round is recorded while the call is pending, then
		// the pending operation ends without a successor.
		g.fakeGH.passes["bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"] = []github.PassReceipt{{Pass: 1, Patch: "patch-6", Round: 6}}
		run.escalateRC = 1
		run.escalateOutput = "rebind_unconfirmed\n"

		deliver(t, s, r)
		if calls, _, _ := escalateSnapshot(run); calls != 2 {
			t.Fatalf("pending retry after the ladder round calls = %d, want 2", calls)
		}
		if st := s.loadRoundRuleState(r.Name, 7); !st.escalated() {
			t.Fatalf("ended outcome after the ladder round must mark escalated")
		}
		if got := ladderEndedEvents(n); got != 1 {
			t.Fatalf("want 1 ladder-ended decision event, got %d: %+v", got, n.events)
		}
	})

	t.Run("owed_decision_retries_after_ladder_round", func(t *testing.T) {
		s, g, n, _, run, r := roundRuleSetup(t, 6)
		g.feedback.Threads = []github.ReviewThread{
			ownFinding("T1", "high", 10),
		}
		// An earlier evaluation ended the ladder but its decision notify
		// failed, so the event is still owed.
		_ = s.saveRoundRuleState(r.Name, 7, roundRuleState{
			LadderEscalated:        true,
			LadderEndedNoSuccessor: true,
		})

		deliver(t, s, r)

		if got := ladderEndedEvents(n); got != 1 {
			t.Fatalf("want 1 ladder-ended decision event, got %d: %+v", got, n.events)
		}
		if calls, _, _ := escalateSnapshot(run); calls != 0 {
			t.Fatalf("owed decision must not call panewire again, calls = %d", calls)
		}
		if st := s.loadRoundRuleState(r.Name, 7); !st.LadderEndedEventSent {
			t.Fatalf("owed decision was sent but LadderEndedEventSent is false")
		}
	})
}

// (d) two evaluations of the same PR at once make at most one
// escalate-author call.
func TestRoundRule_LadderConcurrentEvaluationsSingleCall(t *testing.T) {
	s, g, _, _, run, r := roundRuleSetup(t, 5)
	g.feedback.Threads = []github.ReviewThread{
		ownFinding("T1", "high", 10),
	}

	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			st := s.loadRoundRuleState(r.Name, 7)
			s.escalateAuthorLadder(context.Background(), r, g.pull, g.feedback, Options{}, 5, true, &st)
		}()
	}
	close(start)
	wg.Wait()

	calls, _, _ := escalateSnapshot(run)
	if calls > 1 {
		t.Fatalf("two concurrent evaluations made %d escalate-author calls, want at most 1", calls)
	}
	if calls != 1 {
		t.Fatalf("want 1 escalate-author call, got %d", calls)
	}
	if st := s.loadRoundRuleState(r.Name, 7); !st.escalated() {
		t.Fatalf("the evaluation that ran did not record the outcome")
	}
}

func TestRoundRule_LadderFreshPullStateBeforeEscalation(t *testing.T) {
	for _, tc := range []struct {
		name       string
		state      string
		merged     bool
		readErr    error
		wantCalls  int
		wantSkip   bool
		wantErrors int
	}{
		{name: "open", state: "open", wantCalls: 1},
		{name: "closed after memoized open", state: "closed", wantSkip: true},
		{name: "merged", state: "closed", merged: true, wantSkip: true},
		{name: "read error", readErr: errors.New("GitHub rate limit"), wantErrors: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, g, _, _, run, r := roundRuleSetup(t, 5)
			fresh := g.fakeGH.pull
			fresh.State, fresh.Merged = tc.state, tc.merged
			g.freshMu.Lock()
			g.freshPull, g.freshPullSet, g.freshPullErr = fresh, true, tc.readErr
			g.freshMu.Unlock()

			st := s.loadRoundRuleState(r.Name, 7)
			s.escalateAuthorLadder(context.Background(), r, g.fakeGH.pull, g.feedback, Options{}, 5, true, &st)
			calls, _, _ := escalateSnapshot(run)
			if calls != tc.wantCalls {
				t.Fatalf("escalate-author calls = %d, want %d", calls, tc.wantCalls)
			}
			g.freshMu.Lock()
			freshReads := g.freshPulls
			g.freshMu.Unlock()
			if freshReads != 1 {
				t.Fatalf("fresh metadata reads = %d, want 1", freshReads)
			}
			if tc.wantSkip {
				if !auditHas(t, s, r.Name, "ladder-skipped-closed") {
					t.Fatal("closed PR did not write ladder-skipped-closed")
				}
				got := s.loadRoundRuleState(r.Name, 7)
				if got.LadderOwed || got.LadderHoldExpired || len(got.LadderHeldFindings) != 0 {
					t.Fatalf("closed PR did not clear ladder hold: %+v", got)
				}
				s.escalateAuthorLadder(context.Background(), r, g.fakeGH.pull, g.feedback, Options{}, 5, true, &got)
				if count := auditCount(t, s, r.Name, "ladder-skipped-closed"); count != 1 {
					t.Fatalf("closed skip audit rows = %d, want one", count)
				}
			}
			if tc.wantErrors > 0 && !auditHas(t, s, r.Name, "escalate-author-error") {
				t.Fatal("fresh pull failure did not write escalate-author-error")
			}
			if tc.wantErrors > 0 {
				got := s.loadRoundRuleState(r.Name, 7)
				if !got.ladderOwedNow() || got.LadderOwedSince.IsZero() {
					t.Fatalf("fresh pull failure did not persist owed state: %+v", got)
				}
				g.freshMu.Lock()
				g.freshPullErr = nil
				g.freshPull.State = "open"
				g.freshMu.Unlock()
				st = s.loadRoundRuleState(r.Name, 7)
				s.escalateAuthorLadder(context.Background(), r, g.fakeGH.pull, g.feedback, Options{}, 5, true, &st)
				if calls, _, _ := escalateSnapshot(run); calls != 1 {
					t.Fatalf("retry after fresh read error made %d escalate-author calls, want 1", calls)
				}
			}
		})
	}
}

func TestRoundRule_LadderClosedDoesNotDeliverHeldFindings(t *testing.T) {
	s, g, notifier, _, run, r := roundRuleSetup(t, 5)
	g.feedback.Threads = []github.ReviewThread{ownFinding("T1", "high", 10)}
	state := roundRuleState{
		LadderOwed:         true,
		LadderOwedSince:    time.Date(2026, 11, 1, 8, 0, 0, 0, time.UTC),
		LadderHeldFindings: map[string]int{shaA: 1},
	}
	if err := s.saveRoundRuleState(r.Name, 7, state); err != nil {
		t.Fatal(err)
	}
	prior := findingsDelivery{
		ID: "prior-author-batch", PR: 7, Head: shaA, Scope: "author", Threads: []string{"T1"},
		Lane: "w-7", Via: "author", SentAt: s.now().Add(-s.Config.Daemon.PR.Findings.AckWindow() - time.Minute),
	}
	if err := s.saveDeliveries(r.Name, 7, []findingsDelivery{prior}); err != nil {
		t.Fatal(err)
	}
	fresh := g.fakeGH.pull
	fresh.State = "closed"
	g.freshMu.Lock()
	g.freshPull, g.freshPullSet = fresh, true
	g.freshMu.Unlock()

	if err := s.DeliverFindings(context.Background(), r, 7, Options{}); err != nil {
		t.Fatal(err)
	}
	if calls, _, _ := escalateSnapshot(run); calls != 0 {
		t.Fatalf("closed PR made %d escalate-author calls", calls)
	}
	if notifier.count != 0 {
		t.Fatalf("closed PR received %d held finding notifications", notifier.count)
	}
	if !auditHas(t, s, r.Name, "ladder-skipped-closed") {
		t.Fatal("closed PR did not audit the ladder skip")
	}
}

func TestRoundRule_LadderClosedSkipAllowsReopenedDelivery(t *testing.T) {
	s, g, notifier, _, run, r := roundRuleSetup(t, 5)
	g.feedback.Threads = []github.ReviewThread{ownFinding("T1", "high", 10)}
	if err := s.saveRoundRuleState(r.Name, 7, roundRuleState{LadderOwed: true, LadderOwedSince: s.now()}); err != nil {
		t.Fatal(err)
	}
	fresh := g.fakeGH.pull
	fresh.State = "closed"
	g.freshMu.Lock()
	g.freshPull, g.freshPullSet = fresh, true
	g.freshMu.Unlock()
	if err := s.DeliverFindings(context.Background(), r, 7, Options{}); err != nil {
		t.Fatal(err)
	}
	if notifier.count != 0 {
		t.Fatalf("closed evaluation sent %d notifications", notifier.count)
	}

	// The next evaluation's initial pull now confirms the PR is open again.
	g.fakeGH.pull.State = "open"
	if err := s.DeliverFindings(context.Background(), r, 7, Options{}); err != nil {
		t.Fatal(err)
	}
	if notifier.count == 0 || !strings.Contains(notifier.events[len(notifier.events)-1].Text, "T1") {
		t.Fatalf("reopened PR did not resume findings delivery: %+v", notifier.events)
	}
	if calls, _, _ := escalateSnapshot(run); calls != 0 {
		t.Fatalf("terminal ladder skip made %d author escalation calls after reopen", calls)
	}
}

func TestRoundRule_LadderPreflightErrorKeepsDeliveryOnHold(t *testing.T) {
	for _, tc := range []struct {
		name  string
		state roundRuleState
	}{
		{name: "first owed attempt"},
		{name: "deferred busy past the normal hold", state: roundRuleState{
			LadderOwed: true, LadderOwedSince: time.Date(2026, 11, 1, 8, 39, 0, 0, time.UTC),
			LadderDeferredReason: "busy", LadderDeferredExpires: "2026-11-01T09:30:00Z",
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, g, notifier, _, run, r := roundRuleSetup(t, 5)
			g.feedback.Threads = []github.ReviewThread{ownFinding("T1", "high", 10)}
			if tc.state.LadderOwed {
				if err := s.saveRoundRuleState(r.Name, 7, tc.state); err != nil {
					t.Fatal(err)
				}
			}
			prior := findingsDelivery{
				ID: "prior-author-batch", PR: 7, Head: shaA, Scope: "author", Threads: []string{"T1"},
				Lane: "w-7", Via: "author", SentAt: s.now().Add(-s.Config.Daemon.PR.Findings.AckWindow() - time.Minute),
			}
			if err := s.saveDeliveries(r.Name, 7, []findingsDelivery{prior}); err != nil {
				t.Fatal(err)
			}
			g.freshMu.Lock()
			g.freshPullErr = errors.New("GitHub rate limit")
			g.freshMu.Unlock()

			preflightErr := s.DeliverFindings(context.Background(), r, 7, Options{})
			if notifier.count != 0 {
				t.Fatalf("preflight error sent %d author notifications", notifier.count)
			}
			if preflightErr == nil {
				t.Fatal("fresh preflight failure was not returned")
			}
			got := s.loadRoundRuleState(r.Name, 7)
			if !got.ladderOwedNow() || got.LadderOwedSince.IsZero() {
				t.Fatalf("preflight failure did not persist owed state: %+v", got)
			}
			if tc.state.LadderOwed && (got.LadderDeferredReason != "busy" || !got.ladderHoldActive(s.now())) {
				t.Fatalf("preflight error lost owed busy hold: %+v", got)
			}
			if calls, _, _ := escalateSnapshot(run); calls != 0 {
				t.Fatalf("preflight error made %d author escalation calls", calls)
			}
			if !auditHas(t, s, r.Name, "escalate-author-error") {
				t.Fatal("preflight error was not audited")
			}
		})
	}
}

func TestEscalateExitCode(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want int
	}{
		{"integrations silent exit", fmt.Errorf("panewire failed: exit status 2"), 2},
		{"bare exit status", fmt.Errorf("exit status 124"), 124},
		{"command error", &integrations.CommandError{Command: "panewire", Err: fmt.Errorf("exit status 1"), Stderr: "x"}, 1},
		{"no exit status", fmt.Errorf("panewire failed: boom"), -1},
	}
	for _, tt := range cases {
		if got := escalateExitCode(tt.err); got != tt.want {
			t.Errorf("%s: escalateExitCode = %d, want %d", tt.name, got, tt.want)
		}
	}
}
