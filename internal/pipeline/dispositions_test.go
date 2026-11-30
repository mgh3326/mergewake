package pipeline

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/mergewake/internal/config"
	"github.com/mgh3326/mergewake/internal/github"
)

// These tests drive a dispositions block through the merge gate and the
// findings delivery, the way the daemon does. They use only the fakes and
// helpers the rest of the package uses, so they run on any tree.

var dispT0 = time.Date(2026, 11, 30, 9, 0, 0, 0, time.UTC)

// dispThread is a finding by the review identity on the head whose link names
// its thread the way GitHub does (#discussion_r<id>). An empty severity leaves
// the finding's severity unreadable, which the gate holds as triage.
func dispThread(id, severity string, line int, replies ...github.ReviewComment) github.ReviewThread {
	body := "finding " + id
	if severity != "" {
		body = "<!-- mergewake-severity:" + severity + " -->\n" + body
	}
	th := finding(id, "review-bot", body, line, replies...)
	th.Comments[0].URL = "https://github.example/pr/7#discussion_r" + id
	return th
}

// blockAt is a PR conversation comment by login at at, carrying one
// dispositions block with lines.
func blockAt(login string, at time.Time, lines ...string) github.IssueComment {
	return github.IssueComment{
		Body:      "Mergewake-Dispositions:\n" + strings.Join(lines, "\n"),
		User:      github.PullUser{Login: login, Type: "User"},
		CreatedAt: at,
	}
}

// gradedDeliverSetup is the delivery's PR under the graded gate, so the gate
// and the findings delivery both read the same dispositions blocks. Only the
// delivery records them, so an audit row is checked after a delivery.
func gradedDeliverSetup(t *testing.T) (*Service, *fakeGH, *ackNotifier, config.Repo) {
	t.Helper()
	s, g, n, _, r, _ := deliverSetup(t)
	g.enabled = true
	g.policyExtra = gradedPolicy
	return s, g, n, r
}

// decisionRows counts the audit rows the command wrote for the repo.
func decisionRows(s *Service, r config.Repo, command string) int {
	b, err := os.ReadFile(filepath.Join(s.state(r.Name), "decisions.jsonl"))
	if err != nil {
		return 0
	}
	n := 0
	for _, line := range strings.Split(string(b), "\n") {
		if strings.Contains(line, `"command":"`+command+`"`) {
			n++
		}
	}
	return n
}

// A critical finding answered only by a dispositions line naming a verified
// fix stops holding the gate, as the same line in a reply would.
func TestDispositionsBlockFixedClearsBlockingFinding(t *testing.T) {
	s, g, _, r := deferGateSetup(t)
	g.feedback.Threads = []github.ReviewThread{dispThread("101", "high", 3)}
	g.issueComments = []github.IssueComment{blockAt("dev", dispT0, "r101 fixed "+shaB)}
	v, e := gateOnce(t, s, r, g)
	if e != nil {
		t.Fatalf("gate failed: %v", e)
	}
	if strings.Contains(reasons(v), "blocking_findings") {
		t.Fatalf("reasons=%q: a verified fix in a dispositions block did not clear the finding", reasons(v))
	}
}

// A medium finding answered by a dispositions line deferring it to an existing
// hk task other than the PR's own is disposed, as the defer reply is.
func TestDispositionsBlockDeferClearsTriage(t *testing.T) {
	s, g, _, r := deferGateSetup(t)
	g.feedback.Threads = []github.ReviewThread{dispThread("102", "", 5)}
	g.issueComments = []github.IssueComment{blockAt("dev", dispT0, "r102 defer hk 42")}
	v, e := gateOnce(t, s, r, g)
	if e != nil {
		t.Fatalf("gate failed: %v", e)
	}
	if strings.Contains(reasons(v), "triage_unanswered") {
		t.Fatalf("reasons=%q: a defer in a dispositions block did not dispose the medium finding", reasons(v))
	}
}

// A refused line changes nothing on its thread: the thread keeps its hold, one
// refusal is audited however many passes read the block, and the reason is
// written with it.
func TestDispositionsBlockRefusedLineHoldsAndIsAudited(t *testing.T) {
	cases := []struct {
		name, thread, severity, line, hold, reason string
	}{
		{"own task", "102", "", "r102 defer hk 2481", "triage_unanswered:1", "defer names the PR's own task"},
		{"unknown thread", "101", "high", "r999 fixed " + shaB, "blocking_findings:1", "unknown thread"},
		{"unparseable", "101", "high", "r101 fixd " + shaB, "blocking_findings:1", "unparseable line"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s, g, _, r := gradedDeliverSetup(t)
			g.feedback.Threads = []github.ReviewThread{dispThread(c.thread, c.severity, 3)}
			g.issueComments = []github.IssueComment{blockAt("dev", dispT0, c.line)}
			for pass := 0; pass < 2; pass++ {
				v, e := gateOnce(t, s, r, g)
				if e != nil {
					t.Fatalf("gate failed: %v", e)
				}
				if !strings.Contains(reasons(v), c.hold) {
					t.Fatalf("pass %d: reasons=%q, want %q: a refused line must not dispose the thread", pass, reasons(v), c.hold)
				}
			}
			deliver(t, s, r)
			deliver(t, s, r)
			if got := decisionRows(s, r, "disposition-block-refused"); got != 1 {
				t.Fatalf("disposition-block-refused rows=%d, want one over two passes", got)
			}
			if got := decisionRows(s, r, "disposition-block"); got != 1 {
				t.Fatalf("disposition-block rows=%d, want one over two passes", got)
			}
			rows, _ := os.ReadFile(filepath.Join(s.state(r.Name), "decisions.jsonl"))
			if !strings.Contains(string(rows), c.reason) {
				t.Fatalf("audit rows do not carry the reason %q:\n%s", c.reason, rows)
			}
		})
	}
}

// A fix that names a commit not after the finding's posted head in the PR is
// refused, and the critical finding keeps holding.
func TestDispositionsBlockFixNotAfterPostedHeadIsRefused(t *testing.T) {
	s, g, _, r := gradedDeliverSetup(t)
	g.feedback.Threads = []github.ReviewThread{dispThread("101", "high", 3)}
	g.notAncestor = map[[2]string]bool{{shaA, shaB}: true}
	g.issueComments = []github.IssueComment{blockAt("dev", dispT0, "r101 fixed "+shaB)}
	v, e := gateOnce(t, s, r, g)
	if e != nil {
		t.Fatalf("gate failed: %v", e)
	}
	if !strings.Contains(reasons(v), "blocking_findings:1") {
		t.Fatalf("reasons=%q, want the finding still blocking", reasons(v))
	}
	deliver(t, s, r)
	if got := decisionRows(s, r, "disposition-block-refused"); got != 1 {
		t.Fatalf("disposition-block-refused rows=%d, want 1", got)
	}
}

// The newest valid disposition wins between thread replies and block lines.
// A refused newer line never undoes an older valid one.
func TestDispositionsBlockPrecedence(t *testing.T) {
	at := func(m int) time.Time { return dispT0.Add(time.Duration(m) * time.Minute) }
	later := github.ReviewComment{Author: "qa", AuthorType: "User", Body: "That fix is wrong: the bug is still there.", CreatedAt: at(2)}
	fixedInReply := github.ReviewComment{Author: "dev", AuthorType: "User", Body: "Fixed in " + shaB + ".", CreatedAt: at(1)}
	cases := []struct {
		name         string
		replies      []github.ReviewComment
		comments     []github.IssueComment
		wantBlocking bool
	}{
		{"a valid block alone disposes", nil, []github.IssueComment{blockAt("dev", at(1), "r101 fixed "+shaB)}, false},
		{"block, then a later reply that disputes it", []github.ReviewComment{later}, []github.IssueComment{blockAt("dev", at(1), "r101 fixed "+shaB)}, true},
		{"reply, then a later block", []github.ReviewComment{fixedInReply}, []github.IssueComment{blockAt("dev", at(2), "r101 dismiss not reproducible on this head")}, false},
		{"older valid block, newer refused block", nil, []github.IssueComment{
			blockAt("dev", at(1), "r101 fixed "+shaB),
			blockAt("dev", at(2), "r101 fixed "+shaC),
		}, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s, g, _, r := deferGateSetup(t)
			g.feedback.Threads = []github.ReviewThread{dispThread("101", "high", 3, c.replies...)}
			g.notAncestor = map[[2]string]bool{{shaA, shaC}: true}
			g.issueComments = c.comments
			v, e := gateOnce(t, s, r, g)
			if e != nil {
				t.Fatalf("gate failed: %v", e)
			}
			blocking := strings.Contains(reasons(v), "blocking_findings:1")
			if blocking != c.wantBlocking {
				t.Fatalf("blocking=%t, want %t (reasons=%q)", blocking, c.wantBlocking, reasons(v))
			}
		})
	}
}

// The finding's own author cannot answer its thread, so its block is refused
// with the reason, and the critical finding keeps holding.
func TestDispositionsBlockByFindingAuthorIsRefused(t *testing.T) {
	const cr = "coderabbitai[bot]"
	s, g, _, r := gradedDeliverSetup(t)
	g.feedback.Threads = []github.ReviewThread{dispThread("101", "high", 3)}
	g.feedback.Threads[0].Comments[0].Author = cr
	g.feedback.Threads[0].Comments[0].Body = crBody("critical", "Critical")
	g.issueComments = []github.IssueComment{{
		Body:      "Mergewake-Dispositions:\nr101 fixed " + shaB,
		User:      github.PullUser{Login: cr, Type: "Bot"},
		CreatedAt: dispT0,
	}}
	v, e := gateOnce(t, s, r, g)
	if e != nil {
		t.Fatalf("gate failed: %v", e)
	}
	if !strings.Contains(reasons(v), "blocking_findings:1") {
		t.Fatalf("reasons=%q, want the finding still blocking", reasons(v))
	}
	deliver(t, s, r)
	rows, _ := os.ReadFile(filepath.Join(s.state(r.Name), "decisions.jsonl"))
	if !strings.Contains(string(rows), "author cannot answer this thread") {
		t.Fatalf("no refusal for the finding's own author in the audit rows:\n%s", rows)
	}
}

// A refused line on a thread that is already delivered is named to the author
// in the next delivery, once; the thread keeps its place in the ledger.
func TestDispositionsRefusedLineIsNamedInNextDelivery(t *testing.T) {
	s, g, n, _, r, _ := deliverSetup(t)
	g.feedback.Threads = []github.ReviewThread{dispThread("101", "medium", 3)}
	deliver(t, s, r)
	if n.count != 1 {
		t.Fatalf("events=%d after the first delivery, want 1", n.count)
	}
	g.issueComments = []github.IssueComment{blockAt("dev", dispT0, "r101 defer hk 2481")}
	deliver(t, s, r)
	if n.count != 2 {
		t.Fatalf("events=%d after the refused line, want the note as a second event", n.count)
	}
	if want := "disposition refused: r101 defer names the PR's own task"; !strings.Contains(n.events[1].Text, want) {
		t.Fatalf("second event %q does not name the refusal %q", n.events[1].Text, want)
	}
	deliver(t, s, r)
	if n.count != 2 {
		t.Fatalf("events=%d after a pass with nothing new, want the note named once", n.count)
	}
}

// A refusal the gate has audited is not audited again by the deliveries that
// read the same block, and the medium finding is still delivered.
func TestDispositionsBlockReadByDeliveryAndGateAuditsOnce(t *testing.T) {
	s, g, n, _, r, _ := deliverSetup(t)
	g.feedback.Threads = []github.ReviewThread{dispThread("101", "medium", 3)}
	g.issueComments = []github.IssueComment{blockAt("dev", dispT0, "r101 defer hk 2481")}
	if _, e := gateOnce(t, s, r, g); e != nil {
		t.Fatalf("gate failed: %v", e)
	}
	deliver(t, s, r)
	deliver(t, s, r)
	if got := decisionRows(s, r, "disposition-block-refused"); got != 1 {
		t.Fatalf("disposition-block-refused rows=%d across a gate and two deliveries, want 1", got)
	}
	if n.count == 0 {
		t.Fatal("the delivery sent nothing for the open medium finding")
	}
}

// A delivery that names no thread (a refused line that names an unknown
// thread) waits for its author's ACK: no thread is answered, so it is not
// acknowledged as disposed on the next pass.
func TestDispositionsNoteOnlyDeliveryAwaitsAck(t *testing.T) {
	s, g, n, _, r, _ := deliverSetup(t)
	g.feedback.Threads = []github.ReviewThread{dispThread("101", "high", 3)}
	deliver(t, s, r)
	g.issueComments = []github.IssueComment{blockAt("dev", dispT0, "r999 fixed "+shaB)}
	deliver(t, s, r)
	deliver(t, s, r)
	if n.count != 2 || !strings.Contains(n.events[1].Text, "disposition refused: r999 unknown thread") {
		t.Fatalf("events=%d, want the refusal as its own delivery: %+v", n.count, n.events)
	}
	ds, e := s.loadDeliveries(r.Name)
	if e != nil {
		t.Fatal(e)
	}
	var found bool
	for _, d := range ds {
		if len(d.Threads) == 0 {
			found = true
			if d.AckBy != "" {
				t.Fatalf("note-only delivery acknowledged by %q on the next pass, want it to await the author's ACK", d.AckBy)
			}
		}
	}
	if !found {
		t.Fatalf("no note-only delivery in the ledger: %+v", ds)
	}
}

// A dry run decides the delivery without sending it or writing state: the
// refusal note it sees stays pending for the next real delivery.
func TestDispositionsDryRunDeliveryKeepsNoteForNextSend(t *testing.T) {
	s, g, n, _, r, _ := deliverSetup(t)
	g.feedback.Threads = []github.ReviewThread{dispThread("101", "medium", 3)}
	deliver(t, s, r)
	g.issueComments = []github.IssueComment{blockAt("dev", dispT0, "r101 defer hk 2481")}
	if e := s.DeliverFindings(context.Background(), r, 7, Options{DryRun: true}); e != nil {
		t.Fatal(e)
	}
	if n.count != 1 {
		t.Fatalf("events=%d after a dry run, want the first delivery only", n.count)
	}
	deliver(t, s, r)
	if n.count != 2 || !strings.Contains(n.events[1].Text, "disposition refused: r101 defer names the PR's own task") {
		t.Fatalf("the real delivery after a dry run did not name the refusal: events=%d", n.count)
	}
}
