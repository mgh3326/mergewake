package pipeline

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/mergewake/internal/config"
	"github.com/mgh3326/mergewake/internal/github"
	"github.com/mgh3326/mergewake/internal/integrations"
)

func deferNoticePolicy(paths ...string) string {
	quoted := make([]string, len(paths))
	for i, p := range paths {
		quoted[i] = strconv.Quote(p)
	}
	return gradedPolicy + "defer_notice:\n  paths: [" + strings.Join(quoted, ", ") + "]\n"
}

func deferNoticeSetup(t *testing.T, paths ...string) (*Service, *fakeGH, *ackNotifier, *jobSink, config.Repo, *time.Time) {
	t.Helper()
	s, g, n, sink, r, now := deliverSetup(t)
	g.enabled = true
	g.policyExtra = deferNoticePolicy(paths...)
	r.Lane = "repo-design"
	return s, g, n, sink, r, now
}

func deferNoticeEvents(n *ackNotifier) []integrations.Event {
	var out []integrations.Event
	for _, e := range n.events {
		if strings.HasPrefix(e.ID, "mergewake-defer-notice-") {
			out = append(out, e)
		}
	}
	return out
}

func deferThreadAt(id, path, severity string, line int, replies ...github.ReviewComment) github.ReviewThread {
	th := dispThread(id, severity, line, replies...)
	th.Path = path
	return th
}

func deferReplyAt(id, body string, at time.Time) github.ReviewComment {
	return github.ReviewComment{
		Author: "dev", AuthorType: "User", Body: body,
		URL: "https://github.example/pr/7#discussion_r" + id, CreatedAt: at,
	}
}

func deferBlock(id int64, lines ...string) github.IssueComment {
	cm := blockAt("dev", dispT0, lines...)
	cm.ID = id
	return cm
}

// deferNoticeSink answers TaskJob as the hk client would: a task listed as
// absent returns the client's not_found error.
type deferNoticeSink struct {
	jobSink
	absent map[string]bool
}

func (s *deferNoticeSink) TaskJob(ctx context.Context, task string) (string, string, error) {
	if s.absent[task] {
		return "", "", errors.New("handoffkeep task not_found: hk task " + task)
	}
	return s.jobSink.TaskJob(ctx, task)
}

// A settled dispositions block with an accepted defer on a matching path
// sends one findings event to the repo's owner lane. The gate verdict is the
// same with and without the defer_notice key.
func TestDeferNoticeBlockEventAndVerdict(t *testing.T) {
	runGate := func(t *testing.T, extra string) gateVerdict {
		t.Helper()
		s, g, _, r := deferGateSetup(t)
		g.policyExtra = extra
		g.feedback.Threads = []github.ReviewThread{deferThreadAt("101", "money/order.go", "low", 3)}
		g.issueComments = []github.IssueComment{deferBlock(501, "r101 defer hk 101")}
		v, e := gateOnce(t, s, r, g)
		if e != nil {
			t.Fatalf("gate failed: %v", e)
		}
		return v
	}
	without := runGate(t, gradedPolicy)
	with := runGate(t, deferNoticePolicy("money/**"))
	if !reflect.DeepEqual(without, with) {
		t.Fatalf("verdict changed with defer_notice:\nwithout=%+v\nwith=%+v", without, with)
	}
	sFail, gFail, _, rFail := deferGateSetup(t)
	gFail.policyExtra = deferNoticePolicy("money/**")
	sFail.Notifier = &fakeNotifier{err: errors.New("notify down")}
	gFail.feedback.Threads = []github.ReviewThread{deferThreadAt("101", "money/order.go", "low", 3)}
	gFail.issueComments = []github.IssueComment{deferBlock(501, "r101 defer hk 101")}
	failed, gateErr := gateOnce(t, sFail, rFail, gFail)
	if gateErr != nil {
		t.Fatalf("gate failed with a failing notifier: %v", gateErr)
	}
	if !reflect.DeepEqual(without, failed) {
		t.Fatalf("verdict changed when Notify fails:\nwithout=%+v\nfailed=%+v", without, failed)
	}

	s, g, n, _, r, _ := deferNoticeSetup(t, "money/**")
	g.feedback.Threads = []github.ReviewThread{deferThreadAt("101", "money/order.go", "low", 3)}
	g.issueComments = []github.IssueComment{deferBlock(501, "r101 defer hk 101")}
	deliver(t, s, r)
	evs := deferNoticeEvents(n)
	if len(evs) != 1 {
		t.Fatalf("defer notice events=%d, want 1: %+v", len(evs), evs)
	}
	e := evs[0]
	if e.Type != "findings" || e.Lane != "repo-design" || e.Lane != s.ownerLane(r) {
		t.Fatalf("event type=%q lane=%q, owner lane=%q", e.Type, e.Lane, s.ownerLane(r))
	}
	sum := sha256.Sum256([]byte(dispositionBlockKey(g.issueComments[0]) + "#0"))
	wantID := fmt.Sprintf("mergewake-defer-notice-%s-7-%s", r.Name, hex.EncodeToString(sum[:12]))
	if e.ID != wantID {
		t.Fatalf("event id=%q, want %q", e.ID, wantID)
	}
	for _, want := range []string{
		"[mergewake] DEFER_NOTICE example/project#7 (open)",
		"r101 money/order.go:3 low -> hk 101",
		"via dispositions comment 501",
		"money/order path (policy defer_notice); merge not held",
	} {
		if !strings.Contains(e.Text, want) {
			t.Fatalf("missing %q in %q", want, e.Text)
		}
	}
}

// A real thread reply that defers to an existing hk task on a matching path
// sends one event named by the reply's comment id. An earlier plain reply
// does not stop it; a synthetic reply folded from a block is not a thread
// reply.
func TestDeferNoticeThreadReply(t *testing.T) {
	t.Run("reply event", func(t *testing.T) {
		s, g, n, _, r, _ := deferNoticeSetup(t, "money/**")
		g.feedback.Threads = []github.ReviewThread{deferThreadAt("101", "money/order.go", "low", 3,
			deferReplyAt("9001", "Disposition: defer hk 101", dispT0.Add(time.Minute)))}
		deliver(t, s, r)
		evs := deferNoticeEvents(n)
		if len(evs) != 1 {
			t.Fatalf("events=%d, want 1", len(evs))
		}
		for _, want := range []string{"r101 money/order.go:3 low -> hk 101", "via thread reply 9001"} {
			if !strings.Contains(evs[0].Text, want) {
				t.Fatalf("missing %q in %q", want, evs[0].Text)
			}
		}
	})
	t.Run("earlier plain reply still counts", func(t *testing.T) {
		s, g, n, _, r, _ := deferNoticeSetup(t, "money/**")
		g.feedback.Threads = []github.ReviewThread{deferThreadAt("101", "money/order.go", "low", 3,
			deferReplyAt("9000", "Looking into it.", dispT0.Add(time.Minute)),
			deferReplyAt("9001", "Disposition: defer hk 101", dispT0.Add(2*time.Minute)))}
		deliver(t, s, r)
		evs := deferNoticeEvents(n)
		if len(evs) != 1 || !strings.Contains(evs[0].Text, "via thread reply 9001") {
			t.Fatalf("events=%+v, want one thread reply event", evs)
		}
	})
	t.Run("block synthetic reply is not a thread reply", func(t *testing.T) {
		s, g, n, _, r, _ := deferNoticeSetup(t, "money/**")
		g.feedback.Threads = []github.ReviewThread{deferThreadAt("101", "money/order.go", "low", 3)}
		g.issueComments = []github.IssueComment{deferBlock(501, "r101 defer hk 101")}
		deliver(t, s, r)
		evs := deferNoticeEvents(n)
		if len(evs) != 1 {
			t.Fatalf("events=%d, want 1", len(evs))
		}
		if !strings.Contains(evs[0].Text, "via dispositions comment 501") || strings.Contains(evs[0].Text, "via thread reply") {
			t.Fatalf("block event text=%q", evs[0].Text)
		}
	})
}

// One block groups its accepted matching defer lines into one event: other
// paths and refused lines are left out.
func TestDeferNoticeBlockGrouping(t *testing.T) {
	s, g, n, _, r, _ := deferNoticeSetup(t, "money/**")
	g.feedback.Threads = []github.ReviewThread{
		deferThreadAt("101", "money/order.go", "low", 3),
		deferThreadAt("102", "money/ledger.go", "medium", 5),
		deferThreadAt("103", "auth/login.go", "low", 7),
		deferThreadAt("104", "money/other.go", "low", 9),
	}
	g.issueComments = []github.IssueComment{deferBlock(501,
		"r101 defer hk 101",
		"r102 defer hk 102",
		"r103 defer hk 103",
		"r104 defer nope",
	)}
	deliver(t, s, r)
	evs := deferNoticeEvents(n)
	if len(evs) != 1 {
		t.Fatalf("defer notice events=%d, want 1", len(evs))
	}
	text := evs[0].Text
	for _, want := range []string{"r101 money/order.go:3 low -> hk 101", "r102 money/ledger.go:5 medium -> hk 102"} {
		if !strings.Contains(text, want) {
			t.Fatalf("missing %q in %q", want, text)
		}
	}
	for _, bad := range []string{"r103", "auth/login.go", "r104", "money/other.go"} {
		if strings.Contains(text, bad) {
			t.Fatalf("unexpected %q in %q", bad, text)
		}
	}
}

// The ledger makes a repeated line quiet, a Notify error writes nothing and
// retries, and a line refused on pass 1 gets its event when accepted later.
func TestDeferNoticeLedger(t *testing.T) {
	t.Run("second pass sends nothing", func(t *testing.T) {
		s, g, n, _, r, _ := deferNoticeSetup(t, "money/**")
		g.feedback.Threads = []github.ReviewThread{deferThreadAt("101", "money/order.go", "low", 3)}
		g.issueComments = []github.IssueComment{deferBlock(501, "r101 defer hk 101")}
		deliver(t, s, r)
		deliver(t, s, r)
		if evs := deferNoticeEvents(n); len(evs) != 1 {
			t.Fatalf("defer notice events=%d, want 1", len(evs))
		}
	})
	t.Run("notify error writes nothing and retries", func(t *testing.T) {
		s, g, n, _, r, _ := deferNoticeSetup(t, "money/**")
		g.feedback.Threads = []github.ReviewThread{deferThreadAt("101", "money/order.go", "low", 3)}
		g.issueComments = []github.IssueComment{deferBlock(501, "r101 defer hk 101")}
		n.err = errors.New("notify down")
		if err := s.DeliverFindings(context.Background(), r, 7, Options{}); err != nil {
			t.Fatalf("DeliverFindings returned the notice error: %v", err)
		}
		if _, err := os.Stat(s.deferNoticeLedgerFile(r.Name, 7)); !os.IsNotExist(err) {
			t.Fatalf("ledger written after a Notify error: %v", err)
		}
		if _, err := os.Stat(filepath.Join(s.state(r.Name), "defer-notices")); !os.IsNotExist(err) {
			t.Fatalf("defer-notices state created after a Notify error: %v", err)
		}
		if evs := deferNoticeEvents(n); len(evs) != 0 {
			t.Fatalf("events=%d after a failed Notify, want 0", len(evs))
		}
		n.err = nil
		deliver(t, s, r)
		if evs := deferNoticeEvents(n); len(evs) != 1 {
			t.Fatalf("defer notice events=%d, want 1 after retry", len(evs))
		}
	})
	t.Run("refused then accepted", func(t *testing.T) {
		s, g, n, sink, r, _ := deferNoticeSetup(t, "money/**")
		absent := map[string]bool{"101": true}
		s.Sink = &deferNoticeSink{jobSink: *sink, absent: absent}
		g.feedback.Threads = []github.ReviewThread{deferThreadAt("101", "money/order.go", "low", 3)}
		g.issueComments = []github.IssueComment{deferBlock(501, "r101 defer hk 101")}
		deliver(t, s, r)
		if evs := deferNoticeEvents(n); len(evs) != 0 {
			t.Fatalf("defer notice sent for a missing task: %+v", evs)
		}
		delete(absent, "101")
		deliver(t, s, r)
		evs := deferNoticeEvents(n)
		if len(evs) != 1 {
			t.Fatalf("defer notice events=%d, want 1 on the second pass", len(evs))
		}
		if !strings.Contains(evs[0].Text, "r101 money/order.go:3 low -> hk 101") || !strings.Contains(evs[0].Text, "via dispositions comment 501") {
			t.Fatalf("second-pass text=%q", evs[0].Text)
		}
	})
}

// A defer on a non-matching path or naming the PR's own task sends nothing.
func TestDeferNoticeOutOfScope(t *testing.T) {
	t.Run("non-matching path", func(t *testing.T) {
		s, g, n, _, r, _ := deferNoticeSetup(t, "money/**")
		g.feedback.Threads = []github.ReviewThread{deferThreadAt("101", "tool", "low", 3)}
		g.issueComments = []github.IssueComment{deferBlock(501, "r101 defer hk 101")}
		deliver(t, s, r)
		if evs := deferNoticeEvents(n); len(evs) != 0 {
			t.Fatalf("defers=%+v, want none", evs)
		}
	})
	t.Run("own task", func(t *testing.T) {
		s, g, n, _, r, _ := deferNoticeSetup(t, "money/**")
		g.feedback.Threads = []github.ReviewThread{deferThreadAt("101", "money/order.go", "low", 3)}
		g.issueComments = []github.IssueComment{deferBlock(501, "r101 defer hk 2481")}
		deliver(t, s, r)
		if evs := deferNoticeEvents(n); len(evs) != 0 {
			t.Fatalf("defers=%+v, want none", evs)
		}
	})
}

// A PR with no task trailer and no notify-lane trailer still reaches the
// repo's owner lane.
func TestDeferNoticeOwnerLaneRouting(t *testing.T) {
	s, g, n, _, r, _ := deferNoticeSetup(t, "money/**")
	g.pull.Body = "Summary\n"
	r.Lane = "repo-owners"
	g.feedback.Threads = []github.ReviewThread{deferThreadAt("101", "money/order.go", "low", 3)}
	g.issueComments = []github.IssueComment{deferBlock(501, "r101 defer hk 101")}
	deliver(t, s, r)
	evs := deferNoticeEvents(n)
	if len(evs) != 1 {
		t.Fatalf("defer notice events=%d, want 1", len(evs))
	}
	if evs[0].Lane != r.Lane || evs[0].Lane != s.ownerLane(r) {
		t.Fatalf("lane=%q, want owner lane %q", evs[0].Lane, s.ownerLane(r))
	}
}

// Twelve accepted matching defers in one block make one event naming ten and
// counting the other two; all twelve keys are saved and the next pass is quiet.
func TestDeferNoticeCap(t *testing.T) {
	s, g, n, _, r, _ := deferNoticeSetup(t, "money/**")
	var threads []github.ReviewThread
	var lines []string
	for i := range 12 {
		id := strconv.Itoa(101 + i)
		threads = append(threads, deferThreadAt(id, "money/order.go", "low", 3+i))
		lines = append(lines, "r"+id+" defer hk "+id)
	}
	g.feedback.Threads = threads
	g.issueComments = []github.IssueComment{deferBlock(501, lines...)}
	deliver(t, s, r)
	evs := deferNoticeEvents(n)
	if len(evs) != 1 {
		t.Fatalf("defer notice events=%d, want 1", len(evs))
	}
	text := evs[0].Text
	if len(text) > findingsLaneText {
		t.Fatalf("text is %d bytes, over %d", len(text), findingsLaneText)
	}
	if got := strings.Count(text, " -> hk "); got != 10 {
		t.Fatalf("named %d items, want 10: %q", got, text)
	}
	if !strings.Contains(text, "; and 2 more") {
		t.Fatalf("missing the two-more marker: %q", text)
	}
	led, err := loadDeferNoticeLedger(s.deferNoticeLedgerFile(r.Name, 7))
	if err != nil {
		t.Fatalf("load ledger: %v", err)
	}
	if len(led.Sent) != 12 {
		t.Fatalf("ledger has %d keys, want 12", len(led.Sent))
	}
	deliver(t, s, r)
	if evs := deferNoticeEvents(n); len(evs) != 1 {
		t.Fatalf("later pass sent again: %+v", evs)
	}
}

// A dry-run findings delivery sends no event and writes nothing under
// defer-notices/.
func TestDeferNoticeDryRun(t *testing.T) {
	s, g, n, _, r, _ := deferNoticeSetup(t, "money/**")
	g.feedback.Threads = []github.ReviewThread{deferThreadAt("101", "money/order.go", "low", 3)}
	g.issueComments = []github.IssueComment{deferBlock(501, "r101 defer hk 101")}
	if err := s.DeliverFindings(context.Background(), r, 7, Options{DryRun: true}); err != nil {
		t.Fatalf("DeliverFindings: %v", err)
	}
	if n.count != 0 {
		t.Fatalf("events=%d in dry run: %+v", n.count, n.events)
	}
	if _, err := os.Stat(filepath.Join(s.state(r.Name), "defer-notices")); !os.IsNotExist(err) {
		t.Fatalf("dry run wrote defer-notices state: %v", err)
	}
}
