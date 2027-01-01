package pipeline

import (
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/mergewake/internal/github"
)

// A leave line with its reason disposes a medium finding of a blocking-class PR;
// a leave with no word after the verb is refused and the thread stays unanswered.
func TestDispositionsLeaveAnswersTriage(t *testing.T) {
	const refusal = "leave needs its reason after the verb"
	for _, c := range []struct {
		name  string
		lines []string
		holds bool
	}{
		{"no block", nil, true},
		{"reason", []string{"r101 leave too small to matter"}, false},
		{"any case", []string{"R101 LEAVE too small to matter"}, false},
		{"reason in Korean", []string{"r101 leave 고칠 만큼 크지 않다"}, false},
		{"no reason", []string{"r101 leave"}, true},
		{"no word", []string{"r101 leave -- ..."}, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			s, g, _, r := deferGateSetup(t)
			g.blocking = true
			g.feedback.Threads = []github.ReviewThread{dispThread("101", "medium", 3)}
			if c.lines != nil {
				g.issueComments = []github.IssueComment{blockAt("dev", dispT0, c.lines...)}
			}
			v, e := gateOnce(t, s, r, g)
			if e != nil {
				t.Fatalf("gate failed: %v", e)
			}
			if got := strings.Contains(reasons(v), "triage_unanswered:1"); got != c.holds {
				t.Fatalf("reasons=%q, want triage_unanswered held=%v", reasons(v), c.holds)
			}
		})
	}

	s, g, n, r := gradedDeliverSetup(t)
	g.blocking = true
	g.feedback.Threads = []github.ReviewThread{dispThread("101", "medium", 3)}
	g.issueComments = []github.IssueComment{blockAt("dev", dispT0, "r101 leave")}
	deliver(t, s, r)
	if want := "disposition refused: r101 " + refusal; n.count != 1 || !strings.Contains(n.events[0].Text, want) {
		t.Fatalf("events=%+v, want one naming %q", n.events, want)
	}
}

// A leave never clears a finding graded block, whatever words its reason holds,
// as a block line or as a thread reply. The fix and dismissal controls show the
// same words clear the finding when they are the disposition itself.
func TestGateLeaveNeverClearsBlockFinding(t *testing.T) {
	gate := func(t *testing.T, line, reply string) string {
		t.Helper()
		s, g, _, r := deferGateSetup(t)
		th := dispThread("101", "high", 3)
		if reply != "" {
			th = dispThread("101", "high", 3, deferReplyAt("9001", reply, dispT0.Add(time.Minute)))
		}
		g.feedback.Threads = []github.ReviewThread{th}
		if line != "" {
			g.issueComments = []github.IssueComment{blockAt("dev", dispT0, line)}
		}
		v, e := gateOnce(t, s, r, g)
		if e != nil {
			t.Fatalf("gate failed: %v", e)
		}
		return reasons(v)
	}
	for _, reason := range []string{"x", "fixed " + shaB, "dismiss y"} {
		t.Run(reason, func(t *testing.T) {
			if got := gate(t, "r101 leave "+reason, ""); !strings.Contains(got, "blocking_findings:1") {
				t.Fatalf("block line: reasons=%q, want blocking_findings:1", got)
			}
			if got := gate(t, "", "Disposition: leave "+reason); !strings.Contains(got, "blocking_findings:1") {
				t.Fatalf("thread reply: reasons=%q, want blocking_findings:1", got)
			}
		})
	}
	for _, control := range []string{"r101 fixed " + shaB, "r101 dismiss y"} {
		if got := gate(t, control, ""); strings.Contains(got, "blocking_findings") {
			t.Fatalf("control %q: reasons=%q, want the finding cleared", control, got)
		}
	}
}

// Neither form of a leave reads hk, whatever its reason says: not the fold, not
// the gate's grading and not the notice candidates.
func TestDispositionsLeaveMakesNoTaskLookup(t *testing.T) {
	rule := &deferTaskRule{
		ownTask: func() (string, error) { t.Fatal("own task read for a leave"); return "", nil },
		exists:  func(id string) (bool, error) { t.Fatalf("task %s looked up for a leave", id); return false, nil },
	}
	check := dispositionCheck{defers: rule, own: "review-bot"}
	fb := github.ReviewFeedback{Threads: []github.ReviewThread{
		dispThread("101", "medium", 3),
		dispThread("102", "medium", 5, deferReplyAt("9001", "Disposition: leave hk 42", dispT0)),
	}}
	folded, blocks := foldDispositionBlocks([]github.IssueComment{blockAt("dev", dispT0, "r101 leave hk 42")}, fb, check)
	if len(blocks) != 1 || !blocks[0].settled || blocks[0].refused() != 0 {
		t.Fatalf("blocks=%+v, want one accepted line", blocks)
	}
	if got := folded.Threads[0].Comments[1].Body; got != "Disposition: leave hk 42" {
		t.Fatalf("folded reply=%q", got)
	}
	for _, th := range folded.Threads {
		if !answeredWithDefer(th, true, rule) {
			t.Fatalf("thread %s not answered by its leave", th.ID)
		}
	}
	if groups := deferNoticeCandidates(fb, blocks, check, nil); len(groups) != 2 {
		t.Fatalf("notice groups=%+v, want one per leave", groups)
	}

	s, g, sink, r := deferGateSetup(t)
	g.blocking = true
	g.feedback = fb
	g.issueComments = []github.IssueComment{blockAt("dev", dispT0, "r101 leave hk 42")}
	v, e := gateOnce(t, s, r, g)
	if e != nil || strings.Contains(reasons(v), "triage_unanswered") {
		t.Fatalf("gate: reasons=%q err=%v", reasons(v), e)
	}
	if sink.taskReads != 0 {
		t.Fatalf("TaskJob called %d times for leaves", sink.taskReads)
	}
}

// An accepted leave on a matching path is announced once, in both forms; another
// path, a block-graded finding and a leave with no reason send nothing.
func TestDeferNoticeLeave(t *testing.T) {
	run := func(t *testing.T, path, severity, line, reply string) ([]string, []string) {
		t.Helper()
		s, g, n, _, r, _ := deferNoticeSetup(t, "money/**")
		th := deferThreadAt("101", path, severity, 3)
		if reply != "" {
			th = deferThreadAt("101", path, severity, 3, deferReplyAt("9001", reply, dispT0.Add(time.Minute)))
		}
		g.feedback.Threads = []github.ReviewThread{th}
		if line != "" {
			g.issueComments = []github.IssueComment{deferBlock(501, line)}
		}
		deliver(t, s, r)
		deliver(t, s, r)
		var texts []string
		for _, e := range deferNoticeEvents(n) {
			texts = append(texts, e.Text)
		}
		led, err := loadDeferNoticeLedger(s.deferNoticeLedgerFile(r.Name, 7))
		if err != nil {
			t.Fatal(err)
		}
		return texts, led.Sent
	}
	const line, reply = "r101 leave not worth a push", "Disposition: leave not worth a push"
	for _, c := range []struct {
		name, line, reply, via, key string
	}{
		{"block line", line, "", "via dispositions comment 501", "block:501:101:leave::c890c28f644e803f"},
		{"thread reply", "", reply, "via thread reply 9001", "reply:9001:leave"},
	} {
		t.Run(c.name, func(t *testing.T) {
			texts, keys := run(t, "money/order.go", "low", c.line, c.reply)
			if len(texts) != 1 {
				t.Fatalf("events=%q, want one over two passes", texts)
			}
			for _, want := range []string{
				"[mergewake] DEFER_NOTICE example/project#7 (open)",
				"r101 money/order.go:3 low -> left on the PR",
				c.via,
				"money/order path (policy defer_notice); merge not held",
			} {
				if !strings.Contains(texts[0], want) {
					t.Fatalf("missing %q in %q", want, texts[0])
				}
			}
			if len(keys) != 1 || keys[0] != c.key {
				t.Fatalf("ledger=%q, want %q", keys, c.key)
			}
			if texts, _ := run(t, "auth/login.go", "low", c.line, c.reply); len(texts) != 0 {
				t.Fatalf("unmatched path notified: %q", texts)
			}
			if texts, _ := run(t, "money/order.go", "high", c.line, c.reply); len(texts) != 0 {
				t.Fatalf("block-graded finding notified: %q", texts)
			}
		})
	}
	if texts, _ := run(t, "money/order.go", "low", "", "Disposition: leave"); len(texts) != 0 {
		t.Fatalf("a leave reply with no reason notified: %q", texts)
	}
}

// The notice reads only what an admitted reply or a settled block accepted: a
// bot's leave, a defer to the PR's own task or to a missing one, and the lines
// of a block whose lookups did not finish are not announced.
func TestDeferNoticeSkipsWhatWasNotAccepted(t *testing.T) {
	rule := &deferTaskRule{
		ownTask: func() (string, error) { return "2481", nil },
		exists:  func(id string) (bool, error) { return id != "77", nil },
	}
	check := dispositionCheck{defers: rule, own: "review-bot"}
	bot := deferReplyAt("9001", "Disposition: leave not worth a push", dispT0)
	bot.Author, bot.AuthorType = "helper[bot]", "Bot"
	line := blockLine{line: parseDispositionLine("r101 leave not worth a push"), thread: "101"}
	for _, c := range []struct {
		name   string
		reply  []github.ReviewComment
		blocks []dispositionBlock
		want   int
	}{
		{"leave reply", []github.ReviewComment{deferReplyAt("9001", "Disposition: leave not worth a push", dispT0)}, nil, 1},
		{"bot reply", []github.ReviewComment{bot}, nil, 0},
		{"own task", []github.ReviewComment{deferReplyAt("9001", "Disposition: defer hk 2481", dispT0)}, nil, 0},
		{"missing task", []github.ReviewComment{deferReplyAt("9001", "Disposition: defer hk 77", dispT0)}, nil, 0},
		{"settled block", nil, []dispositionBlock{{settled: true, lines: []blockLine{line}}}, 1},
		{"unsettled block", nil, []dispositionBlock{{lines: []blockLine{line}}}, 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			fb := github.ReviewFeedback{Threads: []github.ReviewThread{dispThread("101", "low", 3, c.reply...)}}
			if got := deferNoticeCandidates(fb, c.blocks, check, nil); len(got) != c.want {
				t.Fatalf("groups=%+v, want %d", got, c.want)
			}
		})
	}
}

// The ledger keys of defer lines are the strings written before leave existed,
// so an upgrade sends nothing again.
func TestDeferNoticeDeferKeysUnchanged(t *testing.T) {
	s, g, n, _, r, _ := deferNoticeSetup(t, "money/**")
	g.feedback.Threads = []github.ReviewThread{
		deferThreadAt("101", "money/order.go", "low", 3),
		deferThreadAt("102", "money/ledger.go", "low", 5, deferReplyAt("9001", "Disposition: defer hk 102", dispT0.Add(time.Minute))),
	}
	g.issueComments = []github.IssueComment{deferBlock(501, "r101 defer hk 101")}
	deliver(t, s, r)
	led, err := loadDeferNoticeLedger(s.deferNoticeLedgerFile(r.Name, 7))
	if err != nil {
		t.Fatal(err)
	}
	got := strings.Join(led.Sent, " ")
	if want := "block:501:101:defer:101:60d6e095e4371045 reply:9001:102"; got != want || len(deferNoticeEvents(n)) != 2 {
		t.Fatalf("ledger=%q events=%d, want %q", got, len(deferNoticeEvents(n)), want)
	}
}
