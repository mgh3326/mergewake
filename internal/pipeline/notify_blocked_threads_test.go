package pipeline

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/mergewake/internal/github"
	"github.com/mgh3326/mergewake/internal/hktest"
	"github.com/mgh3326/mergewake/internal/integrations"
	"github.com/mgh3326/mergewake/internal/prstatus"
	"github.com/mgh3326/mergewake/internal/reap"
)

// holdThread is an unresolved review thread with id, opened by author with body
// on commit, followed by human replies in order.
func holdThread(id, author, body, commit, url string, replies ...string) github.ReviewThread {
	cs := []github.ReviewComment{{Author: author, CommitSHA: commit, OriginalCommitSHA: commit, Body: body, URL: url}}
	for _, r := range replies {
		cs = append(cs, github.ReviewComment{Author: "dev", AuthorType: "User", Body: r})
	}
	return github.ReviewThread{ID: id, Path: "tool/a.go", Line: 12, Comments: cs}
}

// mwHigh is a mergewake high finding on commit; the fake PR head is shaA and
// shaC stands in for an earlier head.
func mwHigh(id, commit, url string, replies ...string) github.ReviewThread {
	return holdThread(id, "review-bot", "<!-- mergewake-severity:high -->\nfinding", commit, url, replies...)
}

// notifyBlocked runs NotifyPR on a graded, reviewed head holding threads and
// returns the last event text.
func notifyBlocked(t *testing.T, threads ...github.ReviewThread) string {
	t.Helper()
	s, g, n, r := notifySetup(t)
	g.enabled = true
	g.policyExtra = gradedPolicy
	g.feedback.Threads = threads
	for _, th := range threads {
		if !th.IsResolved {
			g.findings++
		}
	}
	if e := s.NotifyPR(context.Background(), r, 7, Options{}); e != nil {
		t.Fatal(e)
	}
	if n.count != 1 {
		t.Fatalf("events=%+v", n.events)
	}
	return lastEvent(t, n)
}

// (a) The BLOCKED event lists every thread holding the head, names the reply
// that is not an accepted disposition, and does not claim the latest pass is
// clean while a thread is posted on the head.
func TestBlockedNoticeListsHoldingThreads(t *testing.T) {
	const cr = "coderabbitai[bot]"
	ev := notifyBlocked(t,
		mwHigh("t1", shaC, "https://example.test/pull/7#r1", "Update (fixed the nil path)"),
		mwHigh("t2", shaA, "https://example.test/pull/7#r2"),
		holdThread("t3", cr, crBody("major", "Major"), shaA, "https://example.test/pull/7#r3"),
	)
	for _, want := range []string{
		"blocking_findings:3",
		"https://example.test/pull/7#r1",
		"https://example.test/pull/7#r2",
		"https://example.test/pull/7#r3",
		"Update (fixed the nil path)",
		"reply not accepted",
		"Fixed in",
		"Dismiss:",
	} {
		if !strings.Contains(ev, want) {
			t.Fatalf("event missing %q:\n%s", want, ev)
		}
	}
	if strings.Contains(ev, "posted no holding finding") {
		t.Fatalf("clean-pass claim while a thread is posted on the head:\n%s", ev)
	}
	if strings.Count(ev, "reply not accepted") != 1 {
		t.Fatalf("not-accepted note on more than the one replied thread:\n%s", ev)
	}
}

// (b) When the head's latest review pass raised nothing new and only threads
// from an earlier head hold, the event says so explicitly.
func TestBlockedNoticeCleanLatestPassSaysSo(t *testing.T) {
	ev := notifyBlocked(t,
		mwHigh("t1", shaC, "https://example.test/pull/7#r1"),
	)
	if !strings.Contains(ev, "blocking_findings:1") {
		t.Fatalf("%s", ev)
	}
	if !strings.Contains(ev, "latest review pass on "+shaA[:7]+" posted no holding finding") {
		t.Fatalf("clean latest pass not stated:\n%s", ev)
	}
}

// (c) More than ten holding threads list the first ten and count the rest.
func TestBlockedNoticeCapsListAtTen(t *testing.T) {
	var threads []github.ReviewThread
	for i := 1; i <= 12; i++ {
		threads = append(threads, mwHigh(fmt.Sprintf("t%02d", i), shaA, fmt.Sprintf("https://example.test/pull/7#r%02d", i)))
	}
	ev := notifyBlocked(t, threads...)
	if !strings.Contains(ev, "https://example.test/pull/7#r10") {
		t.Fatalf("tenth thread not listed:\n%s", ev)
	}
	if strings.Contains(ev, "https://example.test/pull/7#r11") {
		t.Fatalf("eleventh thread listed:\n%s", ev)
	}
	if !strings.Contains(ev, "and 2 more") {
		t.Fatalf("overflow count missing:\n%s", ev)
	}
}

// (d) The reason vocabulary and the event id stay as they were: the id still
// carries the head and the summary is still the bare reason list.
func TestBlockedNoticeKeepsReasonsAndID(t *testing.T) {
	s, g, n, r := notifySetup(t)
	g.enabled = true
	g.policyExtra = gradedPolicy
	g.feedback.Threads = []github.ReviewThread{mwHigh("t1", shaA, "https://example.test/pull/7#r1")}
	g.findings = 1
	if e := s.NotifyPR(context.Background(), r, 7, Options{}); e != nil {
		t.Fatal(e)
	}
	ev := n.events[len(n.events)-1]
	if !strings.Contains(ev.ID, shaA) {
		t.Fatalf("event id lost the head: %q", ev.ID)
	}
	if strings.Contains(ev.ID, "reply") || strings.Contains(ev.ID, "https") {
		t.Fatalf("detail leaked into event id: %q", ev.ID)
	}
	if !strings.Contains(ev.Text, "BLOCKED example/project#7 head="+shaA[:7]+" | blocking_findings:1") {
		t.Fatalf("reason summary changed:\n%s", ev.Text)
	}
}

// (e) The notice never exceeds the room it is given: the list drops threads
// before the fixed text, and the notice is empty when the fixed text alone
// does not fit.
func TestHoldingNoticeFitsRoom(t *testing.T) {
	var holds []holdingThread
	for i := 1; i <= 12; i++ {
		holds = append(holds, holdingThread{
			Ref: fmt.Sprintf("https://example.test/pull/7#r%02d", i), Author: "review-bot",
			Severity: "high", Location: "tool/a.go:12", ReplyBy: "dev", ReplyBody: strings.Repeat("x", 200),
		})
	}
	v := gateVerdict{Holds: holds, PassClean: true}
	for _, room := range []int{0, 200, 400, 800, 1600, 2000} {
		if got := holdingNotice(v, shaA, room); len(got) > room {
			t.Fatalf("room %d: notice is %d bytes:\n%s", room, len(got), got)
		}
	}
	if got := holdingNotice(v, shaA, 2000); !strings.Contains(got, "a block-class thread clears") || !strings.Contains(got, "posted no holding finding") {
		t.Fatalf("fixed text missing at room 2000:\n%s", got)
	}
	if got := holdingNotice(v, shaA, 100); got != "" {
		t.Fatalf("notice at room 100 should be empty:\n%s", got)
	}
}

// (f) The clearing sentence names resolving the thread as well as the two
// reply forms: a thread fixed on the head clears by being resolved.
func TestBlockedNoticeClearsWhenResolved(t *testing.T) {
	ev := notifyBlocked(t, mwHigh("t1", shaA, "https://example.test/pull/7#r1"))
	if !strings.Contains(ev, "clears when it is resolved, or with a reply of") {
		t.Fatalf("clearing sentence missing resolve:\n%s", ev)
	}
}

// (g) A clean latest pass is scoped to holding findings: it says the pass
// posted no holding finding and that the listed threads hold from earlier
// passes, so it cannot contradict an open triage finding on the head.
func TestBlockedNoticeCleanPassPostedNoHolding(t *testing.T) {
	ev := notifyBlocked(t, mwHigh("t1", shaC, "https://example.test/pull/7#r1"))
	if !strings.Contains(ev, "posted no holding finding") {
		t.Fatalf("clean-pass scope missing:\n%s", ev)
	}
	if strings.Contains(ev, "raised no new findings") {
		t.Fatalf("old clean-pass wording still present:\n%s", ev)
	}
	if !strings.Contains(ev, "threads above hold from earlier passes") {
		t.Fatalf("earlier-passes clause missing:\n%s", ev)
	}
}

// (h) The list budget is computed from the full tail: with ten long holding
// threads the notice never exceeds the room verdictEvent leaves under
// panewire's 2048-byte limit, at any room.
func TestBlockedNoticeLongListStaysInRoom(t *testing.T) {
	var holds []holdingThread
	for i := 1; i <= 10; i++ {
		holds = append(holds, holdingThread{
			Ref:       fmt.Sprintf("https://example.test/pull/7#discussion_r%02d", i),
			Author:    "coderabbitai[bot]",
			Severity:  "major",
			Location:  "internal/pipeline/a_rather/long/file/name_for_the_finding.go:123",
			ReplyBy:   "dev",
			ReplyBody: strings.Repeat("still broken ", 8),
		})
	}
	v := gateVerdict{Holds: holds, PassClean: true}
	for room := 200; room <= findingsLaneText; room++ {
		if got := holdingNotice(v, shaA, room); len(got) > room {
			t.Fatalf("room %d: notice is %d bytes:\n%s", room, len(got), got)
		}
	}
	// The realistic room verdictEvent computes keeps the whole event under
	// panewire's 2048-byte limit.
	head := fmt.Sprintf("[mergewake] BLOCKED example/project#7 head=%s | blocking_findings:10", shaA[:7])
	tail := " | lane=author via findings"
	room := findingsLaneText - len(head) - len(tail) - len(" | ")
	full := head + " | " + holdingNotice(v, shaA, room) + tail
	if len(full) > 2048 {
		t.Fatalf("event text is %d bytes, over 2048:\n%s", len(full), full)
	}
}

func TestNotifyLadderHoldsAuthorBlockedVerdict(t *testing.T) {
	for _, outcome := range []string{"expired", "refused", "landed"} {
		t.Run(outcome, func(t *testing.T) {
			s, g, n, r := workerNotifySetup(t)
			g.enabled = true
			g.policyExtra = gradedPolicy
			const link = "https://example.test/pull/7#r1"
			g.feedback.Threads = []github.ReviewThread{mwHigh("t1", shaA, link)}
			g.findings = 1

			now := s.now()
			s.Now = func() time.Time { return now }
			st := roundRuleState{LadderOwed: true, LadderOwedSince: now, LadderHeldFindings: map[string]int{shaA: 1}}
			if err := s.saveRoundRuleState(r.Name, 7, st); err != nil {
				t.Fatal(err)
			}
			notify := func() {
				t.Helper()
				if err := s.NotifyPR(context.Background(), r, 7, Options{}); err != nil {
					t.Fatal(err)
				}
			}
			notify()
			if n.count != 0 {
				t.Fatalf("author BLOCKED sent during ladder hold: %s", lastEvent(t, n))
			}
			snap, err := prstatus.Read(s.Config.StateDir, r.Name, 7)
			if err != nil || snap.State != "blocked" || !slices.Contains(snap.Reasons, "blocking_findings:1") {
				t.Fatalf("held notice changed the verdict: state=%q reasons=%v err=%v", snap.State, snap.Reasons, err)
			}

			lane := "worker-lane"
			switch outcome {
			case "expired":
				now = now.Add(20 * time.Minute)
			case "refused":
				st.setEscalated(true, now, "refused")
			case "landed":
				st.setEscalated(true, now, "landed")
				st.LadderLanded = true
				lane = "successor-lane"
				sink := s.Sink.(*jobSink)
				sink.jobs["42"] = "successor"
				sink.recs["successor"] = integrations.JobRecord{Role: "worker", Label: lane}
			}
			if err := s.saveRoundRuleState(r.Name, 7, st); err != nil {
				t.Fatal(err)
			}
			notify()
			notify()
			if n.count != 1 || n.events[0].Lane != lane || !strings.Contains(n.events[0].Text, link) {
				t.Fatalf("after %s, want one BLOCKED with finding for %s, events=%+v", outcome, lane, n.events)
			}
		})
	}
}

type ladderBindingSink struct {
	*jobSink
	hk integrations.Handoffkeep
}

func (s ladderBindingSink) TaskJob(ctx context.Context, task string) (string, string, error) {
	return s.hk.TaskJob(ctx, task)
}

type ladderLandingRunner struct {
	*roundRuleRunner
	rebind func()
}

func (r ladderLandingRunner) Run(ctx context.Context, command string, args []string, input, dir string) ([]byte, error) {
	out, err := r.roundRuleRunner.Run(ctx, command, args, input, dir)
	if err == nil && command == "panewire" && len(args) > 0 && args[0] == "escalate-author" {
		r.rebind()
	}
	return out, err
}

func TestNotifyLadderLandingRefreshesBindingInSharedEvaluation(t *testing.T) {
	s, g, n, sink, run, r := roundRuleSetup(t, 5)
	hk := hktest.New(t)
	bind := func(job string) {
		hk.SetTask(2481, fmt.Sprintf(`{"id":2481,"refs":{"job_id":%q}}`, job))
	}
	bind("w-7")
	s.Sink = ladderBindingSink{jobSink: sink}
	sink.recs["successor"] = integrations.JobRecord{Role: "worker", Label: "successor-lane"}
	s.Runner = ladderLandingRunner{roundRuleRunner: run, rebind: func() { bind("successor") }}
	g.enabled = true
	g.policyExtra = gradedPolicy
	g.feedback.Threads = []github.ReviewThread{mwHigh("t1", shaA, "https://example.test/pull/7#r1")}
	g.findings = 1
	run.escalateRC = 124
	run.escalateOutput = ladderDeferredPending
	deliver(t, s, r)

	ctx := WithAuthorScan(integrations.WithTaskMemo(context.Background()))
	run.escalateRC, run.escalateOutput = 0, ""
	if err := s.DeliverFindings(ctx, r, 7, Options{}); err != nil {
		t.Fatal(err)
	}
	if err := s.NotifyPR(ctx, r, 7, Options{}); err != nil {
		t.Fatal(err)
	}
	if len(n.events) != 1 || n.events[0].Lane != "successor-lane" || !strings.Contains(n.events[0].Text, "[mergewake] BLOCKED") {
		t.Fatalf("want only BLOCKED to the successor in the landing evaluation, got %+v", n.events)
	}
	if err := s.NotifyPR(WithAuthorScan(integrations.WithTaskMemo(context.Background())), r, 7, Options{}); err != nil {
		t.Fatal(err)
	}
	if len(n.events) != 1 {
		t.Fatalf("fresh evaluation repeated the BLOCKED verdict: %+v", n.events)
	}
}

func TestNotifyLadderLandingEvictsOnlyChangedHostScans(t *testing.T) {
	for _, destination := range []string{"predecessor", "successor"} {
		t.Run(destination, func(t *testing.T) {
			s, g, n, sink, run, r := roundRuleSetup(t, 5)
			fixedClock(s)
			g.enabled, g.policyExtra, g.findings = true, gradedPolicy, 1
			g.feedback.Threads = []github.ReviewThread{mwHigh("high", shaA, "https://example.test/pull/7#r1")}
			run.escalateRC, run.escalateOutput = 124, ladderDeferredPending
			deliver(t, s, r)

			hk := hktest.New(t)
			hk.SetTask(2481, `{"id":2481,"refs":{"job_id":"w-7"}}`)
			s.Sink = ladderBindingSink{jobSink: sink}
			for _, name := range []string{"predecessor", "successor", "failed", "scanning"} {
				s.Config.Hosts = append(s.Config.Hosts, reap.Host{Name: name, Machine: name + "-machine"})
			}
			makeScan := func(h reap.Host) *hostScanEntry {
				entry := &hostScanEntry{done: make(chan struct{}), at: s.now(), hs: &reapHost{host: h, failed: h.Name == "failed"}}
				if h.Name != "scanning" {
					close(entry.done)
				}
				return entry
			}
			s.hostScans = make(map[string]*hostScanEntry)
			for _, h := range s.Config.Hosts {
				s.hostScans[h.Name] = makeScan(h)
			}
			failed, scanning := s.hostScans["failed"], s.hostScans["scanning"]
			oldScan, untouched := s.hostScans["predecessor"], s.hostScans["successor"]
			originalScanFunc := authorHostScanFunc
			t.Cleanup(func() { authorHostScanFunc = originalScanFunc })
			authorHostScanFunc = func(s *Service, _ context.Context, _ *reap.Hub, h reap.Host) *reapHost {
				hostScanMu.Lock()
				defer hostScanMu.Unlock()
				if s.hostScans[h.Name] == nil {
					s.hostScans[h.Name] = makeScan(h)
				}
				return s.hostScans[h.Name].hs
			}
			ctx := WithAuthorScan(integrations.WithTaskMemo(context.Background()))
			if _, err := s.authorHosts(ctx); !hostScanOnly(err) {
				t.Fatalf("warm scan missed the cached failure: %v", err)
			}
			warm := authorScanOf(ctx)
			record := sink.recs["w-7"]
			record.Host = "failed"
			sink.recs["w-7"] = record
			if _, err := integrations.JobReadOnce(ctx, sink, "w-7"); err != nil {
				t.Fatal(err)
			}
			record.Host = "predecessor-machine"
			sink.recs["w-7"] = record
			sink.recs["next"] = integrations.JobRecord{Host: "failed", Label: "stale-route"}
			if _, err := integrations.JobReadOnce(ctx, sink, "next"); err != nil {
				t.Fatal(err)
			}
			run.escalateRC, run.escalateOutput = 0, ""
			s.Runner = ladderLandingRunner{roundRuleRunner: run, rebind: func() {
				hk.SetTask(2481, `{"id":2481,"refs":{"job_id":"next"}}`)
				sink.recs["next"] = integrations.JobRecord{Host: destination + "-machine", Label: "new-route"}
			}}
			if err := s.DeliverFindings(ctx, r, 7, Options{}); err != nil {
				t.Fatal(err)
			}
			if s.hostScans["failed"] != failed || s.hostScans["scanning"] != scanning {
				t.Errorf("landing evicted a cached failure or an in-flight scan on an unrelated host")
			}
			if authorScanOf(ctx) == warm {
				t.Error("landing kept the evaluation's assembled scan")
			}
			if s.hostScans["predecessor"] == oldScan || (destination == "successor" && s.hostScans["successor"] == untouched) {
				t.Error("landing kept a scan for a changed placement")
			}
			if destination == "predecessor" && s.hostScans["successor"] != untouched {
				t.Error("same-host landing evicted a third placement")
			}
			for range 2 {
				if err := s.NotifyPR(ctx, r, 7, Options{}); err != nil {
					t.Fatal(err)
				}
			}
			if len(n.events) != 1 || n.events[0].Lane != "new-route" || !strings.Contains(n.events[0].Text, "BLOCKED") {
				t.Fatalf("want one BLOCKED to refreshed successor, got %+v", n.events)
			}
		})
	}
}
