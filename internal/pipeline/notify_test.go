package pipeline

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/mgh3326/mergewake/internal/config"
	"github.com/mgh3326/mergewake/internal/github"
	"github.com/mgh3326/mergewake/internal/integrations"
)

func notifySetup(t *testing.T) (*Service, *fakeGH, *fakeNotifier, config.Repo) {
	t.Helper()
	s, g, _, n, r := setup(t)
	markReviewed(g)
	g.pull.Title = "Add feature"
	yes := true
	g.pull.Mergeable = &yes
	g.pull.MergeableState = "clean"
	s.Config.Notifier.Lane = "config-lane"
	return s, g, n, r
}

func lastEvent(t *testing.T, n *fakeNotifier) string {
	t.Helper()
	if len(n.events) == 0 {
		t.Fatal("no events")
	}
	return n.events[len(n.events)-1].Text
}

// A checked-green, reviewed and mergeable head records READY once and sends
// nothing; a repeat poll at the same head logs nothing more, including across
// a service restart, and a new head is a new record.
func TestNotifyReadyOncePerHeadAndRestart(t *testing.T) {
	s, g, n, r := workerNotifySetup(t)
	rows := func() int {
		b, e := os.ReadFile(filepath.Join(s.state(r.Name), "decisions.jsonl"))
		if e != nil {
			t.Fatal(e)
		}
		return len(auditRecords(t, b, "pr-notify"))
	}
	if e := s.NotifyPR(context.Background(), r, 7, Options{}); e != nil {
		t.Fatal(e)
	}
	if n.count != 0 || rows() != 1 || !sentKeyHas(t, s, r, verdictKey("ready", 7, shaA)) {
		t.Fatalf("events=%+v rows=%d", n.events, rows())
	}
	if e := s.NotifyPR(context.Background(), r, 7, Options{}); e != nil {
		t.Fatal(e)
	}
	if rows() != 1 {
		t.Fatal("repeat poll recorded again")
	}
	// A restart keeps sent keys: a fresh service on the same state dir is quiet.
	s2 := *s
	if e := s2.NotifyPR(context.Background(), r, 7, Options{}); e != nil {
		t.Fatal(e)
	}
	if rows() != 1 {
		t.Fatal("restart recorded again")
	}
	// A new head resets: the next head is recorded again.
	g.pull.Head.SHA = shaC
	markReviewed(g)
	if e := s.NotifyPR(context.Background(), r, 7, Options{}); e != nil {
		t.Fatal(e)
	}
	if n.count != 0 || rows() != 2 || !sentKeyHas(t, s, r, verdictKey("ready", 7, shaC)) {
		t.Fatalf("new head not recorded: %d rows", rows())
	}
}

// Event IDs carry the full head SHA: two heads sharing a seven-character
// prefix are distinct events, matching the dedupe key's granularity.
func TestNotifyEventIDUsesFullHead(t *testing.T) {
	s, g, n, r := workerNotifySetup(t)
	g.findings = 1
	if e := s.NotifyPR(context.Background(), r, 7, Options{}); e != nil {
		t.Fatal(e)
	}
	// Same sha7 prefix as shaA, different tail — a new head must re-notify
	// under a distinct event ID rather than colliding with the first.
	g.pull.Head.SHA = shaA[:7] + strings.Repeat("d", 33)
	markReviewed(g)
	g.findings = 1
	if e := s.NotifyPR(context.Background(), r, 7, Options{}); e != nil {
		t.Fatal(e)
	}
	if n.count != 2 {
		t.Fatalf("prefix-colliding head not notified: %d", n.count)
	}
	if n.events[0].ID == n.events[1].ID || !strings.Contains(n.events[1].ID, shaA[:7]+strings.Repeat("d", 33)) {
		t.Fatalf("%+v", n.events)
	}
}

func TestOutsideDisputeBlockedEventRoutesToDesignLane(t *testing.T) {
	s, g, n, r := notifySetup(t)
	r.Lane = "design-lane"
	lane, via, sent, err := s.verdictEvent(context.Background(), r, g.pull, "blocked", "finding_outside_diff:1", "finding_outside_diff:1", false, false, true, false, nil)
	if err != nil || !sent {
		t.Fatalf("sent=%t err=%v", sent, err)
	}
	if lane != "design-lane" || via != "outside-finding dispute via repo lane" || len(n.events) != 1 || n.events[0].Lane != "design-lane" {
		t.Fatalf("lane=%q via=%q events=%+v", lane, via, n.events)
	}
}

// Pending required checks emit nothing; a failing required check emits BLOCKED
// naming the failed runs, once per head and state.
func TestNotifyPendingSilentAndFailingNames(t *testing.T) {
	s, g, n, r := notifySetup(t)
	g.required = []string{"vet", "test"}
	g.checks = map[string]github.CI{shaB: github.Green}
	g.checkNames = map[string]map[string]github.CI{shaA: {"vet": github.Green, "test": github.Pending}}
	if e := s.NotifyPR(context.Background(), r, 7, Options{}); e != nil {
		t.Fatal(e)
	}
	if n.count != 0 {
		t.Fatal("pending checks notified")
	}
	if _, e := os.Stat(filepath.Join(s.state(r.Name), "pr-notify-sent")); !os.IsNotExist(e) {
		t.Fatal("pending wrote sent keys")
	}
	g.checkNames[shaA]["vet"] = github.Red
	if e := s.NotifyPR(context.Background(), r, 7, Options{}); e != nil {
		t.Fatal(e)
	}
	if n.count != 1 || !strings.Contains(lastEvent(t, n), "[mergewake] BLOCKED example/project#7 head=aaaaaaa | check_failed:vet") {
		t.Fatalf("%+v", n.events)
	}
	if e := s.NotifyPR(context.Background(), r, 7, Options{}); e != nil {
		t.Fatal(e)
	}
	if n.count != 1 {
		t.Fatal("same blocked state re-notified")
	}
}

// With checks green, BLOCKED names the closed-vocabulary reason that holds the
// head: open threads, a stale base or a conflict. A missing review is
// mergewake's own wait and sends nothing (TestNotifyActionable*). A conflict is
// told by its ESC instead of a BLOCKED (hk 3712).
func TestNotifyBlockedReasons(t *testing.T) {
	for _, tt := range []struct {
		name    string
		prepare func(*fakeGH)
		reason  string
		marker  string
	}{
		{"threads open", func(g *fakeGH) {
			g.findings = 2
		}, "threads_open:2", "BLOCKED"},
		{"conflict", func(g *fakeGH) {
			no := false
			g.pull.Mergeable = &no
			g.pull.MergeableState = "dirty"
		}, "conflict", "ESC "},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s, g, n, r := notifySetup(t)
			tt.prepare(g)
			if e := s.NotifyPR(context.Background(), r, 7, Options{}); e != nil {
				t.Fatal(e)
			}
			if n.count != 1 || !strings.Contains(lastEvent(t, n), tt.marker) || !strings.Contains(lastEvent(t, n), tt.reason) {
				t.Fatalf("%+v", n.events)
			}
		})
	}
}

// Lane routing for the notices that keep the general rules (here a BLOCKED
// with no author action): handoffkeep task lane from the Mergewake-Task
// trailer (body, then head commit message), the Mergewake-Notify-Lane trailer
// when the task lane is unresolved, then the configured notifier lane. A sink
// read error retries rather than rerouting. READY and MERGED never come here:
// they go only to the author worker lane.
func TestNotifyLaneRouting(t *testing.T) {
	for _, tt := range []struct {
		name    string
		prepare func(*Service, *fakeGH)
		lane    string
		via     string
		fail    bool
	}{
		{"body task lane", func(s *Service, g *fakeGH) {
			g.pull.Body = "Mergewake-Task: 42"
			s.Sink = &fakeLaneSink{lanes: map[string]string{"42": "task-lane"}}
		}, "task-lane", "via task 42", false},
		{"commit task lane", func(s *Service, g *fakeGH) {
			g.messages = map[string]string{shaA: "subject\n\nMergewake-Task: 43\n"}
			s.Sink = &fakeLaneSink{lanes: map[string]string{"43": "commit-lane"}}
		}, "commit-lane", "via task 43", false},
		{"unresolved falls to notify-lane trailer", func(s *Service, g *fakeGH) {
			g.pull.Body = "Mergewake-Task: 44\nMergewake-Notify-Lane: notify-lane"
			s.Sink = &fakeLaneSink{lanes: map[string]string{}}
		}, "notify-lane", "via notify-lane trailer", false},
		{"no lane sink falls to trailer", func(s *Service, g *fakeGH) {
			g.pull.Body = "Mergewake-Task: 42\nMergewake-Notify-Lane: notify-lane"
		}, "notify-lane", "via notify-lane trailer", false},
		{"config fallback", func(s *Service, g *fakeGH) {}, "config-lane", "via fallback", false},
		{"sink read error retries", func(s *Service, g *fakeGH) {
			g.pull.Body = "Mergewake-Task: 42"
			s.Sink = &fakeLaneSink{err: errors.New("offline")}
		}, "", "", true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s, g, n, r := notifySetup(t)
			// threads_open is a BLOCKED no author action owns: it keeps the
			// general lane rules.
			g.findings = 1
			tt.prepare(s, g)
			e := s.NotifyPR(context.Background(), r, 7, Options{})
			if tt.fail {
				if e == nil || n.count != 0 {
					t.Fatalf("err=%v events=%d", e, n.count)
				}
				return
			}
			if e != nil {
				t.Fatal(e)
			}
			if n.count != 1 || n.events[0].Lane != tt.lane || !strings.Contains(lastEvent(t, n), tt.via) {
				t.Fatalf("%+v", n.events)
			}
		})
	}
}

// A state change at the same head is a new event; revisiting a sent state stays
// quiet, drafts and disabled notify emit nothing, and dry-run writes no keys.
func TestNotifyStateChangesGuardsAndDryRun(t *testing.T) {
	s, g, n, r := workerNotifySetup(t)
	g.findings = 1
	if e := s.NotifyPR(context.Background(), r, 7, Options{}); e != nil {
		t.Fatal(e)
	}
	if n.count != 1 || !strings.Contains(lastEvent(t, n), "BLOCKED") {
		t.Fatalf("%+v", n.events)
	}
	g.findings = 0
	if e := s.NotifyPR(context.Background(), r, 7, Options{}); e != nil {
		t.Fatal(e)
	}
	if n.count != 1 || !sentKeyHas(t, s, r, verdictKey("ready", 7, shaA)) {
		t.Fatal("recovery did not record READY")
	}
	g.findings = 1
	if e := s.NotifyPR(context.Background(), r, 7, Options{}); e != nil {
		t.Fatal(e)
	}
	if n.count != 1 {
		t.Fatal("repeated blocked state re-notified")
	}
	// A different BLOCKED reason set at the same head is a new verdict and a
	// distinct event ID; the earlier READY key does not suppress it.
	g.findings = 2
	if e := s.NotifyPR(context.Background(), r, 7, Options{}); e != nil {
		t.Fatal(e)
	}
	if n.count != 2 || n.events[1].ID == n.events[0].ID {
		t.Fatalf("changed blocked verdict not re-notified: %+v", n.events)
	}

	s, g, n, r = notifySetup(t)
	g.pull.Draft = true
	if e := s.NotifyPR(context.Background(), r, 7, Options{}); e != nil {
		t.Fatal(e)
	}
	if n.count != 0 {
		t.Fatal("draft notified")
	}

	s, g, n, r = notifySetup(t)
	off := false
	s.Config.Daemon.PR.Notify.Enabled = &off
	if e := s.NotifyPR(context.Background(), r, 7, Options{}); e != nil {
		t.Fatal(e)
	}
	if n.count != 0 {
		t.Fatal("disabled notify emitted")
	}

	s, g, n, r = notifySetup(t)
	g.pull.Mergeable = nil
	g.pull.MergeableState = ""
	if e := s.NotifyPR(context.Background(), r, 7, Options{}); e != nil {
		t.Fatal(e)
	}
	if n.count != 0 {
		t.Fatal("uncomputed mergeable notified")
	}

	s, g, n, r = notifySetup(t)
	if e := s.NotifyPR(context.Background(), r, 7, Options{DryRun: true}); e != nil {
		t.Fatal(e)
	}
	if n.count != 0 {
		t.Fatal("dry-run emitted")
	}
	if _, e := os.Stat(filepath.Join(s.state(r.Name), "pr-notify-sent")); !os.IsNotExist(e) {
		t.Fatal("dry-run wrote sent keys")
	}
}

// laneFailNotifier fails deliveries per lane so fallback and parking can be
// exercised without a real panewire.
type laneFailNotifier struct {
	fail   map[string]error
	err    error
	events []integrations.Event
}

func (n *laneFailNotifier) Notify(_ context.Context, e integrations.Event) error {
	n.events = append(n.events, e)
	if err, ok := n.fail[e.Lane]; ok {
		return err
	}
	return n.err
}

// A notice that keeps the general lane rules (here a BLOCKED no author action
// owns) whose lane refuses the event is retried once on the fallback lane; a
// verdict that still cannot be delivered is parked with one logged decision
// instead of failing every loop. A worker-only READY or MERGED is parked
// without a fallback (TestWorkerLaneDeliveryFailureDoesNotFallBack).
func TestNotifyDeliveryFailureFallbackAndPark(t *testing.T) {
	s, g, _, r := notifySetup(t)
	n := &laneFailNotifier{fail: map[string]error{"task-lane": errors.New("exit status 2: unknown lane")}}
	s.Notifier = n
	s.Config.Notifier.FallbackLane = "config-lane"
	g.findings = 1
	g.pull.Body = "Mergewake-Task: 42"
	s.Sink = &jobSink{
		lanes: map[string]string{"42": "task-lane"},
		jobs:  map[string]string{"42": "w-7"},
		recs:  map[string]integrations.JobRecord{"w-7": {Role: "worker", Label: "task-lane"}},
	}
	if e := s.NotifyPR(context.Background(), r, 7, Options{}); e != nil {
		t.Fatal(e)
	}
	if len(n.events) != 2 || n.events[0].Lane != "task-lane" || n.events[1].Lane != "config-lane" {
		t.Fatalf("%+v", n.events)
	}
	if !strings.Contains(n.events[1].Text, "+fallback") {
		t.Fatal(n.events[1].Text)
	}
	if e := s.NotifyPR(context.Background(), r, 7, Options{}); e != nil {
		t.Fatal(e)
	}
	if len(n.events) != 2 {
		t.Fatal("repeat poll re-delivered")
	}

	// When delivery cannot succeed anywhere the verdict is logged once and
	// then stays quiet, never erroring every loop.
	s, g, _, r = notifySetup(t)
	n = &laneFailNotifier{err: errors.New("panewire failed: exit status 2")}
	s.Notifier = n
	g.findings = 1
	g.pull.Body = "Mergewake-Task: 42"
	s.Sink = &jobSink{
		lanes: map[string]string{"42": "task-lane"},
		jobs:  map[string]string{"42": "w-7"},
		recs:  map[string]integrations.JobRecord{"w-7": {Role: "worker", Label: "task-lane"}},
	}
	for i := 0; i < 3; i++ {
		if e := s.NotifyPR(context.Background(), r, 7, Options{}); e != nil {
			t.Fatal(e)
		}
	}
	if len(n.events) != 1 {
		t.Fatalf("events=%+v", n.events)
	}
	g.pull.Head.SHA = shaB
	markReviewed(g)
	if e := s.NotifyPR(context.Background(), r, 7, Options{}); e != nil {
		t.Fatal(e)
	}
	if len(n.events) != 2 {
		t.Fatal("new head re-armed notification")
	}
}

// A repo lane takes notices no trailer routes (here a BLOCKED with no author
// action), ahead of the global fallback; a task lane or a Mergewake-Notify-Lane
// trailer still wins over it.
func TestNotifyLaneRepoLane(t *testing.T) {
	for _, tt := range []struct {
		name, body, lane, via string
		sink                  map[string]string
	}{
		{"no trailer uses the repo lane", "", "repo-lane", "via repo lane", nil},
		{"unresolved task uses the repo lane", "Mergewake-Task: 44", "repo-lane", "via repo lane", map[string]string{}},
		{"notify-lane trailer wins", "Mergewake-Notify-Lane: notify-lane", "notify-lane", "via notify-lane trailer", nil},
		{"task lane wins", "Mergewake-Task: 42", "task-lane", "via task 42", map[string]string{"42": "task-lane"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s, g, n, r := notifySetup(t)
			r.Lane = "repo-lane"
			g.findings = 1
			g.pull.Body = tt.body
			if tt.sink != nil {
				s.Sink = &fakeLaneSink{lanes: tt.sink}
			}
			if e := s.NotifyPR(context.Background(), r, 7, Options{}); e != nil {
				t.Fatal(e)
			}
			if n.count != 1 || n.events[0].Lane != tt.lane || !strings.Contains(lastEvent(t, n), tt.via) {
				t.Fatalf("%+v", n.events)
			}
		})
	}
}
