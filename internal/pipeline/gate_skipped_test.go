package pipeline

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
	"unsafe"

	"github.com/mgh3326/mergewake/internal/github"
	"github.com/mgh3326/mergewake/internal/github/webhookstate"
)

var skipNow = time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)

// runSnapshotGH answers the required checks through a real client, on the read
// the gate uses in production. Everything else is the fake's.
type runSnapshotGH struct {
	*fakeGH
	api *github.Client
}

func (g runSnapshotGH) CheckRunSnapshot(ctx context.Context, repo, sha string, required []string) (map[string]github.CI, map[string]time.Time, map[string]github.SkippedRun, bool, error) {
	return g.api.CheckRunSnapshot(ctx, repo, sha, required)
}

func (g runSnapshotGH) CheckStates(ctx context.Context, repo, sha string, required []string) (map[string]github.CI, error) {
	return g.api.CheckStates(ctx, repo, sha, required)
}

// ciRun is one check run of the head, each in its own suite unless suite says
// otherwise; all belong to one app.
type ciRun struct {
	id, suite                int64
	name, status, conclusion string
	completed                time.Time
}

// ran is a completed run of the required check "test".
func ran(id int64, conclusion string, completed time.Time) ciRun {
	return ciRun{id: id, name: "test", status: "completed", conclusion: conclusion, completed: completed}
}

func (r ciRun) body() map[string]any {
	suite := r.suite
	if suite == 0 {
		suite = 100 + r.id
	}
	out := map[string]any{"id": r.id, "name": r.name, "head_sha": shaA, "status": r.status,
		"app": map[string]any{"slug": "github-actions"}, "check_suite": map[string]any{"id": suite}}
	if r.conclusion != "" {
		out["conclusion"] = r.conclusion
	}
	if !r.completed.IsZero() {
		out["completed_at"] = r.completed.Format(time.RFC3339)
	}
	return out
}

func commitStatus(state string) map[string]any {
	return map[string]any{"id": 1, "context": "test", "state": state, "sha": shaA}
}

func jsonItems(t *testing.T, items []map[string]any) string {
	t.Helper()
	parts := make([]string, 0, len(items))
	for _, item := range items {
		b, e := json.Marshal(item)
		if e != nil {
			t.Fatal(e)
		}
		parts = append(parts, string(b))
	}
	return strings.Join(parts, ",")
}

// headChecksAPI is a real client over an API serving *runs, in the order given,
// and *statuses; reads counts the check-run requests.
func headChecksAPI(t *testing.T, runs *[]ciRun, statuses *[]map[string]any, reads *int) *github.Client {
	t.Helper()
	return skipCheckAPI(t, func() string {
		if reads != nil {
			*reads++
		}
		items := make([]map[string]any, 0, len(*runs))
		for _, r := range *runs {
			items = append(items, r.body())
		}
		return jsonItems(t, items)
	}, func() string {
		if statuses == nil {
			return ""
		}
		return jsonItems(t, *statuses)
	})
}

// serveStored turns on answering reads from c.Webhook. It is the phase switch
// github.ServeWebhookState, off in production and private to the client, so a
// test outside that package sets it by reflection.
func serveStored(t *testing.T, c *github.Client) {
	t.Helper()
	f := reflect.ValueOf(c).Elem().FieldByName("serveWebhookState")
	if !f.IsValid() {
		t.Fatal("github.Client has no serveWebhookState field")
	}
	reflect.NewAt(f.Type(), unsafe.Pointer(f.UnsafeAddr())).Elem().SetBool(true)
}

// storeDeliveries stores runs and statuses as webhook deliveries would and
// makes c answer head-check reads from them.
func storeDeliveries(t *testing.T, c *github.Client, repo string, runs []ciRun, statuses []map[string]any) {
	t.Helper()
	store := webhookstate.Open(t.TempDir())
	// An API read once supplied the head's (then empty) list, which is what
	// lets the deliveries that follow answer for it.
	store.SeedChecks(repo, shaA, nil, nil)
	apply := func(event string, n int, body map[string]any) {
		b, e := json.Marshal(body)
		if e != nil {
			t.Fatal(e)
		}
		if e = store.Apply(repo, event, fmt.Sprintf("%s-%d", event, n), b); e != nil {
			t.Fatal(e)
		}
	}
	for i, r := range runs {
		apply("check_run", i, map[string]any{"action": "completed", "check_run": r.body()})
	}
	for i, st := range statuses {
		apply("status", i, st)
	}
	c.Webhook = store
	serveStored(t, c)
}

// Each row of the verdict table of hk 10800, judged once from API evidence and
// once from stored webhook evidence: both give the row's verdict, at first
// sight and once the wait is over.
func TestGateSkippedRequiredCheckTable(t *testing.T) {
	old := skipNow.Add(-2 * time.Hour)
	recent := skipNow.Add(-5 * time.Minute)
	running := ciRun{id: 9, suite: 209, name: "shard", status: "in_progress"}
	for _, tt := range []struct {
		name     string
		runs     []ciRun
		statuses []map[string]any
		// statesOnly reads through CheckSnapshot, which cannot say whether a
		// skipped state came from a neutral run.
		statesOnly   bool
		state, after string
		reason       string
		laterReason  string
		skipped      bool
	}{
		{name: "only skipped", runs: []ciRun{ran(1, "skipped", old)},
			state: "pending", reason: "check_skipped:test", after: "blocked", laterReason: "check_skipped:test", skipped: true},
		{name: "only skipped without a completion time", runs: []ciRun{ran(1, "skipped", time.Time{})},
			state: "pending", reason: "check_skipped:test", after: "blocked", laterReason: "check_skipped:test", skipped: true},
		{name: "only neutral", runs: []ciRun{ran(1, "neutral", old)},
			state: "ready", after: "ready", skipped: true},
		{name: "neutral newer than skipped", runs: []ciRun{ran(1, "skipped", old), ran(2, "neutral", old)},
			state: "ready", after: "ready", skipped: true},
		{name: "neutral newer than skipped, listed newest first", runs: []ciRun{ran(2, "neutral", old), ran(1, "skipped", old)},
			state: "ready", after: "ready", skipped: true},
		{name: "skipped newer than neutral", runs: []ciRun{ran(1, "neutral", old), ran(2, "skipped", old)},
			state: "pending", reason: "check_skipped:test", after: "blocked", laterReason: "check_skipped:test", skipped: true},
		{name: "skipped newer than neutral, listed newest first", runs: []ciRun{ran(2, "skipped", old), ran(1, "neutral", old)},
			state: "pending", reason: "check_skipped:test", after: "blocked", laterReason: "check_skipped:test", skipped: true},
		{name: "skipped, a newer suite of the app unfinished", runs: []ciRun{ran(1, "skipped", old), running},
			state: "pending", after: "pending"},
		{name: "succeeded before the skip", runs: []ciRun{ran(1, "success", old), ran(2, "skipped", recent)},
			state: "ready", after: "ready"},
		{name: "succeeded after the skip", runs: []ciRun{ran(2, "success", recent), ran(1, "skipped", old)},
			state: "ready", after: "ready"},
		{name: "failed before the skip", runs: []ciRun{ran(1, "failure", old), ran(2, "skipped", recent)},
			state: "blocked", reason: "check_failed:test", after: "blocked", laterReason: "check_failed:test"},
		{name: "cancelled then skipped", runs: []ciRun{ran(1, "cancelled", recent), ran(2, "skipped", recent)},
			state: "pending", reason: "check_cancelled:test", after: "blocked", laterReason: "check_cancelled:test"},
		{name: "skipped then cancelled", runs: []ciRun{ran(1, "skipped", recent), ran(2, "cancelled", recent)},
			state: "pending", reason: "check_cancelled:test", after: "blocked", laterReason: "check_cancelled:test"},
		{name: "cancelled then skipped, listed newest first", runs: []ciRun{ran(2, "skipped", recent), ran(1, "cancelled", recent)},
			state: "pending", reason: "check_cancelled:test", after: "blocked", laterReason: "check_cancelled:test"},
		{name: "skipped and a successful status", runs: []ciRun{ran(1, "skipped", old)}, statuses: []map[string]any{commitStatus("success")},
			state: "ready", after: "ready"},
		{name: "skipped and a pending status", runs: []ciRun{ran(1, "skipped", old)}, statuses: []map[string]any{commitStatus("pending")},
			state: "pending", after: "pending"},
		{name: "skipped and a failed status", runs: []ciRun{ran(1, "skipped", old)}, statuses: []map[string]any{commitStatus("failure")},
			state: "blocked", reason: "check_failed:test", after: "blocked", laterReason: "check_failed:test"},
		{name: "the source cannot say whether it was neutral", runs: []ciRun{ran(1, "neutral", old)}, statesOnly: true,
			state: "pending", reason: "check_skipped:test", after: "blocked", laterReason: "check_skipped:test", skipped: true},
	} {
		for _, source := range []string{"api", "stored"} {
			t.Run(tt.name+"/"+source, func(t *testing.T) {
				s, g, _, r := notifySetup(t)
				now := skipNow
				s.Now = func() time.Time { return now }
				g.required = []string{"test"}
				runs, statuses, reads := tt.runs, tt.statuses, 0
				client := headChecksAPI(t, &runs, &statuses, &reads)
				if source == "stored" {
					storeDeliveries(t, client, r.Name, runs, statuses)
				}
				s.GH = runSnapshotGH{g, client}
				if tt.statesOnly {
					s.GH = snapshotAPIGH{g, client}
				}
				judge := func(state, reason string) {
					t.Helper()
					v := gateAt(t, s, g, shaB)
					if v.State != state || reasons(v) != reason {
						t.Fatalf("at %s: state=%s reasons=%q, want %s %q", now.Sub(skipNow), v.State, reasons(v), state, reason)
					}
					if got := slices.Contains(v.Review.ChecksSkipped, "test"); got != tt.skipped {
						t.Fatalf("checks_skipped=%v, want listed=%v", v.Review.ChecksSkipped, tt.skipped)
					}
				}
				judge(tt.state, tt.reason)
				// Nothing expired yet, so a stored head was never read from the API.
				if want := source == "api"; (reads > 0) != want {
					t.Fatalf("%s evidence made %d check-run requests", source, reads)
				}
				now = skipNow.Add(cancelledCheckWait)
				judge(tt.after, tt.laterReason)
			})
		}
	}
}

// The wait of a skip counts from the later of the run's completion and the
// first time the gate judged it: a skip left over from a draft is not blocked
// at first sight, a run that appears in between starts the wait again, one
// notice reaches the author once it is over, and a green run clears the hold.
func TestNotifySkippedRequiredCheckWaitsThenBlocks(t *testing.T) {
	s, g, n, r := workerNotifySetup(t)
	// The head stays quiet for over an hour here; that is not this test's notice.
	s.Config.Daemon.PR.Notify.IdleAfter = "24h"
	now := skipNow
	s.Now = func() time.Time { return now }
	g.required = []string{"test"}
	left := ran(1, "skipped", skipNow.Add(-3*time.Hour))
	runs := []ciRun{left}
	s.GH = runSnapshotGH{g, headChecksAPI(t, &runs, nil, nil)}
	step := func(at time.Duration, state, reason string, notices int) {
		t.Helper()
		now = skipNow.Add(at)
		if e := s.NotifyPR(context.Background(), r, 7, Options{}); e != nil {
			t.Fatal(e)
		}
		if v := gateAt(t, s, g, shaB); v.State != state || reasons(v) != reason {
			t.Fatalf("at %s: state=%s reasons=%q, want %s %q", at, v.State, reasons(v), state, reason)
		}
		if n.count != notices {
			t.Fatalf("at %s: %d notices, want %d: %+v", at, n.count, notices, n.events)
		}
	}
	step(0, "pending", "check_skipped:test", 0)
	step(cancelledCheckWait-time.Second, "pending", "check_skipped:test", 0)
	runs = []ciRun{left, {id: 2, name: "shard", status: "in_progress"}}
	step(cancelledCheckWait-time.Second, "pending", "", 0)
	runs = []ciRun{left}
	again := cancelledCheckWait + time.Minute
	step(again, "pending", "check_skipped:test", 0)
	step(again+cancelledCheckWait-time.Second, "pending", "check_skipped:test", 0)
	step(again+cancelledCheckWait, "blocked", "check_skipped:test", 1)
	step(again+cancelledCheckWait+time.Minute, "blocked", "check_skipped:test", 1)
	ev := n.events[0]
	for _, want := range []string{"BLOCKED example/project#7",
		"check_skipped:test (push a commit or reopen the PR) | a push or a reopen starts a new run, rerunning a run whose event said draft skips again"} {
		if !strings.Contains(ev.Text, want) {
			t.Fatalf("notice lacks %q: %s", want, ev.Text)
		}
	}
	if ev.Lane != "worker-lane" {
		t.Fatalf("notice went to %q, not the author's lane: %+v", ev.Lane, ev)
	}

	runs = []ciRun{left, ran(3, "success", skipNow.Add(2*time.Hour))}
	now = skipNow.Add(2 * time.Hour)
	if v := gateAt(t, s, g, shaB); v.State != "ready" || len(v.Reasons) != 0 {
		t.Fatalf("after the green run: %+v", v)
	}
	g.enabled = true
	if e := s.Land(context.Background(), r, 7, Options{}); e != nil {
		t.Fatal(e)
	}
	if g.mergeCount != 1 {
		t.Fatalf("merges=%d after the green run", g.mergeCount)
	}
}

// A run that completes after the gate first judged the name skipped starts the
// wait from its completion, the later of the two.
func TestGateSkippedWaitCountsFromALaterCompletion(t *testing.T) {
	s, g, _, _ := notifySetup(t)
	now := skipNow
	s.Now = func() time.Time { return now }
	g.required = []string{"test"}
	runs := []ciRun{ran(1, "skipped", skipNow.Add(-time.Hour))}
	s.GH = runSnapshotGH{g, headChecksAPI(t, &runs, nil, nil)}
	gateAt(t, s, g, shaB)
	runs = []ciRun{ran(2, "skipped", skipNow.Add(10*time.Minute))}
	for _, tt := range []struct {
		at    time.Duration
		state string
	}{{cancelledCheckWait, "pending"}, {10*time.Minute + cancelledCheckWait - time.Second, "pending"}, {10*time.Minute + cancelledCheckWait, "blocked"}} {
		now = skipNow.Add(tt.at)
		if v := gateAt(t, s, g, shaB); v.State != tt.state || reasons(v) != "check_skipped:test" {
			t.Fatalf("at %s: %+v", tt.at, v)
		}
	}
}

// A polled or stored read can predate the run that replaced the skip: an
// expired skip is confirmed by a fresh read before the gate blocks. Here the
// stored copy still says skipped while GitHub already says otherwise.
func TestGateExpiredSkippedConfirmedByFreshRead(t *testing.T) {
	for _, tt := range []struct {
		name, state, reason string
		fresh               []ciRun
	}{
		{"the fresh read says green", "ready", "", []ciRun{ran(1, "skipped", skipNow.Add(-3*time.Hour)), ran(2, "success", skipNow)}},
		{"the fresh read says skipped", "blocked", "check_skipped:test", []ciRun{ran(1, "skipped", skipNow.Add(-3*time.Hour))}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s, g, _, r := notifySetup(t)
			now := skipNow
			s.Now = func() time.Time { return now }
			g.required = []string{"test"}
			runs, reads := tt.fresh, 0
			client := headChecksAPI(t, &runs, nil, &reads)
			storeDeliveries(t, client, r.Name, []ciRun{ran(1, "skipped", skipNow.Add(-3*time.Hour))}, nil)
			s.GH = runSnapshotGH{g, client}
			if v := gateAt(t, s, g, shaB); v.State != "pending" || reads != 0 {
				t.Fatalf("first sight: reads=%d verdict=%+v", reads, v)
			}
			now = skipNow.Add(cancelledCheckWait)
			if v := gateAt(t, s, g, shaB); v.State != tt.state || reasons(v) != tt.reason || reads != 1 {
				t.Fatalf("reads=%d verdict=%+v", reads, v)
			}
		})
	}
}

// A dependency bot's patch PR goes through the same merge gate as any other:
// a required check only skipped holds it.
func TestBotPatchPRSkippedRequiredCheckDoesNotLand(t *testing.T) {
	for _, tt := range []struct {
		check  github.CI
		merges int
	}{{github.Skipped, 0}, {github.Green, 1}} {
		t.Run(string(tt.check), func(t *testing.T) {
			s, g, _, r := notifySetup(t)
			s.Now = func() time.Time { return skipNow }
			g.enabled = true
			g.pull.User = github.PullUser{Login: "renovate[bot]", Type: "Bot"}
			g.pull.Title = "chore(deps): update module to v1.2.3"
			g.required = []string{"test"}
			g.checkNames = map[string]map[string]github.CI{shaA: {"test": tt.check}}
			var out bytes.Buffer
			s.Out = &out
			if e := s.Land(context.Background(), r, 7, Options{}); e != nil {
				t.Fatal(e)
			}
			if g.mergeCount != tt.merges || strings.Contains(out.String(), "check_skipped:test") != (tt.merges == 0) {
				t.Fatalf("merges=%d output=%s", g.mergeCount, out.String())
			}
		})
	}
}

// The in-memory clock holds only what still applies: a name judged otherwise
// is dropped with its head, a restart starts over, and a head nothing judges
// any more goes after skipSeenKeep.
func TestSkippedCheckClockForgets(t *testing.T) {
	now := skipNow
	s := &Service{Now: func() time.Time { return now }}
	required := []string{"vet", "test"}
	both := map[string]github.CI{"vet": github.Skipped, "test": github.Skipped}
	see := func(sha string, states map[string]github.CI, skipped map[string]github.SkippedRun) map[string]time.Time {
		return s.skipSince("example/project", sha, required, states, skipped, now)
	}
	if got := see(shaA, both, nil); !got["vet"].Equal(skipNow) || !got["test"].Equal(skipNow) {
		t.Fatalf("first sight: %v", got)
	}
	now = skipNow.Add(time.Minute)
	// vet turns out neutral: it holds nothing, so it has no clock.
	got := see(shaA, both, map[string]github.SkippedRun{"vet": {Neutral: true}})
	if _, ok := got["vet"]; ok || !got["test"].Equal(skipNow) {
		t.Fatalf("neutral vet: %v", got)
	}
	now = skipNow.Add(2 * time.Minute)
	if got := see(shaA, both, nil); !got["vet"].Equal(now) || !got["test"].Equal(skipNow) {
		t.Fatalf("vet judged skipped again: %v", got)
	}
	see(shaA, map[string]github.CI{"vet": github.Green, "test": github.Pending}, nil)
	if len(s.skipSeen) != 0 {
		t.Fatalf("a head with no held skip is kept: %+v", s.skipSeen)
	}

	see(shaA, both, nil)
	now = now.Add(skipSeenKeep - time.Second)
	see(shaB, both, nil)
	if len(s.skipSeen) != 2 {
		t.Fatalf("entries=%d, want both heads", len(s.skipSeen))
	}
	now = now.Add(time.Second)
	see(shaC, both, nil)
	if _, ok := s.skipSeen[skipHead{"example/project", shaA}]; ok || len(s.skipSeen) != 2 {
		t.Fatalf("idle head kept: %+v", s.skipSeen)
	}
}
