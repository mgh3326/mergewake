package pipeline

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mgh3326/mergewake/internal/config"
	"github.com/mgh3326/mergewake/internal/fsutil"
	"github.com/mgh3326/mergewake/internal/integrations"
)

// interruptedReviewer runs a first review whose synchronous wait ends while the
// reviewer still runs, so the reviewer job stays claimed, and expires the pass
// lease so the next run may take the pass again.
func interruptedReviewer(t *testing.T) (*Service, *fakeGH, config.Repo, *panewireRunner, *clock) {
	t.Helper()
	runner := &panewireRunner{family: "openai", exits: []int{runningReviewer}}
	s, g, r := panewireSetup(t, runner)
	s.Config.Notifier.Lane = "desk"
	c := &clock{t: time.Date(2026, 11, 5, 8, 0, 0, 0, time.UTC)}
	s.Now = c.now
	runner.sink.missing = &integrations.JobRecord{State: "claimed"}
	err := s.Review(context.Background(), r, 7, "", Options{})
	if err != nil {
		t.Fatalf("first run: %v", err)
	}
	if len(runner.spawns) != 1 || runner.headless != 0 || g.postCount != 0 {
		t.Fatalf("first run spawns=%d headless=%d posts=%d", len(runner.spawns), runner.headless, g.postCount)
	}
	rj := readReviewerJob(t, s, r, 1)
	if rj.Label != arg(runner.spawns[0], "-l") || !slices.Equal(panewireSpawnArgs(rj.Args), runner.spawns[0]) || rj.Head != shaA || rj.Checkout != arg(runner.spawns[0], "-c") {
		t.Fatalf("record %+v for spawn %v", rj, runner.spawns[0])
	}
	g.leaseTimes[claimRef(7, shaA, 1)] = time.Now().Add(-time.Hour)
	return s, g, r, runner, c
}

func readReviewerJob(t *testing.T, s *Service, r config.Repo, pass int) reviewerJob {
	t.Helper()
	var rj reviewerJob
	ok, err := fsutil.ReadJSON(s.reviewerJobPath(r.Name, 7, pass), &rj)
	if err != nil || !ok {
		t.Fatalf("reviewer job record pass %d: ok=%v err=%v", pass, ok, err)
	}
	return rj
}

// pastFinishGrace records an earlier sighting and advances the fake clock
// so replacement tests exercise the loss path after its grace has elapsed.
func pastFinishGrace(t *testing.T, s *Service, r config.Repo, c *clock) {
	t.Helper()
	job := readReviewerJob(t, s, r, 1)
	seen := c.t
	job.FinishedSeenAt = &seen
	if err := fsutil.WriteJSON(s.reviewerJobPath(r.Name, 7, 1), job); err != nil {
		t.Fatal(err)
	}
	c.t = c.t.Add(finishGrace)
}

func reviewerJobGone(t *testing.T, s *Service, r config.Repo, pass int) {
	t.Helper()
	if _, err := os.Stat(s.reviewerJobPath(r.Name, 7, pass)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("reviewer job record pass %d still present: %v", pass, err)
	}
}

func auditRows(t *testing.T, s *Service, r config.Repo, command string) []map[string]any {
	t.Helper()
	path := filepath.Join(s.state(r.Name), "decisions.jsonl")
	if _, err := os.Stat(path); errors.Is(err, os.ErrNotExist) {
		return nil
	}
	_, rows := readLines(t, path)
	var out []map[string]any
	for _, row := range rows {
		if row["command"] == command {
			out = append(out, row["value"].(map[string]any))
		}
	}
	return out
}

// (a) A wait cut short leaves the job claimed: the next run replays the
// recorded spawn once, with the same label and arguments, and posts the
// result once the job completes.
func TestReviewerJobResumeReplaysSpawn(t *testing.T) {
	s, g, r, runner, c := interruptedReviewer(t)
	// A later run: a fresh label would carry a later second. Still inside
	// the stale bound (twice the 5s review.timeout).
	c.t = c.t.Add(2 * time.Second)
	runner.afterRun = func() {
		runner.sink.missing = &integrations.JobRecord{State: "completed", Family: "openai", Result: json.RawMessage(`{"findings":[]}`)}
	}
	if err := s.Review(context.Background(), r, 7, "", Options{}); err != nil {
		t.Fatal(err)
	}
	if len(runner.spawns) != 2 || runner.headless != 0 || g.postCount != 1 || !g.refs[doneRef(7, shaA)] {
		t.Fatalf("spawns=%d headless=%d posts=%d", len(runner.spawns), runner.headless, g.postCount)
	}
	first, replay := runner.spawns[0], runner.spawns[1]
	if arg(replay, "--author-family") != "anthropic" || slices.Contains(replay, "--builder-family") {
		t.Fatalf("replayed spawn did not use the current family flag: %v", replay)
	}
	if slices.Contains(first, "--wait") || slices.Contains(first, "--wait-timeout") || slices.Contains(replay, "--wait") || slices.Contains(replay, "--wait-timeout") {
		t.Fatalf("a spawn carried a wait flag: first %v, replay %v", first, replay)
	}
	if !slices.Equal(first, replay) || arg(replay, "-l") != arg(first, "-l") {
		t.Fatalf("replay changed the spawn:\n%v\n%v", first, replay)
	}
	if got := g.passes[shaA]; len(got) != 1 || got[0].Executor != "panewire" || got[0].Family != "openai" {
		t.Fatalf("%+v", got)
	}
	reviewerJobGone(t, s, r, 1)
}

func TestReviewerJobResumeBoundsBuilderFamily(t *testing.T) {
	for _, tc := range []struct {
		name, saved, want string
	}{
		{name: "newly accepted", saved: "cognition", want: "cognition"},
		{name: "accepted", saved: "google", want: "google"},
		{name: "still unaccepted", saved: "moonshot", want: "other"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, _, r, runner, c := interruptedReviewer(t)
			job := readReviewerJob(t, s, r, 1)
			job.Args[slices.Index(job.Args, "--builder-family")+1] = tc.saved
			if err := fsutil.WriteJSON(s.reviewerJobPath(r.Name, 7, 1), job); err != nil {
				t.Fatal(err)
			}
			c.t = c.t.Add(2 * time.Second)
			runner.afterRun = func() {
				runner.sink.missing = &integrations.JobRecord{State: "completed", Family: "openai", Result: json.RawMessage(`{"findings":[]}`)}
			}
			if err := s.Review(context.Background(), r, 7, "", Options{}); err != nil {
				t.Fatal(err)
			}
			if len(runner.spawns) != 2 {
				t.Fatalf("spawns=%d, want resumed launch", len(runner.spawns))
			}
			first, replay := runner.spawns[0], runner.spawns[1]
			if got := arg(replay, "--author-family"); got != tc.want {
				t.Fatalf("replayed --author-family=%q, want %q; args=%v", got, tc.want, replay)
			}
			want := slices.Clone(first)
			want[slices.Index(want, "--author-family")+1] = tc.want
			if !slices.Equal(want, replay) || arg(first, "-l") != arg(replay, "-l") {
				t.Fatalf("replay changed saved arguments beyond family and wait timeout:\nwant %v\ngot  %v", want, replay)
			}
		})
	}
}

// (b) A recorded job that completed with a result is read and posted without
// any spawn.
func TestReviewerJobCompletedPostsWithoutSpawn(t *testing.T) {
	s, g, r, runner, c := interruptedReviewer(t)
	c.t = c.t.Add(2 * time.Second)
	runner.sink.missing = &integrations.JobRecord{State: "completed", Family: "openai", Result: json.RawMessage(`{"findings":[{"path":"tool","line":1,"body":"A concrete bug","severity":"high"}]}`)}
	if err := s.Review(context.Background(), r, 7, "", Options{}); err != nil {
		t.Fatal(err)
	}
	if len(runner.spawns) != 1 || runner.headless != 0 || g.postCount != 1 || !g.refs[doneRef(7, shaA)] {
		t.Fatalf("spawns=%d headless=%d posts=%d", len(runner.spawns), runner.headless, g.postCount)
	}
	if got := g.passes[shaA]; len(got) != 1 || got[0].Executor != "panewire" || got[0].Family != "openai" {
		t.Fatalf("%+v", got)
	}
	reviewerJobGone(t, s, r, 1)
}

// (c) A recorded job that escalated is held as today, with no spawn, and its
// record is removed.
func TestReviewerJobEscalatedHoldsAndDrops(t *testing.T) {
	s, g, r, runner, _ := interruptedReviewer(t)
	runner.sink.missing = &integrations.JobRecord{State: "escalated"}
	label := arg(runner.spawns[0], "-l")
	// Today's hold for an escalated record: the pass skips with the record's
	// state, the same skip reason a fresh spawn's escalated record gives, and
	// under the panewire executor a skip fails the pass with nothing headless.
	err := s.Review(context.Background(), r, 7, "", Options{})
	if !errors.Is(err, ErrReviewUnavailable) || !strings.Contains(err.Error(), "reviewer job record escalated") {
		t.Fatalf("err=%v", err)
	}
	if len(runner.spawns) != 1 || runner.headless != 0 || g.postCount != 0 || len(g.passes[shaA]) != 0 {
		t.Fatalf("spawns=%d headless=%d posts=%d passes=%+v", len(runner.spawns), runner.headless, g.postCount, g.passes[shaA])
	}
	cleanups := auditRows(t, s, r, "reviewer-cleanup")
	if len(cleanups) == 0 || cleanups[len(cleanups)-1]["label"] != label || cleanups[len(cleanups)-1]["result"] == "closed" {
		t.Fatalf("pane not kept: %v", cleanups)
	}
	reviewerJobGone(t, s, r, 1)
}

// (d) A recorded job live past the bound is held: one reviewer-stale audit
// row and one desk notice across runs, and no new label or replay.
func TestReviewerJobStaleNotifiesOnce(t *testing.T) {
	s, g, r, runner, c := interruptedReviewer(t)
	s.Config.Review.Panewire.StaleAfter = "1s"
	c.t = c.t.Add(2 * time.Second)
	for i := 0; i < 2; i++ {
		err := s.Review(context.Background(), r, 7, "", Options{})
		if !errors.Is(err, ErrReviewUnavailable) || !strings.Contains(err.Error(), "still claimed") {
			t.Fatalf("run %d: %v", i, err)
		}
		g.leaseTimes[claimRef(7, shaA, 1)] = time.Now().Add(-time.Hour)
	}
	if len(runner.spawns) != 1 || runner.headless != 0 || g.postCount != 0 {
		t.Fatalf("spawns=%d headless=%d posts=%d", len(runner.spawns), runner.headless, g.postCount)
	}
	stale := auditRows(t, s, r, "reviewer-stale")
	if len(stale) != 1 || stale[0]["label"] != arg(runner.spawns[0], "-l") || stale[0]["state"] != "claimed" {
		t.Fatalf("stale audit=%v", stale)
	}
	n := s.Notifier.(*fakeNotifier)
	if n.count != 1 || n.events[0].Lane != "desk" || !strings.Contains(n.events[0].Text, arg(runner.spawns[0], "-l")) {
		t.Fatalf("events=%v", n.events)
	}
	readReviewerJob(t, s, r, 1)
	// The bound is configurable.
	s.Config.Review.Panewire.StaleAfter = "2h"
	runner.afterRun = func() {
		runner.sink.missing = &integrations.JobRecord{State: "completed", Result: json.RawMessage(`{"findings":[]}`)}
	}
	if err := s.Review(context.Background(), r, 7, "", Options{}); err != nil {
		t.Fatal(err)
	}
	if len(runner.spawns) != 2 || arg(runner.spawns[1], "-l") != arg(runner.spawns[0], "-l") || g.postCount != 1 {
		t.Fatalf("spawns=%v posts=%d", runner.spawns, g.postCount)
	}
}

// (e) A fresh spawn refused with the hub's active-job refusal (74) is an
// ordinary pre-start refusal: the pass fails, its record goes and no
// reviewer-held row is written, because a reviewer spawn takes no hub
// reservation and the exit answers something else.
func TestActiveJobRefusalFailsThePass(t *testing.T) {
	runner := &panewireRunner{family: "openai", exits: []int{panewireHeld}}
	s, g, r := panewireSetup(t, runner)
	err := s.Review(context.Background(), r, 7, "", Options{})
	if !errors.Is(err, ErrReviewUnavailable) || !strings.Contains(err.Error(), "panewire spawn exit 74") {
		t.Fatalf("err=%v", err)
	}
	if len(runner.spawns) != 1 || runner.headless != 0 || g.postCount != 0 || len(g.passes[shaA]) != 0 {
		t.Fatalf("spawns=%d headless=%d posts=%d", len(runner.spawns), runner.headless, g.postCount)
	}
	if rows := auditRows(t, s, r, "reviewer-held"); len(rows) != 0 {
		t.Fatalf("held audit=%v", rows)
	}
	reviewerJobGone(t, s, r, 1)
}

// (f) Records left by an older head are ignored and dropped; the new head
// spawns a fresh reviewer.
func TestReviewerJobOldHeadDropped(t *testing.T) {
	runner := &panewireRunner{family: "openai"}
	s, g, r := panewireSetup(t, runner)
	runner.sink.missing = &integrations.JobRecord{State: "completed", Result: json.RawMessage(`{"findings":[]}`)}
	old := reviewerJob{PR: 7, Head: shaB, Label: "mwr-7-" + shaB[:7] + "-p1-1", Checkout: "/nowhere", Args: []string{"spawn", "-l", "mwr-7-old"}, Recorded: time.Now()}
	for _, pass := range []int{1, 2} {
		old.Pass = pass
		if err := fsutil.WriteJSON(s.reviewerJobPath(r.Name, 7, pass), old); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Review(context.Background(), r, 7, "", Options{}); err != nil {
		t.Fatal(err)
	}
	if len(runner.spawns) != 1 || runner.headless != 0 || g.postCount != 1 {
		t.Fatalf("spawns=%d headless=%d posts=%d", len(runner.spawns), runner.headless, g.postCount)
	}
	if l := arg(runner.spawns[0], "-l"); !strings.HasPrefix(l, "mwr-7-"+shaA[:7]+"p1t") {
		t.Fatalf("label %s", l)
	}
	// Pass 2 never runs on this single-pass head, so only the old-head drop
	// removes its record.
	reviewerJobGone(t, s, r, 1)
	reviewerJobGone(t, s, r, 2)
}

func TestReviewerJobActiveLeaseCompleted(t *testing.T) {
	s, g, r, runner, _ := interruptedReviewer(t)
	g.leaseTimes[claimRef(7, shaA, 1)] = time.Now()
	claims := g.claimCount
	runner.sink.missing = &integrations.JobRecord{State: "completed", Family: "openai", Result: json.RawMessage(`{"findings":[]}`)}
	if err := s.Review(context.Background(), r, 7, "", Options{}); err != nil {
		t.Fatal(err)
	}
	if g.postCount != 1 || len(runner.spawns) != 1 || g.claimCount != claims+1 {
		t.Fatalf("posts=%d spawns=%d", g.postCount, len(runner.spawns))
	}
	reviewerJobGone(t, s, r, 1)
}

func TestReviewerJobActiveLeaseLive(t *testing.T) {
	s, g, r, runner, _ := interruptedReviewer(t)
	g.leaseTimes[claimRef(7, shaA, 1)] = time.Now()
	claims := g.claimCount
	runner.afterRun = func() {
		runner.sink.missing = &integrations.JobRecord{State: "completed", Family: "openai", Result: json.RawMessage(`{"findings":[]}`)}
	}
	if err := s.Review(context.Background(), r, 7, "", Options{}); err != nil {
		t.Fatal(err)
	}
	if len(runner.spawns) != 2 || !slices.Equal(runner.spawns[0], runner.spawns[1]) || g.claimCount != claims+1 || g.postCount != 1 {
		t.Fatalf("spawns=%v claims=%d posts=%d", runner.spawns, g.claimCount, g.postCount)
	}
}

func TestReviewerJobActiveLeaseNoRecord(t *testing.T) {
	s, g, r, runner, _ := interruptedReviewer(t)
	g.leaseTimes[claimRef(7, shaA, 1)] = time.Now()
	if err := s.dropReviewerJob(r.Name, 7, 1); err != nil {
		t.Fatal(err)
	}
	var output bytes.Buffer
	s.Out = &output
	if err := s.Review(context.Background(), r, 7, "", Options{}); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(output.String(), `"action":"review-pending"`) {
		t.Fatalf("output: %s", output.String())
	}
	if len(runner.spawns) != 1 || g.postCount != 0 {
		t.Fatalf("spawns=%d posts=%d", len(runner.spawns), g.postCount)
	}
}

func TestReviewerJobActiveLeaseOldHead(t *testing.T) {
	s, g, r, runner, _ := interruptedReviewer(t)
	runner.sink.missing = &integrations.JobRecord{State: "claimed", OwnerLane: "owner"}
	g.leaseTimes[claimRef(7, shaA, 1)] = time.Now()
	job := readReviewerJob(t, s, r, 1)
	job.Head = shaB
	if err := fsutil.WriteJSON(s.reviewerJobPath(r.Name, 7, 1), job); err != nil {
		t.Fatal(err)
	}
	var output bytes.Buffer
	s.Out = &output
	if err := s.Review(context.Background(), r, 7, "", Options{}); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(output.String(), `"action":"review-pending"`) {
		t.Fatalf("output: %s", output.String())
	}
	if len(runner.spawns) != 1 || g.postCount != 0 {
		t.Fatalf("spawns=%d posts=%d", len(runner.spawns), g.postCount)
	}
	// The preflight only reads: the older head's record and job are left for
	// the pass that runs.
	if len(runner.closes) != 0 || len(auditRows(t, s, r, "reviewer-head-moved")) != 0 {
		t.Fatalf("closes=%v", runner.closes)
	}
	if rj := readReviewerJob(t, s, r, 1); rj.Head != shaB {
		t.Fatalf("record %+v", rj)
	}
}

func TestReviewerJobExpiredLeaseClaimsAndResumes(t *testing.T) {
	s, g, r, runner, _ := interruptedReviewer(t)
	claims := g.claimCount
	runner.sink.missing = &integrations.JobRecord{State: "completed", Family: "openai", Result: json.RawMessage(`{"findings":[]}`)}
	if err := s.Review(context.Background(), r, 7, "", Options{}); err != nil {
		t.Fatal(err)
	}
	if g.claimCount != claims+2 || g.postCount != 1 || len(runner.spawns) != 1 {
		t.Fatalf("claims=%d posts=%d spawns=%d", g.claimCount, g.postCount, len(runner.spawns))
	}
	reviewerJobGone(t, s, r, 1)
}

func TestReviewerJobConcurrentResumePostsOnce(t *testing.T) {
	s, g, r, runner, _ := interruptedReviewer(t)
	g.leaseTimes[claimRef(7, shaA, 1)] = time.Now()
	runner.sink.missing = &integrations.JobRecord{State: "completed", Family: "openai", Result: json.RawMessage(`{"findings":[]}`)}
	start := make(chan struct{})
	errs := make(chan error, 2)
	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); <-start; errs <- s.Review(context.Background(), r, 7, "", Options{}) }()
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Error(err)
		}
	}
	if g.postCount != 1 || len(runner.spawns) != 1 {
		t.Fatalf("posts=%d spawns=%d", g.postCount, len(runner.spawns))
	}
	reviewerJobGone(t, s, r, 1)
}

func TestReviewerJobActiveLeaseDifferentCommit(t *testing.T) {
	for _, lease := range []string{"other-lease", ""} {
		t.Run(lease, func(t *testing.T) {
			s, g, r, runner, _ := interruptedReviewer(t)
			g.leaseTimes[claimRef(7, shaA, 1)] = time.Now()
			job := readReviewerJob(t, s, r, 1)
			job.LeaseSHA = lease
			if err := fsutil.WriteJSON(s.reviewerJobPath(r.Name, 7, 1), job); err != nil {
				t.Fatal(err)
			}
			runner.sink.missing = &integrations.JobRecord{State: "completed", Family: "openai", Result: json.RawMessage(`{"findings":[]}`)}
			var output bytes.Buffer
			s.Out = &output
			if err := s.Review(context.Background(), r, 7, "", Options{}); err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(output.String(), `"action":"review-pending"`) || g.postCount != 0 || len(runner.spawns) != 1 {
				t.Fatalf("output=%s posts=%d spawns=%d", output.String(), g.postCount, len(runner.spawns))
			}
		})
	}
}

// A synchronous pass waits for its reviewer no longer than the pass wait
// budget, then keeps the record for the next run; no spawn names a wait.
func TestReviewerPassWaitIsBounded(t *testing.T) {
	runner := &panewireRunner{exits: []int{runningReviewer}}
	s, _, r := panewireSetup(t, runner)
	s.Config.Review.Timeout = "25m"
	start := time.Now()
	_ = s.Review(context.Background(), r, 7, "", Options{})
	elapsed := time.Since(start)
	if len(runner.spawns) != 1 {
		t.Fatalf("spawns=%d", len(runner.spawns))
	}
	if slices.Contains(runner.spawns[0], "--wait") || slices.Contains(runner.spawns[0], "--wait-timeout") {
		t.Fatalf("spawn carried a wait flag: %v", runner.spawns[0])
	}
	if elapsed > reviewerPassWait+5*time.Second {
		t.Fatalf("the pass waited %v, past its %v budget", elapsed, reviewerPassWait)
	}
	readReviewerJob(t, s, r, 1)
}

func TestReviewerFinishedWithoutResultIsReplaced(t *testing.T) {
	s, g, r, runner, c := interruptedReviewer(t)
	old := readReviewerJob(t, s, r, 1)
	hub := newFakeReapHub()
	hub.agents["panes"] = []any{map[string]any{"pane_id": "p1", "cwd": "/repo/" + old.Label}}
	hub.agents["agents"] = []any{map[string]any{"pane_id": "p1", "name": old.Label, "agent_status": "done", "cwd": "/repo/" + old.Label}}
	server := hub.serve(t)
	token := filepath.Join(t.TempDir(), "hub.env")
	if err := os.WriteFile(token, []byte("HUB_MACHINE_ID=svc-mergewake\nHUB_TOKEN=svc-token\n"), 0600); err != nil {
		t.Fatal(err)
	}
	s.Config.Reap.Transport = config.ReapTransportPanewire
	s.Config.Reap.Hub = config.ReapHub{URL: server.URL, TokenFile: token}
	runner.sink.jobs[old.Label] = integrations.JobRecord{State: "claimed", Host: "node-a", PaneID: "p1", OwnerLane: "owner"}
	runner.sink.missing = &integrations.JobRecord{State: "completed", Family: "openai", Result: json.RawMessage(`{"findings":[]}`)}
	c.t = c.t.Add(time.Second)
	g.leaseTimes[claimRef(7, shaA, 1)] = time.Now()
	pastFinishGrace(t, s, r, c)
	if err := s.Review(context.Background(), r, 7, "", Options{}); err != nil {
		t.Fatal(err)
	}
	if len(runner.closes) != 1 || runner.closes[0][2] != old.Label || len(runner.spawns) != 2 || arg(runner.spawns[1], "-l") == old.Label || g.postCount != 1 {
		t.Fatalf("closes=%v spawns=%v posts=%d", runner.closes, runner.spawns, g.postCount)
	}
	if len(auditRows(t, s, r, "review-result-lost")) != 1 {
		t.Fatal("missing lost audit")
	}
}

func TestReviewerLiveLeaseRenewsAndExcludesOtherHost(t *testing.T) {
	s, g, r, runner, c := interruptedReviewer(t)
	ref := claimRef(7, shaA, 1)
	s.Config.Review.Timeout = "1h"
	runner.exits = []int{runningReviewer, runningReviewer}
	for i := 0; i < 2; i++ {
		c.t = c.t.Add(time.Minute)
		g.leaseTimes[ref] = time.Now().Add(-30 * time.Minute)
		before := g.leaseTimes[ref]
		if err := s.Review(context.Background(), r, 7, "", Options{}); err != nil {
			t.Fatal(err)
		}
		if !g.leaseTimes[ref].After(before) {
			t.Fatal("lease not renewed")
		}
	}
	if err := s.dropReviewerJob(r.Name, 7, 1); err != nil {
		t.Fatal(err)
	}
	var output bytes.Buffer
	s.Out = &output
	if err := s.Review(context.Background(), r, 7, "", Options{}); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(output.String(), `"action":"review-pending"`) || len(runner.spawns) != 3 {
		t.Fatalf("output=%s spawns=%d", output.String(), len(runner.spawns))
	}
}

func TestReviewerSecondLostResultDoesNotSpawnThird(t *testing.T) {
	s, g, r, runner, c := interruptedReviewer(t)
	old := readReviewerJob(t, s, r, 1)
	hub := newFakeReapHub()
	server := hub.serve(t)
	token := filepath.Join(t.TempDir(), "hub.env")
	if err := os.WriteFile(token, []byte("HUB_MACHINE_ID=svc-mergewake\nHUB_TOKEN=svc-token\n"), 0600); err != nil {
		t.Fatal(err)
	}
	s.Config.Reap.Transport = config.ReapTransportPanewire
	s.Config.Reap.Hub = config.ReapHub{URL: server.URL, TokenFile: token}
	done := func(job reviewerJob) {
		pane := map[string]any{"pane_id": "p1", "name": job.Label, "agent_status": "done", "cwd": "/repo/" + job.Label}
		hub.agents["panes"] = []any{pane}
		hub.agents["agents"] = []any{pane}
		runner.sink.jobs[job.Label] = integrations.JobRecord{State: "claimed", Host: "node-a", PaneID: "p1", OwnerLane: "owner"}
	}
	done(old)
	runner.exits = []int{runningReviewer}
	g.leaseTimes[claimRef(7, shaA, 1)] = time.Now()
	c.t = c.t.Add(time.Second)
	pastFinishGrace(t, s, r, c)
	if err := s.Review(context.Background(), r, 7, "", Options{}); err != nil {
		t.Fatal(err)
	}
	replacement := readReviewerJob(t, s, r, 1)
	done(replacement)
	pastFinishGrace(t, s, r, c)
	c.t = c.t.Add(time.Second)
	err := s.Review(context.Background(), r, 7, "", Options{})
	if !errors.Is(err, ErrReviewUnavailable) || len(runner.spawns) != 2 || len(runner.closes) != 2 {
		t.Fatalf("err=%v spawns=%d closes=%d", err, len(runner.spawns), len(runner.closes))
	}
}

func TestReviewerLeaseAcrossReplacementOutlivesOriginalTTL(t *testing.T) {
	s, g, r, runner, c := interruptedReviewer(t)
	// Keep lease renewal in scope after the fake clock advances through grace.
	s.Config.Review.Panewire.StaleAfter = "2m"
	start := c.t
	old := readReviewerJob(t, s, r, 1)
	hub := newFakeReapHub()
	pane := map[string]any{"pane_id": "p1", "name": old.Label, "agent_status": "done", "cwd": "/repo/" + old.Label}
	hub.agents["panes"] = []any{pane}
	hub.agents["agents"] = []any{pane}
	server := hub.serve(t)
	token := filepath.Join(t.TempDir(), "hub.env")
	if err := os.WriteFile(token, []byte("HUB_MACHINE_ID=svc-mergewake\nHUB_TOKEN=svc-token\n"), 0600); err != nil {
		t.Fatal(err)
	}
	s.Config.Reap.Transport = config.ReapTransportPanewire
	s.Config.Reap.Hub = config.ReapHub{URL: server.URL, TokenFile: token}
	runner.sink.jobs[old.Label] = integrations.JobRecord{State: "claimed", Host: "node-a", PaneID: "p1", OwnerLane: "owner"}
	runner.sink.missing = &integrations.JobRecord{State: "claimed"}
	runner.exits = []int{runningReviewer, runningReviewer}
	ref := claimRef(7, shaA, 1)
	c.t = c.t.Add(4 * time.Second)
	pastFinishGrace(t, s, r, c)
	g.leaseTimes[ref] = time.Now().Add(-4 * time.Second)
	if err := s.Review(context.Background(), r, 7, "", Options{}); err != nil {
		t.Fatal(err)
	}
	replacement := readReviewerJob(t, s, r, 1)
	if replacement.Label == old.Label || replacement.LeaseSHA != g.leaseIDs[ref] {
		t.Fatalf("replacement=%+v lease=%s", replacement, g.leaseIDs[ref])
	}
	c.t = c.t.Add(3 * time.Second)
	g.leaseTimes[ref] = time.Now().Add(-3 * time.Second)
	if err := s.Review(context.Background(), r, 7, "", Options{}); err != nil {
		t.Fatal(err)
	}
	current := readReviewerJob(t, s, r, 1)
	if c.t.Sub(start) <= 6*time.Second || current.LeaseSHA != g.leaseIDs[ref] || current.LeaseSHA == replacement.LeaseSHA {
		t.Fatalf("elapsed=%s record=%+v lease=%s", c.t.Sub(start), current, g.leaseIDs[ref])
	}
	other := *s
	other.Config.StateDir = t.TempDir()
	var output bytes.Buffer
	other.Out = &output
	if err := other.Review(context.Background(), r, 7, "", Options{}); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(output.String(), `"action":"review-pending"`) || len(runner.spawns) != 3 {
		t.Fatalf("output=%s spawns=%d", output.String(), len(runner.spawns))
	}
}

// movedHeadSetup records a reviewer job of an older head for both passes and
// answers the new head's own job with a finished review.
func movedHeadSetup(t *testing.T, runner *panewireRunner, old integrations.JobRecord) (*Service, *fakeGH, config.Repo, []string) {
	t.Helper()
	s, g, r := panewireSetup(t, runner)
	runner.sink.missing = &integrations.JobRecord{State: "completed", Result: json.RawMessage(`{"findings":[]}`)}
	var labels []string
	for _, pass := range []int{1, 2} {
		label := fmt.Sprintf("mwr-7-%s-p%d-1", shaB[:7], pass)
		labels = append(labels, label)
		runner.sink.jobs[label] = old
		rj := reviewerJob{PR: 7, Head: shaB, Pass: pass, Label: label, Checkout: "/nowhere", Args: []string{"spawn", "-l", label}, Recorded: time.Now()}
		if err := fsutil.WriteJSON(s.reviewerJobPath(r.Name, 7, pass), rj); err != nil {
			t.Fatal(err)
		}
	}
	return s, g, r, labels
}

// movedHeadClosed checks the closes, in order: each is the abandoned close of
// the named label by the job's owner lane.
func movedHeadClosed(t *testing.T, runner *panewireRunner, labels ...string) {
	t.Helper()
	if len(runner.closes) != len(labels) {
		t.Fatalf("closes=%v, want %v", runner.closes, labels)
	}
	for i, label := range labels {
		want := []string{"job", "close", label, "--lane", "owner", "--outcome", "abandoned", "--reason", "PR head moved"}
		if !slices.Equal(runner.closes[i], want) {
			t.Fatalf("close %v, want %v", runner.closes[i], want)
		}
	}
}

// (a) A live job of an older head is closed before its record is dropped, so
// the new head's reviewer is not refused for the held reservation.
func TestReviewerHeadMovedClosesLiveJob(t *testing.T) {
	runner := &panewireRunner{family: "openai"}
	s, g, r, labels := movedHeadSetup(t, runner, integrations.JobRecord{State: "claimed", OwnerLane: "owner"})
	if err := s.Review(context.Background(), r, 7, "", Options{}); err != nil {
		t.Fatal(err)
	}
	movedHeadClosed(t, runner, labels...)
	if len(runner.spawns) != 1 || g.postCount != 1 {
		t.Fatalf("spawns=%d posts=%d", len(runner.spawns), g.postCount)
	}
	if l := arg(runner.spawns[0], "-l"); !strings.HasPrefix(l, "mwr-7-"+shaA[:7]+"p1t") {
		t.Fatalf("label %s", l)
	}
	rows := auditRows(t, s, r, "reviewer-head-moved")
	if len(rows) != 2 || rows[0]["old_head"] != shaB || rows[0]["new_head"] != shaA || rows[0]["label"] != labels[0] || rows[1]["label"] != labels[1] {
		t.Fatalf("audit=%v", rows)
	}
	reviewerJobGone(t, s, r, 1)
	reviewerJobGone(t, s, r, 2)
}

// (b) A completed job of an older head holds no reservation: no close.
func TestReviewerHeadMovedCompletedJobNotClosed(t *testing.T) {
	runner := &panewireRunner{family: "openai"}
	s, g, r, _ := movedHeadSetup(t, runner, integrations.JobRecord{State: "completed", OwnerLane: "owner"})
	if err := s.Review(context.Background(), r, 7, "", Options{}); err != nil {
		t.Fatal(err)
	}
	if len(runner.closes) != 0 || len(runner.spawns) != 1 || g.postCount != 1 || len(auditRows(t, s, r, "reviewer-head-moved")) != 0 {
		t.Fatalf("closes=%v spawns=%d posts=%d", runner.closes, len(runner.spawns), g.postCount)
	}
	reviewerJobGone(t, s, r, 1)
	reviewerJobGone(t, s, r, 2)
}

// A job record hk does not have holds nothing either.
func TestReviewerHeadMovedMissingJobDropped(t *testing.T) {
	runner := &panewireRunner{family: "openai"}
	s, _, r, labels := movedHeadSetup(t, runner, integrations.JobRecord{})
	for _, label := range labels {
		delete(runner.sink.jobs, label)
	}
	runner.sink.missing = nil
	// Any id but the new head's label is unknown to hk; the new head's job
	// is answered once it is spawned.
	runner.afterRun = func() {
		runner.sink.missing = &integrations.JobRecord{State: "completed", Result: json.RawMessage(`{"findings":[]}`)}
	}
	if err := s.Review(context.Background(), r, 7, "", Options{}); err != nil {
		t.Fatal(err)
	}
	if len(runner.closes) != 0 || len(runner.spawns) != 1 {
		t.Fatalf("closes=%v spawns=%d", runner.closes, len(runner.spawns))
	}
	reviewerJobGone(t, s, r, 2)
}

// (c) A close that fails is audited, not fatal: the record is dropped and the
// new head's reviewer spawns in the same pass.
func TestReviewerHeadMovedCloseFailureIsSkipped(t *testing.T) {
	runner := &panewireRunner{family: "openai", closeErrs: []error{panewireExit(1)}}
	s, g, r, labels := movedHeadSetup(t, runner, integrations.JobRecord{State: "claimed", OwnerLane: "owner"})
	if err := s.Review(context.Background(), r, 7, "", Options{}); err != nil {
		t.Fatal(err)
	}
	if len(runner.spawns) != 1 || g.postCount != 1 {
		t.Fatalf("spawns=%d posts=%d", len(runner.spawns), g.postCount)
	}
	reviewerJobGone(t, s, r, 1)
	reviewerJobGone(t, s, r, 2)
	if rows := auditRows(t, s, r, "reviewer-close-skipped"); len(rows) != 1 || rows[0]["label"] != labels[0] || rows[0]["head"] != shaB || rows[0]["reason"] == "" {
		t.Fatalf("skipped audit=%v", rows)
	}
	if rows := auditRows(t, s, r, "reviewer-head-moved"); len(rows) != 1 || rows[0]["label"] != labels[1] {
		t.Fatalf("head-moved audit=%v", rows)
	}
}

// (e) A record for the current head is untouched: its job is replayed, not
// closed.
func TestReviewerCurrentHeadRecordNotClosed(t *testing.T) {
	s, _, r, runner, c := interruptedReviewer(t)
	runner.sink.missing = &integrations.JobRecord{State: "claimed", OwnerLane: "owner"}
	c.t = c.t.Add(2 * time.Second)
	runner.afterRun = func() {
		runner.sink.missing = &integrations.JobRecord{State: "completed", Family: "openai", Result: json.RawMessage(`{"findings":[]}`)}
	}
	if err := s.Review(context.Background(), r, 7, "", Options{}); err != nil {
		t.Fatal(err)
	}
	if len(runner.closes) != 0 || len(runner.spawns) != 2 || len(auditRows(t, s, r, "reviewer-head-moved")) != 0 {
		t.Fatalf("closes=%v spawns=%d", runner.closes, len(runner.spawns))
	}
}

// A dry run never acts on the older head's job: the record stays, so a later
// acting run closes the job.
func TestReviewerHeadMovedDryRunLeavesJobAndRecord(t *testing.T) {
	runner := &panewireRunner{family: "openai"}
	s, g, r, labels := movedHeadSetup(t, runner, integrations.JobRecord{State: "claimed", OwnerLane: "owner"})
	g.refs = map[string]bool{claimRef(7, shaA, 1): true}
	g.leaseTimes = map[string]time.Time{claimRef(7, shaA, 1): time.Now()}
	if err := s.Review(context.Background(), r, 7, "", Options{DryRun: true}); err != nil {
		t.Fatal(err)
	}
	if len(runner.closes) != 0 || len(runner.spawns) != 0 || len(auditRows(t, s, r, "reviewer-head-moved")) != 0 {
		t.Fatalf("closes=%v spawns=%d", runner.closes, len(runner.spawns))
	}
	for i, pass := range []int{1, 2} {
		if rj := readReviewerJob(t, s, r, pass); rj.Label != labels[i] {
			t.Fatalf("record %+v", rj)
		}
	}
}
