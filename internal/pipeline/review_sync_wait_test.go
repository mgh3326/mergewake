package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/mgh3326/mergewake/internal/fsutil"
	"github.com/mgh3326/mergewake/internal/integrations"
)

// A record written before the wait flags were dropped still names --wait and
// --wait-timeout. Its replay sends the same request without them, and every
// other argument is the recorded one.
func TestReviewerSyncLegacyWaitRecordReplaysWithoutWaitFlags(t *testing.T) {
	s, g, r, runner, c := interruptedReviewer(t)
	rj := readReviewerJob(t, s, r, 1)
	legacy := slices.Clone(rj.Args)
	i := slices.Index(legacy, "--expires")
	if i < 0 {
		t.Fatalf("recorded spawn %v names no --expires", legacy)
	}
	rj.Args = slices.Insert(legacy, i, "--wait", "--wait-timeout", "120")
	if err := fsutil.WriteJSON(s.reviewerJobPath(r.Name, 7, 1), rj); err != nil {
		t.Fatalf("save the legacy record: %v", err)
	}
	c.t = c.t.Add(2 * time.Second)
	runner.afterRun = func() {
		runner.sink.missing = &integrations.JobRecord{State: "completed", Family: "openai", Result: []byte(`{"findings":[]}`)}
	}
	if err := s.Review(context.Background(), r, 7, "", Options{}); err != nil {
		t.Fatal(err)
	}
	if len(runner.spawns) != 2 || g.postCount != 1 {
		t.Fatalf("spawns=%d posts=%d", len(runner.spawns), g.postCount)
	}
	first, replay := runner.spawns[0], runner.spawns[1]
	if slices.Contains(replay, "--wait") || slices.Contains(replay, "--wait-timeout") {
		t.Fatalf("the replay still names a wait: %v", replay)
	}
	if !slices.Equal(first, replay) {
		t.Fatalf("the replay changed the recorded spawn:\n%v\n%v", first, replay)
	}
}

// A synchronous pass whose reviewer still runs when its wait budget ends keeps
// the reviewer's record and returns errPassPending. The next run resumes that
// reviewer under its label and spawns no other.
func TestReviewerSyncPendingKeepsRecordAndResumes(t *testing.T) {
	runner := &panewireRunner{family: "openai", exits: []int{runningReviewer}}
	s, g, r := panewireSetup(t, runner)
	c := &clock{t: time.Date(2026, 11, 5, 8, 0, 0, 0, time.UTC)}
	s.Now = c.now
	runner.sink.missing = &integrations.JobRecord{State: "claimed"}
	pass := func() error {
		diff, _ := g.Diff(context.Background(), r.Name, 7)
		x := &panewireExecutor{s: s, repo: r, pr: g.pull, diff: diff, authorFamily: "anthropic"}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
		defer cancel()
		_, e := x.runPass(ctx, &passPlan{pass: 1, lens: "default"}, func() (string, bool, error) { return "lease", true, nil })
		return e
	}
	if e := pass(); !errors.Is(e, errPassPending) {
		t.Fatalf("first run: %v, want the reviewer left pending", e)
	}
	first := readReviewerJob(t, s, r, 1)
	if len(runner.spawns) != 1 || first.Label != arg(runner.spawns[0], "-l") {
		t.Fatalf("record %+v for spawns %v", first, runner.spawns)
	}
	// Still inside the review budget (review.timeout is 5s here), so the next run
	// resumes the reviewer rather than replacing it as lost.
	c.t = c.t.Add(2 * time.Second)
	if e := pass(); !errors.Is(e, errPassPending) {
		t.Fatalf("second run: %v, want the reviewer left pending", e)
	}
	for _, sp := range runner.spawns {
		if arg(sp, "-l") != first.Label {
			t.Fatalf("a second reviewer was spawned: %v", runner.spawns)
		}
	}
	if got := readReviewerJob(t, s, r, 1); got.Label != first.Label {
		t.Fatalf("record label %q, want %q", got.Label, first.Label)
	}
	if g.postCount != 0 {
		t.Fatalf("posts=%d", g.postCount)
	}
}

// A synchronous pass whose request status answers a terminal exit fails the
// pass as any other spawn exit does, after one status read.
func TestReviewerSyncStatusTerminalFailsPass(t *testing.T) {
	runner := &panewireRunner{family: "openai", exits: []int{runningReviewer}}
	s, g, r := panewireSetup(t, runner)
	status := &spawnStatusReads{next: runner, exits: map[string]int{fakeRequestID: panewireRequestEnded}}
	s.Runner = status
	e := s.Review(context.Background(), r, 7, "", Options{})
	assertPanewirePassFailed(t, s, g, r, runner, e, "panewire spawn exit 84")
	if !slices.Equal(status.reads, []string{fakeRequestID}) {
		t.Fatalf("status reads %v, want one read of the request", status.reads)
	}
}

// statusInFlight answers the first spawn status read as panewire does for a
// request still in flight (exit 85), and lands the request on every later read.
type statusInFlight struct {
	next  integrations.Runner
	reads int
}

func (x *statusInFlight) Run(ctx context.Context, command string, args []string, input, dir string) ([]byte, error) {
	if command == "panewire" && len(args) > 1 && args[0] == "spawn" && args[1] == "status" {
		x.reads++
		if x.reads == 1 {
			return nil, panewireExit(panewireInFlight)
		}
		return nil, nil
	}
	return x.next.Run(ctx, command, args, input, dir)
}

// An in-flight request (exit 85) is read again, as a parked one is: the first
// read right after the spawn is no failed spawn, and the pass collects the
// reviewer once it lands and finishes.
func TestReviewerSyncInFlightStatusIsReadAgain(t *testing.T) {
	runner := &panewireRunner{family: "openai", exits: []int{runningReviewer}}
	s, g, r := panewireSetup(t, runner)
	runner.sink.missing = &integrations.JobRecord{State: "completed", Family: "openai", Result: json.RawMessage(`{"findings":[{"path":"tool","line":1,"body":"A concrete bug","severity":"high"}]}`)}
	status := &statusInFlight{next: runner}
	s.Runner = status
	if e := s.Review(context.Background(), r, 7, "", Options{}); e != nil {
		t.Fatal(e)
	}
	if status.reads < 2 || len(runner.spawns) != 1 || g.postCount != 1 {
		t.Fatalf("status reads=%d spawns=%d posts=%d", status.reads, len(runner.spawns), g.postCount)
	}
}

// A synchronous pass whose reviewer is still running keeps the placement the
// reviewer's record names in its record's spawn receipt, as an asynchronous one
// does: a resumed run that cannot read hk still finds the reviewer's host.
func TestReviewerSyncPendingRecordKeepsPlacementReceipt(t *testing.T) {
	runner := &panewireRunner{family: "openai", exits: []int{runningReviewer}}
	s, _, r := panewireSetup(t, runner)
	runner.sink.missing = &integrations.JobRecord{State: "claimed", Host: "example-host", PaneID: "p1"}
	if e := s.Review(context.Background(), r, 7, "", Options{}); e != nil {
		t.Fatal(e)
	}
	rj := readReviewerJob(t, s, r, 1)
	placement, ok := spawnPlacement(rj.Spawned)
	if !ok || placement.Host != "example-host" || placement.PaneID != "p1" {
		t.Fatalf("spawn receipt %q names no placement", rj.Spawned)
	}
}

// A synchronous spawn's receipt names no model, so the pass takes the seat it
// ran as from the reviewer's hk job record: the receipt the pass posts names
// that seat, not a bare executor.
func TestReviewerSyncSeatComesFromRecord(t *testing.T) {
	runner := &panewireRunner{family: "openai", exits: []int{runningReviewer}}
	s, g, r := panewireSetup(t, runner)
	runner.sink.missing = &integrations.JobRecord{State: "completed", Family: "openai", Profile: "claude", Result: json.RawMessage(`{"findings":[]}`)}
	if e := s.Review(context.Background(), r, 7, "", Options{}); e != nil {
		t.Fatal(e)
	}
	if pass := g.passes[shaA]; len(pass) != 1 || pass[0].Reviewer != "panewire:claude" {
		t.Fatalf("passes %+v, want the reviewer seat from its record", pass)
	}
}
