package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/handoffkeep/client"
	"github.com/mgh3326/mergewake/internal/github"
	"github.com/mgh3326/mergewake/internal/integrations"
	"github.com/mgh3326/mergewake/internal/reap"
)

// The rows of the leftovers decision table, each through a reap pass with the
// fake hub, GitHub and hk.

// nodeAnswer is one answer of the fake node's worktree.remove.
type nodeAnswer struct {
	outcome string
	extra   map[string]any
}

// savedLeftovers is the node's answer to a `leftovers` request it served.
func savedLeftovers() nodeAnswer {
	return nodeAnswer{"removed", map[string]any{
		"leftovers_document": "leftovers/job/sha256/list",
		"patch":              map[string]any{"sha256": "digest", "attachment": "att", "size": 12},
		"changed":            []string{"a.go", "notes.txt"},
		"changed_total":      2,
	}}
}

// leftoverNode answers the ordinary removal `dirty` and a `leftovers` request
// with a.
func leftoverNode(h *fakeReapHub, a nodeAnswer) {
	h.onRemove = func(args map[string]any) {
		h.removeOutcome, h.removeExtra = "dirty", map[string]any{"files": []string{"a.go"}, "files_total": 1}
		if args["leftovers"] != nil {
			h.removeOutcome, h.removeExtra = a.outcome, a.extra
		}
	}
}

// leftoverFixture is a merged PR's checkout that the node calls dirty, with
// reap.leftover_edits on.
func leftoverFixture(t *testing.T) (*Service, *fakeReapHub, *workerGH) {
	t.Helper()
	s, h, gh := expendableFixture(t, workerPR(40, true, "abc123"))
	s.Config.Reap.LeftoverEdits = true
	leftoverNode(h, savedLeftovers())
	return s, h, gh
}

// leftoverRequests are the worktree.remove requests that carried `leftovers`.
func leftoverRequests(h *fakeReapHub) []map[string]any {
	return slices.DeleteFunc(h.ops("worktree.remove"), func(a map[string]any) bool { return a["leftovers"] == nil })
}

// keptFor checks that the pass ended the checkout kept for reason after removes
// requests, none of them with `leftovers`.
func keptFor(t *testing.T, h *fakeReapHub, rows []map[string]any, reason any, removes int) {
	t.Helper()
	if len(leftoverRequests(h)) != 0 || len(h.ops("worktree.remove")) != removes {
		t.Fatalf("requests %v rows %v", h.ops("worktree.remove"), rows)
	}
	if len(rows) == 0 || rows[len(rows)-1]["reason"] != reason {
		t.Fatalf("rows %v, want reason %v", rows, reason)
	}
}

// Row 1: the step is off for the key, a pass that does not act, a PR that did
// not merge and a merged recovery revert of the PR.
func TestLeftoverAsTodayWhenOff(t *testing.T) {
	t.Run("key off", func(t *testing.T) {
		s, h, _ := leftoverFixture(t)
		s.Config.Reap.LeftoverEdits = false
		rows := reapOnce(t, s, testRepo)
		keptFor(t, h, rows, "dirty", 1)
		if len(rows) != 1 {
			t.Fatal(rows)
		}
	})
	t.Run("not acting", func(t *testing.T) {
		s, h, _ := leftoverFixture(t)
		s.Config.Reap.Act = false
		rows := reapOnce(t, s, testRepo)
		keptFor(t, h, rows, nil, 0)
		if len(rows) != 1 || rows[0]["result"] != "would-remove" {
			t.Fatal(rows)
		}
	})
	t.Run("PR not merged", func(t *testing.T) {
		s, h, gh := leftoverFixture(t)
		gh.closed[0] = workerPR(40, false, "")
		keptFor(t, h, reapOnce(t, s, testRepo), "dirty", 1)
	})
	t.Run("merged recovery revert", func(t *testing.T) {
		s, h, gh := leftoverFixture(t)
		gh.recovery = &github.Pull{Number: 99, State: "closed", Merged: true,
			MergedAt: rfc(time.Now().Add(-time.Minute)), MergeCommitSHA: "rev99"}
		greenHead(t, s, testRepo, "rev99")
		keptFor(t, h, reapOnce(t, s, testRepo), "dirty", 1)
	})
	t.Run("host not reached through the hub", func(t *testing.T) {
		outs := worktreeOuts("/repo")
		outs[key("git", "-C", "/repo.wt", "branch", "--show-current")] = "wk/x\n"
		r := &scriptRunner{outs: outs}
		s := svc(t, &workerGH{}, r)
		s.Config.Reap.LeftoverEdits = true
		if err := s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
			t.Fatal(err)
		}
		rows := reapLogRows(t, s, testRepo.Name)
		if !slices.ContainsFunc(rows, func(v map[string]any) bool { return v["reason"] == "hub-required" }) {
			t.Fatal(rows)
		}
		if strings.Contains(strings.Join(r.calls, "\n"), "leftovers") {
			t.Fatal(r.calls)
		}
	})
}

// Row 2: only `dirty` to the ordinary removal opens the step.
func TestLeftoverOnlyAfterDirty(t *testing.T) {
	for outcome, reason := range map[string]any{
		"unmerged-or-unpushed": "unpushed", "locked": "locked", "busy": "busy",
		"ignored-files": "ignored-files:" + filesSig(nil), "removed": nil,
	} {
		t.Run(outcome, func(t *testing.T) {
			s, h, _ := leftoverFixture(t)
			h.onRemove = func(map[string]any) { h.removeOutcome = outcome }
			keptFor(t, h, reapOnce(t, s, testRepo), reason, 1)
		})
	}
	// The snapshot step's answer does not stand in for the ordinary one.
	t.Run("unpushed, then snapshot-mismatch", func(t *testing.T) {
		s, h, _ := handoverFix(t)
		s.Config.Reap.LeftoverEdits = true
		h.onRemove = func(args map[string]any) {
			h.removeOutcome = "unmerged-or-unpushed"
			if args["snapshot"] != nil {
				h.removeOutcome = "snapshot-mismatch"
			}
		}
		keptFor(t, h, reapOnce(t, s, testRepo), "snapshot-mismatch", 2)
	})
}

// Row 3: with both keys on the snapshot step runs first, and only a checkout it
// leaves dirty or without a snapshot to stand for it goes on.
func TestLeftoverAfterSnapshotStep(t *testing.T) {
	for _, tc := range []struct {
		name string
		// snapshot is the node's answer to each snapshot request.
		snapshot string
		setup    func(*Service, *fakeReapHub, *handoverGH)
		// asked is whether a `leftovers` request follows, snapshots how many
		// snapshot requests went before it.
		asked     bool
		snapshots int
		reason    any
	}{
		{name: "fitting snapshot", snapshot: "removed", snapshots: 1},
		{name: "last snapshot-mismatch", snapshot: "snapshot-mismatch", snapshots: 3, asked: true,
			setup: func(_ *Service, _ *fakeReapHub, g *handoverGH) {
				g.add("first", "snap2", 2)
				g.add("first", "snap3", 3)
			}},
		{name: "snapshot-unavailable", snapshot: "snapshot-unavailable", snapshots: 1, asked: true},
		{name: "untracked-unsaved", snapshot: "untracked-unsaved", snapshots: 1, asked: true},
		{name: "no snapshot", asked: true,
			setup: func(_ *Service, _ *fakeReapHub, g *handoverGH) { g.refs = nil }},
		{name: "node without snapshot", asked: true, snapshots: 1,
			setup: func(_ *Service, h *fakeReapHub, _ *handoverGH) { h.removeUnknown = []string{"snapshot"} }},
		{name: "snapshot-job-active", reason: "snapshot-job-active:running",
			setup: func(s *Service, _ *fakeReapHub, _ *handoverGH) {
				recs := s.Sink.(*jobSink).recs
				job := recs["first"]
				job.State = "running"
				recs["first"] = job
			}},
		{name: "snapshot-unread", reason: "snapshot-unread",
			setup: func(_ *Service, _ *fakeReapHub, g *handoverGH) { g.err = errors.New("ref read failed") }},
		{name: "another refusal", snapshot: "locked", snapshots: 1, reason: "locked"},
		{name: "lost snapshot answer", snapshot: "lost", snapshots: 1, reason: "guard-error"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, h, g := handoverFix(t)
			s.Config.Reap.LeftoverEdits = true
			saved := savedLeftovers()
			h.onRemove = func(args map[string]any) {
				h.removeOutcome, h.removeExtra, h.removeErr = "dirty", nil, ""
				switch {
				case args["leftovers"] != nil:
					h.removeOutcome, h.removeExtra = saved.outcome, saved.extra
				case args["snapshot"] != nil && tc.snapshot == "lost":
					h.removeErr = "timeout"
				case args["snapshot"] != nil:
					sha := args["snapshot"].(map[string]any)["commit"]
					h.removeOutcome, h.removeExtra = tc.snapshot, map[string]any{"snapshot": sha}
				}
			}
			if tc.setup != nil {
				tc.setup(s, h, g)
			}
			err := s.Reap(context.Background(), testRepo, 0, Options{})
			if (err != nil) != (tc.snapshot == "lost") {
				t.Fatal(err)
			}
			rows := workerLogRows(t, s)
			var snapshots, leftovers int
			for _, a := range h.ops("worktree.remove") {
				switch {
				case a["snapshot"] != nil:
					snapshots++
				case a["leftovers"] != nil:
					leftovers++
				}
			}
			want := 0
			if tc.asked {
				want = 1
			}
			if snapshots != tc.snapshots || leftovers != want || len(rows) == 0 || rows[len(rows)-1]["reason"] != tc.reason {
				t.Fatalf("snapshots %d leftovers %d rows %v", snapshots, leftovers, rows)
			}
			if !tc.asked {
				return
			}
			last := rows[len(rows)-1]
			if last["result"] != "removed" || last["snapshot"] != nil || last["snapshot_ref"] != nil || last["job"] != "job" {
				t.Fatalf("removed row %v", last)
			}
			// Each snapshot request's row is followed by its answer before the
			// step writes its own.
			for i := 0; i < len(rows)-1; i += 2 {
				if rows[i]["result"] != "would-remove" || rows[i+1]["result"] == "would-remove" {
					t.Fatalf("rows %v", rows)
				}
			}
			if len(rows) != 2*(tc.snapshots+1) {
				t.Fatalf("rows %v", rows)
			}
		})
	}
}

// Row 4: without the PR's task nothing is asked.
func TestLeftoverTask(t *testing.T) {
	for _, tc := range []struct {
		name, body, reason string
		err                error
	}{
		{"no trailer", "Work.", "leftovers-task-unknown", nil},
		{"not a positive integer", "Mergewake-Task: 0", "leftovers-task-unknown", nil},
		{"too large for an integer", "Mergewake-Task: 99999999999999999999", "leftovers-task-unknown", nil},
		{"unread", "", "leftovers-task-unread", errors.New("commit read failed")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, h, gh := leftoverFixture(t)
			gh.closed[0].Body = tc.body
			if tc.err != nil {
				gh.commitErr = map[string]error{headSHA: tc.err}
			}
			// The merged-author path reads the same head commit, and reports its
			// own failure.
			if err := s.Reap(context.Background(), testRepo, 0, Options{}); (err != nil) != (tc.err != nil) {
				t.Fatal(err)
			}
			rows := workerLogRows(t, s)
			keptFor(t, h, rows, tc.reason, 1)
			if (rows[0]["error"] != nil) != (tc.err != nil) || rows[0]["task"] != nil || rows[0]["files_total"] != float64(1) {
				t.Fatal(rows)
			}
		})
	}
}

// Row 5: a live or unreadable job keeps the checkout.
func TestLeftoverJobLiveness(t *testing.T) {
	for _, tc := range []struct {
		name, reason string
		setup        func(*Service)
	}{
		{"branch job live", "job-active:working", func(s *Service) { jobState(s, "job", "working") }},
		{"bound job live", "job-active:working", func(s *Service) {
			sink := s.Sink.(*jobSink)
			sink.jobs["3074"] = "other"
			jobState(s, "other", "working")
		}},
		{"job unread", "job-unreadable", func(s *Service) {
			s.Sink = jobReadErrs{jobSink: s.Sink.(*jobSink), errs: map[string]error{"job": errors.New("hk unavailable")}}
		}},
		{"binding unread", "job-binding-error", func(s *Service) {
			s.Sink = jobReadErrs{jobSink: s.Sink.(*jobSink), taskErrs: map[string]error{"3074": errors.New("hk unavailable")}}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, h, _ := leftoverFixture(t)
			tc.setup(s)
			keptFor(t, h, reapOnce(t, s, testRepo), tc.reason, 1)
		})
	}
}

// Row 6: an open PR, a pane and the checkout's identity are each read again
// after the ordinary refusal.
func TestLeftoverGuardsReadAgain(t *testing.T) {
	for _, tc := range []struct {
		name, reason string
		after        func(*fakeReapHub, *workerGH)
	}{
		{"open PR", "open-pr", func(_ *fakeReapHub, g *workerGH) { g.open = []github.Pull{workerPR(41, false, "")} }},
		{"open PR unread", "open-pr-unread", func(_ *fakeReapHub, g *workerGH) { g.headErr = errors.New("list failed") }},
		{"pane", "pane-in-use", func(h *fakeReapHub, _ *workerGH) {
			h.agents["panes"] = []any{map[string]any{"pane_id": "w3:p1", "cwd": workerCwd}}
		}},
		{"pane list unread", "pane-scan-failed", func(h *fakeReapHub, _ *workerGH) { h.agents["panes_ok"] = false }},
		{"head moved", "worktree-changed", func(h *fakeReapHub, _ *workerGH) { h.wtHead = "other" }},
		{"gone", "worktree-gone", func(h *fakeReapHub, _ *workerGH) { delete(h.wtPaths, workerCwd) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, h, gh := leftoverFixture(t)
			ordinary := h.onRemove
			h.onRemove = func(args map[string]any) {
				ordinary(args)
				tc.after(h, gh)
			}
			// A failed pane read can also be the pass's own error.
			_ = s.Reap(context.Background(), testRepo, 0, Options{})
			keptFor(t, h, workerLogRows(t, s), tc.reason, 1)
		})
	}
}

// Row 7: nothing is asked when the row before the request cannot be written,
// nor when the snapshot request's answer cannot.
func TestLeftoverRecordFails(t *testing.T) {
	// A directory where the log is makes every append fail.
	block := func(t *testing.T, s *Service) {
		if err := os.RemoveAll(s.reapLog(testRepo.Name)); err != nil {
			t.Error(err)
		}
		if err := os.MkdirAll(s.reapLog(testRepo.Name), 0o700); err != nil {
			t.Error(err)
		}
	}
	for _, handover := range []bool{false, true} {
		t.Run(fmt.Sprint("after a snapshot=", handover), func(t *testing.T) {
			var s *Service
			var h *fakeReapHub
			if handover {
				s, h, _ = handoverFix(t)
				s.Config.Reap.LeftoverEdits = true
			} else {
				s, h, _ = leftoverFixture(t)
			}
			var out strings.Builder
			s.Out = &out
			h.onRemove = func(args map[string]any) {
				h.removeOutcome = "dirty"
				if args["snapshot"] != nil {
					h.removeOutcome = "snapshot-mismatch"
				}
				if !handover || args["snapshot"] != nil {
					block(t, s)
				}
			}
			if err := s.Reap(context.Background(), testRepo, 0, Options{}); err == nil {
				t.Fatal("no error")
			}
			if n := len(leftoverRequests(h)); n != 0 || !strings.Contains(out.String(), `"reason":"leftovers-record-failed"`) {
				t.Fatalf("requests %d output %s", n, out.String())
			}
		})
	}
}

// Row 8: the request carries its own keys only, and the rows record the request
// and where the edits are.
func TestLeftoverRemoved(t *testing.T) {
	s, h, _ := leftoverFixture(t)
	rows := reapOnce(t, s, expendableRepo())
	ops := h.ops("worktree.remove")
	if len(ops) != 2 || ops[0]["leftovers"] != nil || ops[0]["disposable"] == nil || ops[0]["expendable"] == nil {
		t.Fatalf("requests %v", ops)
	}
	keys := slices.Sorted(maps.Keys(ops[1]))
	if !slices.Equal(keys, []string{"base", "cwd", "expect_head", "leftovers", "regenerable"}) {
		t.Fatal(keys)
	}
	if !reflect.DeepEqual(ops[1]["leftovers"], map[string]any{"task": float64(3074), "pull": float64(40)}) {
		t.Fatal(ops[1])
	}
	for _, k := range []string{"cwd", "expect_head", "base", "regenerable"} {
		if !reflect.DeepEqual(ops[0][k], ops[1][k]) {
			t.Fatal(ops)
		}
	}
	if len(rows) != 2 || rows[0]["result"] != "would-remove" || rows[1]["result"] != "removed" || rows[1]["reason"] != nil {
		t.Fatal(rows)
	}
	for _, row := range rows {
		if row["pr"] != float64(40) || row["task"] != "3074" || row["head"] != headSHA {
			t.Fatal(row)
		}
	}
	got := rows[1]
	if got["leftovers_document"] != "leftovers/job/sha256/list" ||
		!reflect.DeepEqual(got["patch"], map[string]any{"sha256": "digest", "attachment": "att", "size": float64(12)}) ||
		!slices.Equal(toStrings(got["changed"]), []string{"a.go", "notes.txt"}) || got["changed_total"] != float64(2) {
		t.Fatal(got)
	}
	for _, k := range []string{"saved_files", "saved_total", "files", "files_total"} {
		if got[k] != nil {
			t.Fatalf("removed row carries %s: %v", k, got)
		}
	}
}

// Row 9: a removal without its document, a lost answer and an unreadable one are
// error rows, and the row before the request is in the log.
func TestLeftoverAnswerNotProven(t *testing.T) {
	for _, tc := range []struct {
		name   string
		answer nodeAnswer
		lost   string
	}{
		{name: "no document", answer: nodeAnswer{"removed", map[string]any{"patch": map[string]any{"sha256": "d"}}}},
		{name: "no outcome", answer: nodeAnswer{"removed", map[string]any{"outcome": ""}}},
		{name: "lost", lost: "timeout"},
		{name: "node lost", lost: "node_lost"},
		{name: "unreadable", answer: nodeAnswer{"removed", map[string]any{"patch": "not an object"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, h, _ := leftoverFixture(t)
			h.onRemove = func(args map[string]any) {
				h.removeOutcome = "dirty"
				if args["leftovers"] == nil {
					return
				}
				h.removeOutcome, h.removeExtra, h.removeErr = tc.answer.outcome, tc.answer.extra, tc.lost
				if tc.lost == "node_lost" {
					h.errStatus = map[string]int{"worktree.remove": http.StatusServiceUnavailable}
				}
			}
			if err := s.Reap(context.Background(), testRepo, 0, Options{}); err == nil {
				t.Fatal("no error")
			}
			rows := workerLogRows(t, s)
			if len(rows) != 2 || rows[0]["result"] != "would-remove" || rows[0]["task"] != "3074" ||
				rows[1]["result"] != "error" || rows[1]["reason"] != "guard-error" || rows[1]["error"] == nil ||
				rows[1]["leftovers_document"] != nil || rows[1]["patch"] != nil {
				t.Fatal(rows)
			}
		})
	}
}

// Row 10: the node's refusal to save keeps the checkout with its reason and
// files; the reason is node text, redacted and bounded.
func TestLeftoverUnsaved(t *testing.T) {
	secret := "ghp_" + strings.Repeat("a1", 12)
	for _, tc := range []struct{ name, sent, want string }{
		{"known", "secret_like_content", "leftovers-unsaved:secret_like_content"},
		{"none", "", "leftovers-unsaved"},
		{"secret", "save_failed\n " + secret, "leftovers-unsaved:save_failed [redacted]"},
		{"long", strings.Repeat("x y ", 200), "leftovers-unsaved:" + boundReceiptError(strings.Repeat("x y ", 200))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, h, _ := leftoverFixture(t)
			leftoverNode(h, nodeAnswer{"leftovers-unsaved", map[string]any{"reason": tc.sent, "files": []string{"key.pem"}, "files_total": 3}})
			rows := reapOnce(t, s, testRepo)
			if len(rows) != 2 || rows[1]["result"] != "skipped" || rows[1]["reason"] != tc.want ||
				!slices.Equal(toStrings(rows[1]["files"]), []string{"key.pem"}) || rows[1]["files_total"] != float64(3) {
				t.Fatal(rows)
			}
			if got := rows[1]["reason"].(string); len(got) > len("leftovers-unsaved:")+receiptErrorMax || strings.Contains(got, secret) {
				t.Fatal(got)
			}
		})
	}
}

// Row 11: a node without `leftovers` leaves the row as it was before the step.
func TestLeftoverOlderNode(t *testing.T) {
	t.Run("node error", func(t *testing.T) {
		s, h, _ := leftoverFixture(t)
		h.removeUnknown = []string{"leftovers"}
		rows := reapOnce(t, s, testRepo)
		if len(leftoverRequests(h)) != 1 || len(rows) != 2 || rows[1]["reason"] != "dirty" || rows[1]["files_total"] != float64(1) || rows[1]["result"] != "skipped" {
			t.Fatal(rows)
		}
	})
	t.Run("outcome", func(t *testing.T) {
		s, h, _ := leftoverFixture(t)
		leftoverNode(h, nodeAnswer{outcome: "invalid_args"})
		rows := reapOnce(t, s, testRepo)
		if len(rows) != 2 || rows[1]["reason"] != "dirty" || rows[1]["files_total"] != float64(1) {
			t.Fatal(rows)
		}
	})
	for _, before := range []string{"snapshot-mismatch", "untracked-unsaved"} {
		t.Run("after "+before, func(t *testing.T) {
			s, h, _ := handoverFix(t)
			s.Config.Reap.LeftoverEdits = true
			h.removeUnknown = []string{"leftovers"}
			h.onRemove = func(args map[string]any) {
				h.removeOutcome, h.removeExtra = "dirty", nil
				if args["snapshot"] != nil {
					h.removeOutcome, h.removeExtra = before, map[string]any{"reason": "too_large"}
				}
			}
			rows := reapOnce(t, s, testRepo)
			last := rows[len(rows)-1]
			if len(leftoverRequests(h)) != 1 || len(rows) != 4 || last["reason"] != before || last["snapshot"] != "snap1" {
				t.Fatal(rows)
			}
			if before == "untracked-unsaved" && last["unsaved_reason"] != "too_large" {
				t.Fatal(last)
			}
		})
	}
}

// Row 12: any other outcome keeps the checkout under its own name.
func TestLeftoverOtherOutcome(t *testing.T) {
	for _, outcome := range []string{"busy", "pane-in-use", "process-in-use", "ignored-files", "unmerged-or-unpushed", "git-failed"} {
		t.Run(outcome, func(t *testing.T) {
			s, h, _ := leftoverFixture(t)
			leftoverNode(h, nodeAnswer{outcome, map[string]any{"detail": "node said no"}})
			rows := reapOnce(t, s, testRepo)
			if len(leftoverRequests(h)) != 1 || len(rows) != 2 || rows[1]["result"] != "skipped" || rows[1]["reason"] != outcome || rows[1]["error"] != "node said no" {
				t.Fatal(rows)
			}
		})
	}
}

func TestLeftoverDueAge(t *testing.T) {
	for reason, want := range map[string]time.Duration{
		"leftovers-task-unread": time.Hour, "leftovers-task-unknown": workerDueAge,
		"leftovers-record-failed": workerDueAge, "leftovers-unsaved:save_failed": workerDueAge,
	} {
		if got := workerDueAgeOf(reason); got != want {
			t.Errorf("%s: %s, want %s", reason, got, want)
		}
	}
}

// The daily kept-worktree document lists a refused checkout with its reason.
func TestLeftoverKeptDocument(t *testing.T) {
	s, h, _ := leftoverFixture(t)
	leftoverNode(h, nodeAnswer{"leftovers-unsaved", map[string]any{"reason": "too_large", "files": []string{"big.bin"}, "files_total": 1}})
	sink := &keptSink{jobSink: s.Sink.(*jobSink)}
	sink.jobs["3074"] = "finishing-job"
	s.Sink = sink
	reapOnce(t, s, testRepo)
	if len(sink.docs) != 1 || !strings.Contains(sink.docs[0], "finishing-job") || !strings.Contains(sink.docs[0], "| leftovers-unsaved | 1 |") {
		t.Fatal(sink.docs)
	}
	want := fmt.Sprintf("| %s | wk/job | #40 | leftovers-unsaved:too_large |", workerCwd)
	if !strings.Contains(sink.docs[0], want) {
		t.Fatalf("no row %q in %s", want, sink.docs[0])
	}
}

// Every worktree.remove through the hub carries the removal's deadline from the
// mutation context alone: the client here has no timeout of its own. The hub
// client's side is internal/reap.
func TestLeftoverRemovalMutationDeadline(t *testing.T) {
	var left []time.Duration
	probe := roundTrip(func(r *http.Request) (*http.Response, error) {
		d, ok := r.Context().Deadline()
		if !ok {
			t.Error("no deadline")
		}
		left = append(left, time.Until(d))
		return nil, errors.New("probe")
	})
	hub := &reap.Hub{URL: memHubOrigin, HTTP: &http.Client{Transport: probe}}
	ops := timedHubOps{Ops: reap.HubHost{Hub: hub, Machine: "node-a"}}
	ctx := reap.WithMutationParent(context.Background(), context.Background())
	_, _ = ops.WorktreeRemove(ctx, "/w", headSHA, "main", nil, true)
	_, _ = ops.WorktreeRemoveDisposable(ctx, "/w", headSHA, "main", nil, nil, nil, false)
	_, _ = ops.WorktreeRemoveSnapshot(ctx, "/w", headSHA, "main", nil, reap.Snapshot{})
	_, _ = ops.WorktreeRemoveLeftovers(ctx, "/w", headSHA, "main", nil, reap.Leftovers{Task: 1, Pull: 1})
	_, _ = ops.WorktreeRemoveUntouched(ctx, "/w", headSHA, "main", nil, 1)
	if len(left) != 5 {
		t.Fatal(left)
	}
	for _, d := range left {
		if d > reap.RemovalTimeout || d < reap.RemovalTimeout-5*time.Second || reap.RemovalTimeout != 110*time.Second {
			t.Fatal(left)
		}
	}
}

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// The reviewer pass-end cleanup runs on a 30 s context; its removal has the
// removal's own time.
func TestLeftoverReviewerCleanupDeadline(t *testing.T) {
	var left time.Duration
	probe := roundTrip(func(r *http.Request) (*http.Response, error) {
		var body struct{ Op string }
		if err := jsonBody(r, &body); err != nil {
			t.Error(err)
		}
		if body.Op == "worktree.inspect" {
			return jsonReply(`{"result":{"worktree":{"path":"/w/mwr-x-checkout","head":"` + headSHA + `","origin_url":"git@github.com:example/project.git"}}}`), nil
		}
		d, ok := r.Context().Deadline()
		if !ok {
			t.Error("no deadline")
		}
		left = time.Until(d)
		return jsonReply(`{"result":{"outcome":"removed"}}`), nil
	})
	s, _ := hubSvc(t, newFakeReapHub(), &scriptRunner{})
	hub := &reap.Hub{URL: memHubOrigin, HTTP: &http.Client{Transport: probe}}
	x := &panewireExecutor{s: s, repo: testRepo, pr: workerPR(40, true, "abc123")}
	c := &reviewerCleanup{x: x, p: reviewerPane{head: headSHA}}
	ctx, cancel := reportContext(context.Background())
	defer cancel()
	c.removeWorktree(ctx, reap.HubHost{Hub: hub, Machine: "node-a"}, "/w/mwr-x-checkout")
	if left > reap.RemovalTimeout || left < reap.RemovalTimeout-5*time.Second {
		t.Fatalf("removal left %s, row %+v", left, c.row)
	}
}

func jsonBody(r *http.Request, v any) error { return json.NewDecoder(r.Body).Decode(v) }

func jsonReply(body string) *http.Response {
	return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(body))}
}

func TestLeftoverSnapshotAnswerBeforeLiveness(t *testing.T) {
	for _, cut := range []bool{false, true} {
		t.Run(fmt.Sprint("cut=", cut), func(t *testing.T) {
			s, h, _ := handoverFix(t)
			s.Config.Reap.LeftoverEdits = true
			h.onRemove = func(args map[string]any) {
				h.removeOutcome = "dirty"
				if v, ok := args["snapshot"].(map[string]any); ok {
					h.removeOutcome = "untracked-unsaved"
					h.removeExtra = map[string]any{"snapshot": v["commit"], "reason": "too_large"}
					if cut {
						s.Sink = jobReadErrs{jobSink: s.Sink.(*jobSink), taskErrs: map[string]error{"3074": ErrReapRepoBudget}}
					} else {
						jobState(s, "job", "working")
					}
				}
			}
			err := s.Reap(context.Background(), testRepo, 0, Options{})
			rows := workerLogRows(t, s)
			if len(leftoverRequests(h)) != 0 || len(rows) < 2 || rows[1]["snapshot"] != "snap1" || rows[1]["snapshot_ref"] == nil || rows[1]["unsaved_reason"] != "too_large" || rows[1]["reason"] != "untracked-unsaved" {
				t.Fatalf("err %v rows %v", err, rows)
			}
			if cut && len(rows) != 2 {
				t.Fatal(rows)
			}
			if !cut && rows[len(rows)-1]["reason"] != "job-active:working" {
				t.Fatal(rows)
			}
		})
	}
}

func TestLeftoverPatchProof(t *testing.T) {
	for _, tc := range []struct {
		name   string
		fields map[string]any
		result string
	}{
		{"missing", map[string]any{"changed_total": 1}, "error"},
		{"empty", map[string]any{"changed": []string{"x"}, "patch": map[string]any{}}, "error"},
		{"no attachment", map[string]any{"changed_total": 1, "patch": map[string]any{"sha256": "a"}}, "error"},
		{"no digest", map[string]any{"changed_total": 1, "patch": map[string]any{"attachment": "a"}}, "error"},
		{"clean", map[string]any{}, "removed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			useInProcessHub(t)
			s, h, _ := leftoverFixture(t)
			tc.fields["leftovers_document"] = "doc"
			leftoverNode(h, nodeAnswer{"removed", tc.fields})
			err := s.Reap(context.Background(), testRepo, 0, Options{})
			rows := workerLogRows(t, s)
			if (err != nil) != (tc.result == "error") || len(rows) != 2 || rows[1]["result"] != tc.result || rows[1]["leftovers_document"] != "doc" || rows[1]["task"] != "3074" || rows[1]["head"] != headSHA {
				t.Fatalf("%v %v", err, rows)
			}
		})
	}
}

type takenOverGH struct {
	*workerGH
	pull               github.Pull
	pullErr, revertErr error
	reads              int
}

func (g *takenOverGH) Pull(ctx context.Context, repo string, n int) (github.Pull, error) {
	if n != 72 {
		return g.workerGH.Pull(ctx, repo, n)
	}
	g.reads++
	if !github.IsFresh(ctx) || repo != testRepo.Name {
		return github.Pull{}, errors.New("cached or foreign pull")
	}
	return g.pull, g.pullErr
}

func (g *takenOverGH) WatchRevert(ctx context.Context, repo string, n int, sha string) (*github.Pull, error) {
	if n != 72 || sha != "merge72" {
		return nil, errors.New("wrong recovery lookup")
	}
	return g.recovery, g.revertErr
}

func takeoverRecord(t *testing.T, task int, reason string) integrations.JobRecord {
	t.Helper()
	var job integrations.JobRecord
	body := fmt.Sprintf(`{"job_id":"job","state":"completed","host":"node-a","task_id":%d,"end_reason":%q,"worktree":{"origin":"https://github.com/example/project.git","branch":"wk/job","head":%q}}`, task, reason, headSHA)
	if err := json.Unmarshal([]byte(body), &job); err != nil {
		t.Fatal(err)
	}
	return job
}

func TestTakenOver(t *testing.T) {
	for _, name := range []string{
		"same task", "closed", "other host", "handover", "superseded", "two successors",
		"invalid name", "missing", "foreign", "branch", "active", "same job", "foreign PR", "open", "wrong base",
		"no link", "cycle", "limit", "reverted", "finisher active", "record error",
		"task error", "pull error", "revert error", "budget", "open since", "pane", "moved", "record failed", "old node", "off", "ordinary refusal",
	} {
		t.Run(name, func(t *testing.T) {
			useInProcessHub(t)
			s, h, gh := workerFixture(t)
			s.Config.Reap.LeftoverEdits = true
			g := &takenOverGH{workerGH: gh, pull: workerPR(72, true, "merge72")}
			g.pull.Head.Ref = "wk/finish"
			s.GH = g
			jobs := s.Sink.(*jobSink)
			job := takeoverRecord(t, 3074, "")
			jobs.tasks = map[string]client.Task{"3074": {Refs: client.TaskRefs{PR: "https://github.com/example/project/pull/72", JobID: "finish"}}}
			jobs.recs["finish"] = takeoverRecord(t, 3074, "")
			answer := savedLeftovers()
			want := "dirty"
			var pr float64
			switch name {
			case "invalid name":
				s.Config.Reap.WorkerUnboundAfter = ""
				s.Now = func() time.Time { return unboundNow }
				h.evidence = map[string]map[string]any{workerCwd: idleEvidence(100 * time.Hour)}
				h.branches[workerCwd] = "wk/invalid/name"
				h.lists[workerCommon][1] = listedRow(workerCwd, "wk/invalid/name")
			case "same task":
				want = "removed"
			case "closed":
				g.closed = []github.Pull{workerPR(40, false, "")}
				pr = 40
				want = "removed"
			case "other host":
				s.Config.Reap.WorkerUnboundAfter = ""
				s.Now = func() time.Time { return unboundNow }
				h.evidence = map[string]map[string]any{workerCwd: idleEvidence(100 * time.Hour)}
				job.Host = "node-b"
				want = "removed"
			case "handover", "superseded", "two successors":
				job = takeoverRecord(t, 1, "quota handed_over_to=next more")
				if name == "superseded" {
					job.EndReason = "superseded_by=next"
				}
				jobs.recs["next"] = takeoverRecord(t, 3074, "")
				if name == "two successors" {
					jobs.recs["next"] = takeoverRecord(t, 2, "superseded_by=last")
					jobs.recs["last"] = takeoverRecord(t, 3074, "")
				}
				want = "removed"
			case "foreign":
				job.Worktree.Origin = "https://github.com/example/other.git"
			case "same job", "foreign PR":
				task := jobs.tasks["3074"]
				if name == "same job" {
					task.Refs.JobID = "job"
				} else {
					task.Refs.PR = "https://github.com/example/other/pull/72"
				}
				jobs.tasks["3074"] = task
			case "open":
				g.pull = workerPR(72, false, "")
			case "wrong base":
				g.pull.Base.Ref = "release"
			case "no link", "cycle", "limit":
				job = takeoverRecord(t, 1, "prefixhanded_over_to=next")
				jobs.recs["next"] = takeoverRecord(t, 3074, "")
				if name == "cycle" {
					job.EndReason = "superseded_by=job"
				}
				if name == "limit" {
					job.EndReason = "superseded_by=j1"
					for i := 1; i <= 4; i++ {
						jobs.recs[fmt.Sprint("j", i)] = takeoverRecord(t, i+1, fmt.Sprint("superseded_by=j", i+1))
					}
					jobs.recs["j5"] = jobs.recs["next"]
				}
			case "reverted":
				g.recovery = &github.Pull{Merged: true}
			case "finisher active":
				live := jobs.recs["finish"]
				live.State = "working"
				jobs.recs["finish"] = live
				want = "job-active:working"
			case "record error", "task error", "pull error", "revert error":
				want = "taken-over-unread"
				e := errors.New("unavailable")
				switch name {
				case "record error":
					s.Sink = jobReadErrs{jobSink: jobs, errs: map[string]error{"finish": e}}
				case "task error":
					jobs.taskEr = map[string]error{"3074": e}
				case "pull error":
					g.pullErr = e
				case "revert error":
					g.revertErr = e
				}
			case "budget":
				g.pullErr = ErrReapRepoBudget
			case "open since":
				want = "open-pr"
			case "pane":
				want = "pane-in-use"
			case "moved":
				want = "worktree-changed"
			case "record failed":
				want = "leftovers-record-failed"
			case "old node":
				answer = nodeAnswer{"invalid_args", nil}
			case "off":
				s.Config.Reap.LeftoverEdits = false
			case "ordinary refusal":
				want = "locked"
			}
			jobs.recs["job"] = job
			leftoverNode(h, answer)
			ordinary := h.onRemove
			h.onRemove = func(args map[string]any) {
				ordinary(args)
				if args["leftovers"] != nil {
					return
				}
				switch name {
				case "branch":
					job.Worktree.Branch = new("wk/other")
					jobs.recs["job"] = job
				case "active":
					job.State = "working"
					jobs.recs["job"] = job
					want = "job-active:working"
				case "missing":
					delete(jobs.recs, "job")
				case "open since":
					g.open = []github.Pull{workerPR(41, false, "")}
				case "pane":
					h.agents["panes"] = []any{map[string]any{"pane_id": "w3:p1", "cwd": workerCwd}}
				case "moved":
					h.wtHead = "other"
				case "record failed":
					if err := os.MkdirAll(s.reapLog(testRepo.Name), 0700); err != nil {
						t.Error(err)
					}
				case "ordinary refusal":
					h.removeOutcome = "locked"
				}
			}
			err := s.Reap(context.Background(), testRepo, 0, Options{})
			requests := leftoverRequests(h)
			if name == "record failed" {
				if g.reads == 0 || err == nil || len(requests) != 0 {
					t.Fatalf("%v %v", err, requests)
				}
				return
			}
			rows := workerLogRows(t, s)
			if name == "budget" {
				if len(rows) != 0 || len(requests) != 0 || g.reads == 0 {
					t.Fatal(rows, requests)
				}
				return
			}
			if want != "removed" && name != "old node" {
				if name == "off" && g.reads != 0 {
					t.Fatal("read with leftovers disabled")
				}
				keptFor(t, h, rows, want, 1)
				return
			}
			if err != nil || len(requests) != 1 {
				t.Fatal(err, requests, rows)
			}
			if !slices.Equal(slices.Sorted(maps.Keys(requests[0])), []string{"base", "cwd", "expect_head", "leftovers", "regenerable"}) {
				t.Fatal(requests)
			}
			for key, v := range requests[0] {
				if key == "leftovers" {
					if !reflect.DeepEqual(v, map[string]any{"task": float64(3074), "pull": float64(72)}) {
						t.Fatal(requests)
					}
				} else if !reflect.DeepEqual(v, h.ops("worktree.remove")[0][key]) {
					t.Fatal(requests)
				}
			}
			if name == "old node" {
				if rows[len(rows)-1]["reason"] != "dirty" {
					t.Fatal(rows)
				}
				return
			}
			if len(rows) != 2 || rows[1]["result"] != "removed" || rows[1]["leftovers_document"] == nil {
				t.Fatal(rows)
			}
			for _, row := range rows {
				if row["pr"] != pr || row["job"] != "job" || row["taken_over_by"] != "finish" || row["taken_over_pull"] != float64(72) || row["task"] != "3074" || row["head"] != headSHA {
					t.Fatal(row)
				}
			}
		})
	}
	if workerDueAgeOf("taken-over-unread") != time.Hour {
		t.Fatal("retry age")
	}
}

func TestLeftoverJobAttribution(t *testing.T) {
	for _, tc := range []struct {
		node, job string
		by        any
	}{
		{"first", "first", "job"}, {"job", "job", nil}, {"../other", "job", nil}, {"", "job", nil},
	} {
		t.Run(tc.node, func(t *testing.T) {
			useInProcessHub(t)
			s, h, _ := leftoverFixture(t)
			s.Sink.(*jobSink).jobs["3074"] = "job"
			a := savedLeftovers()
			a.extra["job"] = tc.node
			leftoverNode(h, a)
			rows := reapOnce(t, s, testRepo)
			if len(rows) != 2 || rows[1]["job"] != tc.job || rows[1]["taken_over_by"] != tc.by {
				t.Fatal(rows)
			}
		})
	}
}
