package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/mergewake/internal/integrations"
)

type finishGraceFixture struct {
	*asyncFixture
	old reviewerJob
	hub *fakeReapHub
}

func setupFinishGrace(t *testing.T, gone bool) finishGraceFixture {
	t.Helper()
	f := asyncReview(t)
	if err := f.review(t); err != nil {
		t.Fatal(err)
	}
	old := readReviewerJob(t, f.s, f.r, 1)
	hub := budgetPane(t, f.s, f.runner.panewireRunner, old, "idle")
	if gone {
		hub.agents["panes"] = []any{}
		hub.agents["agents"] = []any{}
	}
	f.c.t = old.budgetStart().Add(24 * time.Minute)
	f.runner.sink.missing = &integrations.JobRecord{State: "completed", Family: "openai", Result: json.RawMessage(`{"findings":[]}`)}
	return finishGraceFixture{f, old, hub}
}

func (f finishGraceFixture) evaluate(t *testing.T, ctx context.Context) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, time.Hour)
	defer cancel()
	x := &panewireExecutor{s: f.s, repo: f.r, pr: f.g.pull}
	_, err := x.runPass(ctx, &passPlan{pass: 1, lens: "default"}, func() (string, bool, error) {
		return f.old.LeaseSHA, true, nil
	})
	return err
}

func (f finishGraceFixture) noReplacement(t *testing.T) {
	t.Helper()
	if len(f.runner.spawns) != 1 || len(f.runner.closes) != 0 {
		t.Fatalf("spawns=%d closes=%d, want one initial spawn and no closes", len(f.runner.spawns), len(f.runner.closes))
	}
	if rows := auditRows(t, f.s, f.r, "review-result-lost"); len(rows) != 0 {
		t.Fatalf("lost audits=%v", rows)
	}
}

func (f finishGraceFixture) pendingGrace(t *testing.T, ctx context.Context) {
	t.Helper()
	err := f.evaluate(t, ctx)
	f.noReplacement(t)
	if !errors.Is(err, errPassPending) {
		t.Fatalf("err=%v, want errPassPending", err)
	}
}

func TestReviewerFinishGraceGoneQuotaHandover(t *testing.T) {
	checkFinishGraceHandover(t, true)
}

func TestReviewerFinishGraceIdleShortBudgetQuotaHandover(t *testing.T) {
	checkFinishGraceHandover(t, false)
}

func checkFinishGraceHandover(t *testing.T, gone bool) {
	t.Helper()
	f := setupFinishGrace(t, gone)
	seen := f.c.t
	f.v.got = nil
	notifier := f.s.Notifier.(*fakeNotifier)
	noticeCount := len(notifier.events)
	f.pendingGrace(t, f.ctx)
	if got := readReviewerJob(t, f.s, f.r, 1); got.FinishedSeenAt == nil || !got.FinishedSeenAt.Equal(seen) {
		t.Fatalf("finished_seen_at=%v, want %s", got.FinishedSeenAt, seen)
	}
	if rows := auditRows(t, f.s, f.r, "reviewer-nudge"); len(rows) != 0 {
		t.Fatalf("nudge audits during grace=%v", rows)
	}
	until := seen.Add(finishGrace)
	f.c.t = seen.Add(time.Second)
	f.pendingGrace(t, f.ctx)
	if len(notifier.events) != noticeCount {
		t.Fatalf("grace sent %d notices", len(notifier.events)-noticeCount)
	}
	if len(f.v.got) != 2 {
		t.Fatalf("revisits=%v", f.v.got)
	}
	for _, visit := range f.v.got {
		if visit.pr != 7 || visit.label != f.old.Label || !visit.at.Equal(until.Add(revisitMargin)) {
			t.Fatalf("unexpected revisit %+v", visit)
		}
	}
	rows := auditRows(t, f.s, f.r, "reviewer-finish-grace")
	if len(rows) != 1 || rows[0]["pr"] != float64(7) || rows[0]["head"] != shaA || rows[0]["pass"] != float64(1) || rows[0]["label"] != f.old.Label || rows[0]["until"] != until.Format(time.RFC3339Nano) {
		t.Fatalf("finish grace audits=%v", rows)
	}

	next := f.quotaHandover(t)
	replaced := auditRows(t, f.s, f.r, "review-reviewer-replaced")
	if got := readReviewerJob(t, f.s, f.r, 1); got.Label != next || len(replaced) != 1 || replaced[0]["new_label"] != next {
		t.Fatalf("record label=%s, replacement audits=%v", got.Label, replaced)
	}
}

func (f finishGraceFixture) quotaHandover(t *testing.T) string {
	t.Helper()
	next := f.old.Label + "-q1"
	f.runner.sink.jobs[f.old.Label] = integrations.JobRecord{State: "lost", EndReason: "quota_stop pool=p1 reset_at=" + f.c.t.Add(time.Hour).Format(time.RFC3339) + " replaced_by=" + next}
	f.runner.sink.jobs[next] = integrations.JobRecord{State: "claimed", Host: "node-a", PaneID: "p2"}
	f.pendingGrace(t, f.ctx)
	return next
}

func TestReviewerFinishGraceIdleQuotaHandover(t *testing.T) {
	f := setupFinishGrace(t, false)
	f.c.t = f.old.budgetStart().Add(time.Second)
	f.pendingGrace(t, f.ctx)
	f.c.t = f.c.t.Add(finishGrace)
	next := f.quotaHandover(t)
	if got := readReviewerJob(t, f.s, f.r, 1); got.Label != next || got.NudgedAt != nil {
		t.Fatalf("label=%s nudged_at=%v", got.Label, got.NudgedAt)
	}
	if events := nudgeEvents(f.s.Notifier.(*fakeNotifier)); len(events) != 0 {
		t.Fatalf("nudges before handover=%d", len(events))
	}
}

func TestReviewerFinishGraceExpiresOverBudget(t *testing.T) {
	f := setupFinishGrace(t, true)
	f.c.t = f.old.budgetStart().Add(26 * time.Minute)
	f.pendingGrace(t, f.ctx)
	f.c.t = f.c.t.Add(finishGrace)
	f.checkGraceReplacement(t)
}

func (f finishGraceFixture) checkGraceReplacement(t *testing.T) {
	t.Helper()
	f.runner.sink.missing = &integrations.JobRecord{State: "claimed", Host: "node-a", PaneID: "p2"}
	if err := f.evaluate(t, f.ctx); !errors.Is(err, errPassPending) {
		t.Fatalf("replacement err=%v, want errPassPending", err)
	}
	if got := readReviewerJob(t, f.s, f.r, 1); got.Label == f.old.Label || got.FinishedSeenAt != nil {
		t.Fatalf("replacement label=%s finished_seen_at=%v", got.Label, got.FinishedSeenAt)
	}
	closedOnce(t, f.runner.panewireRunner, f.old.Label)
	rows := auditRows(t, f.s, f.r, "review-result-lost")
	if len(f.runner.spawns) != 2 || len(rows) != 1 || rows[0]["collect_error"] != lostPaneFinished {
		t.Fatalf("spawns=%d lost=%v", len(f.runner.spawns), rows)
	}
}

func (f finishGraceFixture) waitForNudge(t *testing.T) {
	t.Helper()
	f.c.t = f.old.budgetStart().Add(time.Second)
	seen := f.c.t
	f.v.got = nil
	f.pendingGrace(t, f.ctx)
	n := f.s.Notifier.(*fakeNotifier)
	got := readReviewerJob(t, f.s, f.r, 1)
	if len(nudgeEvents(n)) != 0 || got.FinishedSeenAt == nil || !got.FinishedSeenAt.Equal(seen) || got.NudgedAt != nil {
		t.Fatalf("events=%d nudged_at=%v finished_seen_at=%v", len(nudgeEvents(n)), got.NudgedAt, got.FinishedSeenAt)
	}
	if rows := auditRows(t, f.s, f.r, "reviewer-finish-grace"); len(rows) != 1 {
		t.Fatalf("finish grace audits=%v", rows)
	}
	checkFinishGraceRevisit(t, f, seen.Add(finishGrace))

	f.c.t = seen.Add(finishGrace - time.Second)
	f.v.got = nil
	f.pendingGrace(t, f.ctx)
	checkFinishGraceRevisit(t, f, seen.Add(finishGrace))
	if len(nudgeEvents(n)) != 0 || len(auditRows(t, f.s, f.r, "reviewer-finish-grace")) != 1 {
		t.Fatal("early revisit nudged or repeated the grace audit")
	}

	f.c.t = seen.Add(finishGrace)
	f.v.got = nil
	f.pendingGrace(t, f.ctx)
	got = readReviewerJob(t, f.s, f.r, 1)
	if len(nudgeEvents(n)) != 1 || got.NudgedAt == nil || !got.NudgedAt.Equal(f.c.t) || got.FinishedSeenAt == nil || !got.FinishedSeenAt.Equal(seen) {
		t.Fatalf("events=%d nudged_at=%v finished_seen_at=%v", len(nudgeEvents(n)), got.NudgedAt, got.FinishedSeenAt)
	}
	checkFinishGraceRevisit(t, f, f.c.t.Add(nudgeWait))
}

func TestReviewerFinishGraceNudgeKeepsItsWait(t *testing.T) {
	f := setupFinishGrace(t, false)
	f.waitForNudge(t)
	due := f.c.t.Add(nudgeWait)
	f.c.t = due.Add(-time.Second)
	f.v.got = nil
	f.pendingGrace(t, f.ctx)
	checkFinishGraceRevisit(t, f, due)
	f.c.t = due
	f.checkGraceReplacement(t)
	if len(nudgeEvents(f.s.Notifier.(*fakeNotifier))) != 1 {
		t.Fatalf("nudges=%d", len(nudgeEvents(f.s.Notifier.(*fakeNotifier))))
	}
}

func TestReviewerFinishGraceLegacyNudgeOnly(t *testing.T) {
	f := setupFinishGrace(t, false)
	nudged := f.old.budgetStart().Add(time.Second)
	f.old.NudgedAt = &nudged
	x := &panewireExecutor{s: f.s, repo: f.r, pr: f.g.pull}
	if err := x.saveReviewerJob(f.old); err != nil {
		t.Fatal(err)
	}
	f.c.t = nudged.Add(nudgeWait - time.Second)
	f.v.got = nil
	f.pendingGrace(t, f.ctx)
	checkFinishGraceRevisit(t, f, nudged.Add(nudgeWait))
	f.c.t = nudged.Add(nudgeWait)
	f.checkGraceReplacement(t)
	if len(nudgeEvents(f.s.Notifier.(*fakeNotifier))) != 0 {
		t.Fatalf("nudges=%d", len(nudgeEvents(f.s.Notifier.(*fakeNotifier))))
	}
}

func TestReviewerFinishGraceCollectsCompleted(t *testing.T) {
	f := setupFinishGrace(t, true)
	f.pendingGrace(t, f.ctx)
	f.c.t = f.c.t.Add(time.Second)
	f.finish(f.old.Label)
	if err := f.review(t); err != nil {
		t.Fatal(err)
	}
	if len(f.runner.spawns) != 1 || f.g.postCount != 1 || len(auditRows(t, f.s, f.r, "review-result-lost")) != 0 {
		t.Fatalf("spawns=%d posts=%d", len(f.runner.spawns), f.g.postCount)
	}
}

func TestReviewerFinishGraceResetsOnHandover(t *testing.T) {
	f := setupFinishGrace(t, true)
	f.pendingGrace(t, f.ctx)
	f.c.t = f.c.t.Add(time.Second)
	next := f.quotaHandover(t)
	if got := readReviewerJob(t, f.s, f.r, 1); got.Label != next || got.FinishedSeenAt != nil {
		t.Fatalf("label=%s finished_seen_at=%v", got.Label, got.FinishedSeenAt)
	}
}

func TestReviewerFinishGraceLegacyRecord(t *testing.T) {
	f := setupFinishGrace(t, true)
	raw, err := os.ReadFile(f.s.reviewerJobPath(f.r.Name, 7, 1))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), "finished_seen_at") || f.old.FinishedSeenAt != nil {
		t.Fatal("legacy reviewer record carries a finish timestamp")
	}
	f.pendingGrace(t, f.ctx)
	if got := readReviewerJob(t, f.s, f.r, 1); got.FinishedSeenAt == nil || !got.FinishedSeenAt.Equal(f.c.t) {
		t.Fatalf("finished_seen_at=%v, want %s", got.FinishedSeenAt, f.c.t)
	}
}

func TestReviewerFinishGraceSyncPassPending(t *testing.T) {
	f := setupFinishGrace(t, true)
	f.v.got = nil
	f.pendingGrace(t, context.Background())
	if len(f.v.got) != 0 {
		t.Fatalf("sync evaluation changed revisits=%v", f.v.got)
	}
}

func TestReviewerFinishGraceResetsAfterRunningAgain(t *testing.T) {
	f := setupFinishGrace(t, false)
	if f.old.FinishedSeenAt != nil {
		t.Fatalf("fixture already has finished_seen_at=%v", f.old.FinishedSeenAt)
	}
	f.c.t = f.old.budgetStart().Add(time.Second)
	f.pendingGrace(t, f.ctx)
	firstSeen := f.c.t
	if rows := auditRows(t, f.s, f.r, "reviewer-finish-grace"); len(rows) != 1 {
		t.Fatalf("initial finish grace audits=%v", rows)
	}

	f.c.t = firstSeen.Add(time.Second)
	setFinishGraceAgentStatus(t, f, "working")
	f.pendingGrace(t, f.ctx)
	clearedWhileRunning := readReviewerJob(t, f.s, f.r, 1).FinishedSeenAt == nil

	f.c.t = firstSeen.Add(finishGrace + time.Second)
	setFinishGraceAgentStatus(t, f, "idle")
	f.v.got = nil
	f.pendingGrace(t, f.ctx)
	if got := readReviewerJob(t, f.s, f.r, 1); got.FinishedSeenAt == nil || !got.FinishedSeenAt.Equal(f.c.t) {
		t.Fatalf("finished_seen_at=%v, want fresh stamp %s", got.FinishedSeenAt, f.c.t)
	}
	if !clearedWhileRunning {
		t.Fatal("FinishedSeenAt was not cleared and saved after observing reviewer running")
	}
	if rows := auditRows(t, f.s, f.r, "reviewer-finish-grace"); len(rows) != 2 {
		t.Fatalf("finish grace audits=%v, want one audit per finish", rows)
	}
	if len(f.runner.spawns) != 1 || len(f.runner.closes) != 0 || len(auditRows(t, f.s, f.r, "review-result-lost")) != 0 {
		t.Fatalf("spawns=%d closes=%v lost=%v", len(f.runner.spawns), f.runner.closes, auditRows(t, f.s, f.r, "review-result-lost"))
	}
	checkFinishGraceRevisit(t, f, f.c.t.Add(finishGrace))
	n := f.s.Notifier.(*fakeNotifier)
	if len(nudgeEvents(n)) != 0 {
		t.Fatal("nudged before the second grace expired")
	}
	f.c.t = f.c.t.Add(finishGrace)
	f.pendingGrace(t, f.ctx)
	if len(nudgeEvents(n)) != 1 {
		t.Fatalf("nudges=%d, want one after the second grace", len(nudgeEvents(n)))
	}
}

func TestReviewerFinishedUnknownKeepsFinishGrace(t *testing.T) {
	f := setupFinishGrace(t, false)
	f.pendingGrace(t, f.ctx)
	seen := readReviewerJob(t, f.s, f.r, 1).FinishedSeenAt
	if seen == nil {
		t.Fatal("fixture did not stamp FinishedSeenAt")
	}
	f.hub.mu.Lock()
	f.hub.agents["agents"] = []any{}
	f.hub.mu.Unlock()
	f.pendingGrace(t, f.ctx)
	if got := readReviewerJob(t, f.s, f.r, 1); got.FinishedSeenAt == nil || !got.FinishedSeenAt.Equal(*seen) {
		t.Fatalf("finished_seen_at=%v, want unchanged %s", got.FinishedSeenAt, *seen)
	}
}

func TestReviewerFinishedRunningWithoutStampDoesNotSave(t *testing.T) {
	f := setupFinishGrace(t, false)
	if f.old.FinishedSeenAt != nil {
		t.Fatalf("fixture already has finished_seen_at=%v", f.old.FinishedSeenAt)
	}
	rj := f.old
	saves := 0
	if clearFinishedSeenAt(&rj, true) {
		saves++
	}
	if saves != 0 || rj.FinishedSeenAt != nil {
		t.Fatalf("saves=%d finished_seen_at=%v, want no save and nil stamp", saves, rj.FinishedSeenAt)
	}
	setFinishGraceAgentStatus(t, f, "working")
	f.pendingGrace(t, f.ctx)
	if got := readReviewerJob(t, f.s, f.r, 1); got.FinishedSeenAt != nil {
		t.Fatalf("finished_seen_at=%v, want nil", got.FinishedSeenAt)
	}
}

func setFinishGraceAgentStatus(t *testing.T, f finishGraceFixture, status string) {
	t.Helper()
	f.hub.mu.Lock()
	defer f.hub.mu.Unlock()
	for _, rows := range []string{"panes", "agents"} {
		entries := f.hub.agents[rows].([]any)
		for _, entry := range entries {
			row := entry.(map[string]any)
			if row["name"] == f.old.Label {
				row["agent_status"] = status
			}
		}
	}
}

func TestReviewerFinishGraceGoneAfterNudgeFollowsHandover(t *testing.T) {
	f := setupFinishGrace(t, false)
	f.waitForNudge(t)
	nudged := readReviewerJob(t, f.s, f.r, 1).NudgedAt
	if nudged == nil {
		t.Fatal("idle reviewer was not nudged")
	}

	f.c.t = nudged.Add(nudgeWait + 3*time.Second)
	hideFinishGracePane(f)
	err := f.evaluate(t, f.ctx)
	if rows := auditRows(t, f.s, f.r, "review-result-lost"); len(rows) != 0 {
		t.Fatalf("pane disappearance after nudge emitted lost audit: %v", rows)
	}
	f.noReplacement(t)
	if !errors.Is(err, errPassPending) {
		t.Fatalf("err=%v, want errPassPending", err)
	}

	next := f.quotaHandover(t)
	if got := readReviewerJob(t, f.s, f.r, 1); got.Label != next {
		t.Fatalf("label=%s, want quota successor %s", got.Label, next)
	}
	checkFinishGraceGoneStamp(t, f, nil)
}

func hideFinishGracePane(f finishGraceFixture) {
	f.hub.mu.Lock()
	defer f.hub.mu.Unlock()
	f.hub.agents["panes"] = []any{}
	f.hub.agents["agents"] = []any{}
}

func TestReviewerFinishGraceGoneDuringNudge(t *testing.T) {
	f := setupFinishGrace(t, false)
	f.waitForNudge(t)
	f.c.t = f.c.t.Add(time.Minute)
	goneAt := f.c.t
	hideFinishGracePane(f)
	f.v.got = nil
	f.pendingGrace(t, f.ctx)
	checkFinishGraceGoneStamp(t, f, &goneAt)
	checkFinishGraceRevisit(t, f, goneAt.Add(finishGrace))

	f.c.t = goneAt.Add(finishGrace - time.Second)
	f.v.got = nil
	f.pendingGrace(t, f.ctx)
	checkFinishGraceGoneStamp(t, f, &goneAt)
	checkFinishGraceRevisit(t, f, goneAt.Add(finishGrace))
	rows := auditRows(t, f.s, f.r, "reviewer-finish-grace")
	if len(rows) != 2 || rows[0]["pane_gone"] != nil || rows[1]["pane_gone"] != true || rows[1]["until"] != goneAt.Add(finishGrace).Format(time.RFC3339Nano) {
		t.Fatalf("finish grace audits=%v, want one extension audit", rows)
	}
}

func TestReviewerFinishGraceGoneExtensionExpires(t *testing.T) {
	f := setupFinishGrace(t, false)
	f.pendingGrace(t, f.ctx)
	finishedAt := f.c.t
	hideFinishGracePane(f)
	f.c.t = finishedAt.Add(finishGrace + time.Second)
	goneAt := f.c.t
	f.pendingGrace(t, f.ctx)
	f.c.t = goneAt.Add(finishGrace)
	f.runner.sink.missing = &integrations.JobRecord{State: "claimed", Host: "node-a", PaneID: "p2"}
	if err := f.evaluate(t, f.ctx); !errors.Is(err, errPassPending) {
		t.Fatalf("replacement err=%v, want errPassPending", err)
	}
	got := readReviewerJob(t, f.s, f.r, 1)
	if got.Label == f.old.Label || got.Replacements != 1 {
		t.Fatalf("label=%s replacements=%d, want one replacement", got.Label, got.Replacements)
	}
	closedOnce(t, f.runner.panewireRunner, f.old.Label)
	rows := auditRows(t, f.s, f.r, "review-result-lost")
	if len(f.runner.spawns) != 2 || len(rows) != 1 || rows[0]["collect_error"] != lostPaneFinished {
		t.Fatalf("spawns=%d lost=%v", len(f.runner.spawns), rows)
	}
}

func TestReviewerFinishGraceGoneFlapKeepsFirstSight(t *testing.T) {
	f := setupFinishGrace(t, false)
	f.pendingGrace(t, f.ctx)
	finishedAt := f.c.t
	f.hub.mu.Lock()
	panes, agents := f.hub.agents["panes"], f.hub.agents["agents"]
	f.hub.mu.Unlock()

	f.c.t = finishedAt.Add(time.Second)
	goneAt := f.c.t
	hideFinishGracePane(f)
	f.v.got = nil
	f.pendingGrace(t, f.ctx)
	checkFinishGraceGoneStamp(t, f, &goneAt)
	checkFinishGraceRevisit(t, f, goneAt.Add(finishGrace))

	f.c.t = goneAt.Add(time.Second)
	f.hub.mu.Lock()
	f.hub.agents["panes"], f.hub.agents["agents"] = panes, agents
	f.hub.mu.Unlock()
	f.pendingGrace(t, f.ctx)
	hideFinishGracePane(f)
	f.c.t = f.c.t.Add(time.Second)
	f.v.got = nil
	f.pendingGrace(t, f.ctx)
	checkFinishGraceGoneStamp(t, f, &goneAt)
	checkFinishGraceRevisit(t, f, goneAt.Add(finishGrace))

	rows := auditRows(t, f.s, f.r, "reviewer-finish-grace")
	if len(rows) != 2 || rows[0]["pane_gone"] != nil || rows[0]["until"] != finishedAt.Add(finishGrace).Format(time.RFC3339Nano) ||
		rows[1]["pane_gone"] != true || rows[1]["until"] != goneAt.Add(finishGrace).Format(time.RFC3339Nano) {
		t.Fatalf("finish grace audits=%v, want original and extension audits", rows)
	}

	f.hub.mu.Lock()
	f.hub.agents["panes"], f.hub.agents["agents"] = panes, agents
	f.hub.mu.Unlock()
	setFinishGraceAgentStatus(t, f, "working")
	f.pendingGrace(t, f.ctx)
	if got := readReviewerJob(t, f.s, f.r, 1); got.FinishedSeenAt != nil {
		t.Fatalf("running reviewer retained finished_seen_at=%v", got.FinishedSeenAt)
	}
	checkFinishGraceGoneStamp(t, f, nil)
}

func checkFinishGraceGoneStamp(t *testing.T, f finishGraceFixture, want *time.Time) {
	t.Helper()
	// Read the JSON field so the regression file also compiles on the base.
	raw, err := os.ReadFile(f.s.reviewerJobPath(f.r.Name, 7, 1))
	if err != nil {
		t.Fatal(err)
	}
	var saved struct {
		GoneSeenAt *time.Time `json:"gone_seen_at"`
	}
	if err := json.Unmarshal(raw, &saved); err != nil {
		t.Fatal(err)
	}
	got := saved.GoneSeenAt
	if (got == nil) != (want == nil) || (got != nil && !got.Equal(*want)) {
		t.Fatalf("gone_seen_at=%v, want %v", got, want)
	}
}

func checkFinishGraceRevisit(t *testing.T, f finishGraceFixture, until time.Time) {
	t.Helper()
	if len(f.v.got) != 1 || f.v.got[0].pr != 7 || f.v.got[0].label != f.old.Label || !f.v.got[0].at.Equal(until.Add(revisitMargin)) {
		t.Fatalf("revisits=%v, want %s + revisitMargin", f.v.got, until)
	}
}
