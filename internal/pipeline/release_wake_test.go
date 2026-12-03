package pipeline

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/mergewake/internal/config"
	"github.com/mgh3326/mergewake/internal/fsutil"
	"github.com/mgh3326/mergewake/internal/github"
	"github.com/mgh3326/mergewake/internal/integrations"
)

func releaseWakeSetup(t *testing.T, release github.Release, status string) (*Service, *fakeGH, *fakeNotifier, config.Repo, *time.Time) {
	t.Helper()
	now := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	g := &fakeGH{latestRelease: release, releaseCommitSHA: shaA, releaseStatuses: []github.CommitStatus{{Context: "deploy-ok", State: status}}, messages: map[string]string{}}
	n := &fakeNotifier{}
	r := config.Repo{Name: "example/project", ReleaseWake: &config.RepoReleaseWake{RequireStatus: []string{"deploy-ok"}}}
	s := &Service{Config: config.Config{StateDir: t.TempDir()}, GH: g, Notifier: n, Out: io.Discard, Now: func() time.Time { return now }}
	return s, g, n, r, &now
}

func release(tag string, draft, prerelease bool) github.Release {
	return github.Release{TagName: tag, Draft: draft, Prerelease: prerelease, PublishedAt: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC), HTMLURL: "https://github.com/example/project/releases/tag/" + tag}
}

func setAnnounced(t *testing.T, s *Service, r config.Repo, tag string) {
	t.Helper()
	if err := fsutil.WriteJSON(filepath.Join(s.state(r.Name), "release-wake.json"), releaseWakeState{LastAnnouncedTag: tag}); err != nil {
		t.Fatal(err)
	}
}

func TestReleaseWakeAnnouncesNewLatestOnceAndSurvivesRestart(t *testing.T) {
	s, g, n, r, now := releaseWakeSetup(t, release("v1.0.0", false, false), "success")
	if err := s.ReleaseWakePass(context.Background(), r, Options{}); err != nil {
		t.Fatal(err)
	}
	if n.count != 0 {
		t.Fatalf("bootstrap emitted: %+v", n.events)
	}
	g.latestRelease = release("v1.0.1", false, false)
	*now = now.Add(2 * time.Minute)
	if err := s.ReleaseWakePass(context.Background(), r, Options{}); err != nil {
		t.Fatal(err)
	}
	if n.count != 1 {
		t.Fatalf("events: %+v", n.events)
	}
	event := n.events[0]
	if event.ID != "mergewake-deployable-6578616d706c65-70726f6a656374-76312e302e31" || event.Lane != r.Lane || event.Type != "order" || event.Priority != "normal" {
		t.Fatalf("event metadata: %+v", event)
	}
	want := "[mergewake] DEPLOYABLE example/project v1.0.1 (aaaaaaa) | deploy-ok=success | release https://github.com/example/project/releases/tag/v1.0.1"
	if event.Text != want {
		t.Fatalf("text = %q, want %q", event.Text, want)
	}
	*now = now.Add(2 * time.Minute)
	if err := s.ReleaseWakePass(context.Background(), r, Options{}); err != nil {
		t.Fatal(err)
	}
	restarted := &Service{Config: s.Config, GH: g, Notifier: n, Out: io.Discard, Now: func() time.Time { return *now }}
	*now = now.Add(2 * time.Minute)
	if err := restarted.ReleaseWakePass(context.Background(), r, Options{}); err != nil {
		t.Fatal(err)
	}
	if n.count != 1 {
		t.Fatalf("repeat or restart emitted: %+v", n.events)
	}
	rows := auditRows(t, s, r, "release-wake")
	if len(rows) != 1 {
		t.Fatalf("audit rows: %v", rows)
	}
}

func TestReleaseWakeWaitsForPendingStatus(t *testing.T) {
	s, g, n, r, now := releaseWakeSetup(t, release("v1.0.0", false, false), "success")
	if err := s.ReleaseWakePass(context.Background(), r, Options{}); err != nil {
		t.Fatal(err)
	}
	setAnnounced(t, s, r, "v1.0.0")
	g.latestRelease = release("v1.0.1", false, false)
	g.releaseStatuses = []github.CommitStatus{{Context: "deploy-ok", State: "pending"}}
	*now = now.Add(2 * time.Minute)
	if err := s.ReleaseWakePass(context.Background(), r, Options{}); err != nil {
		t.Fatal(err)
	}
	if n.count != 0 {
		t.Fatalf("pending emitted: %+v", n.events)
	}
	*now = now.Add(4 * time.Minute)
	g.releaseStatuses = []github.CommitStatus{{Context: "deploy-ok", State: "success"}}
	if err := s.ReleaseWakePass(context.Background(), r, Options{}); err != nil {
		t.Fatal(err)
	}
	if n.count != 0 || g.releaseStatusCalls != 2 {
		t.Fatalf("status re-read before five minutes: calls=%d events=%+v", g.releaseStatusCalls, n.events)
	}
	*now = now.Add(time.Minute)
	if err := s.ReleaseWakePass(context.Background(), r, Options{}); err != nil {
		t.Fatal(err)
	}
	if n.count != 0 {
		t.Fatalf("green candidate emitted before a fresh latest-release read: %+v", n.events)
	}
	*now = now.Add(time.Minute)
	if err := s.ReleaseWakePass(context.Background(), r, Options{}); err != nil {
		t.Fatal(err)
	}
	if n.count != 1 {
		t.Fatalf("success did not emit: %+v", n.events)
	}
}

func TestReleaseWakeSkipsCandidateSupersededBeforeItQualifies(t *testing.T) {
	s, g, n, r, now := releaseWakeSetup(t, release("v1.0.0", false, false), "success")
	if err := s.ReleaseWakePass(context.Background(), r, Options{}); err != nil {
		t.Fatal(err)
	}
	setAnnounced(t, s, r, "v1.0.0")
	g.latestRelease = release("v1.0.1", false, false)
	g.releaseStatuses = []github.CommitStatus{{Context: "deploy-ok", State: "pending"}}
	*now = now.Add(2 * time.Minute)
	if err := s.ReleaseWakePass(context.Background(), r, Options{}); err != nil {
		t.Fatal(err)
	}
	*now = now.Add(2 * time.Minute)
	if err := s.ReleaseWakePass(context.Background(), r, Options{}); err != nil {
		t.Fatal(err)
	}
	*now = now.Add(2 * time.Minute)
	if err := s.ReleaseWakePass(context.Background(), r, Options{}); err != nil {
		t.Fatal(err)
	}
	*now = now.Add(time.Minute)
	g.releaseStatuses = []github.CommitStatus{{Context: "deploy-ok", State: "success"}}
	if err := s.ReleaseWakePass(context.Background(), r, Options{}); err != nil {
		t.Fatal(err)
	}
	if n.count != 0 {
		t.Fatalf("candidate qualified without latest refresh: %+v", n.events)
	}
	*now = now.Add(time.Minute)
	g.latestRelease = release("v1.0.2", false, false)
	if err := s.ReleaseWakePass(context.Background(), r, Options{}); err != nil {
		t.Fatal(err)
	}
	if n.count != 1 || !strings.Contains(n.events[0].Text, " v1.0.2 ") {
		t.Fatalf("superseded candidate was announced: %+v", n.events)
	}
}

func TestReleaseWakeRequiresEveryConfiguredStatus(t *testing.T) {
	s, g, n, r, now := releaseWakeSetup(t, release("v1.0.0", false, false), "success")
	r.ReleaseWake.RequireStatus = []string{"deploy-ok", "signed"}
	g.releaseStatuses = []github.CommitStatus{{Context: "deploy-ok", State: "success"}, {Context: "signed", State: "pending"}}
	if err := s.ReleaseWakePass(context.Background(), r, Options{}); err != nil {
		t.Fatal(err)
	}
	if n.count != 0 {
		t.Fatalf("incomplete required statuses emitted: %+v", n.events)
	}
	setAnnounced(t, s, r, "v1.0.0")
	g.latestRelease = release("v1.0.1", false, false)
	*now = now.Add(2 * time.Minute)
	if err := s.ReleaseWakePass(context.Background(), r, Options{}); err != nil {
		t.Fatal(err)
	}
	if n.count != 0 {
		t.Fatalf("pending context emitted: %+v", n.events)
	}
	*now = now.Add(5 * time.Minute)
	g.releaseStatuses = []github.CommitStatus{{Context: "deploy-ok", State: "success"}, {Context: "signed", State: "success"}}
	if err := s.ReleaseWakePass(context.Background(), r, Options{}); err != nil {
		t.Fatal(err)
	}
	if n.count != 1 || n.events[0].Text != "[mergewake] DEPLOYABLE example/project v1.0.1 (aaaaaaa) | deploy-ok=success, signed=success | release https://github.com/example/project/releases/tag/v1.0.1" {
		t.Fatalf("event=%+v", n.events)
	}
}

func TestReleaseWakeSkipsDraftPrereleaseAndOlderTag(t *testing.T) {
	for _, tc := range []struct {
		name    string
		release github.Release
	}{
		{"draft", release("v1.2.1", true, false)},
		{"prerelease", release("v1.2.2", false, true)},
		{"equal", release("v1.2.0", false, false)},
		{"older", release("v1.1.9", false, false)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, _, n, r, now := releaseWakeSetup(t, tc.release, "success")
			setAnnounced(t, s, r, "v1.2.0")
			if err := s.ReleaseWakePass(context.Background(), r, Options{}); err != nil {
				t.Fatal(err)
			}
			if n.count != 0 {
				t.Fatalf("events: %+v", n.events)
			}
			*now = now.Add(2 * time.Minute)
			if err := s.ReleaseWakePass(context.Background(), r, Options{}); err != nil {
				t.Fatal(err)
			}
			if n.count != 0 {
				t.Fatalf("events: %+v", n.events)
			}
		})
	}
}

func TestReleaseWakeRetriesEmitWithoutAdvancingState(t *testing.T) {
	s, g, n, r, now := releaseWakeSetup(t, release("v1.0.0", false, false), "success")
	if err := s.ReleaseWakePass(context.Background(), r, Options{}); err != nil {
		t.Fatal(err)
	}
	g.latestRelease = release("v1.0.1", false, false)
	setAnnounced(t, s, r, "v1.0.0")
	n.err = errors.New("emit failed")
	*now = now.Add(2 * time.Minute)
	if err := s.ReleaseWakePass(context.Background(), r, Options{}); err == nil {
		t.Fatal("failed emit returned nil")
	}
	var state releaseWakeState
	if _, err := fsutil.ReadJSON(filepath.Join(s.state(r.Name), "release-wake.json"), &state); err != nil || state.LastAnnouncedTag != "v1.0.0" {
		t.Fatalf("state after failed emit = %+v, %v", state, err)
	}
	n.err = nil
	*now = now.Add(2 * time.Minute)
	if err := s.ReleaseWakePass(context.Background(), r, Options{}); err != nil {
		t.Fatal(err)
	}
	if n.count != 1 || n.events[0].ID != "mergewake-deployable-6578616d706c65-70726f6a656374-76312e302e31" {
		t.Fatalf("retry event: %+v", n.events)
	}
	if _, err := fsutil.ReadJSON(filepath.Join(s.state(r.Name), "release-wake.json"), &state); err != nil || state.LastAnnouncedTag != "v1.0.1" {
		t.Fatalf("state after successful emit = %+v, %v", state, err)
	}
}

type releaseWakeNotifier struct {
	attempts []integrations.Event
	failures int
}

func (n *releaseWakeNotifier) Notify(_ context.Context, event integrations.Event) error {
	n.attempts = append(n.attempts, event)
	if n.failures > 0 {
		n.failures--
		return errors.New("emit failed")
	}
	return nil
}

func TestReleaseWakeRechecksSuccessfulStatusBeforeRetry(t *testing.T) {
	s, g, _, r, now := releaseWakeSetup(t, release("v1.0.0", false, false), "success")
	if err := s.ReleaseWakePass(context.Background(), r, Options{}); err != nil {
		t.Fatal(err)
	}
	setAnnounced(t, s, r, "v1.0.0")
	g.latestRelease = release("v1.0.1", false, false)
	g.releaseStatuses = []github.CommitStatus{{Context: "deploy-ok", State: "success"}}
	n := &releaseWakeNotifier{failures: 1}
	s.Notifier = n
	*now = now.Add(2 * time.Minute)
	if err := s.ReleaseWakePass(context.Background(), r, Options{}); err == nil {
		t.Fatal("initial emit failure returned nil")
	}
	g.releaseStatuses = []github.CommitStatus{{Context: "deploy-ok", State: "failure"}}
	*now = now.Add(time.Minute)
	if err := s.ReleaseWakePass(context.Background(), r, Options{}); err != nil {
		t.Fatal(err)
	}
	if len(n.attempts) != 1 {
		t.Fatalf("stale green status retried before refresh: %+v", n.attempts)
	}
	*now = now.Add(time.Minute)
	if err := s.ReleaseWakePass(context.Background(), r, Options{}); err != nil {
		t.Fatal(err)
	}
	if len(n.attempts) != 1 {
		t.Fatalf("failed status was announced: %+v", n.attempts)
	}
	g.releaseStatuses = []github.CommitStatus{{Context: "deploy-ok", State: "success"}}
	*now = now.Add(5 * time.Minute)
	if err := s.ReleaseWakePass(context.Background(), r, Options{}); err != nil {
		t.Fatal(err)
	}
	if len(n.attempts) != 2 || n.attempts[0].ID != n.attempts[1].ID {
		t.Fatalf("retry IDs differ or event missing: %+v", n.attempts)
	}
}

func TestReleaseWakeUsesStatusForResolvedTagCommit(t *testing.T) {
	s, g, n, r, now := releaseWakeSetup(t, release("v1.0.1", false, false), "pending")
	setAnnounced(t, s, r, "v1.0.0")
	g.releaseCommits = map[string]string{"v1.0.1": shaA}
	g.releaseStatusesByRef = map[string][]github.CommitStatus{
		shaA:     {{Context: "deploy-ok", State: "pending"}},
		"v1.0.1": {{Context: "deploy-ok", State: "pending"}},
	}
	if err := s.ReleaseWakePass(context.Background(), r, Options{}); err != nil {
		t.Fatal(err)
	}
	*now = now.Add(2 * time.Minute)
	if err := s.ReleaseWakePass(context.Background(), r, Options{}); err != nil {
		t.Fatal(err)
	}
	*now = now.Add(2 * time.Minute)
	if err := s.ReleaseWakePass(context.Background(), r, Options{}); err != nil {
		t.Fatal(err)
	}
	g.releaseCommits["v1.0.1"] = shaB
	g.releaseStatusesByRef[shaA] = []github.CommitStatus{{Context: "deploy-ok", State: "pending"}}
	g.releaseStatusesByRef[shaB] = []github.CommitStatus{{Context: "deploy-ok", State: "success"}}
	g.releaseStatusesByRef["v1.0.1"] = []github.CommitStatus{{Context: "deploy-ok", State: "success"}}
	*now = now.Add(time.Minute)
	if err := s.ReleaseWakePass(context.Background(), r, Options{}); err != nil {
		t.Fatal(err)
	}
	if n.count == 0 {
		*now = now.Add(time.Minute)
		if err := s.ReleaseWakePass(context.Background(), r, Options{}); err != nil {
			t.Fatal(err)
		}
	}
	if n.count != 1 || !strings.Contains(n.events[0].Text, "(bbbbbbb)") {
		t.Fatalf("event did not name the commit whose status was checked: %+v", n.events)
	}
}

func TestReleaseWakeEventIDsDistinguishAmbiguousRepoNames(t *testing.T) {
	ids := map[string]bool{}
	for _, repo := range []string{"a-b/c", "a/b-c"} {
		s, _, n, r, _ := releaseWakeSetup(t, release("v1.0.1", false, false), "success")
		r.Name = repo
		r.ReleaseWake.Lane = "shared-design"
		setAnnounced(t, s, r, "v1.0.0")
		if err := s.ReleaseWakePass(context.Background(), r, Options{}); err != nil {
			t.Fatal(err)
		}
		if n.count != 1 {
			t.Fatalf("repo %s emitted %d events", repo, n.count)
		}
		ids[n.events[0].ID] = true
	}
	if len(ids) != 2 {
		t.Fatalf("ambiguous repository names shared event ID: %v", ids)
	}
}

func TestReleaseWakeIDChangeDoesNotReannounceStoredTag(t *testing.T) {
	s, _, n, r, _ := releaseWakeSetup(t, release("v1.0.1", false, false), "success")
	setAnnounced(t, s, r, "v1.0.1")
	if err := s.ReleaseWakePass(context.Background(), r, Options{}); err != nil {
		t.Fatal(err)
	}
	if n.count != 0 {
		t.Fatalf("stored tag was reannounced after ID change: %+v", n.events)
	}
}

func TestReleaseWakeBootstrapRecordsWithoutEmitting(t *testing.T) {
	s, _, n, r, _ := releaseWakeSetup(t, release("v2.3.4", false, false), "success")
	if err := s.ReleaseWakePass(context.Background(), r, Options{}); err != nil {
		t.Fatal(err)
	}
	var state releaseWakeState
	if _, err := fsutil.ReadJSON(filepath.Join(s.state(r.Name), "release-wake.json"), &state); err != nil || state.LastAnnouncedTag != "v2.3.4" {
		t.Fatalf("bootstrap state = %+v, %v", state, err)
	}
	if n.count != 0 {
		t.Fatalf("bootstrap emitted: %+v", n.events)
	}
}

func TestReleaseWakeShadowAndDryRunDoNotEmitOrPersist(t *testing.T) {
	for _, opts := range []Options{{Shadow: true}, {DryRun: true}} {
		s, _, n, r, _ := releaseWakeSetup(t, release("v1.0.1", false, false), "success")
		if err := s.ReleaseWakePass(context.Background(), r, opts); err != nil {
			t.Fatal(err)
		}
		if n.count != 0 {
			t.Fatalf("options %+v emitted: %+v", opts, n.events)
		}
		if _, err := os.Stat(filepath.Join(s.state(r.Name), "release-wake.json")); !os.IsNotExist(err) {
			t.Fatalf("options %+v persisted state: %v", opts, err)
		}
	}
}

func TestReleaseWakeStatusTextKeepsRequiredOrder(t *testing.T) {
	got := releaseStatusesText(map[string]string{"z": "success", "a": "success"}, []string{"z", "a"})
	if strings.Join(strings.Fields(got), " ") != "z=success, a=success" {
		t.Fatalf("status text %q", got)
	}
}

// inboxNotifier answers the lane inbox read with the event IDs it holds, as
// integrations.Panewire does for events the lane already received.
type inboxNotifier struct {
	fakeNotifier
	held    map[string]bool
	readErr error
}

func (n *inboxNotifier) AckedEvents(_ context.Context, _ string) (map[string]bool, error) {
	if n.readErr != nil {
		return nil, n.readErr
	}
	out := map[string]bool{}
	for id := range n.held {
		out[id] = true
	}
	return out, nil
}

func TestReleaseWakeUpgradeSendsNoSecondOrderForLegacyDeliveredEvent(t *testing.T) {
	s, _, _, r, _ := releaseWakeSetup(t, release("v1.0.1", false, false), "success")
	inbox := &inboxNotifier{held: map[string]bool{"mergewake-deployable-example-project-v1.0.1": true}}
	s.Notifier = inbox
	setAnnounced(t, s, r, "v1.0.0")
	if err := s.ReleaseWakePass(context.Background(), r, Options{}); err != nil {
		t.Fatal(err)
	}
	if inbox.count != 0 {
		t.Fatalf("second order sent after the legacy event was delivered: %+v", inbox.events)
	}
	state := releaseWakeState{}
	if _, err := fsutil.ReadJSON(filepath.Join(s.state(r.Name), "release-wake.json"), &state); err != nil {
		t.Fatal(err)
	}
	if state.LastAnnouncedTag != "v1.0.1" {
		t.Fatalf("LastAnnouncedTag = %q, want v1.0.1", state.LastAnnouncedTag)
	}
}

func TestReleaseWakeUnreadableInboxSendsNothingAndRetries(t *testing.T) {
	s, _, _, r, _ := releaseWakeSetup(t, release("v1.0.1", false, false), "success")
	inbox := &inboxNotifier{readErr: errors.New("inbox unavailable")}
	s.Notifier = inbox
	setAnnounced(t, s, r, "v1.0.0")
	if err := s.ReleaseWakePass(context.Background(), r, Options{}); err == nil {
		t.Fatal("want the inbox read error, got nil")
	}
	if inbox.count != 0 {
		t.Fatalf("order sent without reading the lane inbox: %+v", inbox.events)
	}
	state := releaseWakeState{}
	if _, err := fsutil.ReadJSON(filepath.Join(s.state(r.Name), "release-wake.json"), &state); err != nil {
		t.Fatal(err)
	}
	if state.LastAnnouncedTag != "v1.0.0" {
		t.Fatalf("LastAnnouncedTag = %q, want v1.0.0 so the next pass retries", state.LastAnnouncedTag)
	}
}
