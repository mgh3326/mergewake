package pipeline

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/mergewake/internal/fleetevent"
	"github.com/mgh3326/mergewake/internal/github"
)

func mainRedEvents(t *testing.T, s *Service) []fleetevent.Event {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(s.Config.StateDir, "events", fleetevent.FileName))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	var out []fleetevent.Event
	for _, line := range strings.Split(strings.TrimSpace(string(b)), "\n") {
		var ev fleetevent.Event
		if err := json.Unmarshal([]byte(line), &ev); err != nil {
			t.Fatal(err)
		}
		if ev.Kind == "main_red" {
			out = append(out, ev)
		}
	}
	return out
}

func TestMainRedHeartbeatAndRecovery(t *testing.T) {
	s, _, _, _, r := setup(t)
	now := time.Date(2027, 1, 2, 0, 0, 0, 0, time.UTC)
	s.Now = func() time.Time { return now }
	pass := func(head string, ci github.CI, err error) {
		t.Helper()
		s.finishMainRed(r.Name, head, s.now(), ci, err, true)
	}
	pass(shaA, github.Red, nil)
	now = now.Add(5 * time.Minute)
	pass(shaA, github.Red, nil)
	now = now.Add(6 * time.Minute)
	pass(shaA, github.Red, nil)
	events := mainRedEvents(t, s)
	if len(events) != 2 || events[0].Outcome != "red" || !strings.Contains(events[0].Detail, "red_min=0") || events[1].Outcome != "red" || !strings.Contains(events[1].Detail, "red_min=11") {
		t.Fatalf("red events = %+v", events)
	}

	now = now.Add(50 * time.Minute)
	pass(shaB, github.Pending, nil)
	events = mainRedEvents(t, s)
	if len(events) != 3 || !strings.Contains(events[2].Detail, "red_min=61") {
		t.Fatalf("pending heartbeat = %+v", events)
	}
	var st mainRedState
	if found, err := readMainRedState(s.mainRedFile(r.Name), &st); err != nil || !found || st.Head != shaA || st.Since != now.Add(-61*time.Minute) {
		t.Fatalf("pending state = %+v, found=%v, err=%v", st, found, err)
	}
	now = now.Add(time.Minute)
	pass(shaB, github.Green, nil)
	if _, err := os.Stat(s.mainRedFile(r.Name)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("state after green: %v", err)
	}
	events = mainRedEvents(t, s)
	if len(events) != 4 || events[3].Outcome != "green" || events[3].Reason != "main_green" || !strings.Contains(events[3].Detail, "head="+shaA[:7]) {
		t.Fatalf("green events = %+v", events)
	}
	pass(shaB, github.Green, nil)
	if got := len(mainRedEvents(t, s)); got != 4 {
		t.Fatalf("green after recovery wrote another event: %d", got)
	}
}

func readMainRedState(path string, st *mainRedState) (bool, error) {
	b, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, json.Unmarshal(b, st)
}

func TestMainRedRetainsSinceOnNewRedHeadAndAmbiguousHeartbeat(t *testing.T) {
	s, _, _, _, r := setup(t)
	now := time.Date(2027, 1, 2, 0, 0, 0, 0, time.UTC)
	s.Now = func() time.Time { return now }
	s.finishMainRed(r.Name, shaA, now, github.Red, nil, true)
	var original mainRedState
	if _, err := readMainRedState(s.mainRedFile(r.Name), &original); err != nil {
		t.Fatal(err)
	}
	now = now.Add(61 * time.Minute)
	s.finishMainRed(r.Name, shaB, now, github.Red, nil, true)
	var updated mainRedState
	if _, err := readMainRedState(s.mainRedFile(r.Name), &updated); err != nil || !updated.Since.Equal(original.Since) || updated.Head != shaB {
		t.Fatalf("red head update = %+v, err=%v", updated, err)
	}
	now = now.Add(10 * time.Minute)
	s.finishMainRed(r.Name, shaB, now, github.Pending, github.ErrAmbiguousCheck, true)
	events := mainRedEvents(t, s)
	if len(events) != 3 || !strings.Contains(events[2].Detail, "red_min=71") || !strings.Contains(events[2].Detail, "head="+shaB[:7]) {
		t.Fatalf("ambiguous heartbeat = %+v", events)
	}
	var after mainRedState
	if _, err := readMainRedState(s.mainRedFile(r.Name), &after); err != nil || !after.Since.Equal(original.Since) {
		t.Fatalf("ambiguous changed since: %+v, err=%v", after, err)
	}
}

func TestWatchShadowAndDryRunDoNotWriteMainRedState(t *testing.T) {
	for _, mode := range []struct {
		name string
		opts Options
		act  bool
	}{{"shadow", Options{Shadow: true}, false}, {"dry-run", Options{DryRun: true}, false}, {"acting", Options{}, true}} {
		t.Run(mode.name, func(t *testing.T) {
			s, g, _, _, r := setup(t)
			g.enabled = true
			g.ci = github.Red
			if err := s.Watch(context.Background(), r, mode.opts); err != nil {
				t.Fatal(err)
			}
			if mode.act {
				if _, err := os.Stat(s.mainRedFile(r.Name)); err != nil {
					t.Fatalf("acting main red state missing: %v", err)
				}
				if got := mainRedEvents(t, s); len(got) != 1 || got[0].Outcome != "red" {
					t.Fatalf("acting main red events = %+v", got)
				}
			} else {
				if _, err := os.Stat(s.mainRedFile(r.Name)); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("main red state exists: %v", err)
				}
				if len(mainRedEvents(t, s)) != 0 {
					t.Fatal("shadow or dry run wrote a main red event")
				}
			}
		})
	}
}

func TestMainRedRecoveryRetriesUntilGreenEventIsWritten(t *testing.T) {
	s, _, _, _, r := setup(t)
	now := time.Date(2027, 1, 2, 0, 0, 0, 0, time.UTC)
	s.Now = func() time.Time { return now }
	s.finishMainRed(r.Name, shaA, now, github.Red, nil, true)

	eventsPath := filepath.Join(s.Config.StateDir, "events", fleetevent.FileName)
	if err := os.Remove(eventsPath); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(eventsPath, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(eventsPath, "child"), []byte("x"), 0600); err != nil {
		t.Fatal(err)
	}
	now = now.Add(17 * time.Minute)
	s.finishMainRed(r.Name, shaA, now, github.Green, nil, true)
	var recovered mainRedState
	if found, err := readMainRedState(s.mainRedFile(r.Name), &recovered); err != nil || !found || !recovered.Recovered.Equal(now) {
		t.Fatalf("recovery state = %+v found=%v err=%v", recovered, found, err)
	}
	if err := os.RemoveAll(eventsPath); err != nil {
		t.Fatal(err)
	}
	now = now.Add(23 * time.Minute)
	s.finishMainRed(r.Name, shaA, now, github.Green, nil, true)
	if _, err := os.Stat(s.mainRedFile(r.Name)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("state after written recovery: %v", err)
	}
	events := mainRedEvents(t, s)
	if len(events) != 1 || events[0].Outcome != "green" || !strings.Contains(events[0].Detail, "red_min=17") {
		t.Fatalf("recovery events = %+v", events)
	}
	s.finishMainRed(r.Name, shaA, now, github.Green, nil, true)
	if got := len(mainRedEvents(t, s)); got != 1 {
		t.Fatalf("third green pass wrote an event: %d", got)
	}
}

func TestMainRedAfterRecoveryStartsNewEpisode(t *testing.T) {
	s, _, _, _, r := setup(t)
	now := time.Date(2027, 1, 2, 0, 0, 0, 0, time.UTC)
	s.Now = func() time.Time { return now }
	oldSince := now.Add(-time.Hour)
	if err := os.MkdirAll(filepath.Dir(s.mainRedFile(r.Name)), 0700); err != nil {
		t.Fatal(err)
	}
	if err := jsonWriteMainRed(s.mainRedFile(r.Name), mainRedState{Since: oldSince, Head: shaB, Recovered: now.Add(-time.Minute), Reported: oldSince}); err != nil {
		t.Fatal(err)
	}
	s.finishMainRed(r.Name, shaA, now, github.Red, nil, true)
	var got mainRedState
	if found, err := readMainRedState(s.mainRedFile(r.Name), &got); err != nil || !found || !got.Since.Equal(now) || !got.Recovered.IsZero() {
		t.Fatalf("new red episode = %+v found=%v err=%v", got, found, err)
	}
}

func jsonWriteMainRed(path string, st mainRedState) error {
	b, err := json.Marshal(st)
	if err != nil {
		return err
	}
	return os.WriteFile(path, b, 0600)
}

type mainRedCheckHook struct {
	GitHub
	ci    github.CI
	check func()
}

func (g mainRedCheckHook) Check(context.Context, string, string, []string) (github.CI, error) {
	g.check()
	return g.ci, nil
}

func TestMainRedLatePendingPassKeepsClosedEpisodeClosed(t *testing.T) {
	s, _, _, _, r := setup(t)
	g := s.GH.(*fakeGH)
	g.enabled = true
	now := time.Date(2027, 1, 2, 0, 0, 0, 0, time.UTC)
	s.Now = func() time.Time { return now }
	s.finishMainRed(r.Name, shaA, now, github.Red, nil, true)
	s.GH = mainRedCheckHook{GitHub: s.GH, ci: github.Pending, check: func() {
		// The pending pass has started its CI check. A green pass completes and
		// closes the episode before that pending result returns.
		now = now.Add(time.Minute)
		s.finishMainRed(r.Name, shaA, now, github.Green, nil, true)
	}}
	if err := s.Watch(context.Background(), r, Options{}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(s.mainRedFile(r.Name)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("late pending pass recreated state: %v", err)
	}
	if got := mainRedEvents(t, s); len(got) != 2 || got[0].Outcome != "red" || got[1].Outcome != "green" {
		t.Fatalf("late pending pass events = %+v", got)
	}
}

func TestMainRedLateGreenPassKeepsEpisodeStartedDuringCheck(t *testing.T) {
	s, g, _, _, r := setup(t)
	g.enabled = true
	now := time.Date(2027, 1, 2, 0, 0, 0, 0, time.UTC)
	s.Now = func() time.Time { return now }
	s.GH = mainRedCheckHook{GitHub: s.GH, ci: github.Green, check: func() {
		now = now.Add(time.Minute)
		s.finishMainRed(r.Name, shaB, now, github.Red, nil, true)
	}}
	if err := s.Watch(context.Background(), r, Options{}); err != nil {
		t.Fatal(err)
	}
	var got mainRedState
	if found, err := readMainRedState(s.mainRedFile(r.Name), &got); err != nil || !found || !got.Since.Equal(now) || got.Head != shaB {
		t.Fatalf("new red episode was closed by late green: %+v found=%v err=%v", got, found, err)
	}
	if events := mainRedEvents(t, s); len(events) != 1 || events[0].Outcome != "red" {
		t.Fatalf("events after late green = %+v", events)
	}
}

func TestDeployStreamDoesNotWriteMainRedEvent(t *testing.T) {
	s, g, _, r, _ := deploySetup(t)
	g.checkNames[shaC]["CI"] = github.Green
	g.checkNames[shaC]["deploy-ok"] = github.Red
	if err := s.Watch(context.Background(), r, Options{}); err != nil {
		t.Fatal(err)
	}
	if got := len(mainRedEvents(t, s)); got != 0 {
		t.Fatalf("red deploy stream wrote main-red event: %d", got)
	}
}

func TestWatchMainRedStateFailuresPreservePassAndDecision(t *testing.T) {
	watch := func(t *testing.T, mode string) (string, []byte, bool) {
		t.Helper()
		s, g, _, _, r := setup(t)
		g.enabled = true
		g.ci = github.Red
		stateFile := s.mainRedFile(r.Name)
		if mode == "corrupt" {
			if err := os.MkdirAll(filepath.Dir(stateFile), 0700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(stateFile, []byte("{broken"), 0600); err != nil {
				t.Fatal(err)
			}
		} else if mode == "unusable" {
			if err := os.MkdirAll(stateFile, 0700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(stateFile, "child"), []byte("x"), 0600); err != nil {
				t.Fatal(err)
			}
		}
		err := s.Watch(context.Background(), r, Options{})
		info, stateErr := os.Stat(stateFile)
		if stateErr != nil && !errors.Is(stateErr, os.ErrNotExist) {
			t.Fatal(stateErr)
		}
		decision, readErr := os.ReadFile(filepath.Join(s.state(r.Name), "decisions.jsonl"))
		if readErr != nil {
			t.Fatal(readErr)
		}
		return errorString(err), normalizeWatchDecision(t, decision), stateErr == nil && info.Mode().IsRegular()
	}
	baselineErr, baselineDecision, baselineCreated := watch(t, "clean")
	if !baselineCreated {
		t.Fatal("clean red pass did not create main-red.json")
	}
	for _, mode := range []string{"corrupt", "unusable"} {
		err, decision, _ := watch(t, mode)
		if err != baselineErr || string(decision) != string(baselineDecision) {
			t.Fatalf("%s state changed pass: err %q (want %q), decision %q (want %q)", mode, err, baselineErr, decision, baselineDecision)
		}
	}
}

func normalizeWatchDecision(t *testing.T, data []byte) []byte {
	t.Helper()
	var row map[string]json.RawMessage
	for _, line := range bytes.Split(bytes.TrimSpace(data), []byte("\n")) {
		var candidate map[string]json.RawMessage
		if err := json.Unmarshal(line, &candidate); err != nil {
			t.Fatal(err)
		}
		var command string
		if err := json.Unmarshal(candidate["command"], &command); err != nil {
			t.Fatal(err)
		}
		if command == auditWatch {
			row = candidate
			break
		}
	}
	if row == nil {
		t.Fatal("watch decision row not found")
	}
	delete(row, "time")
	normalized, err := json.Marshal(row)
	if err != nil {
		t.Fatal(err)
	}
	return normalized
}

func errorString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}
