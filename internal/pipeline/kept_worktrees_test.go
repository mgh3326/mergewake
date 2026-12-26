package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/mergewake/internal/config"
	"github.com/mgh3326/mergewake/internal/fsutil"
	"github.com/mgh3326/mergewake/internal/github"
	"github.com/mgh3326/mergewake/internal/integrations"
)

// keptNow is the pass clock. Its local date is a day after its UTC date.
var (
	keptNow   = time.Date(2026, 12, 24, 8, 30, 0, 0, time.FixedZone("KST", 9*3600))
	keptToday = "2026-12-23"
)

const keptDocKey = "mergewake/kept-worktrees/example-project"

// keptSink records the report's document writes; other keys pass unrecorded.
type keptSink struct {
	*jobSink
	// tried holds every write's key, docs the bodies that landed.
	tried, docs []string
	err         error
	// on, when set, sees each write's context and can fail it.
	on func(context.Context) error
}

func (s *keptSink) Record(ctx context.Context, key string, data []byte) error {
	if !strings.HasPrefix(key, "mergewake/kept-worktrees/") {
		return nil
	}
	s.tried = append(s.tried, key)
	if s.on != nil {
		if err := s.on(ctx); err != nil {
			return err
		}
	}
	if s.err != nil {
		return s.err
	}
	s.docs = append(s.docs, string(data))
	return nil
}

type keptFix struct {
	s     *Service
	sink  *keptSink
	notes *laneFailNotifier
	repo  config.Repo
}

func newKeptFix(t *testing.T) *keptFix {
	t.Helper()
	f := &keptFix{sink: &keptSink{jobSink: &jobSink{}}, notes: &laneFailNotifier{},
		repo: config.Repo{Name: "example/project", Lane: "project-design"}}
	f.s = &Service{Config: config.Config{StateDir: t.TempDir()}, Sink: f.sink, Notifier: f.notes,
		Now: func() time.Time { return keptNow }}
	return f
}

func (f *keptFix) statePath() string {
	return filepath.Join(f.s.state(f.repo.Name), "kept-worktrees.json")
}

func (f *keptFix) run() []error { return f.s.reportKeptWorktrees(context.Background(), f.repo) }

// keptEntry is an entry first seen age ago and last seen lastAge ago.
func keptEntry(age, lastAge time.Duration, reason string) workerSeenEntry {
	return workerSeenEntry{Branch: "wk/x", PR: 7, Reason: reason,
		FirstSeen: keptNow.Add(-age).UTC(), LastSeen: keptNow.Add(-lastAge).UTC()}
}

func keptRecord(hosts map[string]map[string]workerSeenEntry) workerSeen {
	v := workerSeen{Hosts: map[string]workerSeenHost{}}
	for name, entries := range hosts {
		v.Hosts[name] = workerSeenHost{ListedAt: keptNow.Add(-time.Hour).UTC(), Entries: entries}
	}
	return v
}

func writeKeptJSON(t *testing.T, path string, v any) {
	t.Helper()
	if err := fsutil.WriteJSON(path, v); err != nil {
		t.Fatal(err)
	}
}

// keptBytes is the file's text, "" when it does not exist.
func keptBytes(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		t.Fatal(err)
	}
	return string(b)
}

// keptPaths are the paths of the document's table rows, in order.
func keptPaths(doc string) []string {
	var out []string
	for line := range strings.Lines(doc) {
		if rest, ok := strings.CutPrefix(line, "| /"); ok {
			path, _, _ := strings.Cut(rest, " |")
			out = append(out, "/"+path)
		}
	}
	return out
}

// One case per row 1 to 7 of hk 9985's table.
func TestKeptWorktreeRules(t *testing.T) {
	const day = 24 * time.Hour
	overdue, fresh := keptEntry(3*day, time.Hour, "dirty"), keptEntry(time.Hour, time.Hour, "dirty")
	older := keptEntry(5*day, time.Hour, "dirty")
	yesterday := func(listed int, notified map[string]time.Time) *keptWorktrees {
		return &keptWorktrees{Day: "2026-12-22", Listed: listed, Notified: notified}
	}
	record := func(entries map[string]workerSeenEntry) *workerSeen {
		v := keptRecord(map[string]map[string]workerSeenEntry{"node": entries})
		return &v
	}
	one := record(map[string]workerSeenEntry{"/work/a.wt": overdue})
	none := map[string]time.Time{}
	for _, tc := range []struct {
		name  string
		state *keptWorktrees
		seen  *workerSeen
		// badSeen is "decode" or "read" for a seen file that cannot be used.
		badSeen string
		written bool
		paths   []string
		events  int
		errs    int
		// want is nil when the state file must stay as it is.
		want *keptWorktrees
	}{
		{name: "row 1 day is today", state: &keptWorktrees{Day: keptToday, Listed: 1, Notified: none}, seen: one},
		{name: "row 2 no seen file", state: yesterday(1, none)},
		{name: "row 2 no seen file, no state"},
		{name: "row 3 seen file does not decode", state: yesterday(1, none), badSeen: "decode", errs: 1},
		{name: "row 3 seen file cannot be read", state: yesterday(1, none), badSeen: "read", errs: 1},
		{name: "row 4 nothing kept, no state", seen: record(nil),
			want: &keptWorktrees{Day: keptToday, Notified: none}},
		{name: "row 4 nothing kept, none listed before", state: yesterday(0, none), seen: record(nil),
			want: &keptWorktrees{Day: keptToday, Notified: none}},
		{name: "row 5 nothing kept any more", state: yesterday(2, map[string]time.Time{keptKey("node", "/work/a.wt"): overdue.FirstSeen}),
			seen: record(nil), written: true, want: &keptWorktrees{Day: keptToday, Notified: none}},
		{
			name: "row 6 none newly overdue",
			state: yesterday(3, map[string]time.Time{
				keptKey("node", "/work/a.wt"):    older.FirstSeen,
				keptKey("node", "/work/gone.wt"): older.FirstSeen,
				// The path went and came back: its first_seen is another.
				keptKey("node", "/work/b.wt"): older.FirstSeen,
			}),
			seen:    record(map[string]workerSeenEntry{"/work/a.wt": older, "/work/b.wt": fresh}),
			written: true,
			paths:   []string{"/work/a.wt", "/work/b.wt"},
			want: &keptWorktrees{Day: keptToday, Listed: 2,
				Notified: map[string]time.Time{keptKey("node", "/work/a.wt"): older.FirstSeen}},
		},
		{
			name: "row 7 some newly overdue",
			state: yesterday(1, map[string]time.Time{
				keptKey("node", "/work/c.wt"):    older.FirstSeen,
				keptKey("node", "/work/gone.wt"): older.FirstSeen,
			}),
			seen:    record(map[string]workerSeenEntry{"/work/a.wt": fresh, "/work/b.wt": overdue, "/work/c.wt": older, "/work/d.wt": overdue}),
			written: true,
			// Oldest first, then by path.
			paths:  []string{"/work/c.wt", "/work/b.wt", "/work/d.wt", "/work/a.wt"},
			events: 1,
			want: &keptWorktrees{Day: keptToday, Listed: 4, Notified: map[string]time.Time{
				keptKey("node", "/work/b.wt"): overdue.FirstSeen,
				keptKey("node", "/work/c.wt"): older.FirstSeen,
				keptKey("node", "/work/d.wt"): overdue.FirstSeen,
			}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newKeptFix(t)
			if tc.state != nil {
				writeKeptJSON(t, f.statePath(), tc.state)
			}
			seenPath := f.s.workerSeenPath(f.repo.Name)
			switch {
			case tc.seen != nil:
				writeKeptJSON(t, seenPath, tc.seen)
			case tc.badSeen == "decode":
				writeCorrupt(t, seenPath)
			case tc.badSeen == "read":
				if err := os.MkdirAll(seenPath, 0o700); err != nil {
					t.Fatal(err)
				}
			}
			before := keptBytes(t, f.statePath())

			errs := f.run()
			if len(errs) != tc.errs {
				t.Fatalf("errors %v, want %d", errs, tc.errs)
			}
			if written := len(f.sink.docs) == 1; written != tc.written || len(f.sink.docs) > 1 {
				t.Fatalf("documents %q, want written %v", f.sink.docs, tc.written)
			}
			if tc.written {
				if f.sink.tried[0] != keptDocKey {
					t.Fatalf("document key %q", f.sink.tried[0])
				}
				doc := f.sink.docs[0]
				if got := keptPaths(doc); !slices.Equal(got, tc.paths) {
					t.Fatalf("document paths %v, want %v\n%s", got, tc.paths, doc)
				}
				if saysNone := strings.Contains(doc, "보관 중인 워크트리가 없습니다."); saysNone != (len(tc.paths) == 0) {
					t.Fatalf("says none is kept: %v\n%s", saysNone, doc)
				}
			}
			if len(f.notes.events) != tc.events {
				t.Fatalf("events %+v, want %d", f.notes.events, tc.events)
			}
			want := before
			if tc.want != nil {
				b, err := json.MarshalIndent(tc.want, "", "  ")
				if err != nil {
					t.Fatal(err)
				}
				want = string(b)
			}
			if got := keptBytes(t, f.statePath()); got != want {
				t.Fatalf("state %s, want %s", got, want)
			}
		})
	}
}

// The document names the repository, its writing time and count, each host's
// listed_at and each entry's fields; a pipe in a branch stays in its cell.
func TestKeptWorktreeDocument(t *testing.T) {
	f := newKeptFix(t)
	e := keptEntry(71*time.Hour, time.Hour, "dirty")
	e.Branch = "wk/a|b"
	unjudged := keptEntry(time.Hour, time.Hour, workerSeenNotJudged)
	unjudged.PR = 0
	seen := keptRecord(map[string]map[string]workerSeenEntry{"node": {"/work/a.wt": e, "/work/b.wt": unjudged}, "second": {}})
	writeKeptJSON(t, f.s.workerSeenPath(f.repo.Name), seen)
	if errs := f.run(); len(errs) != 0 {
		t.Fatal(errs)
	}
	if len(f.sink.docs) != 1 {
		t.Fatalf("documents %q", f.sink.docs)
	}
	for _, want := range []string{
		"# 보관 중인 워커 워크트리: example/project\n",
		"- 작성 시각: 2026-12-23T23:30:00Z\n",
		"- 항목 수: 2\n",
		"기록이 시작된 뒤",
		"## 호스트 node\n\n- 마지막 전체 목록 확인(`listed_at`): 2026-12-23T22:30:00Z\n",
		"## 호스트 second\n\n- 마지막 전체 목록 확인(`listed_at`): 2026-12-23T22:30:00Z\n",
		"| /work/a.wt | wk/a\\|b | #7 | dirty | 2026-12-21T00:30:00Z | 2026-12-23T22:30:00Z | 2 |\n",
		"| /work/b.wt | wk/x | - | not-judged | 2026-12-23T22:30:00Z | 2026-12-23T22:30:00Z | 0 |\n",
	} {
		if !strings.Contains(f.sink.docs[0], want) {
			t.Fatalf("document lacks %q:\n%s", want, f.sink.docs[0])
		}
	}
}

// The limits of "newly overdue", day after day over one path.
func TestKeptWorktreeOverdueEdges(t *testing.T) {
	const path = "/work/a.wt"
	decide := func(prev keptWorktrees, e workerSeenEntry, now time.Time) (bool, bool, keptWorktrees) {
		body, newly, next := decideKeptWorktrees("example/project",
			keptRecord(map[string]map[string]workerSeenEntry{"node": {path: e}}), prev, now)
		_, marked := next.Notified[keptKey("node", path)]
		if listed := keptPaths(string(body)); !slices.Equal(listed, []string{path}) || next.Listed != 1 {
			t.Fatalf("listed %v (%d), want the entry", listed, next.Listed)
		}
		return len(newly) == 1, marked, next
	}
	for _, tc := range []struct {
		name     string
		age      time.Duration
		lastAge  time.Duration
		reason   string
		announce bool
	}{
		{"48h exactly", 48 * time.Hour, time.Hour, "dirty", true},
		{"one second under 48h", 48*time.Hour - time.Second, time.Hour, "dirty", false},
		{"last seen 24h ago", 72 * time.Hour, 24 * time.Hour, "dirty", true},
		{"last seen over 24h ago", 72 * time.Hour, 24*time.Hour + time.Second, "dirty", false},
		{"open PR", 72 * time.Hour, time.Hour, "open-pr", false},
		{"pane in use, no open PR", 72 * time.Hour, time.Hour, "pane-in-use", true},
		{"open PR unread", 72 * time.Hour, time.Hour, "open-pr-unread", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			announced, marked, _ := decide(keptWorktrees{}, keptEntry(tc.age, tc.lastAge, tc.reason), keptNow)
			if announced != tc.announce || marked != tc.announce {
				t.Fatalf("announced %v, marked %v, want %v", announced, marked, tc.announce)
			}
		})
	}

	// Kept for an open PR, then for another reason.
	e := keptEntry(72*time.Hour, 0, "open-pr")
	_, _, state := decide(keptWorktrees{}, e, keptNow)
	next := keptNow.Add(24 * time.Hour)
	e.Reason, e.LastSeen = "dirty", next.UTC()
	announced, _, state := decide(state, e, next)
	if !announced {
		t.Fatal("not announced once the reason changed")
	}
	next = next.Add(24 * time.Hour)
	e.LastSeen = next.UTC()
	announced, marked, state := decide(state, e, next)
	if announced || !marked {
		t.Fatalf("next day: announced %v, marked %v, want only the mark", announced, marked)
	}
	// The path went and came back.
	next = next.Add(72 * time.Hour)
	e.FirstSeen, e.LastSeen = next.Add(-48*time.Hour).UTC(), next.UTC()
	if announced, _, _ = decide(state, e, next); !announced {
		t.Fatal("a new first_seen was not announced")
	}
}

// keptDue is a fixture with one overdue entry and a state of the day before.
func keptDue(t *testing.T) (*keptFix, string) {
	t.Helper()
	f := newKeptFix(t)
	writeKeptJSON(t, f.statePath(), keptWorktrees{Day: "2026-12-22", Listed: 1, Notified: map[string]time.Time{}})
	writeKeptJSON(t, f.s.workerSeenPath(f.repo.Name), keptRecord(map[string]map[string]workerSeenEntry{
		"raspberry-node": {"/srv/secret.wt": keptEntry(72*time.Hour, time.Hour, "dirty")},
	}))
	return f, keptBytes(t, f.statePath())
}

// Row 8: a failed document write sends nothing and moves nothing.
func TestKeptWorktreeDocumentWriteFails(t *testing.T) {
	f, before := keptDue(t)
	f.sink.err = errors.New("hk down")
	if errs := f.run(); len(errs) != 1 {
		t.Fatalf("errors %v", errs)
	}
	if len(f.notes.events) != 0 || keptBytes(t, f.statePath()) != before {
		t.Fatalf("events %+v, state %s", f.notes.events, keptBytes(t, f.statePath()))
	}
	f.sink.err = nil
	for range 2 {
		if errs := f.run(); len(errs) != 0 {
			t.Fatal(errs)
		}
	}
	if len(f.sink.docs) != 1 || len(f.notes.events) != 1 {
		t.Fatalf("documents %d, events %+v, want one of each", len(f.sink.docs), f.notes.events)
	}
}

// Row 9: a failed event leaves the state, so the next pass writes the same key
// and sends the same id.
func TestKeptWorktreeEventFails(t *testing.T) {
	f, before := keptDue(t)
	f.notes.err = errors.New("panewire down")
	if errs := f.run(); len(errs) != 1 {
		t.Fatalf("errors %v", errs)
	}
	if len(f.sink.docs) != 1 || keptBytes(t, f.statePath()) != before {
		t.Fatalf("documents %d, state %s", len(f.sink.docs), keptBytes(t, f.statePath()))
	}
	f.notes.err = nil
	if errs := f.run(); len(errs) != 0 {
		t.Fatal(errs)
	}
	id := "mergewake-kept-worktrees-example-project-" + keptToday
	if !slices.Equal(f.sink.tried, []string{keptDocKey, keptDocKey}) ||
		len(f.notes.events) != 2 || f.notes.events[0].ID != id || f.notes.events[1].ID != id {
		t.Fatalf("keys %v, events %+v", f.sink.tried, f.notes.events)
	}
	if keptBytes(t, f.statePath()) == before {
		t.Fatal("state did not move once the event was sent")
	}
}

// The one event goes to the repository's lane, or the desk for one without,
// and names no path and no host.
func TestKeptWorktreeEvent(t *testing.T) {
	for _, tc := range []struct {
		name, lane, fallback, want string
	}{
		{"repository lane", "project-design", "operator-desk", "project-design"},
		{"no lane, desk fallback", "", "operator-desk", "operator-desk"},
		{"no lane, notifier lane", "", "", "notifier-lane"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, _ := keptDue(t)
			f.repo.Lane = tc.lane
			f.s.Config.Notifier.FallbackLane, f.s.Config.Notifier.Lane = tc.fallback, "notifier-lane"
			if errs := f.run(); len(errs) != 0 {
				t.Fatal(errs)
			}
			want := integrations.Event{
				ID:   "mergewake-kept-worktrees-example-project-" + keptToday,
				Text: "[mergewake] example/project 보관 워크트리: 새로 2일 경과 1건, 전체 1건 | hk:doc/" + keptDocKey,
				Lane: tc.want,
				Type: "info",
			}
			if len(f.notes.events) != 1 || f.notes.events[0] != want {
				t.Fatalf("events %+v, want %+v", f.notes.events, want)
			}
			for _, secret := range []string{"/srv", "secret.wt", "raspberry-node"} {
				if strings.Contains(f.notes.events[0].Text, secret) {
					t.Fatalf("event text holds %q: %s", secret, f.notes.events[0].Text)
				}
			}
		})
	}
}

// A state file that does not decode starts the pass from nothing; one that
// cannot be read stops it.
func TestKeptWorktreeStateFile(t *testing.T) {
	t.Run("does not decode", func(t *testing.T) {
		f, _ := keptDue(t)
		writeCorrupt(t, f.statePath())
		if errs := f.run(); len(errs) != 1 {
			t.Fatalf("errors %v", errs)
		}
		if len(f.sink.docs) != 1 || len(f.notes.events) != 1 {
			t.Fatalf("documents %d, events %+v", len(f.sink.docs), f.notes.events)
		}
		var got keptWorktrees
		if _, err := fsutil.ReadJSON(f.statePath(), &got); err != nil || got.Day != keptToday || len(got.Notified) != 1 {
			t.Fatalf("state %+v (%v)", got, err)
		}
	})
	t.Run("cannot be read", func(t *testing.T) {
		f, _ := keptDue(t)
		if err := errors.Join(os.Remove(f.statePath()), os.Mkdir(f.statePath(), 0o700)); err != nil {
			t.Fatal(err)
		}
		if errs := f.run(); len(errs) != 1 {
			t.Fatalf("errors %v", errs)
		}
		if len(f.sink.tried) != 0 || len(f.notes.events) != 0 {
			t.Fatalf("documents %v, events %+v, want neither", f.sink.tried, f.notes.events)
		}
	})
}

// keptReap is a whole fixture pass whose record holds one checkout first seen
// three days before it.
func keptReap(t *testing.T) (*shareFix, *keptSink, *laneFailNotifier, string) {
	t.Helper()
	f := newShareFix(t)
	path := f.add("node", "a1", "claimed")
	sink, notes := &keptSink{jobSink: f.sink}, &laneFailNotifier{}
	f.s.Sink, f.s.Notifier = sink, notes
	now := f.at(1)
	old := now.Add(-72 * time.Hour)
	writeKeptJSON(t, f.s.workerSeenPath(testRepo.Name), workerSeen{Hosts: map[string]workerSeenHost{"node": {
		ListedAt: old, Entries: map[string]workerSeenEntry{path: {Branch: "wk/a1", Reason: "job-active:claimed", FirstSeen: old, LastSeen: old}},
	}}})
	return f, sink, notes, path
}

func keptEvents(notes *laneFailNotifier) []integrations.Event {
	return slices.DeleteFunc(slices.Clone(notes.events), func(e integrations.Event) bool {
		return !strings.HasPrefix(e.ID, "mergewake-kept-worktrees-")
	})
}

func keptStatePath(s *Service) string {
	return filepath.Join(s.state(testRepo.Name), "kept-worktrees.json")
}

func TestKeptWorktreeReapActing(t *testing.T) {
	f, sink, notes, path := keptReap(t)
	for pass := 1; pass <= 2; pass++ {
		f.at(pass)
		if err := f.s.Reap(context.Background(), testRepo, 0, Options{}); err != nil {
			t.Fatal(err)
		}
		if len(sink.docs) != 1 || len(keptEvents(notes)) != 1 {
			t.Fatalf("pass %d: documents %d, events %+v, want one of each", pass, len(sink.docs), keptEvents(notes))
		}
	}
	if got := keptPaths(sink.docs[0]); !slices.Equal(got, []string{path}) {
		t.Fatalf("document paths %v", got)
	}
}

func TestKeptWorktreeReapReportsNothing(t *testing.T) {
	for _, tc := range []struct {
		name string
		set  func(*shareFix)
		pr   int
		o    Options
	}{
		{name: "dry run", set: func(*shareFix) {}, o: Options{DryRun: true}},
		{name: "shadow, reap.act off", set: func(f *shareFix) { f.s.Config.Reap.Act = false }},
		{name: "one PR", pr: 41, set: func(f *shareFix) { f.merged(41, "a1", headSHA, mergedPull.MergeCommitSHA) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, sink, notes, _ := keptReap(t)
			tc.set(f)
			if err := f.s.Reap(context.Background(), testRepo, tc.pr, tc.o); err != nil {
				t.Fatal(err)
			}
			if len(sink.tried) != 0 || len(keptEvents(notes)) != 0 {
				t.Fatalf("documents %v, events %+v, want neither", sink.tried, keptEvents(notes))
			}
			if _, err := os.Stat(keptStatePath(f.s)); !errors.Is(err, fs.ErrNotExist) {
				t.Fatalf("state file: %v", err)
			}
		})
	}
}

// An hk failure here is the pass's error, and the stages after still run.
func TestKeptWorktreeReapFailureLetsLaterStagesRun(t *testing.T) {
	f, sink, _, _ := keptReap(t)
	sink.err = errors.New("hk down")
	f.s.Now = func() time.Time { return reviewerNow }
	label := reviewerLabelFor(401, 3*24*time.Hour)
	checkout := "/work/" + label + reviewerCheckoutSuffix
	f.hub.detached = map[string]bool{checkout: true}
	seedDecisionRows(t, f.s, testRepo.Name, map[string]any{"command": "reviewer-cleanup", "value": map[string]any{
		"pr": 401, "label": label, "host": "node-a", "pane": "w1:p3"}})

	err := f.s.Reap(context.Background(), testRepo, 0, Options{})
	if err == nil || !strings.Contains(err.Error(), "kept worktrees: document "+keptDocKey) {
		t.Fatalf("pass error %v", err)
	}
	if len(sink.tried) != 1 {
		t.Fatalf("document writes %v", sink.tried)
	}
	if got := f.removed(); !slices.Contains(got, checkout) {
		t.Fatalf("removed %v, want the reviewer sweep's %s", got, checkout)
	}
	if _, err := os.Stat(f.s.livenessStateFile()); err != nil {
		t.Fatalf("the liveness step did not run: %v", err)
	}
}

// keptNotifier shows on each kept-worktree event's context, which can fail it.
type keptNotifier struct {
	*laneFailNotifier
	on func(context.Context) error
}

func (n keptNotifier) Notify(ctx context.Context, e integrations.Event) error {
	if strings.HasPrefix(e.ID, "mergewake-kept-worktrees-") {
		if err := n.on(ctx); err != nil {
			return err
		}
	}
	return n.laneFailNotifier.Notify(ctx, e)
}

// A hanging hk write or event ends at the report's deadline, so the reviewer
// sweep and liveness still run in the same pass.
func TestKeptWorktreeReapHangingCall(t *testing.T) {
	// A short limit under a long budget: the hang is brief and the rest of the
	// pass has room on a slow host. TestKeptWorktreeDeadline holds the quarter.
	limit, floor := keptReportMax, keptReportMin
	keptReportMax, keptReportMin = 200*time.Millisecond, 10*time.Millisecond
	t.Cleanup(func() { keptReportMax, keptReportMin = limit, floor })
	hang := func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	}
	for _, tc := range []struct {
		name, want string
		set        func(*Service, *keptSink, *laneFailNotifier)
	}{
		{"document", "kept worktrees: document " + keptDocKey,
			func(_ *Service, sink *keptSink, _ *laneFailNotifier) { sink.on = hang }},
		{"event", "kept worktrees: event",
			func(s *Service, _ *keptSink, notes *laneFailNotifier) { s.Notifier = keptNotifier{notes, hang} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, sink, notes, path := keptReap(t)
			tc.set(f.s, sink, notes)
			f.s.Now = func() time.Time { return reviewerNow }
			// Overdue on the sweep's clock too, so there is an event to send.
			first := reviewerNow.Add(-72 * time.Hour).UTC()
			writeKeptJSON(t, f.s.workerSeenPath(testRepo.Name), workerSeen{Hosts: map[string]workerSeenHost{"node": {
				ListedAt: first, Entries: map[string]workerSeenEntry{path: {Branch: "wk/a1", Reason: "job-active:claimed", FirstSeen: first, LastSeen: first}},
			}}})
			// Under the 30 s an unbounded report would take.
			f.s.Config.Reap.RepoBudget = "10s"
			writeKeptJSON(t, keptStatePath(f.s), keptWorktrees{Day: "2020-01-01", Listed: 1, Notified: map[string]time.Time{}})
			before := keptBytes(t, keptStatePath(f.s))
			label := reviewerLabelFor(401, 3*24*time.Hour)
			checkout := "/work/" + label + reviewerCheckoutSuffix
			f.hub.detached = map[string]bool{checkout: true}
			seedDecisionRows(t, f.s, testRepo.Name, map[string]any{"command": "reviewer-cleanup", "value": map[string]any{
				"pr": 401, "label": label, "host": "node-a", "pane": "w1:p3"}})

			err := f.s.Reap(context.Background(), testRepo, 0, Options{})
			if err == nil || strings.Count(err.Error(), tc.want) != 1 || strings.Count(err.Error(), "kept worktrees:") != 1 ||
				!errors.Is(err, context.DeadlineExceeded) || errors.Is(err, ErrReapRepoBudget) {
				t.Fatalf("pass error %v, want one %q", err, tc.want)
			}
			if got := f.removed(); !slices.Contains(got, checkout) {
				t.Fatalf("removed %v, want the reviewer sweep's %s", got, checkout)
			}
			if _, err := os.Stat(f.s.livenessStateFile()); err != nil {
				t.Fatalf("the liveness step did not run: %v", err)
			}
			if got := keptBytes(t, keptStatePath(f.s)); got != before {
				t.Fatalf("state %s, want %s", got, before)
			}
		})
	}
}

// The write and the event share one deadline: 30 s, or a quarter of what the
// pass has left when that is less.
func TestKeptWorktreeDeadline(t *testing.T) {
	for _, tc := range []struct {
		name string
		// budget is what the pass has left, none when zero.
		budget, want time.Duration
	}{
		{"no budget", 0, 30 * time.Second},
		{"a quarter over 30s", 200 * time.Second, 30 * time.Second},
		{"a quarter under 30s", 40 * time.Second, 10 * time.Second},
		{"a quarter just over 5s", 24 * time.Second, 6 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, _ := keptDue(t)
			ctx := context.Background()
			if tc.budget > 0 {
				ctx = budgetCtx(t, tc.budget)
			}
			// Another cancel does not stop the two calls.
			ctx, cancel := context.WithCancel(ctx)
			cancel()
			var deadlines []time.Time
			see := func(c context.Context) error {
				d, ok := c.Deadline()
				if !ok || c.Err() != nil {
					return errors.New("no live deadline")
				}
				deadlines = append(deadlines, d)
				return nil
			}
			f.sink.on, f.s.Notifier = see, keptNotifier{f.notes, see}
			start := time.Now()
			if errs := f.s.reportKeptWorktrees(ctx, f.repo); len(errs) != 0 {
				t.Fatal(errs)
			}
			if len(deadlines) != 2 || !deadlines[0].Equal(deadlines[1]) {
				t.Fatalf("deadlines %v, want one for both calls", deadlines)
			}
			if got := deadlines[0].Sub(start); got > tc.want+time.Second/2 || got < tc.want-time.Second/2 {
				t.Fatalf("deadline in %s, want %s", got, tc.want)
			}
		})
	}
}

// Under 5 s the report waits: no call, no error, no state, for an empty record
// too. The next pass with enough budget reports.
func TestKeptWorktreeTooLittleBudget(t *testing.T) {
	f, before := keptDue(t)
	for _, left := range []time.Duration{19 * time.Second, 0} {
		ctx := budgetCtx(t, left)
		if errs := f.s.reportKeptWorktrees(ctx, f.repo); len(errs) != 0 {
			t.Fatal(errs)
		}
	}
	if len(f.sink.tried) != 0 || len(f.notes.events) != 0 || keptBytes(t, f.statePath()) != before {
		t.Fatalf("documents %v, events %+v, state %s", f.sink.tried, f.notes.events, keptBytes(t, f.statePath()))
	}
	if errs := f.s.reportKeptWorktrees(budgetCtx(t, 40*time.Second), f.repo); len(errs) != 0 {
		t.Fatal(errs)
	}
	if len(f.sink.docs) != 1 || len(f.notes.events) != 1 {
		t.Fatalf("documents %d, events %+v, want one of each", len(f.sink.docs), f.notes.events)
	}

	empty := newKeptFix(t)
	writeKeptJSON(t, empty.s.workerSeenPath(empty.repo.Name), keptRecord(nil))
	if errs := empty.s.reportKeptWorktrees(budgetCtx(t, 19*time.Second), empty.repo); len(errs) != 0 {
		t.Fatal(errs)
	}
	if got := keptBytes(t, empty.statePath()); got != "" {
		t.Fatalf("state %s, want none", got)
	}
}

// An open PR's checkout is not announced whatever reason keeps it; once the PR
// closes and the checkout stays, it is announced once.
func TestKeptWorktreeReapOpenPRWithPaneEvidence(t *testing.T) {
	inUse := func(f *shareFix, path string) {
		f.hub.agents["panes"] = []any{map[string]any{"pane_id": "w1:p2", "agent_status": "unknown", "cwd": path}}
	}
	scanFails := func(f *shareFix, _ string) { f.hub.agents["panes_ok"] = false }
	for _, tc := range []struct {
		name, reason string
		pane         func(*shareFix, string)
		openPR       bool
	}{
		{"pane-in-use", "pane-in-use", inUse, true},
		{"pane-scan-failed", "pane-scan-failed", scanFails, true},
		{"pane-in-use without an open PR", "pane-in-use", inUse, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, sink, notes, path := keptReap(t)
			tc.pane(f, path)
			if tc.openPR {
				p := workerPR(41, false, "")
				p.State, p.Head.Ref = "open", "wk/a1"
				f.gh.open = []github.Pull{p}
			}
			// pass runs one Reap on the day-th day and returns what the report
			// has marked.
			pass := func(day int) map[string]time.Time {
				now := seenNow(1).Add(time.Duration(day) * 24 * time.Hour)
				f.s.Now = func() time.Time { return now }
				// A failed pane scan is the pass's error; only the report's
				// would matter here.
				if err := f.s.Reap(context.Background(), testRepo, 0, Options{}); err != nil && strings.Contains(err.Error(), "kept worktrees") {
					t.Fatal(err)
				}
				if got := f.seenFile(t).Hosts["node"].Entries[path].Reason; got != tc.reason {
					t.Fatalf("day %d reason %q, want %q", day, got, tc.reason)
				}
				if len(sink.docs) != day+1 || !slices.Contains(keptPaths(sink.docs[day]), path) {
					t.Fatalf("day %d documents %q, want %s listed", day, sink.docs, path)
				}
				var state keptWorktrees
				if _, err := fsutil.ReadJSON(keptStatePath(f.s), &state); err != nil {
					t.Fatal(err)
				}
				return state.Notified
			}

			marked, events := pass(0), len(keptEvents(notes))
			if tc.openPR {
				if events != 0 || len(marked) != 0 {
					t.Fatalf("open PR: events %d, marked %v, want neither", events, marked)
				}
			} else if events != 1 || len(marked) != 1 {
				t.Fatalf("events %d, marked %v, want one of each", events, marked)
			}
			f.gh.open = nil
			for day := 1; day <= 2; day++ {
				if marked := pass(day); len(keptEvents(notes)) != 1 || len(marked) != 1 {
					t.Fatalf("day %d: events %+v, marked %v, want one of each", day, keptEvents(notes), marked)
				}
			}
		})
	}
}

// A file written before open_pr still keeps its open-pr entries quiet.
func TestKeptWorktreeOldSeenFile(t *testing.T) {
	f := newKeptFix(t)
	old := `{"hosts":{"node":{"listed_at":"2026-12-23T22:30:00Z","entries":{"/work/a.wt":` +
		`{"branch":"wk/a","pr":7,"reason":"open-pr","first_seen":"2026-12-20T00:00:00Z","last_seen":"2026-12-23T22:30:00Z"}}}}}`
	path := f.s.workerSeenPath(f.repo.Name)
	if err := errors.Join(os.MkdirAll(filepath.Dir(path), 0o700), os.WriteFile(path, []byte(old), 0o600)); err != nil {
		t.Fatal(err)
	}
	if errs := f.run(); len(errs) != 0 {
		t.Fatal(errs)
	}
	if len(f.sink.docs) != 1 || !slices.Equal(keptPaths(f.sink.docs[0]), []string{"/work/a.wt"}) || len(f.notes.events) != 0 {
		t.Fatalf("documents %q, events %+v, want the entry listed only", f.sink.docs, f.notes.events)
	}
}

// Each host's section counts its entries by reason, most first then by reason;
// an open PR's entry counts as open-pr. A host without entries has no table.
func TestKeptWorktreeReasonCounts(t *testing.T) {
	f := newKeptFix(t)
	dirty := keptEntry(3*24*time.Hour, time.Hour, "dirty")
	openDirty := keptEntry(3*24*time.Hour, time.Hour, "dirty")
	openDirty.OpenPR = true
	seen := keptRecord(map[string]map[string]workerSeenEntry{"node": {
		"/work/a.wt": keptEntry(3*24*time.Hour, time.Hour, "ignored-files:2-146f2155"),
		"/work/b.wt": keptEntry(3*24*time.Hour, time.Hour, "ignored-files:1-9abc0def"),
		"/work/c.wt": dirty,
		"/work/d.wt": keptEntry(3*24*time.Hour, time.Hour, "dirty"),
		"/work/e.wt": keptEntry(3*24*time.Hour, time.Hour, workerSeenNotJudged),
		"/work/f.wt": openDirty,
	}, "second": {}})
	writeKeptJSON(t, f.s.workerSeenPath(f.repo.Name), seen)
	if errs := f.run(); len(errs) != 0 {
		t.Fatal(errs)
	}
	if len(f.sink.docs) != 1 {
		t.Fatalf("documents %q", f.sink.docs)
	}
	doc := f.sink.docs[0]
	const table = "| 사유 | 개수 |\n|---|---|\n| dirty | 2 |\n| ignored-files | 2 |\n| not-judged | 1 |\n| open-pr | 1 |\n"
	node, second, ok := strings.Cut(doc, "## 호스트 second")
	if !ok {
		t.Fatalf("document lacks host second:\n%s", doc)
	}
	if !strings.Contains(node, table) {
		t.Fatalf("document lacks count table %q:\n%s", table, doc)
	}
	if strings.Contains(second, "| 사유 | 개수 |") {
		t.Fatalf("host without entries has a count table:\n%s", second)
	}
	if n := strings.Count(doc, "| 사유 | 개수 |"); n != 1 {
		t.Fatalf("%d count tables, want 1:\n%s", n, doc)
	}
}
