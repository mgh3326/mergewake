package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mgh3326/mergewake/internal/config"
	"github.com/mgh3326/mergewake/internal/github"
	"github.com/mgh3326/mergewake/internal/integrations"
)

var storeTestSHA = strings.Repeat("a", 40)

// storeFake is the object cache store. While down is set every call fails
// with it; otherwise a read misses and a write is kept. While writeDown is set
// only the writes fail, so a pass can read successfully and then fail.
type storeFake struct {
	mu        sync.Mutex
	down      error
	writeDown error
	calls     int
}

func (f *storeFake) GetObject(context.Context, string, string, string, string) ([]byte, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	return nil, false, f.down
}

func (f *storeFake) PutObject(context.Context, string, string, string, string, []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if f.down != nil {
		return f.down
	}
	return f.writeDown
}

func (f *storeFake) setDown(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.down = err
}

func (f *storeFake) setWriteDown(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.writeDown = err
}

// storeNotifier records every notice it is asked to send; the first failNext
// attempts are refused.
type storeNotifier struct {
	mu       sync.Mutex
	failNext int
	attempts []integrations.Event
	sent     []integrations.Event
}

func (n *storeNotifier) Notify(_ context.Context, e integrations.Event) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.attempts = append(n.attempts, e)
	if n.failNext > 0 {
		n.failNext--
		return errors.New("emit refused")
	}
	n.sent = append(n.sent, e)
	return nil
}

func (n *storeNotifier) sentWith(prefix string) []integrations.Event {
	n.mu.Lock()
	defer n.mu.Unlock()
	var out []integrations.Event
	for _, e := range n.sent {
		if strings.HasPrefix(e.Text, prefix) {
			out = append(out, e)
		}
	}
	return out
}

// storeClient is a GitHub client whose commit reads go through store. GitHub
// itself always answers, so a read that the store refuses still succeeds.
func storeClient(t *testing.T, store github.ObjectCache) *github.Client {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.Contains(r.URL.Path, "/commits/") {
			http.NotFound(w, r)
			return
		}
		tree := strings.Repeat("b", 40)
		_ = json.NewEncoder(w).Encode(map[string]any{"sha": storeTestSHA, "commit": map[string]any{"tree": map[string]string{"sha": tree}}})
	}))
	t.Cleanup(srv.Close)
	c := github.New("test-token")
	c.BaseURL = srv.URL
	c.Objects = store
	c.Stderr = io.Discard
	return c
}

// storeService is the daemon's service with the store alert's state in dir and
// its clock at *now.
func storeService(dir string, n integrations.Notifier, now *time.Time) *Service {
	return &Service{
		Config:   config.Config{StateDir: dir, Store: config.Store{AlertLane: "example-lane"}},
		Notifier: n,
		Now:      func() time.Time { return *now },
	}
}

// storePass is one daemon pass that reads a commit and then judges the store.
func storePass(t *testing.T, c *github.Client, s *Service) error {
	t.Helper()
	ctx, _ := github.CountRequests(context.Background(), "pr")
	if _, err := c.Commit(ctx, "example/project", storeTestSHA); err != nil {
		t.Fatalf("commit read: %v", err)
	}
	return s.ObserveStore(ctx)
}

// A store that refuses every call for 11 minutes gets exactly one down notice,
// at the pass where the outage reaches 10 minutes; the first pass where the
// store answers sends exactly one recovered notice.
func TestStoreAlertOneDownNoticeAtTenMinutes(t *testing.T) {
	dir := t.TempDir()
	start := time.Date(2026, 12, 3, 0, 0, 0, 0, time.UTC)
	now := start
	store := &storeFake{down: errors.New("server database unavailable")}
	n := &storeNotifier{}
	c := storeClient(t, store)
	s := storeService(dir, n, &now)

	for _, min := range []int{0, 5, 11, 15} {
		now = start.Add(time.Duration(min) * time.Minute)
		if err := storePass(t, c, s); err != nil {
			t.Fatalf("pass at %d min: %v", min, err)
		}
	}
	down := n.sentWith("[mergewake] store unavailable")
	if len(down) != 1 {
		t.Fatalf("%d down notices over 15 min, want 1: %+v", len(down), n.sent)
	}
	want := "[mergewake] store unavailable since 2026-12-03T00:00:00Z (11 min): GitHub object cache reads go to GitHub; last error: server database unavailable"
	if down[0].Text != want || down[0].Lane != "example-lane" || down[0].Type != "blocked" {
		t.Fatalf("down notice = %+v, want text %q on example-lane, type blocked", down[0], want)
	}

	store.setDown(nil)
	now = start.Add(16 * time.Minute)
	if err := storePass(t, c, s); err != nil {
		t.Fatal(err)
	}
	recovered := n.sentWith("[mergewake] store available again")
	if len(recovered) != 1 {
		t.Fatalf("%d recovered notices, want 1: %+v", len(recovered), n.sent)
	}
	if recovered[0].Text != "[mergewake] store available again after 16 min (down since 2026-12-03T00:00:00Z)" {
		t.Fatalf("recovered text %q", recovered[0].Text)
	}
	if got := len(n.sentWith("")); got != 2 {
		t.Fatalf("%d notices in all, want 2", got)
	}
	if _, err := os.Stat(filepath.Join(dir, "store-alert.json")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("state file after recovery: %v, want removed", err)
	}
}

// A blip that fails for 5 minutes and then answers sends nothing.
func TestStoreAlertBlipSendsNothing(t *testing.T) {
	dir := t.TempDir()
	start := time.Date(2026, 12, 3, 0, 0, 0, 0, time.UTC)
	now := start
	store := &storeFake{down: errors.New("server database unavailable")}
	n := &storeNotifier{}
	c := storeClient(t, store)
	s := storeService(dir, n, &now)

	if err := storePass(t, c, s); err != nil {
		t.Fatal(err)
	}
	store.setDown(nil)
	now = start.Add(5 * time.Minute)
	if err := storePass(t, c, s); err != nil {
		t.Fatal(err)
	}
	if len(n.attempts) != 0 {
		t.Fatalf("a 5 minute blip sent %+v", n.attempts)
	}
}

// A pass whose store call succeeds and then fails once is available: a store
// that drops one call per pass for 15 minutes is not down, so no down notice
// is sent and no outage starts.
func TestStoreAlertMixedPassIsNotDown(t *testing.T) {
	dir := t.TempDir()
	start := time.Date(2026, 12, 3, 0, 0, 0, 0, time.UTC)
	now := start
	store := &storeFake{writeDown: errors.New("server database unavailable")}
	n := &storeNotifier{}
	c := storeClient(t, store)
	s := storeService(dir, n, &now)

	for _, min := range []int{0, 5, 11, 15} {
		now = start.Add(time.Duration(min) * time.Minute)
		if err := storePass(t, c, s); err != nil {
			t.Fatalf("pass at %d min: %v", min, err)
		}
	}
	if len(n.attempts) != 0 {
		t.Fatalf("mixed passes sent %+v, want nothing", n.attempts)
	}
	if _, err := os.Stat(filepath.Join(dir, "store-alert.json")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("state file after mixed passes: %v, want none (no down_since)", err)
	}
}

// After a down notice was sent, a mixed pass counts as available: it sends
// exactly one recovered notice and removes the state.
func TestStoreAlertMixedPassRecoversAfterDownNotice(t *testing.T) {
	dir := t.TempDir()
	start := time.Date(2026, 12, 3, 0, 0, 0, 0, time.UTC)
	now := start
	store := &storeFake{down: errors.New("server database unavailable")}
	n := &storeNotifier{}
	c := storeClient(t, store)
	s := storeService(dir, n, &now)
	for _, min := range []int{0, 5, 11} {
		now = start.Add(time.Duration(min) * time.Minute)
		if err := storePass(t, c, s); err != nil {
			t.Fatalf("pass at %d min: %v", min, err)
		}
	}

	store.setDown(nil)
	store.setWriteDown(errors.New("server database unavailable"))
	for _, min := range []int{12, 13} {
		now = start.Add(time.Duration(min) * time.Minute)
		if err := storePass(t, c, s); err != nil {
			t.Fatalf("mixed pass at %d min: %v", min, err)
		}
	}
	if got := len(n.sentWith("[mergewake] store unavailable")); got != 1 {
		t.Fatalf("%d down notices, want 1: %+v", got, n.sent)
	}
	recovered := n.sentWith("[mergewake] store available again")
	if len(recovered) != 1 {
		t.Fatalf("%d recovered notices, want 1: %+v", len(recovered), n.sent)
	}
	if recovered[0].Text != "[mergewake] store available again after 12 min (down since 2026-12-03T00:00:00Z)" {
		t.Fatalf("recovered text %q", recovered[0].Text)
	}
	if _, err := os.Stat(filepath.Join(dir, "store-alert.json")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("state file after recovery: %v, want removed", err)
	}
}

// A restart during an outage whose down notice was already sent reloads the
// state: it sends no second down notice and keeps the outage's start.
func TestStoreAlertRestartSendsNoSecondDownNotice(t *testing.T) {
	dir := t.TempDir()
	start := time.Date(2026, 12, 3, 0, 0, 0, 0, time.UTC)
	now := start
	store := &storeFake{down: errors.New("server database unavailable")}
	n := &storeNotifier{}
	c := storeClient(t, store)
	s := storeService(dir, n, &now)
	for _, min := range []int{0, 11} {
		now = start.Add(time.Duration(min) * time.Minute)
		if err := storePass(t, c, s); err != nil {
			t.Fatal(err)
		}
	}

	restarted := storeService(dir, n, &now)
	now = start.Add(12 * time.Minute)
	if err := storePass(t, c, restarted); err != nil {
		t.Fatal(err)
	}
	if got := len(n.sentWith("[mergewake] store unavailable")); got != 1 {
		t.Fatalf("%d down notices after restart, want 1", got)
	}
	store.setDown(nil)
	now = start.Add(13 * time.Minute)
	if err := storePass(t, c, restarted); err != nil {
		t.Fatal(err)
	}
	if got := n.sentWith("[mergewake] store available again after 13 min (down since 2026-12-03T00:00:00Z)"); len(got) != 1 {
		t.Fatalf("recovery after restart: %+v", n.sent)
	}
}

// A down notice the notifier refuses at 11 minutes is retried by the next pass,
// under the same event ID, and is delivered once.
func TestStoreAlertFailedEmitRetriedOnce(t *testing.T) {
	dir := t.TempDir()
	start := time.Date(2026, 12, 3, 0, 0, 0, 0, time.UTC)
	now := start
	store := &storeFake{down: errors.New("server database unavailable")}
	n := &storeNotifier{failNext: 1}
	c := storeClient(t, store)
	s := storeService(dir, n, &now)
	for _, min := range []int{0, 5} {
		now = start.Add(time.Duration(min) * time.Minute)
		if err := storePass(t, c, s); err != nil {
			t.Fatal(err)
		}
	}
	now = start.Add(11 * time.Minute)
	if err := storePass(t, c, s); err == nil {
		t.Fatal("a refused emit must be reported")
	}
	now = start.Add(12 * time.Minute)
	if err := storePass(t, c, s); err != nil {
		t.Fatal(err)
	}
	if len(n.attempts) != 2 || n.attempts[0].ID != n.attempts[1].ID {
		t.Fatalf("attempts %+v, want the same notice twice", n.attempts)
	}
	if got := len(n.sentWith("[mergewake] store unavailable")); got != 1 {
		t.Fatalf("%d down notices delivered, want 1", got)
	}
	if got := n.sent[0].Text; !strings.Contains(got, "(12 min)") {
		t.Fatalf("retried notice %q, want the minutes at the retry", got)
	}
}

// Without a configured store no pass makes a store call, so nothing is sent
// and no state is written.
func TestStoreAlertUnconfiguredStoreNeverAlerts(t *testing.T) {
	dir := t.TempDir()
	start := time.Date(2026, 12, 3, 0, 0, 0, 0, time.UTC)
	now := start
	n := &storeNotifier{}
	c := storeClient(t, nil)
	s := storeService(dir, n, &now)
	for _, min := range []int{0, 11, 15} {
		now = start.Add(time.Duration(min) * time.Minute)
		if err := storePass(t, c, s); err != nil {
			t.Fatal(err)
		}
	}
	if len(n.attempts) != 0 {
		t.Fatalf("unconfigured store sent %+v", n.attempts)
	}
	if _, err := os.Stat(filepath.Join(dir, "store-alert.json")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("state file written without a store: %v", err)
	}
}

// The state file is private: it is written with mode 0600.
func TestStoreAlertStateFileIsPrivate(t *testing.T) {
	dir := t.TempDir()
	start := time.Date(2026, 12, 3, 0, 0, 0, 0, time.UTC)
	now := start
	store := &storeFake{down: errors.New("server database unavailable")}
	c := storeClient(t, store)
	if err := storePass(t, c, storeService(dir, &storeNotifier{}, &now)); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(filepath.Join(dir, "store-alert.json"))
	if err != nil {
		t.Fatal(err)
	}
	if mode := info.Mode().Perm(); mode != 0o600 {
		t.Fatalf("state file mode %v, want 0600", mode)
	}
}
