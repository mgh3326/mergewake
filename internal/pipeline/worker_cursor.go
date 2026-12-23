package pipeline

import (
	"encoding/json"
	"fmt"
	"maps"
	"path/filepath"
	"slices"
	"sort"

	"github.com/mgh3326/mergewake/internal/fsutil"
)

// The worker-worktree stage judges one host's candidates at a time, in path
// order, and the host's share of the repo budget can end between two of them. A
// worker checkout that stays in use (its job still claimed) is visited again on
// every pass, so a share that covers only the first few would starve the rest
// for good. A host cut while judging therefore records the candidate it stopped
// before, and its next pass starts there and wraps round. The record lives in
// the repo's state, so a daemon restart does not restart the order.

// workerCursor is, per host, the candidate path its judging stopped before. A
// host with no entry starts from the front. First names the host the next pass
// starts with, one that lost its turn; empty keeps the configured order.
type workerCursor struct {
	Hosts map[string]string `json:"hosts,omitempty"`
	First string            `json:"first,omitempty"`
}

// UnmarshalJSON also reads the one-entry form, {"host","path"}, written before
// the cursor was kept per host.
func (c *workerCursor) UnmarshalJSON(b []byte) error {
	var v struct {
		Hosts map[string]string `json:"hosts"`
		First string            `json:"first"`
		Host  string            `json:"host"`
		Path  string            `json:"path"`
	}
	if e := json.Unmarshal(b, &v); e != nil {
		return e
	}
	c.Hosts, c.First = v.Hosts, v.First
	if v.Host != "" && v.Path != "" {
		c.stopAt(v.Host, v.Path)
	}
	return nil
}

// stopAt records that host's next pass starts at path.
func (c *workerCursor) stopAt(host, path string) {
	if c.Hosts == nil {
		c.Hosts = map[string]string{}
	}
	c.Hosts[host] = path
}

// clear drops host's entry: its candidates were judged through.
func (c *workerCursor) clear(host string) { delete(c.Hosts, host) }

func (c workerCursor) clone() workerCursor {
	return workerCursor{Hosts: maps.Clone(c.Hosts), First: c.First}
}

func (s *Service) workerCursorPath(repo string) string {
	return filepath.Join(s.state(repo), "worker-worktree-cursor.json")
}

func (s *Service) workerStageCursor(repo string) (workerCursor, error) {
	var c workerCursor
	_, err := fsutil.ReadJSON(s.workerCursorPath(repo), &c)
	return c, err
}

func (s *Service) saveWorkerStageCursor(repo string, c workerCursor) error {
	defer lockPath(s.workerCursorPath(repo))()
	return fsutil.WriteJSON(s.workerCursorPath(repo), c)
}

// resumeWorkerCands rotates one host's candidates, sorted by path, to start at
// the first one at or after from, wrapping round to the front.
func resumeWorkerCands(cands []workerCand, from string) []workerCand {
	start := sort.Search(len(cands), func(i int) bool { return cands[i].path >= from })
	return slices.Concat(cands[start:], cands[:start])
}

// saveCursor writes the stage's cursor when it changed. An unreadable file is
// rewritten even when nothing changed, so it no longer fails the next pass; one
// an I/O error kept from being read is never written. Only a durable stage
// writes: a dry run leaves the order alone.
func (w *workerPass) saveCursor(from, next workerCursor) error {
	if !w.resumable || w.cursorReadFailed || (!w.unreadable && from.First == next.First && maps.Equal(from.Hosts, next.Hosts)) {
		return nil
	}
	if e := w.s.saveWorkerStageCursor(w.r.Name, next); e != nil {
		return fmt.Errorf("worker worktrees: resume cursor: %w", e)
	}
	return nil
}
