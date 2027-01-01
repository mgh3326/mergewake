package pipeline

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/mgh3326/mergewake/internal/fleetevent"
	"github.com/mgh3326/mergewake/internal/fsutil"
	"github.com/mgh3326/mergewake/internal/github"
)

const mainRedReportInterval = 10 * time.Minute

type mainRedState struct {
	Since     time.Time `json:"since"`
	Head      string    `json:"head"`
	Reported  time.Time `json:"reported,omitempty"`
	Recovered time.Time `json:"recovered,omitempty"`
}

func (s *Service) mainRedFile(repo string) string {
	return filepath.Join(s.state(repo), "main-red.json")
}

func (s *Service) readMainRed(repo string) mainRedState {
	var st mainRedState
	found, err := fsutil.ReadJSON(s.mainRedFile(repo), &st)
	if err != nil {
		if s.Log != nil {
			s.Log.Warn("main red state read failed", "repo", repo, "error", err)
		}
		return mainRedState{}
	}
	if !found || st.Since.IsZero() || st.Head == "" {
		return mainRedState{}
	}
	return st
}

// finishMainRed is best effort: its state and fleet event writes never affect
// the watch pass result. State is read and changed under one repository lock.
func (s *Service) finishMainRed(repo, head string, checkStartedAt time.Time, ci github.CI, checkErr error, checkKnown bool) {
	if !checkKnown {
		return
	}
	unlock, err := fsutil.Lock(filepath.Join(s.state(repo), "main-red.lock"), true)
	if err != nil {
		s.warnMainRed(repo, "lock", err)
		return
	}
	defer unlock()
	st := s.readMainRed(repo)
	now := s.now()
	if checkErr == nil && ci == github.Green && !st.Since.IsZero() && st.Since.After(checkStartedAt) {
		return
	}
	writer := fleetevent.New(s.Config.StateDir, "mergewake", s.now)
	if checkErr == nil {
		switch ci {
		case github.Red:
			if st.Since.IsZero() || !st.Recovered.IsZero() {
				st.Since = now
				st.Reported = time.Time{}
				st.Recovered = time.Time{}
			}
			st.Head = head
		case github.Green:
			if !st.Since.IsZero() {
				if st.Recovered.IsZero() {
					st.Recovered = now
				}
				if !writer.Emit("main_red", repo, "green", "main_green", mainRedDetail(st, st.Recovered)) {
					if err := fsutil.WriteJSON(s.mainRedFile(repo), st); err != nil {
						s.warnMainRed(repo, "write", err)
					}
					return
				}
				if err := os.Remove(s.mainRedFile(repo)); err != nil && !errors.Is(err, os.ErrNotExist) {
					s.warnMainRed(repo, "remove", err)
				}
			}
			return
		}
	}
	if st.Since.IsZero() {
		return
	}
	if st.Recovered.IsZero() && (st.Reported.IsZero() || now.Sub(st.Reported) >= mainRedReportInterval) {
		if writer.Emit("main_red", repo, "red", "main_red", mainRedDetail(st, now)) {
			st.Reported = now
		}
	}
	if err := fsutil.WriteJSON(s.mainRedFile(repo), st); err != nil {
		s.warnMainRed(repo, "write", err)
	}
}

func mainRedDetail(st mainRedState, now time.Time) string {
	minutes := int64(now.Sub(st.Since) / time.Minute)
	if minutes < 0 {
		minutes = 0
	}
	head := st.Head
	if len(head) > 7 {
		head = head[:7]
	}
	return fmt.Sprintf("red_min=%d head=%s", minutes, head)
}

func (s *Service) warnMainRed(repo, action string, err error) {
	if s.Log != nil {
		s.Log.Warn("main red state operation failed", "repo", repo, "action", action, "error", err)
	}
}
