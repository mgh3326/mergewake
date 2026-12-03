package pipeline

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/mgh3326/mergewake/internal/fsutil"
	"github.com/mgh3326/mergewake/internal/github"
	"github.com/mgh3326/mergewake/internal/integrations"
)

// storeDownAfter is how long the object cache's store may refuse every call
// before its one down notice is sent. A shorter outage is a blip: no notice.
const storeDownAfter = 10 * time.Minute

// storeAlertState is the object cache store's state across daemon passes and
// restarts, kept in <state_dir>/store-alert.json (mode 0600). A zero DownSince
// means the store is available.
type storeAlertState struct {
	DownSince time.Time `json:"down_since"`
	Alerted   bool      `json:"alerted"`
	LastError string    `json:"last_error,omitempty"`
}

func (s *Service) storeAlertFile() string {
	return filepath.Join(s.Config.StateDir, "store-alert.json")
}

// storeAlertLane is store.alert_lane, or the liveness lane when it is unset.
func (s *Service) storeAlertLane() string {
	if s.Config.Store.AlertLane != "" {
		return s.Config.Store.AlertLane
	}
	return s.livenessLane()
}

// storeAlertMu serializes ObserveStore: every daemon loop judges the store and
// they all write the one state file.
var storeAlertMu sync.Mutex

// ObserveStore judges the object cache's store once per daemon pass, after the
// pass: ctx is the pass's context. A pass that made no store call changes
// nothing. A pass in which no store call succeeds and one trips the breaker
// is down, and the store stays down while such passes keep coming. A pass
// with at least one successful store call is available, even if a later call
// in it tripped the breaker. The first down notice goes out once the outage
// has lasted storeDownAfter, and a recovered notice follows only a down
// notice. Each notice carries an event ID derived from the outage's start, so
// a retried send is a duplicate, not a second notice.
func (s *Service) ObserveStore(ctx context.Context) error {
	o := github.StoreOutcomeOf(ctx)
	if !o.Called {
		return nil
	}
	storeAlertMu.Lock()
	defer storeAlertMu.Unlock()
	file := s.storeAlertFile()
	var st storeAlertState
	if _, err := fsutil.ReadJSON(file, &st); err != nil {
		return err
	}
	now := s.now().UTC()
	switch {
	case o.Succeeded:
		return s.storeUp(ctx, file, st, now)
	case o.Tripped:
		return s.storeDown(ctx, file, st, o.Err, now)
	}
	return nil
}

func (s *Service) storeDown(ctx context.Context, file string, st storeAlertState, cause error, now time.Time) error {
	text := oneLine(cause.Error())
	if st.DownSince.IsZero() {
		return saveStoreAlert(file, storeAlertState{DownSince: now, LastError: text})
	}
	if st.LastError != text {
		st.LastError = text
		if err := saveStoreAlert(file, st); err != nil {
			return err
		}
	}
	if st.Alerted || now.Sub(st.DownSince) < storeDownAfter {
		return nil
	}
	minutes := int(now.Sub(st.DownSince) / time.Minute)
	err := s.notifyStore(ctx, integrations.Event{
		ID:   fmt.Sprintf("mergewake-store-down-%d", st.DownSince.Unix()),
		Text: fmt.Sprintf("[mergewake] store unavailable since %s (%d min): GitHub object cache reads go to GitHub; last error: %s", stampUTC(st.DownSince), minutes, st.LastError),
		Type: "blocked",
	})
	if err != nil {
		// Not marked as sent: the next pass retries, under the same event ID.
		return err
	}
	st.Alerted = true
	return saveStoreAlert(file, st)
}

func (s *Service) storeUp(ctx context.Context, file string, st storeAlertState, now time.Time) error {
	if st.DownSince.IsZero() {
		return nil
	}
	if !st.Alerted {
		// A blip that ended before the threshold: nothing was said, so nothing
		// is said now.
		return removeStoreAlert(file)
	}
	minutes := int(now.Sub(st.DownSince) / time.Minute)
	err := s.notifyStore(ctx, integrations.Event{
		ID:   fmt.Sprintf("mergewake-store-recovered-%d", st.DownSince.Unix()),
		Text: fmt.Sprintf("[mergewake] store available again after %d min (down since %s)", minutes, stampUTC(st.DownSince)),
		Type: "info",
	})
	if err != nil {
		return err
	}
	return removeStoreAlert(file)
}

func (s *Service) notifyStore(ctx context.Context, e integrations.Event) error {
	e.Lane = s.storeAlertLane()
	reportCtx, cancel := reportContext(ctx)
	defer cancel()
	return s.Notifier.Notify(reportCtx, e)
}

// saveStoreAlert writes the state atomically, or removes the file once the
// store is available again.
func saveStoreAlert(file string, st storeAlertState) error {
	if st.DownSince.IsZero() {
		return removeStoreAlert(file)
	}
	return fsutil.WriteJSON(file, st)
}

func removeStoreAlert(file string) error {
	if err := os.Remove(file); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return nil
}

func stampUTC(t time.Time) string {
	return t.UTC().Format("2006-01-02T15:04:05Z")
}

// oneLine keeps a lane event to one line: the error text may span several.
func oneLine(s string) string {
	return strings.Join(strings.Fields(s), " ")
}
