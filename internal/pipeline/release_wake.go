package pipeline

import (
	"context"
	"encoding/hex"
	"fmt"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/mgh3326/mergewake/internal/config"
	"github.com/mgh3326/mergewake/internal/fsutil"
	"github.com/mgh3326/mergewake/internal/github"
	"github.com/mgh3326/mergewake/internal/integrations"
)

const (
	releasePollEvery = 2 * time.Minute
	statusPollEvery  = 5 * time.Minute
)

type releaseWakeCandidate struct {
	Release       github.Release    `json:"release"`
	Commit        string            `json:"commit,omitempty"`
	Statuses      map[string]string `json:"statuses,omitempty"`
	StatusChecked time.Time         `json:"status_checked,omitempty"`
	Qualified     bool              `json:"qualified,omitempty"`
}

type releaseWakeState struct {
	LastAnnouncedTag string                `json:"last_announced_tag,omitempty"`
	ReleaseChecked   time.Time             `json:"release_checked,omitempty"`
	Candidate        *releaseWakeCandidate `json:"candidate,omitempty"`
}

var semverTag = regexp.MustCompile(`^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$`)

func parseReleaseTag(tag string) ([3]uint64, bool) {
	match := semverTag.FindStringSubmatch(tag)
	if match == nil {
		return [3]uint64{}, false
	}
	var version [3]uint64
	for i := range version {
		n, err := strconv.ParseUint(match[i+1], 10, 64)
		if err != nil {
			return [3]uint64{}, false
		}
		version[i] = n
	}
	return version, true
}

func releaseTagNewer(tag, previous string) bool {
	next, ok := parseReleaseTag(tag)
	if !ok {
		return false
	}
	if previous == "" {
		return true
	}
	last, ok := parseReleaseTag(previous)
	if !ok {
		return false
	}
	for i := range next {
		if next[i] != last[i] {
			return next[i] > last[i]
		}
	}
	return false
}

// ReleaseWakePass checks one configured latest release and wakes its design
// lane once the required commit-status contexts are successful.
func (s *Service) ReleaseWakePass(ctx context.Context, r config.Repo, o Options) error {
	if r.ReleaseWake == nil || !o.Acting() {
		return nil
	}
	file := filepath.Join(s.state(r.Name), "release-wake.json")
	state := releaseWakeState{}
	if _, err := fsutil.ReadJSON(file, &state); err != nil {
		return err
	}
	now := s.now().UTC()
	releaseRefreshed := false
	if state.ReleaseChecked.IsZero() || now.Sub(state.ReleaseChecked) >= releasePollEvery {
		state.ReleaseChecked = now
		if err := fsutil.WriteJSON(file, state); err != nil {
			return err
		}
		release, err := s.GH.LatestRelease(ctx, r.Name)
		if err != nil {
			if github.NotFound(err) {
				state.Candidate = nil
				return fsutil.WriteJSON(file, state)
			}
			return err
		}
		releaseRefreshed = true
		if state.Candidate == nil || state.Candidate.Release.TagName != release.TagName {
			state.Candidate = &releaseWakeCandidate{Release: release}
		} else {
			state.Candidate.Release = release
		}
		if err := fsutil.WriteJSON(file, state); err != nil {
			return err
		}
	}
	candidate := state.Candidate
	if candidate == nil || candidate.Release.Draft || candidate.Release.Prerelease || candidate.Release.PublishedAt.IsZero() || !releaseTagNewer(candidate.Release.TagName, state.LastAnnouncedTag) {
		return nil
	}
	statusDue := candidate.StatusChecked.IsZero() || now.Sub(candidate.StatusChecked) >= statusPollEvery
	if releaseRefreshed || statusDue {
		commit, err := s.GH.Commit(ctx, r.Name, candidate.Release.TagName)
		if err != nil {
			return err
		}
		if candidate.Commit != commit.SHA {
			candidate.Commit = commit.SHA
			candidate.Statuses = nil
			candidate.StatusChecked = time.Time{}
			candidate.Qualified = false
		}
		if err := fsutil.WriteJSON(file, state); err != nil {
			return err
		}
	}
	statusesGreen := releaseStatusesGreen(candidate.Statuses, r.ReleaseWake.RequireStatus)
	refreshGreen := releaseRefreshed && statusesGreen
	if candidate.StatusChecked.IsZero() || (!statusesGreen && now.Sub(candidate.StatusChecked) >= statusPollEvery) || refreshGreen {
		candidate.StatusChecked = now
		if err := fsutil.WriteJSON(file, state); err != nil {
			return err
		}
		statuses, err := s.GH.CommitStatuses(ctx, r.Name, candidate.Commit)
		if err != nil {
			return err
		}
		candidate.Statuses = latestReleaseStatuses(statuses)
		if !releaseStatusesGreen(candidate.Statuses, r.ReleaseWake.RequireStatus) {
			candidate.Qualified = false
		}
		if err := fsutil.WriteJSON(file, state); err != nil {
			return err
		}
	}
	if !releaseStatusesGreen(candidate.Statuses, r.ReleaseWake.RequireStatus) {
		return nil
	}
	if !candidate.Qualified {
		if !releaseRefreshed {
			return nil
		}
		candidate.Qualified = true
		if err := fsutil.WriteJSON(file, state); err != nil {
			return err
		}
	}
	if !releaseRefreshed {
		return nil
	}
	if state.LastAnnouncedTag == "" {
		state.LastAnnouncedTag = candidate.Release.TagName
		return fsutil.WriteJSON(file, state)
	}
	owner, repo, _ := strings.Cut(r.Name, "/")
	statuses := releaseStatusesText(candidate.Statuses, r.ReleaseWake.RequireStatus)
	text := fmt.Sprintf("[mergewake] DEPLOYABLE %s %s (%s) | %s | release %s", r.Name, candidate.Release.TagName, short7(candidate.Commit), statuses, candidate.Release.HTMLURL)
	lane := r.ReleaseWake.Lane
	if lane == "" {
		lane = s.ownerLane(r)
	}
	id := fmt.Sprintf("mergewake-deployable-%s-%s-%s", eventIDPart(owner), eventIDPart(repo), eventIDPart(candidate.Release.TagName))
	// The order for this tag may already sit in the lane under the ID that
	// came before the hex form. Panewire's duplicate check only matches the
	// same ID, so it cannot stop a second send under the new one: look first.
	legacyID := fmt.Sprintf("mergewake-deployable-%s-%s-%s", owner, repo, candidate.Release.TagName)
	delivered, err := s.legacyOrderDelivered(ctx, lane, legacyID)
	if err != nil {
		return err
	}
	if delivered {
		if err := s.audit(r.Name, auditReleaseWakeLegacyDelivered, map[string]any{"repo": r.Name, "tag": candidate.Release.TagName, "commit": candidate.Commit, "lane": lane, "event_id": legacyID}, false); err != nil {
			return err
		}
	} else {
		if err := s.Notifier.Notify(ctx, integrations.Event{ID: id, Text: text, Lane: lane, Type: "order", Priority: "normal"}); err != nil {
			return err
		}
		if err := s.audit(r.Name, auditReleaseWake, map[string]any{"repo": r.Name, "tag": candidate.Release.TagName, "commit": candidate.Commit, "lane": lane}, false); err != nil {
			return err
		}
	}
	state.LastAnnouncedTag = candidate.Release.TagName
	return fsutil.WriteJSON(file, state)
}

// legacyOrderDelivered reports whether the lane's inbox already holds the
// event under id. Only a notifier that reads an inbox (integrations.Panewire)
// has such a record; the others never deliver to one, so they report false.
func (s *Service) legacyOrderDelivered(ctx context.Context, lane, id string) (bool, error) {
	reader, ok := s.Notifier.(ackReader)
	if !ok {
		return false, nil
	}
	events, err := reader.AckedEvents(ctx, lane)
	if err != nil {
		return false, err
	}
	_, held := events[id]
	return held, nil
}

func eventIDPart(value string) string {
	return hex.EncodeToString([]byte(value))
}

func latestReleaseStatuses(statuses []github.CommitStatus) map[string]string {
	latest := map[string]github.CommitStatus{}
	for _, status := range statuses {
		prior, ok := latest[status.Context]
		if !ok || status.UpdatedAt.After(prior.UpdatedAt) {
			latest[status.Context] = status
		}
	}
	states := make(map[string]string, len(latest))
	for name, status := range latest {
		states[name] = status.State
	}
	return states
}

func releaseStatusesGreen(statuses map[string]string, required []string) bool {
	for _, name := range required {
		if statuses[name] != "success" {
			return false
		}
	}
	return len(required) > 0
}

func releaseStatusesText(statuses map[string]string, required []string) string {
	parts := make([]string, 0, len(required))
	for _, name := range required {
		parts = append(parts, name+"="+statuses[name])
	}
	return strings.Join(parts, ", ")
}
