package pipeline

import (
	"sync"
	"time"

	"github.com/mgh3326/mergewake/internal/github"
)

// skipSeenKeep is how long a head's skip clock is kept without being judged. A
// head that was closed or pushed over is never judged again, so its entry goes
// this way; a live head is judged far more often than this.
const skipSeenKeep = 7 * 24 * time.Hour

type skipHead struct{ repo, sha string }

// skipClock is, for one head, when each required check that holds it as skipped
// was first judged so, and when the head was last judged.
type skipClock struct {
	since  map[string]time.Time
	judged time.Time
}

// skipSeenMu guards every Service's skipSeen.
var skipSeenMu sync.Mutex

// skipHolds reports whether a required check read as state, from run, holds the
// merge as skipped. A run the source says nothing about does.
func skipHolds(state github.CI, run github.SkippedRun) bool {
	return state == github.Skipped && !run.Neutral
}

// skipSince returns, for each required check that holds sha as skipped, when
// this process first judged it so, and forgets every other name of the head, so
// a name judged as anything else starts its wait again. The clock is the second
// one of the skip wait (see judgeChecks); it lives in memory, so a restart of
// the daemon starts it again.
func (s *Service) skipSince(repo, sha string, required []string, states map[string]github.CI, skipped map[string]github.SkippedRun, now time.Time) map[string]time.Time {
	skipSeenMu.Lock()
	defer skipSeenMu.Unlock()
	head := skipHead{repo, sha}
	before := s.skipSeen[head].since
	since := map[string]time.Time{}
	for _, name := range required {
		if !skipHolds(states[name], skipped[name]) {
			continue
		}
		at, ok := before[name]
		if !ok {
			at = now
		}
		since[name] = at
	}
	for h, c := range s.skipSeen {
		if now.Sub(c.judged) >= skipSeenKeep {
			delete(s.skipSeen, h)
		}
	}
	if len(since) == 0 {
		delete(s.skipSeen, head)
		return since
	}
	if s.skipSeen == nil {
		s.skipSeen = map[skipHead]skipClock{}
	}
	s.skipSeen[head] = skipClock{since: since, judged: now}
	return since
}
