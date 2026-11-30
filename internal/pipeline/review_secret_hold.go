package pipeline

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/mgh3326/mergewake/internal/config"
	"github.com/mgh3326/mergewake/internal/fsutil"
	"github.com/mgh3326/mergewake/internal/github"
	"github.com/mgh3326/mergewake/internal/integrations"
)

// A reviewer brief is built from the head's diff, so when hk refuses it for
// secret-like content the same head is refused on every respawn. The head is
// held instead: no respawn for it, one notice to the owner lane, and one
// retry once secretHoldRetryAfter has passed, so a fixed hk guard releases the
// hold without a new head. A new head, or a reviewer that lands, clears it.

// secretHoldRetryAfter is how long a held head waits before its one retry.
const secretHoldRetryAfter = time.Hour

// secretHoldReason is the gate and pr-status reason of a held head.
const secretHoldReason = "review_blocked:secret_like_content"

// secretKindPattern reads the kind hk names in its refusal; hk names a kind
// such as bearer_token, never the text it matched.
var secretKindPattern = regexp.MustCompile(`secret_like_content:([A-Za-z0-9_.-]+)`)

// secretHold is the durable hold of one PR's head. RefusedAt is the latest
// refusal, Retried says the one retry was issued, and Notified says the owner
// lane heard of the hold.
type secretHold struct {
	Head      string    `json:"head"`
	Kind      string    `json:"kind"`
	RefusedAt time.Time `json:"refused_at"`
	Retried   bool      `json:"retried,omitempty"`
	Notified  bool      `json:"notified,omitempty"`
}

// secretRefusalKind reports whether a refused request's status is hk's
// admission refusal of the brief for secret-like content, and the kind hk named.
func secretRefusalKind(status string) (string, bool) {
	if !strings.Contains(status, "admission_refused") || !strings.Contains(status, "secret_like_content") {
		return "", false
	}
	kind := "unknown"
	if m := secretKindPattern.FindStringSubmatch(status); m != nil && len(m[1]) <= 64 {
		kind = m[1]
	}
	return kind, true
}

func (s *Service) secretHoldPath(repo string, pr int) string {
	return filepath.Join(s.state(repo), fmt.Sprintf("review-secret-hold-%d.json", pr))
}

// readSecretHold returns the hold that stands on head. A hold on an older head
// is no hold on this one.
func (s *Service) readSecretHold(repo string, pr int, head string) (secretHold, bool, error) {
	var h secretHold
	ok, err := fsutil.ReadJSON(s.secretHoldPath(repo, pr), &h)
	if err != nil || !ok || h.Head != head {
		return secretHold{}, false, err
	}
	return h, true, nil
}

// recordSecretRefusal holds the head whose request hk refused for secret-like
// content. The first refusal notifies the owner lane once; a refusal of the
// retry only moves RefusedAt. A notice that cannot be sent is logged and sent
// again by the next gate.
func (s *Service) recordSecretRefusal(ctx context.Context, r config.Repo, pr github.Pull, kind string) error {
	h, held, err := s.readSecretHold(r.Name, pr.Number, pr.Head.SHA)
	if err != nil {
		return err
	}
	if !held {
		h = secretHold{Head: pr.Head.SHA, Kind: kind}
	}
	h.RefusedAt = s.now()
	if err := fsutil.WriteJSON(s.secretHoldPath(r.Name, pr.Number), h); err != nil {
		return err
	}
	if h.Notified {
		return nil
	}
	if e := s.noticeSecretHold(ctx, r, pr, &h); e != nil && s.Log != nil {
		s.Log.Warn("secret-like hold notice", "pr", pr.Number, "error", e)
	}
	return nil
}

// noticeSecretHold tells the owner lane about a held head, the way a
// review-failed notice reaches it, and writes the audit row. Notified is saved
// only once both are done.
func (s *Service) noticeSecretHold(ctx context.Context, r config.Repo, pr github.Pull, h *secretHold) error {
	lane := s.ownerLane(r)
	text := fmt.Sprintf("[mergewake] REVIEW HELD %s#%d head=%s: hk refused the reviewer brief as secret-like content (kind %s). mergewake will not respawn this head. A new head, or a fixed hk guard, clears the hold.", r.Name, pr.Number, short7(pr.Head.SHA), h.Kind)
	nctx, cancel := reportContext(ctx)
	defer cancel()
	if e := s.Notifier.Notify(nctx, integrations.Event{ID: fmt.Sprintf("mergewake-review-secret-hold-%s-%d-%s", r.Name, pr.Number, pr.Head.SHA), Lane: lane, Type: "automation-failed", Text: text}); e != nil {
		return fmt.Errorf("review secret hold notice to %s: %w", lane, e)
	}
	if e := s.audit(r.Name, "review-blocked-secret-like", map[string]any{"pr": pr.Number, "head": pr.Head.SHA, "kind": h.Kind, "lane": lane}, false); e != nil {
		return e
	}
	h.Notified = true
	return fsutil.WriteJSON(s.secretHoldPath(r.Name, pr.Number), *h)
}

// secretHoldGate runs before a fresh reviewer is spawned for a head. It returns
// an ErrReviewBlocked for a held head, so no spawn happens and no failure is
// counted. The one retry is claimed here once an hour has passed since the
// refusal.
func (s *Service) secretHoldGate(ctx context.Context, r config.Repo, pr github.Pull) error {
	h, held, err := s.readSecretHold(r.Name, pr.Number, pr.Head.SHA)
	if err != nil || !held {
		return err
	}
	if !h.Retried && s.now().Sub(h.RefusedAt) > secretHoldRetryAfter {
		h.Retried = true
		return fsutil.WriteJSON(s.secretHoldPath(r.Name, pr.Number), h)
	}
	var noticeErr error
	if !h.Notified {
		noticeErr = s.noticeSecretHold(ctx, r, pr, &h)
	}
	return errors.Join(fmt.Errorf("%w: hk refused the reviewer brief for secret-like content (%s); a new head or a fixed hk guard clears the hold", ErrReviewBlocked, h.Kind), noticeErr)
}

// clearSecretHold removes the hold of a PR once a reviewer landed, so a later
// failure of that reviewer is an ordinary failure.
func (s *Service) clearSecretHold(repo string, pr int) error {
	if err := os.Remove(s.secretHoldPath(repo, pr)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}
