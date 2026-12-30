package pipeline

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/mgh3326/mergewake/internal/config"
	"github.com/mgh3326/mergewake/internal/integrations"
)

// keptNoticeAction is the row written once the owner lane was told of a removed
// checkout whose commits were kept under a name of their own.
const keptNoticeAction = "kept-notice"

// keptNoticeWindow is how long a removal's notice is still sent.
const keptNoticeWindow = 7 * 24 * time.Hour

// sendKeptNotices tells the repository's owner lane of each removed checkout
// whose commits were kept (reap_kept_commits.go): every removal of the last
// seven days with no kept-notice row is sent, then recorded. A send that fails
// is left for a later pass. The event id is the checkout's own, so sending one
// again is the same event.
func (s *Service) sendKeptNotices(ctx context.Context, r config.Repo) (errs []error) {
	receipts, err := s.reapReceipts(r.Name)
	if err != nil {
		return []error{fmt.Errorf("kept notices: receipts: %w", err)}
	}
	told := map[string]bool{}
	for _, v := range receipts {
		if v.Action == keptNoticeAction {
			told[keptNoticeID(r.Name, v)] = true
		}
	}
	since := s.now().Add(-keptNoticeWindow)
	for _, v := range receipts {
		if v.Action != "remove-worktree" || v.Result != "removed" || v.KeptRef == "" || v.Time.Before(since) {
			continue
		}
		id := keptNoticeID(r.Name, v)
		if told[id] {
			continue
		}
		told[id] = true
		if err := s.sendKeptNotice(ctx, r, id, v); err != nil {
			errs = append(errs, fmt.Errorf("kept notice %s %s: %w", v.Host, v.Worktree, err))
		}
	}
	return errs
}

func (s *Service) sendKeptNotice(ctx context.Context, r config.Repo, id string, v reapReceipt) error {
	if _, off := s.Notifier.(integrations.Noop); off || s.Notifier == nil {
		return errors.New("kept-notice를 보낼 notifier가 설정되지 않았습니다")
	}
	// A removal is told even when the pass that made it is out of time.
	reportCtx, cancel := reportContext(ctx)
	defer cancel()
	if err := s.Notifier.Notify(reportCtx, integrations.Event{ID: id, Text: keptNoticeText(r.Name, v), Lane: s.ownerLane(r), Type: "info"}); err != nil {
		return err
	}
	return s.reapNote(reapReceipt{Action: keptNoticeAction, Repo: r.Name, PR: v.PR, Host: v.Host, Cwd: v.Cwd,
		Worktree: v.Worktree, Branch: v.Branch, Head: v.Head, Job: v.Job, KeptRef: v.KeptRef, Result: "sent"}, false)
}

// keptNoticeID is made from the repository, host, checkout and head.
func keptNoticeID(repo string, v reapReceipt) string {
	sum := sha256.Sum256([]byte(strings.Join([]string{repo, v.Host, v.Worktree, v.Head}, "\n")))
	return "mergewake-kept-commits-" + hex.EncodeToString(sum[:12])
}

// keptNoticeText is the event's text, for the operator: in Korean, with the
// identifiers as they are.
func keptNoticeText(repo string, v reapReceipt) string {
	count := ""
	if v.KeptCommits > 0 {
		count = fmt.Sprintf(" %d개", v.KeptCommits)
	}
	pull := v.TakenOverPull
	if pull == 0 {
		pull = v.PR
	}
	return fmt.Sprintf("[mergewake] %s 마무리된 작업의 체크아웃 제거: GitHub 에 없던 커밋%s 보관 %s | host %s, 경로 %s | 체크아웃 job %s, 마무리 job %s | PR #%d | 문서 hk:doc/%s",
		repo, count, v.KeptRef, v.Host, v.Worktree, v.Job, v.TakenOverBy, pull, v.LeftoversDocument)
}
