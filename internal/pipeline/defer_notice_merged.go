package pipeline

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/mgh3326/mergewake/internal/config"
	"github.com/mgh3326/mergewake/internal/fsutil"
	"github.com/mgh3326/mergewake/internal/github"
	"github.com/mgh3326/mergewake/internal/policy"
)

const (
	deferNoticeInterval      = 15 * time.Minute
	deferNoticeWindow        = 7 * 24 * time.Hour
	deferNoticeSweepBudget   = 30 * time.Second
	deferNoticeAttemptBudget = 10 * time.Second
	// Leave the caller time to enqueue the open PRs it already discovered.
	deferNoticeEnqueueReserve = 5 * time.Second
)

type deferNoticeWatch struct {
	Until  time.Time `json:"until"`
	NextAt time.Time `json:"next_at"`
}

type mergedDeferNoticeDelivery struct {
	policy policy.Policy
	watch  *deferNoticeWatch
}

type deferNoticeClosedLister interface {
	ClosedPullsSince(context.Context, string, string, time.Time) ([]github.Pull, error)
}

type deferNoticeClosedScan struct {
	mu     sync.Mutex
	nextAt time.Time
	pulls  []github.Pull
}

// deferNoticeScanMu protects each service's map. Each scan has its own lock.
var deferNoticeScanMu sync.Mutex

func (s *Service) deferNoticeScan(key string) *deferNoticeClosedScan {
	deferNoticeScanMu.Lock()
	defer deferNoticeScanMu.Unlock()
	if s.deferNoticeScans == nil {
		s.deferNoticeScans = make(map[string]*deferNoticeClosedScan)
	}
	scan := s.deferNoticeScans[key]
	if scan == nil {
		scan = &deferNoticeClosedScan{}
		s.deferNoticeScans[key] = scan
	}
	return scan
}

func (s *Service) auditDeferNoticeSettling(r config.Repo, pr github.Pull) error {
	dir := filepath.Join(s.state(r.Name), "defer-notice-settling")
	path := filepath.Join(dir, fmt.Sprintf("%d-%x", pr.Number, pr.Head.SHA))
	unlock := lockPath(path)
	defer unlock()
	if _, err := os.Stat(path); err == nil {
		return nil
	} else if !os.IsNotExist(err) {
		return err
	}
	if err := s.audit(r.Name, auditDeferNoticeSettling, map[string]any{"pr": pr.Number, "head": pr.Head.SHA}, false); err != nil {
		return err
	}
	return fsutil.Atomic(path, nil, 0600)
}

// sweepMergedDeferNotices discovers recent merges and processes due watches.
// Older GitHub implementations share the feed's single closed page.
func (s *Service) sweepMergedDeferNotices(ctx context.Context, r config.Repo, closed func(context.Context) ([]github.Pull, error), o Options) {
	if !o.Reporting() {
		return
	}
	deadline := time.Now().Add(deferNoticeSweepBudget)
	if parentDeadline, ok := ctx.Deadline(); ok {
		reserved := parentDeadline.Add(-deferNoticeEnqueueReserve)
		if reserved.Before(deadline) {
			deadline = reserved
		}
	}
	ctx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	if ctx.Err() != nil {
		return
	}
	scan := s.deferNoticeScan(filepath.Join(s.state(r.Name), r.Branch))
	if !scan.mu.TryLock() {
		return
	}
	defer scan.mu.Unlock()
	p, err := s.deferNoticePolicy(ctx, r)
	if err != nil {
		s.deferNoticeFailed(r, 0, "policy", err)
		return
	}
	if len(p.DeferNotice.Paths) == 0 {
		return
	}
	now := s.now()
	dir := filepath.Dir(s.deferNoticeLedgerFile(r.Name, 1))
	entries, err := os.ReadDir(dir)
	if err != nil && !os.IsNotExist(err) {
		s.deferNoticeFailed(r, 0, "watch directory", err)
	}
	existing := make(map[int]bool)
	for _, entry := range entries {
		if ctx.Err() != nil {
			return
		}
		name, ok := strings.CutSuffix(entry.Name(), ".json")
		if !ok || entry.IsDir() {
			continue
		}
		n, err := strconv.Atoi(name)
		if err != nil {
			continue
		}
		led, err := loadDeferNoticeLedger(s.deferNoticeLedgerFile(r.Name, n))
		existing[n] = led.Swept || led.Watch != nil || now.Before(led.RetryAt) || err != nil
		switch {
		case err != nil:
			s.deferNoticeFailed(r, n, "watch ledger", err)
		case led.Watch == nil:
		case !now.Before(led.Watch.Until):
			s.saveDeferNoticeWatch(r, n, time.Time{}, time.Time{})
		case !now.Before(led.Watch.NextAt) && !now.Before(led.RetryAt):
			s.sweepMergedDeferNotice(ctx, r, n, now, led.Watch.Until, p, o)
		}
	}
	if ctx.Err() != nil {
		return
	}
	now = s.now()
	if !now.Before(scan.nextAt) {
		scan.nextAt = now.Add(deferNoticeInterval)
		// Reserve part of the post-watch budget for first-sight attempts.
		reserve := min(deferNoticeAttemptBudget, time.Until(deadline)/4)
		discoveryCtx, cancelDiscovery := context.WithDeadline(ctx, deadline.Add(-reserve))
		var pulls []github.Pull
		var err error
		if lister, ok := s.GH.(deferNoticeClosedLister); ok {
			pulls, err = lister.ClosedPullsSince(discoveryCtx, r.Name, r.Branch, now.Add(-deferNoticeWindow))
		} else {
			pulls, err = closed(discoveryCtx)
		}
		cancelDiscovery()
		if errors.Is(err, github.ErrClosedListingTruncated) {
			if auditErr := s.audit(r.Name, auditDeferNoticeListingTruncated, map[string]any{"branch": r.Branch}, false); auditErr != nil {
				s.deferNoticeFailed(r, 0, "listing audit", auditErr)
			}
			err = nil
		}
		if err != nil {
			s.deferNoticeFailed(r, 0, "closed pulls", err)
		}
		switch {
		case err == nil:
			scan.pulls = pulls
		case len(pulls) > 0:
			scan.pulls = mergeDeferNoticePulls(pulls, scan.pulls, now.Add(-deferNoticeWindow))
		}
	}
	for _, pr := range scan.pulls {
		if ctx.Err() != nil {
			return
		}
		if existing[pr.Number] || pr.MergedAt == nil {
			continue
		}
		if merged := parsedTime(*pr.MergedAt); merged != nil && !merged.Before(now.Add(-deferNoticeWindow)) {
			existing[pr.Number] = true
			s.sweepMergedDeferNotice(ctx, r, pr.Number, now, merged.Add(deferNoticeWindow), p, o)
		}
	}
}

// mergeDeferNoticePulls keeps fresh rows ahead of cached rows and lets a
// fresh row supersede its cached duplicate even if the fresh row is ineligible.
func mergeDeferNoticePulls(fresh, cached []github.Pull, since time.Time) []github.Pull {
	seen := make(map[int]bool, len(fresh)+len(cached))
	pulls := make([]github.Pull, 0, len(fresh)+len(cached))
	for _, listing := range [][]github.Pull{fresh, cached} {
		for _, pr := range listing {
			if seen[pr.Number] {
				continue
			}
			seen[pr.Number] = true
			if pr.MergedAt == nil {
				continue
			}
			if merged := parsedTime(*pr.MergedAt); merged != nil && !merged.Before(since) {
				pulls = append(pulls, pr)
			}
		}
	}
	return pulls
}

func (s *Service) sweepMergedDeferNotice(ctx context.Context, r config.Repo, n int, now, until time.Time, p policy.Policy, o Options) {
	if !o.Reporting() {
		return
	}
	deadline, _ := ctx.Deadline()
	ctx, cancel := context.WithTimeout(ctx, min(deferNoticeAttemptBudget, time.Until(deadline)/2))
	defer cancel()
	ctx = github.FreshEvidence(ctx)
	success := false
	defer func() {
		if !success {
			s.saveDeferNoticeWatch(r, n, until, s.now().Add(deferNoticeInterval))
		}
	}()
	pr, err := s.GH.Pull(ctx, r.Name, n)
	if err != nil {
		s.deferNoticeFailed(r, n, "pull", err)
		return
	}
	fb, err := s.GH.ReviewFeedback(ctx, r.Name, n)
	if err != nil {
		s.deferNoticeFailed(r, n, "review feedback", err)
		return
	}
	comments, err := s.GH.IssueComments(ctx, r.Name, n)
	if err != nil {
		s.deferNoticeFailed(r, n, "conversation comments", err)
		return
	}
	var watch *deferNoticeWatch
	for _, t := range fb.Threads {
		if t.IsResolved {
			continue
		}
		matches, err := p.DeferNoticePath(t.Path)
		if err != nil {
			s.deferNoticeFailed(r, n, "policy", err)
			return
		}
		if matches {
			watch = &deferNoticeWatch{Until: until, NextAt: now.Add(deferNoticeInterval)}
			break
		}
	}
	check := dispositionCheck{
		fixes: s.fixVerifier(ctx, r.Name, pr), defers: s.deferTaskRule(ctx, r, pr),
		own: policy.NormalizeAuthor(s.Config.Review.Login), fleet: s.Config.Review.FleetAuthors,
	}
	_, blocks := foldDispositionBlocks(comments, fb, check)
	success = s.sendDeferNotices(ctx, r, pr, fb, blocks, check, "merged", o, mergedDeferNoticeDelivery{policy: p, watch: watch})
}

func (s *Service) saveDeferNoticeWatch(r config.Repo, n int, until, retryAt time.Time) {
	err := func() error {
		unlock, err := s.lockDeferNoticeLedger(r.Name, n)
		if err != nil {
			return err
		}
		defer unlock()
		path := s.deferNoticeLedgerFile(r.Name, n)
		led, err := loadDeferNoticeLedger(path)
		if err != nil {
			return err
		}
		led.RetryAt = retryAt
		if retryAt.IsZero() {
			led.Watch = nil
		} else if led.Watch != nil {
			led.Watch.NextAt = retryAt
		} else if !led.Swept {
			led.Watch = &deferNoticeWatch{Until: until, NextAt: retryAt}
		}
		return fsutil.WriteJSON(path, led)
	}()
	if err != nil {
		s.deferNoticeFailed(r, n, "watch ledger", err)
	}
}
