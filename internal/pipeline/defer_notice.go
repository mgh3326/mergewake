package pipeline

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/mgh3326/mergewake/internal/config"
	"github.com/mgh3326/mergewake/internal/fsutil"
	"github.com/mgh3326/mergewake/internal/github"
	"github.com/mgh3326/mergewake/internal/integrations"
	"github.com/mgh3326/mergewake/internal/policy"
)

// A defer notice tells the repo's design lane that a review finding on a
// money or order path was deferred to an hk task. It is recorded by the
// findings delivery after its own work and never returns an error into a
// verdict or a delivery: a failed send is audited and retried on a later pass.

// deferNoticeLine is one accepted defer on a matching path.
type deferNoticeLine struct {
	Key      string
	Thread   string // the #discussion_r<id> of the thread's first comment
	Path     string
	Line     int
	Severity string
	Task     string
}

// deferNoticeGroup is the accepted defers one accepting comment produced: a
// dispositions block or a thread reply. Kind is the phrase the event text
// uses after "via".
type deferNoticeGroup struct {
	Kind  string
	ID    string
	Lines []deferNoticeLine
}

const (
	deferNoticeKindDispositions = "dispositions comment"
	deferNoticeKindReply        = "thread reply"
	deferNoticeLimit            = 10
	deferNoticeTextReserve      = 48
)

// acceptedDeferNotices returns the accepted defers on the policy's
// defer_notice paths, grouped by accepting comment. Block lines come from
// foldDispositionBlocks on the raw feedback and comments; thread replies come
// from the raw feedback itself, so a synthetic reply folded from a block can
// never read as a thread reply.
func acceptedDeferNotices(fb github.ReviewFeedback, comments []github.IssueComment, c dispositionCheck, p policy.Policy, class ...string) ([]deferNoticeGroup, error) {
	_, blocks := foldDispositionBlocks(comments, fb, c)
	cls := "routine"
	if len(class) > 0 && class[0] != "" {
		cls = class[0]
	}
	return filterDeferNotices(deferNoticeCandidates(fb, blocks, c, deferNoticeBlocked(p, c.own, cls)), p)
}

// deferNoticeCandidates lists every accepted defer, grouped by its accepting
// comment, before the policy's path globs are applied. A settled block line
// counts when the fold accepted it as a defer; a reply counts when it is an
// admitted author's defer naming an existing hk task other than the PR's own.
// A finding the gate grades block never accepts a defer. A lookup error is
// left out this pass and retried later.
func deferNoticeCandidates(fb github.ReviewFeedback, blocks []dispositionBlock, c dispositionCheck, blocked func(github.ReviewThread, string) bool) []deferNoticeGroup {
	byThread := map[string]github.ReviewThread{}
	for _, t := range fb.Threads {
		byThread[t.ID] = t
	}
	var groups []deferNoticeGroup
	for _, b := range blocks {
		if !b.settled {
			continue
		}
		g := deferNoticeGroup{Kind: deferNoticeKindDispositions, ID: strconv.FormatInt(b.comment.ID, 10)}
		for _, bl := range b.lines {
			if bl.line.verb != "defer" || bl.reason != "" {
				continue
			}
			t, ok := byThread[bl.thread]
			if !ok || len(t.Comments) == 0 {
				continue
			}
			first := t.Comments[0]
			sev := github.ThreadSeverity(first.Author, first.Body)
			if blocked != nil && blocked(t, sev) {
				continue
			}
			m := dispositionDeferRe.FindStringSubmatch(bl.line.arg)
			if m == nil || !deferTaskID(m[1]) {
				continue
			}
			g.Lines = append(g.Lines, deferNoticeLine{
				Key:      deferNoticeBlockLineKey(b, bl),
				Thread:   deferNoticeThreadRef(t),
				Path:     t.Path,
				Line:     t.Line,
				Severity: sev,
				Task:     m[1],
			})
		}
		if len(g.Lines) > 0 {
			groups = append(groups, g)
		}
	}
	for _, t := range fb.Threads {
		if len(t.Comments) == 0 {
			continue
		}
		first := t.Comments[0]
		author := policy.NormalizeAuthor(first.Author)
		ownReview := c.own != "" && author == c.own
		sev := github.ThreadSeverity(first.Author, first.Body)
		if blocked != nil && blocked(t, sev) {
			continue
		}
		for i := 1; i < len(t.Comments); i++ {
			reply := t.Comments[i]
			if !answeredBy(reply, author, ownReview, c.fleet) {
				continue
			}
			m := deferReply.FindStringSubmatch(reply.Body)
			if m == nil || !deferTaskID(m[1]) {
				continue
			}
			rule := c.defers
			if rule == nil || rule.exists == nil {
				continue
			}
			own, err := rule.isOwnTask(m[1])
			if err != nil || own {
				continue
			}
			exists, err := rule.taskExists(m[1])
			if err != nil || !exists {
				continue
			}
			id := deferNoticeReplyCommentID(t, reply)
			groups = append(groups, deferNoticeGroup{
				Kind: deferNoticeKindReply,
				ID:   id,
				Lines: []deferNoticeLine{{
					Key:      "reply:" + id + ":" + m[1],
					Thread:   deferNoticeThreadRef(t),
					Path:     t.Path,
					Line:     t.Line,
					Severity: sev,
					Task:     m[1],
				}},
			})
		}
	}
	return groups
}

// deferNoticeBlockLineKey keys one block line by its comment, thread and line
// content, so editing another line or moving this line keeps its key while a
// changed defer target gets a new one.
func deferNoticeBlockLineKey(b dispositionBlock, bl blockLine) string {
	return fmt.Sprintf("block:%d:%s:%s", b.comment.ID, bl.thread, bl.line.raw)
}

// deferNoticeBlocked reports whether the configured review_gate grades the
// finding block for the PR's class: a block finding never accepts a defer.
func deferNoticeBlocked(p policy.Policy, login, class string) func(github.ReviewThread, string) bool {
	gate := policy.ReviewGate{}
	if p.ReviewGate != nil {
		gate = *p.ReviewGate
	}
	gate = gate.WithOwnLogin(login)
	return func(t github.ReviewThread, sev string) bool {
		if len(t.Comments) == 0 {
			return true
		}
		author := policy.NormalizeAuthor(t.Comments[0].Author)
		f := policy.ReviewFinding{
			Author: author, Severity: sev, Path: t.Path, Line: t.Line,
			OwnReview: login != "" && author == login, CommitSHA: postedOn(t.Comments[0]),
		}
		return gate.Grade(f, class) == policy.GradeBlock
	}
}

// deferNoticeThreadRef is the thread's discussion id, or its GraphQL id when
// the first comment carries no link.
func deferNoticeThreadRef(t github.ReviewThread) string {
	if id := threadDiscussionID(t); id != "" {
		return id
	}
	return t.ID
}

// deferNoticeReplyCommentID returns the reply comment's database id from its
// GitHub link. A link-less comment falls back to a digest of its thread,
// author, time and body so two replies never share an idempotency key.
func deferNoticeReplyCommentID(t github.ReviewThread, c github.ReviewComment) string {
	if m := discussionIDRe.FindStringSubmatch(c.URL); m != nil {
		return m[1]
	}
	sum := sha256.Sum256([]byte(t.ID + "\x00" + c.Author + "\x00" + c.CreatedAt.UTC().Format(time.RFC3339Nano) + "\x00" + c.Body))
	return "h" + hex.EncodeToString(sum[:6])
}

// filterDeferNotices keeps the accepted defers whose thread path matches the
// policy's defer_notice paths. Empty paths turn the feature off.
func filterDeferNotices(groups []deferNoticeGroup, p policy.Policy) ([]deferNoticeGroup, error) {
	if len(p.DeferNotice.Paths) == 0 {
		return nil, nil
	}
	var out []deferNoticeGroup
	for _, g := range groups {
		var lines []deferNoticeLine
		for _, l := range g.Lines {
			ok, err := p.DeferNoticePath(l.Path)
			if err != nil {
				return nil, err
			}
			if ok {
				lines = append(lines, l)
			}
		}
		if len(lines) > 0 {
			g.Lines = lines
			out = append(out, g)
		}
	}
	return out, nil
}

// deferNoticeLedger is one PR's record of the defer notice keys already sent.
type deferNoticeLedger struct {
	Sent []string `json:"sent,omitempty"`
}

func (s *Service) deferNoticeLedgerFile(repo string, pr int) string {
	return filepath.Join(s.state(repo), "defer-notices", strconv.Itoa(pr)+".json")
}

// lockDeferNoticeLedger takes the ledger's in-process lock and its flock, as
// the dispositions ledger does.
func (s *Service) lockDeferNoticeLedger(repo string, pr int) (func(), error) {
	path := s.deferNoticeLedgerFile(repo, pr)
	unlockProc := lockPath(path)
	unlockFile, e := lockFile(path + ".lock")
	if e != nil {
		unlockProc()
		return nil, e
	}
	return func() { unlockFile(); unlockProc() }, nil
}

func loadDeferNoticeLedger(path string) (deferNoticeLedger, error) {
	var led deferNoticeLedger
	_, e := fsutil.ReadJSON(path, &led)
	return led, e
}

// maxDeferNoticeKeys bounds the per-PR defer notice ledger, as the
// dispositions ledger bounds its seen blocks.
const maxDeferNoticeKeys = 500

// recordDeferNoticeKeys saves a batch's keys after its event was sent. The
// ledger is reread under the lock so a concurrent writer's keys are kept.
func (s *Service) recordDeferNoticeKeys(repo string, pr int, keys []string) error {
	unlock, e := s.lockDeferNoticeLedger(repo, pr)
	if e != nil {
		return e
	}
	defer unlock()
	path := s.deferNoticeLedgerFile(repo, pr)
	led, e := loadDeferNoticeLedger(path)
	if e != nil {
		return e
	}
	seen := make(map[string]bool, len(led.Sent))
	for _, k := range led.Sent {
		seen[k] = true
	}
	changed := false
	for _, k := range keys {
		if !seen[k] {
			led.Sent = append(led.Sent, k)
			seen[k] = true
			changed = true
		}
	}
	if len(led.Sent) > maxDeferNoticeKeys {
		led.Sent = led.Sent[len(led.Sent)-maxDeferNoticeKeys:]
		changed = true
	}
	if !changed {
		return nil
	}
	return fsutil.WriteJSON(path, led)
}

// deferNoticeFailed logs and audits a notice failure. It never returns an
// error into a verdict or the findings delivery.
func (s *Service) deferNoticeFailed(r config.Repo, pr int, key string, err error) {
	detail := integrations.Detail(err)
	if s.Log != nil {
		s.Log.Warn("defer notice failed", "pr", pr, "key", key, "error", detail)
	}
	if aerr := s.audit(r.Name, "defer-notice-failed", map[string]any{"pr": pr, "key": key, "error": detail}, false); aerr != nil && s.Log != nil {
		s.Log.Warn("defer notice audit failed", "pr", pr, "key", key, "error", aerr)
	}
}

// deferNoticeText renders one defer notice within findingsLaneText: at most
// ten items, then "; and <n> more". state is the word after the PR number
// ("open", or "merged" for the merged-PR sweep).
func deferNoticeText(r config.Repo, pr github.Pull, state string, g deferNoticeGroup, lines []deferNoticeLine) string {
	head := emitSafe(fmt.Sprintf("[mergewake] DEFER_NOTICE %s#%d (%s) | ", r.Name, pr.Number, state))
	tail := emitSafe(fmt.Sprintf(" | via %s %s | money/order path (policy defer_notice); merge not held", g.Kind, g.ID))
	budget := findingsLaneText - len(head) - len(tail) - deferNoticeTextReserve
	if budget < 0 {
		budget = 0
	}
	var items []string
	used := 0
	for _, l := range lines {
		if len(items) == deferNoticeLimit {
			break
		}
		sev := l.Severity
		if sev == "" {
			sev = "unrated"
		}
		item := emitSafe(fmt.Sprintf("r%s %s:%d %s -> hk %s", l.Thread, l.Path, l.Line, sev, l.Task))
		add := len(item)
		if len(items) > 0 {
			add += len("; ")
		}
		if used+add > budget {
			break
		}
		items = append(items, item)
		used += add
	}
	more := ""
	if rest := len(lines) - len(items); rest > 0 {
		more = fmt.Sprintf("; and %d more", rest)
	}
	text := head + strings.Join(items, "; ") + more + tail
	if len(text) > findingsLaneText {
		text = clip(text, findingsLaneText)
	}
	return text
}

// sendDeferNotices sends one findings event per accepting comment whose
// accepted defer lines are on matching paths and not yet in this PR's defer
// notice ledger. It runs in a findings recording pass after the pass's own
// work; every failure is audited as defer-notice-failed and nothing is
// returned. The event's state word is a parameter for the merged-PR sweep.
func (s *Service) sendDeferNotices(ctx context.Context, r config.Repo, pr github.Pull, fb github.ReviewFeedback, blocks []dispositionBlock, c dispositionCheck, state string, o Options) {
	if !o.Reporting() {
		return
	}
	base, err := s.GH.Head(ctx, r.Name, r.Branch)
	if err != nil {
		s.deferNoticeFailed(r, pr.Number, "policy", err)
		return
	}
	p, err := s.Policy(ctx, r, base)
	if err != nil {
		s.deferNoticeFailed(r, pr.Number, "policy", err)
		return
	}
	if len(p.DeferNotice.Paths) == 0 {
		return
	}
	files, err := s.GH.Files(ctx, r.Name, pr.Number)
	if err != nil {
		s.deferNoticeFailed(r, pr.Number, "policy", err)
		return
	}
	class := p.ClassifyGuarded(files, r.Policy).Class
	groups := deferNoticeCandidates(fb, blocks, c, deferNoticeBlocked(p, c.own, class))
	groups, err = filterDeferNotices(groups, p)
	if err != nil {
		s.deferNoticeFailed(r, pr.Number, "policy", err)
		return
	}
	if len(groups) == 0 {
		return
	}
	lane := s.designLane(ctx, r, pr)
	if !config.PanewireLane(lane) {
		lane = s.deskLane()
	}
	path := s.deferNoticeLedgerFile(r.Name, pr.Number)
	led, err := loadDeferNoticeLedger(path)
	if err != nil {
		s.deferNoticeFailed(r, pr.Number, deferNoticeGroupsKey(groups), err)
		return
	}
	sent := make(map[string]bool, len(led.Sent))
	for _, k := range led.Sent {
		sent[k] = true
	}
	for _, g := range groups {
		var unsent []deferNoticeLine
		var keys []string
		for _, l := range g.Lines {
			if sent[l.Key] {
				continue
			}
			unsent = append(unsent, l)
			keys = append(keys, l.Key)
		}
		if len(unsent) == 0 {
			continue
		}
		key := strings.Join(keys, "\n")
		sum := sha256.Sum256([]byte(key))
		id := fmt.Sprintf("mergewake-defer-notice-%s-%d-%s", r.Name, pr.Number, hex.EncodeToString(sum[:12]))
		reportCtx, cancel := reportContext(ctx)
		err = s.Notifier.Notify(reportCtx, integrations.Event{
			ID:   id,
			Lane: lane,
			Type: "findings",
			Text: deferNoticeText(r, pr, state, g, unsent),
		})
		cancel()
		if err != nil {
			s.deferNoticeFailed(r, pr.Number, key, err)
			continue
		}
		if err := s.recordDeferNoticeKeys(r.Name, pr.Number, keys); err != nil {
			s.deferNoticeFailed(r, pr.Number, key, err)
			continue
		}
		for _, k := range keys {
			sent[k] = true
		}
	}
}

func deferNoticeGroupsKey(groups []deferNoticeGroup) string {
	var keys []string
	for _, g := range groups {
		for _, l := range g.Lines {
			keys = append(keys, l.Key)
		}
	}
	return strings.Join(keys, "\n")
}
