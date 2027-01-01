package pipeline

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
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
// money or order path was deferred to an hk task or left on the PR. It is recorded by the
// findings delivery and the merged-PR sweep. It never returns an error into a
// verdict or a delivery: a failed send is audited and retried on a later pass.

// deferNoticeLine is one accepted defer or leave on a matching path. Task is ""
// for a leave.
type deferNoticeLine struct {
	Key      string
	Thread   string // the #discussion_r<id> of the thread's first comment
	Path     string
	Line     int
	Severity string
	Task     string
}

// deferNoticeGroup is the accepted lines one accepting comment produced: a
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

// acceptedDeferNotices returns the accepted defers and leaves on the policy's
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

// deferNoticeCandidates lists every accepted defer and leave, grouped by its
// accepting comment, before the policy's path globs are applied. A settled block
// line counts when the fold accepted it as one of the two; a reply counts when
// it is an admitted author's leave with its reason, or defer naming an existing
// hk task other than the PR's own. A finding the gate grades block never accepts
// either. A lookup error is left out this pass and retried later.
func deferNoticeCandidates(fb github.ReviewFeedback, blocks []dispositionBlock, c dispositionCheck, blocked func(github.ReviewThread, string) bool) []deferNoticeGroup {
	groups := deferNoticeBlockGroups(fb, blocks, blocked)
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
			task, suffix := "", "leave"
			if !leaveReply.MatchString(reply.Body) {
				var ok bool
				if task, ok = deferNoticeReplyTask(reply.Body, c.defers); !ok {
					continue
				}
				suffix = task
			}
			id := deferNoticeReplyCommentID(t, reply)
			groups = append(groups, deferNoticeGroup{
				Kind: deferNoticeKindReply,
				ID:   id,
				Lines: []deferNoticeLine{{
					Key:      "reply:" + id + ":" + suffix,
					Thread:   deferNoticeThreadRef(t),
					Path:     t.Path,
					Line:     t.Line,
					Severity: sev,
					Task:     task,
				}},
			})
		}
	}
	return groups
}

// deferNoticeBlockGroups is the accepted defer and leave lines of the settled
// dispositions blocks, one group per block comment.
func deferNoticeBlockGroups(fb github.ReviewFeedback, blocks []dispositionBlock, blocked func(github.ReviewThread, string) bool) []deferNoticeGroup {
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
			if (bl.line.verb != "defer" && bl.line.verb != "leave") || bl.reason != "" {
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
			task := deferNoticeBlockLineTask(bl.line)
			if bl.line.verb == "defer" && !deferTaskID(task) {
				continue
			}
			g.Lines = append(g.Lines, deferNoticeLine{
				Key:      deferNoticeBlockLineKey(b, bl),
				Thread:   deferNoticeThreadRef(t),
				Path:     t.Path,
				Line:     t.Line,
				Severity: sev,
				Task:     task,
			})
		}
		if len(g.Lines) > 0 {
			groups = append(groups, g)
		}
	}
	return groups
}

// deferNoticeReplyTask is the task of a defer reply that names an existing hk
// task other than the PR's own. A failed own-task read is kept on the rule.
func deferNoticeReplyTask(body string, rule *deferTaskRule) (string, bool) {
	m := deferReply.FindStringSubmatch(body)
	if m == nil || !deferTaskID(m[1]) || rule == nil || rule.exists == nil {
		return "", false
	}
	own, err := rule.isOwnTask(m[1])
	if err != nil {
		rule.err = err
	}
	if err != nil || own {
		return "", false
	}
	exists, err := rule.taskExists(m[1])
	if err != nil || !exists {
		return "", false
	}
	return m[1], true
}

// deferNoticeBlockLineTask is the task a defer line names; "" for any other
// line, whatever a leave reason says.
func deferNoticeBlockLineTask(l dispositionLine) string {
	if l.verb != "defer" {
		return ""
	}
	if m := dispositionDeferRe.FindStringSubmatch(l.arg); m != nil {
		return m[1]
	}
	return ""
}

// deferNoticeBlockLineKey keys one block line by its comment, thread and line
// content, so editing another line or moving this line keeps its key while a
// changed line gets a new one.
func deferNoticeBlockLineKey(b dispositionBlock, bl blockLine) string {
	sum := sha256.Sum256([]byte(bl.line.raw))
	return fmt.Sprintf("block:%d:%s:%s:%s:%x", b.comment.ID, bl.thread, bl.line.verb, deferNoticeBlockLineTask(bl.line), sum[:8])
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
	Sent       []string          `json:"sent,omitempty"`
	Merged     bool              `json:"merged,omitempty"`
	RetryAt    time.Time         `json:"retry_at,omitempty,omitzero"`
	Swept      bool              `json:"swept,omitempty"`
	Watch      *deferNoticeWatch `json:"watch,omitempty"`
	CapAudited bool              `json:"cap_audited,omitempty"`
}

func (s *Service) deferNoticeLedgerFile(repo string, pr int) string {
	return filepath.Join(s.state(repo), "defer-notices", strconv.Itoa(pr)+".json")
}

// lockDeferNoticeLedger skips a busy PR so one busy notice cannot consume
// the sweep's budget while waiting for a ledger writer.
func (s *Service) lockDeferNoticeLedger(repo string, pr int) (func(), error) {
	unlock, free, err := tryLockFile(filepath.Join(s.state(repo), fmt.Sprintf("defer-notice-%d.lock", pr)))
	if err != nil {
		return nil, err
	}
	if !free {
		return nil, errors.New("defer notice ledger is busy")
	}
	return unlock, nil
}

func loadDeferNoticeLedger(path string) (deferNoticeLedger, error) {
	var led deferNoticeLedger
	_, e := fsutil.ReadJSON(path, &led)
	return led, e
}

// maxDeferNoticeKeys limits new notifications without evicting live keys.
const maxDeferNoticeKeys = 500

// deferNoticeFailed logs and audits a notice failure. It never returns an
// error into a verdict or the findings delivery.
func (s *Service) deferNoticeFailed(r config.Repo, pr int, key string, err error) {
	detail := integrations.Detail(err)
	if s.Log != nil {
		s.Log.Warn("defer notice failed", "pr", pr, "key", key, "error", detail)
	}
	if aerr := s.audit(r.Name, auditDeferNoticeFailed, map[string]any{"pr": pr, "key": key, "error": detail}, false); aerr != nil && s.Log != nil {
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
		target := "left on the PR"
		if l.Task != "" {
			target = "hk " + l.Task
		}
		item := emitSafe(fmt.Sprintf("r%s %s:%d %s -> %s", l.Thread, l.Path, l.Line, sev, target))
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

// sendDeferNotices reports accepted defers without failing the calling pass.
// Its result tells the merged sweep whether it can advance its watch.
func (s *Service) sendDeferNotices(ctx context.Context, r config.Repo, pr github.Pull, fb github.ReviewFeedback, blocks []dispositionBlock, c dispositionCheck, state string, o Options, merged ...mergedDeferNoticeDelivery) bool {
	if !o.Reporting() {
		return false
	}
	var p policy.Policy
	var err error
	var watch *deferNoticeWatch
	if len(merged) != 0 {
		p, watch = merged[0].policy, merged[0].watch
	} else {
		p, err = s.deferNoticePolicy(ctx, r)
	}
	if err == nil && len(p.DeferNotice.Paths) == 0 {
		return false
	}
	if err == nil {
		err = s.deliverDeferNotices(ctx, r, pr, fb, blocks, c, state, p, watch)
	}
	if err != nil && !errors.Is(err, errDeferNoticeSettling) && !errors.Is(err, errDeferNoticeSendFailed) {
		s.deferNoticeFailed(r, pr.Number, "delivery", err)
	}
	return err == nil
}

func (s *Service) deferNoticePolicy(ctx context.Context, r config.Repo) (policy.Policy, error) {
	base, err := s.GH.Head(ctx, r.Name, r.Branch)
	if err != nil {
		return policy.Policy{}, err
	}
	return s.Policy(ctx, r, base)
}

var errDeferNoticeSettling = errors.New("defer notice files are settling")

func (s *Service) deliverDeferNotices(ctx context.Context, r config.Repo, pr github.Pull, fb github.ReviewFeedback, blocks []dispositionBlock, c dispositionCheck, state string, p policy.Policy, watch *deferNoticeWatch) error {
	files, err := s.GH.Files(ctx, r.Name, pr.Number)
	if err != nil {
		return err
	}
	if len(files) != pr.ChangedFiles {
		if err := s.auditDeferNoticeSettling(r, pr); err != nil {
			return err
		}
		return errDeferNoticeSettling
	}
	class := p.ClassifyGuarded(files, r.Policy).Class
	candidates := deferNoticeCandidates(fb, blocks, c, deferNoticeBlocked(p, c.own, class))
	groups, err := filterDeferNotices(candidates, p)
	if err != nil {
		return err
	}
	unlock, err := s.lockDeferNoticeLedger(r.Name, pr.Number)
	if err != nil {
		return err
	}
	defer unlock()
	path := s.deferNoticeLedgerFile(r.Name, pr.Number)
	led, err := loadDeferNoticeLedger(path)
	if err != nil {
		return err
	}
	// An open delivery can finish after the first merged sweep. Its older
	// snapshot must not prune or resend keys from that sweep.
	if state == "open" && (led.Swept || led.Merged) {
		return nil
	}
	live := make(map[string]bool)
	for _, g := range candidates {
		for _, l := range g.Lines {
			live[l.Key] = true
		}
	}
	// Incomplete reads cannot establish that a previously accepted line
	// disappeared. In particular, a failed conversation read returns nil.
	blocksIncomplete := blocks == nil || slices.ContainsFunc(blocks, func(b dispositionBlock) bool { return !b.settled })
	repliesIncomplete := c.defers != nil && (c.defers.err != nil || len(c.defers.failed) != 0)
	before := len(led.Sent)
	led.Sent = slices.DeleteFunc(led.Sent, func(k string) bool {
		return !live[k] && !(blocksIncomplete && strings.HasPrefix(k, "block:")) &&
			!(repliesIncomplete && strings.HasPrefix(k, "reply:"))
	})
	sent := make(map[string]bool, len(led.Sent))
	for _, k := range led.Sent {
		sent[k] = true
	}
	pending := make(map[string]bool)
	for _, g := range groups {
		for _, l := range g.Lines {
			if !sent[l.Key] {
				pending[l.Key] = true
			}
		}
	}
	capReached := !led.CapAudited && len(led.Sent)+len(pending) > maxDeferNoticeKeys
	if capReached {
		if err := s.audit(r.Name, auditDeferNoticeCap, map[string]any{"pr": pr.Number}, false); err != nil {
			return err
		}
		led.CapAudited = true
	}
	markMerged := state == "merged" && !led.Merged
	if markMerged {
		led.Merged = true
	}
	if len(led.Sent) != before || capReached || markMerged {
		if err := fsutil.WriteJSON(path, led); err != nil {
			return err
		}
	}
	sendFailed, dirty := false, false
	lane := ""
	for _, g := range groups {
		if state == "merged" && ctx.Err() != nil {
			break
		}
		remaining := maxDeferNoticeKeys - len(led.Sent)
		if remaining <= 0 {
			break
		}
		var unsent []deferNoticeLine
		keys := make(map[string]bool)
		for _, l := range g.Lines {
			if !sent[l.Key] && !keys[l.Key] {
				unsent = append(unsent, l)
				keys[l.Key] = true
				if len(unsent) == remaining {
					break
				}
			}
		}
		if len(unsent) == 0 {
			continue
		}
		if lane == "" {
			lane = s.designLane(ctx, r, pr)
			if !config.PanewireLane(lane) {
				lane = s.deskLane()
			}
		}
		batch := make([]string, 0, len(unsent))
		for _, l := range unsent {
			batch = append(batch, l.Key)
		}
		key := strings.Join(batch, "\n")
		sum := sha256.Sum256([]byte(key))
		id := fmt.Sprintf("mergewake-defer-notice-%s-%d-%s", r.Name, pr.Number, hex.EncodeToString(sum[:12]))
		// Persist earlier merged sends before attempting another batch.
		// The final batch can share the watch transition's write.
		if dirty {
			if err := fsutil.WriteJSON(path, led); err != nil {
				return err
			}
			dirty = false
		}
		if state == "merged" && ctx.Err() != nil {
			break
		}
		noticeCtx := ctx
		cancel := func() {}
		if state == "open" {
			noticeCtx, cancel = reportContext(ctx)
		}
		err = s.Notifier.Notify(noticeCtx, integrations.Event{
			ID: id, Lane: lane, Type: "findings",
			Text: deferNoticeText(r, pr, state, g, unsent),
		})
		cancel()
		if err != nil {
			s.deferNoticeFailed(r, pr.Number, key, err)
			sendFailed = true
			continue
		}
		led.Sent = append(led.Sent, batch...)
		dirty = true
		if state == "open" {
			if err := fsutil.WriteJSON(path, led); err != nil {
				return err
			}
			dirty = false
		}
		for _, k := range batch {
			sent[k] = true
		}
	}
	var deliveryErr error
	switch {
	case sendFailed:
		deliveryErr = errDeferNoticeSendFailed
	case state == "merged" && ctx.Err() != nil:
		deliveryErr = ctx.Err()
	case state == "merged" && (blocksIncomplete || repliesIncomplete):
		deliveryErr = errors.New("defer notice dispositions could not be fully checked")
	case state == "merged":
		led.Swept, led.Watch, led.RetryAt = true, watch, time.Time{}
		dirty = true
	}
	if dirty {
		if err := fsutil.WriteJSON(path, led); err != nil {
			return err
		}
	}
	return deliveryErr
}

var errDeferNoticeSendFailed = errors.New("defer notice send failed")
