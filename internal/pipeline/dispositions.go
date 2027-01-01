package pipeline

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/mgh3326/mergewake/internal/config"
	"github.com/mgh3326/mergewake/internal/fsutil"
	"github.com/mgh3326/mergewake/internal/github"
	"github.com/mgh3326/mergewake/internal/policy"
)

// A dispositions block is one PR conversation comment that answers review
// threads in one place. Its header line opens it and the first blank line (or
// the end of the comment) closes it:
//
//	Mergewake-Dispositions:
//	r<thread> fixed <sha>
//	r<thread> dismiss <evidence>
//	r<thread> defer hk <task id>
//	r<thread> leave <reason>
//
// Each line is checked the way a reply on its thread is checked, and a line
// that passes is folded into the feedback as a reply by its author at its
// time, so every rule the gate and delivery apply to replies applies to it
// too. A line that fails is refused: it changes nothing on the thread, the
// author gets a note on the thread in the next findings delivery, and the
// refusal is audited once.

// dispositionsHeader opens a dispositions block.
const dispositionsHeader = "Mergewake-Dispositions:"

var (
	dispositionLineRe  = regexp.MustCompile(`(?i)^r(\d+)\s+(fixed|dismiss|defer|leave)(?:\s+(.*))?$`)
	dispositionSHARe   = regexp.MustCompile(`^[0-9a-fA-F]{7,40}$`)
	dispositionDeferRe = regexp.MustCompile(`(?i)^hk\s+(\d+)$`)
	dispositionWordRe  = regexp.MustCompile(`\w`)
	// leaveWordRe finds a word in any script: a leave reason may be Korean.
	leaveWordRe    = regexp.MustCompile(`[\p{L}\p{N}]`)
	discussionIDRe = regexp.MustCompile(`#discussion_r(\d+)`)
)

// dispositionLine is one line of a dispositions block.
type dispositionLine struct {
	raw  string // the trimmed line
	id   string // the numeric id after r, "" when the line does not parse
	verb string // "fixed", "dismiss", "defer" or "leave"; "" when the line does not parse
	arg  string // what follows the verb, trimmed
}

// ref names the line's thread as the author wrote it: r<id>, or the line
// itself when it names none.
func (l dispositionLine) ref() string {
	if l.id != "" {
		return "r" + l.id
	}
	return clip(l.raw, 80)
}

// parseDispositionBlocks returns every line of every dispositions block in
// body, in order. Text outside a block is ignored.
func parseDispositionBlocks(body string) []dispositionLine {
	var out []dispositionLine
	in := false
	for _, line := range strings.Split(body, "\n") {
		t := strings.TrimSpace(line)
		switch {
		case t == "":
			in = false
		case !in && strings.EqualFold(t, dispositionsHeader):
			in = true
		case in:
			out = append(out, parseDispositionLine(t))
		}
	}
	return out
}

func parseDispositionLine(t string) dispositionLine {
	l := dispositionLine{raw: t}
	if m := dispositionLineRe.FindStringSubmatch(t); m != nil {
		l.id, l.verb, l.arg = m[1], strings.ToLower(m[2]), strings.TrimSpace(m[3])
	}
	return l
}

// threadDiscussionID is the numeric id of a thread's first comment, the <id>
// in its #discussion_r<id> link: the id a dispositions line names.
func threadDiscussionID(t github.ReviewThread) string {
	if len(t.Comments) == 0 {
		return ""
	}
	if m := discussionIDRe.FindStringSubmatch(t.Comments[0].URL); m != nil {
		return m[1]
	}
	return ""
}

// dispositionCheck is what folding a block needs from the pass that reads it.
type dispositionCheck struct {
	fixes  *fixVerifierState
	defers *deferTaskRule
	own    string   // the review login, normalized
	fleet  []string // the fleet authors, as answeredBy reads them
}

// check judges one line on its thread. It returns the synthetic reply the line
// stands for, or the reason it is refused. A lookup GitHub or hk could not
// answer is an error: the line is neither accepted nor refused.
func (c dispositionCheck) check(l dispositionLine, t github.ReviewThread, cm github.IssueComment) (github.ReviewComment, string, error) {
	first := t.Comments[0]
	author := policy.NormalizeAuthor(first.Author)
	ownReview := c.own != "" && author == c.own
	voice := github.ReviewComment{Author: cm.User.Login, AuthorType: cm.User.Type, CreatedAt: cm.CreatedAt}
	if !answeredBy(voice, author, ownReview, c.fleet) {
		return voice, "author cannot answer this thread", nil
	}
	var body string
	switch l.verb {
	case "fixed":
		sha := strings.ToLower(l.arg)
		if !dispositionSHARe.MatchString(sha) {
			return voice, "fixed needs a commit of 7-40 hex digits", nil
		}
		before := c.fixes.err
		if !c.fixes.verified(sha, postedOn(first)) {
			if c.fixes.err != before {
				return voice, "", c.fixes.err
			}
			return voice, "fixed " + sha + " is not a commit after the finding's head in this PR", nil
		}
		body = "Disposition: fixed " + sha
	case "dismiss":
		if !dispositionWordRe.MatchString(l.arg) {
			return voice, "dismiss needs its evidence after the verb", nil
		}
		body = "Dismiss: " + l.arg
	case "defer":
		m := dispositionDeferRe.FindStringSubmatch(l.arg)
		if m == nil {
			return voice, "defer needs hk <task id>", nil
		}
		id := m[1]
		if !deferTaskID(id) {
			return voice, "hk " + id + " is not a task id", nil
		}
		own, err := c.defers.isOwnTask(id)
		if err != nil {
			return voice, "", err
		}
		if own {
			return voice, "defer names the PR's own task", nil
		}
		exists, err := c.defers.taskExists(id)
		if err != nil {
			return voice, "", err
		}
		if !exists {
			return voice, "defer names no existing task hk " + id, nil
		}
		body = "Disposition: defer " + id
	case "leave":
		if !leaveWordRe.MatchString(l.arg) {
			return voice, "leave needs its reason after the verb", nil
		}
		body = "Disposition: leave " + l.arg
	}
	voice.Body = body
	return voice, "", nil
}

// blockLine is one parsed line with its outcome: thread is the GraphQL id of
// the thread it names ("" when none matches) and reason is "" when accepted.
type blockLine struct {
	line   dispositionLine
	thread string
	reason string
}

// dispositionBlock is one comment's block lines. settled is false when a
// lookup failed: the comment is then neither audited nor counted this pass.
type dispositionBlock struct {
	comment github.IssueComment
	key     string
	lines   []blockLine
	settled bool
}

func (b dispositionBlock) refused() int {
	n := 0
	for _, l := range b.lines {
		if l.reason != "" {
			n++
		}
	}
	return n
}

// foldDispositionBlocks folds the lines of every dispositions block in comments
// that pass into fb as replies on their threads. The result shares no slices
// with fb, which comes from a cache. Blocks come back in time order.
func foldDispositionBlocks(comments []github.IssueComment, fb github.ReviewFeedback, c dispositionCheck) (github.ReviewFeedback, []dispositionBlock) {
	byID := map[string]int{}
	for i, t := range fb.Threads {
		if id := threadDiscussionID(t); id != "" {
			byID[id] = i
		}
	}
	ordered := slices.Clone(comments)
	slices.SortStableFunc(ordered, func(a, b github.IssueComment) int { return a.CreatedAt.Compare(b.CreatedAt) })
	added := map[int][]github.ReviewComment{}
	blocks := make([]dispositionBlock, 0)
	for _, cm := range ordered {
		lines := parseDispositionBlocks(cm.Body)
		if len(lines) == 0 {
			continue
		}
		b := dispositionBlock{comment: cm, key: dispositionBlockKey(cm), settled: true}
		for _, l := range lines {
			bl := blockLine{line: l}
			i, known := byID[l.id]
			switch {
			case l.verb == "":
				bl.reason = "unparseable line"
			case !known:
				bl.reason = "unknown thread"
			default:
				t := fb.Threads[i]
				bl.thread = t.ID
				reply, reason, err := c.check(l, t, cm)
				if err != nil {
					b.settled = false
					continue
				}
				if reason != "" {
					bl.reason = reason
				} else {
					added[i] = append(added[i], reply)
				}
			}
			b.lines = append(b.lines, bl)
		}
		blocks = append(blocks, b)
	}
	if len(added) == 0 {
		return fb, blocks
	}
	out := fb
	out.Threads = slices.Clone(fb.Threads)
	for i, extra := range added {
		t := out.Threads[i]
		rest := append(slices.Clone(t.Comments[1:]), extra...)
		slices.SortStableFunc(rest, func(a, b github.ReviewComment) int { return a.CreatedAt.Compare(b.CreatedAt) })
		t.Comments = append([]github.ReviewComment{t.Comments[0]}, rest...)
		out.Threads[i] = t
	}
	return out, blocks
}

// dispositionBlockKey identifies a block comment across passes and daemon
// restarts. The body hash keeps a comment that is edited to a new block from
// reusing the key of the old one.
func dispositionBlockKey(cm github.IssueComment) string {
	sum := sha256.Sum256([]byte(cm.Body))
	return fmt.Sprintf("%d@%s@%s@%s", cm.ID, cm.CreatedAt.UTC().Format(time.RFC3339Nano), policy.NormalizeAuthor(cm.User.Login), hex.EncodeToString(sum[:6]))
}

// dispositionNote is one refused line the author has not yet been told about
// in a delivery. Thread is "" when the line names no thread.
type dispositionNote struct {
	Key    string `json:"key"`
	Thread string `json:"thread,omitempty"`
	Ref    string `json:"ref"`
	Reason string `json:"reason"`
}

func (n dispositionNote) text() string {
	return "disposition refused: " + n.Ref + " " + n.Reason
}

// dispositionLedger is one PR's record of the dispositions blocks it has
// audited and of the refusals no delivery has named yet.
type dispositionLedger struct {
	Seen  []string          `json:"seen,omitempty"`
	Notes []dispositionNote `json:"notes,omitempty"`
}

// maxSeenBlocks bounds the audited block keys a PR keeps.
const maxSeenBlocks = 500

func (s *Service) dispositionLedgerFile(repo string, pr int) string {
	return filepath.Join(s.state(repo), "dispositions", strconv.Itoa(pr)+".json")
}

// lockDispositionLedger takes the ledger's in-process lock and its flock: the
// daemon's passes and a `mergewake land` run both read the same blocks and
// write the same ledger.
func (s *Service) lockDispositionLedger(repo string, pr int) (func(), error) {
	path := s.dispositionLedgerFile(repo, pr)
	unlockProc := lockPath(path)
	unlockFile, e := lockFile(path + ".lock")
	if e != nil {
		unlockProc()
		return nil, e
	}
	return func() { unlockFile(); unlockProc() }, nil
}

func loadDispositionLedger(path string) (dispositionLedger, error) {
	var led dispositionLedger
	_, e := fsutil.ReadJSON(path, &led)
	return led, e
}

// foldDispositionsPass reads the PR's conversation for dispositions blocks and
// folds the lines that pass into fb. It returns fb folded and the number of
// refused lines. With record set it also writes what is new: one audit row per
// block and one per refused line, and a note for each refusal. Only the
// findings delivery records, and only when it is reporting: the gate also
// runs for a dry-run land, which must leave no state behind.
func (s *Service) foldDispositionsPass(ctx context.Context, r config.Repo, pr github.Pull, fb github.ReviewFeedback, c dispositionCheck, record bool) (github.ReviewFeedback, int, error) {
	folded, refused, _, e := s.foldDispositionsPassWithBlocks(ctx, r, pr, fb, c, record)
	return folded, refused, e
}

// foldDispositionsPassWithBlocks is foldDispositionsPass also handing back
// the blocks it folded, for the defer notice pass.
func (s *Service) foldDispositionsPassWithBlocks(ctx context.Context, r config.Repo, pr github.Pull, fb github.ReviewFeedback, c dispositionCheck, record bool) (github.ReviewFeedback, int, []dispositionBlock, error) {
	comments, e := s.GH.IssueComments(ctx, r.Name, pr.Number)
	if e != nil {
		return fb, 0, nil, e
	}
	folded, blocks := foldDispositionBlocks(comments, fb, c)
	refused := 0
	for _, b := range blocks {
		if b.settled {
			refused += b.refused()
		}
	}
	if !record {
		return folded, refused, blocks, nil
	}
	return folded, refused, blocks, s.recordDispositionBlocks(r, pr, blocks)
}

// recordDispositionBlocks audits each settled block the ledger has not seen,
// and keeps its refused lines as notes for the author's next delivery.
func (s *Service) recordDispositionBlocks(r config.Repo, pr github.Pull, blocks []dispositionBlock) error {
	unlock, e := s.lockDispositionLedger(r.Name, pr.Number)
	if e != nil {
		return e
	}
	defer unlock()
	path := s.dispositionLedgerFile(r.Name, pr.Number)
	led, e := loadDispositionLedger(path)
	if e != nil {
		return e
	}
	var errs error
	changed := false
	for _, b := range blocks {
		if !b.settled || slices.Contains(led.Seen, b.key) {
			continue
		}
		led.Seen = append(led.Seen, b.key)
		if len(led.Seen) > maxSeenBlocks {
			led.Seen = led.Seen[len(led.Seen)-maxSeenBlocks:]
		}
		changed = true
		raws := make([]string, 0, len(b.lines))
		for _, bl := range b.lines {
			raws = append(raws, bl.line.raw)
		}
		errs = errors.Join(errs, s.audit(r.Name, auditDispositionBlock, map[string]any{
			"pr": pr.Number, "comment": b.comment.ID, "lines": raws,
			"accepted": len(b.lines) - b.refused(), "refused": b.refused(),
		}, false))
		for i, bl := range b.lines {
			if bl.reason == "" {
				continue
			}
			led.Notes = append(led.Notes, dispositionNote{
				Key: b.key + "#" + strconv.Itoa(i), Thread: bl.thread, Ref: bl.line.ref(), Reason: bl.reason,
			})
			errs = errors.Join(errs, s.audit(r.Name, auditDispositionBlockRefused, map[string]any{
				"pr": pr.Number, "comment": b.comment.ID, "thread": bl.line.ref(), "reason": bl.reason,
			}, false))
		}
	}
	if changed {
		errs = errors.Join(errs, fsutil.WriteJSON(path, led))
	}
	return errs
}

// dispositionNoteFindings turns the pending refusal notes into author-lane
// findings. A note on a thread that still holds rides with that thread; a note
// whose thread is gone or no longer needs the author is dropped from the ledger
// (a dry run only reads). The notes that become findings stay in the ledger
// until clearDispositionNotes confirms a delivery named them.
func (s *Service) dispositionNoteFindings(repo string, pr github.Pull, fb github.ReviewFeedback, verify fixCheck, own string, o Options) ([]pendingFinding, error) {
	unlock, e := s.lockDispositionLedger(repo, pr.Number)
	if e != nil {
		return nil, e
	}
	defer unlock()
	path := s.dispositionLedgerFile(repo, pr.Number)
	led, e := loadDispositionLedger(path)
	if e != nil || len(led.Notes) == 0 {
		return nil, e
	}
	threads := map[string]github.ReviewThread{}
	for _, t := range fb.Threads {
		threads[t.ID] = t
	}
	var out []pendingFinding
	var keep []dispositionNote
	for _, n := range led.Notes {
		if n.Thread == "" {
			out = append(out, pendingFinding{note: n.text(), noteKey: n.Key})
			keep = append(keep, n)
			continue
		}
		t, ok := threads[n.Thread]
		if !ok || t.IsResolved || len(t.Comments) == 0 || disposed(t, own, verify, s.Config.Review.FleetAuthors) {
			continue
		}
		first := t.Comments[0]
		sev := github.ThreadSeverity(first.Author, first.Body)
		out = append(out, pendingFinding{
			thread: t.ID, severity: sev, path: t.Path, line: t.Line, link: first.URL,
			blocking: mustFix(sev), note: n.text(), noteKey: n.Key,
		})
		keep = append(keep, n)
	}
	if len(keep) != len(led.Notes) && o.Reporting() {
		led.Notes = keep
		if e := fsutil.WriteJSON(path, led); e != nil {
			return out, e
		}
	}
	return out, nil
}

// attachDispositionNotes adds the notes to the findings. A thread already
// named with a note keeps it: its other notes wait for the next delivery.
func attachDispositionNotes(in, notes []pendingFinding) []pendingFinding {
	for _, n := range notes {
		if n.thread != "" {
			if i := slices.IndexFunc(in, func(f pendingFinding) bool { return f.thread == n.thread }); i >= 0 {
				if in[i].noteKey == "" {
					in[i].note, in[i].noteKey = n.note, n.noteKey
				}
				continue
			}
		}
		in = append(in, n)
	}
	return in
}

// clearDispositionNotes drops the notes a delivery named, so the next one
// does not name them again.
func (s *Service) clearDispositionNotes(repo string, pr int, findings []pendingFinding, o Options) error {
	keys := noteKeys(findings)
	if len(keys) == 0 || !o.Reporting() {
		return nil
	}
	unlock, e := s.lockDispositionLedger(repo, pr)
	if e != nil {
		return e
	}
	defer unlock()
	path := s.dispositionLedgerFile(repo, pr)
	led, e := loadDispositionLedger(path)
	if e != nil {
		return e
	}
	before := len(led.Notes)
	led.Notes = slices.DeleteFunc(led.Notes, func(n dispositionNote) bool { return slices.Contains(keys, n.Key) })
	if len(led.Notes) == before {
		return nil
	}
	return fsutil.WriteJSON(path, led)
}

// noteKeys lists the note keys the findings carry.
func noteKeys(findings []pendingFinding) []string {
	var keys []string
	for _, f := range findings {
		if f.noteKey != "" {
			keys = append(keys, f.noteKey)
		}
	}
	return keys
}
