package pipeline

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/mgh3326/mergewake/internal/archive"
	"github.com/mgh3326/mergewake/internal/config"
	"github.com/mgh3326/mergewake/internal/fleetevent"
	"github.com/mgh3326/mergewake/internal/fsutil"
	"github.com/mgh3326/mergewake/internal/github"
	"github.com/mgh3326/mergewake/internal/integrations"
	"github.com/mgh3326/mergewake/internal/reap"
)

// reapReceipt is one durable row of <state>/<repo>/reap.jsonl. Rows are
// written in acting and shadow modes; a "would-*" row still names the worktree
// so a later pass can find it. Dry-run prints rows without writing the file.
type reapReceipt struct {
	TakenOverBy   string `json:"taken_over_by,omitempty"`
	TakenOverPull int    `json:"taken_over_pull,omitempty"`

	Time     time.Time `json:"time"`
	Action   string    `json:"action"` // close-pane, remove-worktree, delete-branch, archive-job, reviewer-cleanup, reviewer-reap, legacy-sweep, kept-notice
	Repo     string    `json:"repo"`
	PR       int       `json:"pr"`
	Host     string    `json:"host"`
	Pane     string    `json:"pane,omitempty"`
	Cwd      string    `json:"cwd,omitempty"`
	Worktree string    `json:"worktree,omitempty"`
	Branch   string    `json:"branch,omitempty"`
	Saved    string    `json:"saved,omitempty"` // report/log path captured before a pane close
	Result   string    `json:"result"`          // closed, removed, deleted, abandoned, would-*, skipped, error
	Reason   string    `json:"reason,omitempty"`
	Error    string    `json:"error,omitempty"`     // one-line, redacted, bounded text of the error behind a skipped or error row
	RetryKey string    `json:"retry_key,omitempty"` // stable failure id a failed close backs off on (abandonRetryKey); a row without one keys on its reason
	Files    []string  `json:"files,omitempty"`     // paths named by a refusing removal skip: ignored ones, or what kept a dirty worktree
	Job      string    `json:"job,omitempty"`       // job dir name of a closed pane or archived job
	Task     string    `json:"task,omitempty"`      // Mergewake-Task of a job-bound row
	Open     []string  `json:"open,omitempty"`      // open PRs (owner/name#N) keeping a job's pane
	Label    string    `json:"label,omitempty"`     // reviewer label of a reviewer-reap or reviewer-cleanup row
	Head     string    `json:"head,omitempty"`      // checked-out commit of a legacy-sweep or orphan-worktree row
	Source   string    `json:"source,omitempty"`    // what named a merged-PR worktree: pane, receipt or job-record
	Kind     string    `json:"kind,omitempty"`      // orphan-worktree classification

	Snapshot      string           `json:"snapshot,omitempty"`
	SnapshotRef   string           `json:"snapshot_ref,omitempty"`
	SavedFiles    []reap.SavedFile `json:"saved_files,omitempty"`
	SavedTotal    int              `json:"saved_total,omitempty"`
	SavedDocument string           `json:"saved_document,omitempty"`
	UnsavedReason string           `json:"unsaved_reason,omitempty"`

	// LeftoversDocument and Patch are where a removed checkout's uncommitted
	// edits, new files included, were saved (reap_leftovers.go).
	LeftoversDocument string      `json:"leftovers_document,omitempty"`
	Patch             *reap.Patch `json:"patch,omitempty"`

	// KeptRef is the name of its own the node gave a checkout's commits that
	// were not on GitHub, and KeptCommits how many (reap_kept_commits.go).
	KeptRef     string `json:"kept_ref,omitempty"`
	KeptCommits int    `json:"kept_commits,omitempty"`
	// finisher is the job that finished the task, "" for none, whatever job the
	// row ends up under (setFinishingJob). Never persisted.
	finisher string

	// beforeRemoval marks the row that records a commit ahead of its checkout's
	// removal. It is always appended, and the row after the removal is the one
	// the pass counts. Never persisted.
	beforeRemoval bool

	// hostSkip is the typed host skip an error row reports instead of a
	// repository error, when the hub cannot serve the row's host. Never persisted.
	hostSkip error `json:"-"`

	// FilesTotal counts the paths that kept a dirty worktree, of which Files
	// holds the first. Changed are the changed paths a removal deleted with the
	// worktree, as the node listed them, and ChangedTotal all of them.
	FilesTotal   int      `json:"files_total,omitempty"`
	Changed      []string `json:"changed,omitempty"`
	ChangedTotal int      `json:"changed_total,omitempty"`

	Hold    *archive.Hold   `json:"hold,omitempty"`
	Archive *archive.Result `json:"archive,omitempty"` // Drive dir, hk ids and excluded files of an archive

	// RetryAfter is the deadline of a kept not-closable row's backoff. A later
	// invocation, a fresh process, retries once it has passed (hk 6014).
	RetryAfter time.Time `json:"retry_after,omitzero"`

	// FailedSince is when the unanswered hosts of a host-less label first
	// failed, on the pending row that keeps the label open. The sweep's bounded
	// wait for those hosts counts from it, so one failed pass never settles it.
	FailedSince time.Time `json:"failed_since,omitzero"`

	// Recreated marks a reviewer stream whose checkout a same-label revival
	// recreated at a removed path. It is carried by the rows that hold the
	// stream before its removal, so the removal is still recorded as one (hk 7019).
	Recreated bool `json:"recreated,omitempty"`
	// Reinspects counts the re-inspects of a removed path since its removal
	// that answered absent or failed. The last of reviewerRemovedAttempts
	// settles the stream (hk 7019).
	Reinspects int `json:"reinspects,omitempty"`
}

// receiptErrorMax bounds a receipt's error text, marker included; the marker
// shows where a longer error was cut.
const (
	receiptErrorMax    = 300
	receiptErrorMarker = "...[cut]"
)

// receiptError is the receipt's error text for an error that made a row skip
// or fail. A nil error gives "", so the row keeps no error key. A failed git
// command's message is only its exit, so its stderr tail is appended: that is
// what names the cause (hk 8380).
func receiptError(e error) string {
	if e == nil {
		return ""
	}
	s := e.Error()
	var ce *integrations.CommandError
	if errors.As(e, &ce) && ce.Stderr != "" {
		s += ": " + ce.Stderr
	}
	return boundReceiptError(s)
}

// boundReceiptError makes s one line, redacts it and cuts it to at most
// receiptErrorMax bytes on a rune boundary, marker included.
func boundReceiptError(s string) string {
	return cutReceiptText(fleetevent.Redact(strings.Join(strings.Fields(s), " ")))
}

// cutReceiptText is boundReceiptError's cut, for a text already redacted.
func cutReceiptText(s string) string {
	if len(s) <= receiptErrorMax {
		return s
	}
	cut := receiptErrorMax - len(receiptErrorMarker)
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut] + receiptErrorMarker
}

func worktreeRemoveVerdict(v reap.WorktreeRemoveResult) (result, reason string) {
	switch v.Outcome {
	case "removed":
		return "removed", ""
	case "worktree-gone", "worktree-changed", "outside-work-root", "unregistered", "locked", "detached", "status-check-failed", "dirty", "unmerged-or-unpushed", "pane-in-use", "pane-scan-failed", "git_too_old", "busy", "git-failed":
		return "skipped", v.Outcome
	case "ignored-files":
		return "skipped", "ignored-files:" + filesSig(v.Files)
	default:
		return "skipped", "cleanup-unknown:" + v.Outcome
	}
}

// PR trailers and kept snapshots share the immutable commit read. Scope
// by repository within a state directory. Read failures remain retryable.
var (
	reapHeadMu      sync.Mutex
	reapHeadCommits = map[string]github.Commit{}
)

func (s *Service) headCommit(ctx context.Context, r config.Repo, p github.Pull) (github.Commit, error) {
	return s.reapCommit(ctx, r, p.Head.SHA)
}

func (s *Service) reapCommitKey(r config.Repo, sha string) string {
	return s.state(r.Name) + "\x00" + sha
}

func (s *Service) reapCommit(ctx context.Context, r config.Repo, sha string) (github.Commit, error) {
	k := s.reapCommitKey(r, sha)
	reapHeadMu.Lock()
	c, ok := reapHeadCommits[k]
	reapHeadMu.Unlock()
	if ok {
		return c, nil
	}
	c, e := s.GH.Commit(ctx, r.Name, sha)
	if e != nil {
		return c, e
	}
	rememberReapCommit(k, c)
	return c, nil
}

func rememberReapCommit(k string, c github.Commit) {
	reapHeadMu.Lock()
	reapHeadCommits[k] = c
	reapHeadMu.Unlock()
}

func (s *Service) reapLog(repo string) string { return filepath.Join(s.state(repo), "reap.jsonl") }

func (s *Service) reapReceipts(repo string) ([]reapReceipt, error) {
	var out []reapReceipt
	err := fsutil.ScanJSONL(s.reapLog(repo), func(v reapReceipt) error {
		out = append(out, v)
		return nil
	})
	return out, err
}

func (s *Service) reapNote(v reapReceipt, dry bool) error {
	// Batched archive holds already carry the time of the filesystem check.
	if v.Hold == nil || v.Time.IsZero() {
		v.Time = s.now().UTC()
	}
	if e := s.Print(v); e != nil {
		return e
	}
	if dry {
		return nil
	}
	return s.appendReapReceipt(v)
}

func (s *Service) appendReapReceipt(v reapReceipt) error {
	b, e := json.Marshal(v)
	if e != nil {
		return e
	}
	return appendLine(s.reapLog(v.Repo), b)
}

// reapHost caches one host's agent list, full pane list and per-cwd worktree
// inspection for a single pass; usageUnknown blocks removals when the full
// pane scan failed. ops reaches the host's panes; exec runs worktree cleanup
// and is unused when viaHub, since the hub carries no cleanup command yet.
type reapHost struct {
	host         reap.Host
	ops          reap.Ops
	exec         reap.Exec
	viaHub       bool
	panes        []reap.Pane
	all          []reap.Pane
	archiveUsage reap.ArchiveUsage
	trees        map[string]*reap.Worktree
	failed       bool
	usageUnknown bool
	// panesRead is set once the agent pane list was read in full, even when a
	// later inspect failed the host: the list still answers liveness.
	panesRead bool
	// agentTreesRead is set only when, after the agent pane list is walked,
	// every agent pane with a non-empty cwd has an entry in trees. A cut inside
	// that walk, or a tolerated inspect error, leaves a cwd without an entry
	// and the flag false. A cut in the full pane list after it leaves it true.
	agentTreesRead bool
	// rootPath and rootErr memoize the resolved work root for this sweep.
	rootPath     string
	rootErr      error
	rootResolved bool
}

// Local and ssh operations already read the full list on every call.
func freshAllPanes(ctx context.Context, ops reap.Ops) ([]reap.Pane, error) {
	if reader, ok := ops.(interface {
		FreshAllPanes(context.Context) ([]reap.Pane, error)
	}); ok {
		return reader.FreshAllPanes(ctx)
	}
	return ops.AllPanes(ctx)
}

// refreshPanes checks the full pane list before removal and inspects new cwds.
func (hs *reapHost) refreshPanes(ctx context.Context) error {
	return hs.readPanes(ctx, freshAllPanes)
}

func (hs *reapHost) readPanes(ctx context.Context, list func(context.Context, reap.Ops) ([]reap.Pane, error)) error {
	all, err := list(ctx, hs.ops)
	if err != nil {
		return err
	}
	hs.all = all
	for _, p := range all {
		if p.Cwd != "" {
			if _, ok := hs.trees[p.Cwd]; !ok {
				// A failed inspect is not cached: a nil here would read as a
				// proven-gone worktree to the job-record source.
				if w, e := hs.ops.Inspect(ctx, p.Cwd); e == nil {
					hs.trees[p.Cwd] = w
				}
			}
		}
	}
	return nil
}

// reapHub builds the pass's panewire hub client from reap.hub, or nil when
// the transport is ssh.
func (s *Service) reapHub() (*reap.Hub, error) {
	if s.Config.Reap.Transport != config.ReapTransportPanewire {
		return nil, nil
	}
	return s.hubClient(s.Config.Reap.Hub)
}

// hubClient builds a panewire hub client from cfg, or nil when cfg names no
// hub. It is independent of reap.transport: a caller whose calls go through
// the panewire CLI (with the same reap.hub credential) reads the hub over
// HTTP on a host whose reap transport is ssh.
func (s *Service) hubClient(cfg config.ReapHub) (*reap.Hub, error) {
	if cfg.URL == "" {
		return nil, nil
	}
	origin, err := reap.HubOrigin(cfg.URL)
	if err != nil {
		return nil, err
	}
	client, token, err := reap.HubCredential(cfg.TokenFile)
	if err != nil {
		return nil, fmt.Errorf("reap.hub.token_file: %w", err)
	}
	hub := &reap.Hub{URL: origin, Client: client, Token: token, Now: s.now}
	if cfg.CFFile != "" {
		cf, err := reap.ReadEnvFile(cfg.CFFile)
		if err != nil {
			return nil, fmt.Errorf("reap.hub.cf_file: %w", err)
		}
		hub.CFID, hub.CFSecret = cf["CF_ACCESS_CLIENT_ID"], cf["CF_ACCESS_CLIENT_SECRET"]
		if hub.CFID == "" || hub.CFSecret == "" {
			return nil, errors.New("reap.hub.cf_file needs CF_ACCESS_CLIENT_ID and CF_ACCESS_CLIENT_SECRET")
		}
	}
	return hub, nil
}

// filesSig is a compact count-plus-hash identity for a set of paths, so a
// receipt reason stays small and the row dedupe still fires only when the
// refusing set actually changed.
func filesSig(files []string) string {
	sorted := append([]string(nil), files...)
	sort.Strings(sorted)
	h := sha256.Sum256([]byte(strings.Join(sorted, "\x00")))
	return fmt.Sprintf("%d-%x", len(sorted), h[:4])
}

func (hs *reapHost) paneInUse(path string) bool {
	clean := filepath.Clean(path)
	for _, pane := range hs.all {
		if pane.Cwd == "" {
			continue
		}
		cwd := filepath.Clean(pane.Cwd)
		if cwd == clean || strings.HasPrefix(cwd, clean+string(filepath.Separator)) {
			return true
		}
		if w := hs.trees[pane.Cwd]; w != nil && filepath.Clean(w.Path) == clean {
			return true
		}
	}
	return false
}

// reapHistory replays reap.jsonl for one pass. lastRow remembers the newest
// logged result per receipt stream so a repeat pass only writes rows whose
// outcome changed: a shadow run logging the same would-* every poll, or a
// removed worktree logging worktree-gone forever, would otherwise grow
// reap.jsonl without bound.
type reapHistory struct {
	lastRow map[string]string
	// jobClosed is the newest job-bound close per job, so its done can still
	// follow a close whose done failed; prFinished a PR whose job reap
	// already marked done.
	jobClosed map[string]reapReceipt
	// jobEverClosed names every job a pass closed the pane of, done or not: a
	// job whose pane is gone for that reason is not a missing pane.
	jobEverClosed map[string]bool
	prFinished    map[int]bool
	// prPaths holds every host and worktree a PR's receipts ever named.
	prPaths map[int]map[string]bool
	// lastPRCheck is each PR's newest row that cost a GitHub call.
	lastPRCheck map[int]time.Time
	// workerPR names every PR with a row on a worker branch. The merged-PR
	// stage reads nothing for such a PR, so it is never refetched (hk 10933).
	workerPR map[int]bool
}

// reapRowKey identifies one receipt stream: pane closes key by pane, worktree
// work keys by path.
func reapRowKey(v reapReceipt) string {
	if v.Action == "reviewer-reap" {
		return fmt.Sprintf("%s|%s|%s", v.Action, v.Label, reviewerStream(v))
	}
	path := v.Pane
	if v.Action == "archive-job" || v.Action == "job-done" {
		path = v.Job
	} else if v.Action != "close-pane" {
		// Rows predating the Worktree field still name their path in Cwd.
		switch {
		case v.Worktree != "":
			path = v.Worktree
		case v.Cwd != "":
			path = v.Cwd
		}
	}
	return fmt.Sprintf("%s|%d|%s|%s", v.Action, v.PR, v.Host, path)
}

// reapRowSig names a row's result and reason. A kept not-closable row also
// names its backoff deadline: a refusal that repeats moves the deadline out, and
// that new deadline is state a later invocation must read, not a repeat (hk 6014).
// A host-less pending row's FailedSince is the same kind of state: setting,
// keeping or clearing it is a change a later pass reads, so it is part of the
// signature too (hk 6969).
func reapRowSig(v reapReceipt) string {
	sig := v.Result + "|" + v.Reason
	if !v.RetryAfter.IsZero() {
		sig += "|" + v.RetryAfter.UTC().Format(time.RFC3339Nano)
	}
	if !v.FailedSince.IsZero() {
		sig += "|failed-since " + v.FailedSince.UTC().Format(time.RFC3339Nano)
	}
	// A removed path's count and its recreated proof are state a later pass
	// reads, so a row that changes either is not a repeat (hk 7019).
	if v.Recreated || v.Reinspects > 0 {
		sig += fmt.Sprintf("|recreated=%t reinspects=%d", v.Recreated, v.Reinspects)
	}
	// The counted paths of a dirty or removed row are what it records: a row
	// that names others is not a repeat of the same result and reason.
	if v.FilesTotal > 0 {
		sig += fmt.Sprintf("|files %d %s", v.FilesTotal, filesSig(v.Files))
	}
	if v.ChangedTotal > 0 {
		sig += fmt.Sprintf("|changed %d %s", v.ChangedTotal, filesSig(v.Changed))
	}
	return withReceiptError(sig, v.Error)
}

// reapSigError separates a signature's error text from the result and reason.
const reapSigError = "|error "

// withReceiptError adds a row's error text to its repeat signature, so a row
// whose error is new or changed is not a repeat. The retry key never carries
// it: a retry is keyed on the failure, not on its text (hk 8380).
func withReceiptError(sig, errText string) string {
	if errText == "" {
		return sig
	}
	return sig + reapSigError + errText
}

// terminalWorktreeSig reports whether a worktree's latest row is a terminal
// outcome: removed, whatever reconstruction note the reason carries, or proven
// gone (every writer records a gone worktree as skipped with reason
// worktree-gone). Such a worktree is never offered or inspected again. Its
// error text, if any, does not change that outcome.
func terminalWorktreeSig(sig string) bool {
	if i := strings.Index(sig, reapSigError); i >= 0 {
		sig = sig[:i]
	}
	return strings.HasPrefix(sig, "removed|") || sig == "skipped|worktree-gone"
}

// newReapHistory takes every stored row. Legacy sweep rows stay out of the
// replay; the branch one of them names still marks its PR as a worker's.
func newReapHistory(receipts []reapReceipt) *reapHistory {
	h := &reapHistory{
		lastRow:       map[string]string{},
		jobClosed:     map[string]reapReceipt{},
		jobEverClosed: map[string]bool{},
		prFinished:    map[int]bool{},
		prPaths:       map[int]map[string]bool{},
		lastPRCheck:   map[int]time.Time{},
		workerPR:      map[int]bool{},
	}
	for _, rec := range receipts {
		if rec.PR != 0 && strings.HasPrefix(rec.Branch, workerBranchPrefix) {
			h.workerPR[rec.PR] = true
		}
	}
	receipts = slices.DeleteFunc(slices.Clone(receipts), legacyRow)
	jobDone := map[string]bool{}
	for _, rec := range receipts {
		h.lastRow[reapRowKey(rec)] = reapRowSig(rec)
		if rec.Action == "job-done" && rec.Result == "done" {
			jobDone[rec.Job] = true
		}
		if rec.Action == "close-pane" && rec.Job != "" && rec.Result == "closed" {
			h.jobEverClosed[rec.Job] = true
		}
		switch {
		case rec.Action == "close-pane" && rec.Task != "" && rec.Result == "closed":
			h.jobClosed[rec.Job] = rec
		case rec.Action == "job-done" && (rec.Result == "done" || strings.HasPrefix(rec.Reason, "already-")):
			h.prFinished[rec.PR] = true
		}
	}
	for _, rec := range receipts {
		// reviewer-cleanup and reviewer-reap rows name reviewer checkouts and
		// never get a remove-worktree row, so they must not hold a PR open.
		if rec.PR == 0 || reviewerRow(rec) {
			continue
		}
		path := rec.Worktree
		if path == "" {
			path = rec.Cwd
		}
		if path == "" {
			continue
		}
		if h.prPaths[rec.PR] == nil {
			h.prPaths[rec.PR] = map[string]bool{}
		}
		h.prPaths[rec.PR][rec.Host+"\x00"+path] = true
	}
	// A job reap already marked done needs no retry, whatever hk shows.
	for job := range jobDone {
		delete(h.jobClosed, job)
	}
	for _, rec := range receipts {
		// Archive rows need no GitHub call and must not delay a refetch; neither
		// do reviewer rows, which a review pass or the reviewer sweep writes.
		if rec.Action != "archive-job" && !reviewerRow(rec) && rec.Time.After(h.lastPRCheck[rec.PR]) {
			h.lastPRCheck[rec.PR] = rec.Time
		}
	}
	return h
}

// prDone reports whether every worktree a PR's receipts ever named already
// reached a terminal remove outcome. A closed pane alone is not done — its
// worktree cleanup may still be pending — so only an all-terminal set spares
// the GitHub refetch on every poll.
func (h *reapHistory) prDone(pr int) bool {
	paths := h.prPaths[pr]
	if len(paths) == 0 {
		return h.prFinished[pr]
	}
	for hp := range paths {
		host, path, _ := strings.Cut(hp, "\x00")
		sig := h.lastRow[reapRowKey(reapReceipt{Action: "remove-worktree", PR: pr, Host: host, Worktree: path})]
		if !terminalWorktreeSig(sig) {
			return false
		}
	}
	return true
}

// reapScanHost reads one host's agent list, full pane list and the worktree of
// every pane cwd. A host whose panes cannot be read comes back failed; one whose
// full pane list cannot be read has usageUnknown set. Under the panewire
// transport every remote host goes through the hub; this machine's own panes
// still run locally.
func (s *Service) reapScanHost(ctx context.Context, hub *reap.Hub, h reap.Host) (*reapHost, []error) {
	var errs []error
	hs := &reapHost{host: h, exec: reap.Exec{Runner: reapRunner(ctx, s.Runner), Host: h}, trees: map[string]*reap.Worktree{}}
	hs.ops = hs.exec
	if hub != nil && !h.Local() {
		hs.ops, hs.viaHub = timedHubOps{Ops: reap.HubHost{Hub: hub, Machine: h.MachineID()}, telemetry: telemetryFrom(ctx)}, true
	}
	panes, e := hs.ops.Panes(ctx)
	if e != nil {
		hs.failed = true
		return hs, append(errs, hostScanFailure(ctx, h.Name, "host panes", e))
	}
	hs.panes, hs.panesRead = panes, true
	// The full pane list also covers non-agent shells and jobs: without it
	// the usage check is unknown and removals must skip.
	all, e := hs.ops.AllPanes(ctx)
	if e != nil {
		hs.usageUnknown = true
		errs = append(errs, hostUnreachableFailure(h.Name, fmt.Errorf("%s: %w", h.Name, e)))
		// A node the hub cannot serve now answers nothing about the host's
		// worktrees either: fail the host here instead of inspecting its panes.
		if isHostUnreachable(e) {
			hs.failed = true
			return hs, errs
		}
	}
	hs.all = all
	for i, list := range [][]reap.Pane{panes, all} {
		for _, p := range list {
			if e := reapBudgetCheck(ctx, "host pane/worktree scan"); e != nil {
				return hs, append(errs, e)
			}
			if p.Cwd != "" {
				if _, ok := hs.trees[p.Cwd]; !ok {
					w, e := hs.ops.Inspect(ctx, p.Cwd)
					// A hub that refuses the credential answers nothing
					// about the worktree: fail the host instead of reading
					// every pane as outside one.
					if errors.Is(e, reap.ErrHubAuth) {
						hs.failed = true
						return hs, append(errs, fmt.Errorf("%s: %w", h.Name, e))
					}
					// A node that cannot be reached, or a hub call that timed
					// out against it, answers nothing about the host's other
					// panes: stop here and fail the host, rather than wait
					// once per pane. A budget cut is not an answer about the
					// node; the budget check above ends the scan.
					if e != nil && !errors.Is(e, ErrReapRepoBudget) && (isHostUnreachable(e) || isTimeout(e)) {
						hs.failed = true
						return hs, append(errs, hostScanFailure(ctx, h.Name, "worktree inspect", e))
					}
					// Only a proven answer is cached; a failed inspect is
					// retried by the next reader instead of read as gone.
					if e == nil {
						hs.trees[p.Cwd] = w
					}
				}
			}
		}
		if i == 0 {
			hs.agentTreesRead = agentTreesInspected(hs, panes)
		}
	}
	return hs, errs
}

// agentTreesInspected reports whether every pane of the list with a cwd has a
// tree entry on hs, so a tolerated inspect error leaves the host incomplete.
func agentTreesInspected(hs *reapHost, panes []reap.Pane) bool {
	for _, p := range panes {
		if p.Cwd == "" {
			continue
		}
		if _, ok := hs.trees[p.Cwd]; !ok {
			return false
		}
	}
	return true
}

// authorComplete reports whether a host's scan answers the author route's two
// reads: its agent pane list, and a tree for every agent pane cwd.
func authorComplete(hs *reapHost) bool {
	return hs.panesRead && hs.agentTreesRead
}

// scanAuthorComplete reports whether the scan read every configured host (n
// hosts) completely enough for authorComplete.
func scanAuthorComplete(hosts []*reapHost, n int) bool {
	if len(hosts) < n {
		return false
	}
	for _, hs := range hosts {
		if !authorComplete(hs) {
			return false
		}
	}
	return true
}

type reviewersOnlyKey struct{}

var ErrReapRepoBudget = errors.New("reap repository budget exhausted")

// ReapNonBudgetErrors removes budget-stop leaves while preserving all other
// failures in a joined Reap result.
func ReapNonBudgetErrors(err error) error {
	var leaves []error
	var collect func(error)
	collect = func(current error) {
		if current == nil {
			return
		}
		if !errors.Is(current, ErrReapRepoBudget) {
			leaves = append(leaves, current)
			return
		}
		if many, ok := current.(interface{ Unwrap() []error }); ok {
			for _, child := range many.Unwrap() {
				collect(child)
			}
			return
		}
		if one, ok := current.(interface{ Unwrap() error }); ok {
			collect(one.Unwrap())
			return
		}
	}
	collect(err)
	return errors.Join(leaves...)
}

// ReapBudgetOnly is true only when a pass stopped for budget and has no other
// error leaf to audit or report.
func ReapBudgetOnly(err error) bool {
	return errors.Is(err, ErrReapRepoBudget) && ReapNonBudgetErrors(err) == nil
}

type reapRetry struct {
	failure         string
	attempts        int
	retryAt         time.Time
	nextAllowedPass uint64
}

type reapRetryState struct {
	mu      sync.Mutex
	retries map[string]reapRetry
	passes  map[string]uint64
}

var reapRetryStateInitMu sync.Mutex

func (s *Service) reapState() *reapRetryState {
	// Service is copied by a few restart tests. Keep the lock behind a pointer
	// so those copies remain vet-safe, and serialize zero-value initialization.
	reapRetryStateInitMu.Lock()
	defer reapRetryStateInitMu.Unlock()
	if s.reapRetryState == nil {
		s.reapRetryState = &reapRetryState{}
	}
	return s.reapRetryState
}

type reapPassKey struct{}

func reapPass(ctx context.Context) uint64 {
	pass, _ := ctx.Value(reapPassKey{}).(uint64)
	return pass
}

func (s *Service) nextReapPass(repo string, wholeRepo bool) uint64 {
	state := s.reapState()
	state.mu.Lock()
	defer state.mu.Unlock()
	if state.passes == nil {
		state.passes = map[string]uint64{}
	}
	if wholeRepo {
		state.passes[repo]++
	}
	return state.passes[repo]
}

func (s *Service) reapRetryAllowed(repo, job string, pass uint64) bool {
	state := s.reapState()
	state.mu.Lock()
	defer state.mu.Unlock()
	if state.retries == nil {
		return true
	}
	v, ok := state.retries[repo+"\x00"+job]
	return !ok || (pass >= v.nextAllowedPass && !s.now().Before(v.retryAt))
}

// reapRetryFailed records a failed close and returns the instant its backoff
// ends, the deadline a kept row persists (hk 6014).
func (s *Service) reapRetryFailed(repo, job, failure string, pass uint64) time.Time {
	state := s.reapState()
	state.mu.Lock()
	defer state.mu.Unlock()
	if state.retries == nil {
		state.retries = map[string]reapRetry{}
	}
	k := repo + "\x00" + job
	v := state.retries[k]
	if v.failure != failure {
		v = reapRetry{failure: failure}
	}
	v.attempts++
	d := time.Minute * time.Duration(1<<min(v.attempts-1, 6))
	if d > time.Hour {
		d = time.Hour
	}
	v.retryAt = s.now().Add(d)
	v.nextAllowedPass = pass + 2 // skip the immediately following reap pass
	state.retries[k] = v
	return v.retryAt
}

func (s *Service) reapRetryRestore(repo, job, failure string, pass uint64) bool {
	state := s.reapState()
	state.mu.Lock()
	defer state.mu.Unlock()
	if state.retries == nil {
		state.retries = map[string]reapRetry{}
	}
	k := repo + "\x00" + job
	if _, ok := state.retries[k]; ok {
		return false
	}
	// A durable failure receipt surviving a restart suppresses this pass even
	// when the prior pass took longer than the time backoff.
	state.retries[k] = reapRetry{failure: failure, attempts: 1, retryAt: s.now(), nextAllowedPass: pass + 1}
	return true
}

// reapRetryResume restores a failed close's backoff from its durable row, whose
// deadline governs (hk 6964): a passed deadline lets this pass retry, and the
// restored key keeps the attempt count going on the next failure. It reports
// whether the close is still backed off.
func (s *Service) reapRetryResume(repo, job, failure string, until time.Time) bool {
	state := s.reapState()
	state.mu.Lock()
	defer state.mu.Unlock()
	if state.retries == nil {
		state.retries = map[string]reapRetry{}
	}
	k := repo + "\x00" + job
	if _, ok := state.retries[k]; !ok {
		state.retries[k] = reapRetry{failure: failure, attempts: 1, retryAt: until}
	}
	return s.now().Before(until)
}

func (s *Service) reapRetrySucceeded(repo, job string) {
	state := s.reapState()
	state.mu.Lock()
	defer state.mu.Unlock()
	delete(state.retries, repo+"\x00"+job)
}

type reapBudgetKey struct{}

// reapBudget is the deadline a context's budget ends at. A stage share sets
// passDeadline to the pass's own deadline, so a stage that ends at its share
// can tell that from the pass running out (stageShareEnded).
type reapBudget struct {
	deadline     time.Time
	passDeadline time.Time
}

type reapPassStateKey struct{}

type reapPassState struct {
	mu       sync.Mutex
	left     string
	inflight string
	// share is the first stage whose share ended while the pass still had
	// budget. It is not a pass stop: the pass goes on to its later stages.
	share string
}

func (s *reapPassState) recordStage(stage string) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.left == "" {
		s.left = stage
	}
}

func (s *reapPassState) recordCut(operation string) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.inflight == "" {
		s.inflight = operation
	}
}

func (s *reapPassState) recordShare(stage string) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.share == "" {
		s.share = stage
	}
}

func (s *reapPassState) snapshot() (left, inflight string) {
	if s == nil {
		return "", ""
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.left, s.inflight
}

// shareCut is the first stage whose share the pass cut short, "" when none did.
func (s *reapPassState) shareCut() string {
	if s == nil {
		return ""
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.share
}

// ReapBudgetStop marks a repository pass that stopped at a safe point or
// returned from an operation cut short by its budget.
type ReapBudgetStop struct {
	Left     string
	Failures error
}

func (e *ReapBudgetStop) Error() string {
	if e.Failures == nil {
		return fmt.Sprintf("%v; left: %s", ErrReapRepoBudget, e.Left)
	}
	return fmt.Sprintf("%v; left: %s; errors: %v", ErrReapRepoBudget, e.Left, e.Failures)
}

func (e *ReapBudgetStop) Unwrap() []error {
	if e.Failures == nil {
		return []error{ErrReapRepoBudget}
	}
	return []error{ErrReapRepoBudget, e.Failures}
}

func reapBudgetResult(state *reapPassState, failures error) error {
	left, inflight := state.snapshot()
	if left == "" && inflight == "" {
		return failures
	}
	if left == "" {
		left = "in-flight " + inflight
	}
	return &ReapBudgetStop{Left: left, Failures: failures}
}

// stageShareEnded reports whether ctx is a stage share that has run out while
// the pass still has budget. Such an end is local to the stage: the pass goes
// on to its later stages, so it is not recorded as the pass's stop.
func stageShareEnded(ctx context.Context) bool {
	b, _ := ctx.Value(reapBudgetKey{}).(reapBudget)
	return !b.passDeadline.IsZero() && time.Now().Before(b.passDeadline)
}

func budgetCut(ctx context.Context, err error, operation string) error {
	if err == nil || context.Cause(ctx) != ErrReapRepoBudget {
		return err
	}
	if state, _ := ctx.Value(reapPassStateKey{}).(*reapPassState); state != nil {
		if stageShareEnded(ctx) {
			state.recordShare(operation)
		} else {
			state.recordCut(operation)
		}
	}
	return fmt.Errorf("%w: %s: %v", ErrReapRepoBudget, operation, err)
}

// reapStageShare runs one stage on num/den of the repo budget the pass has
// left when the stage starts. The stage's deadline is a child of the pass's,
// so the stages after it keep the rest and the pass still ends at its own
// deadline; a stage the share ends reports the budget cause like any budget
// stop. A pass with no budget gets ctx back unchanged.
func reapStageShare(ctx context.Context, num, den int64) (context.Context, context.CancelFunc) {
	b, _ := ctx.Value(reapBudgetKey{}).(reapBudget)
	if b.deadline.IsZero() {
		return ctx, func() {}
	}
	left := max(time.Until(b.deadline), 0)
	return reapStageUntil(ctx, time.Now().Add(left*time.Duration(num)/time.Duration(den)))
}

// reapStageUntil is reapStageShare with the share's end given. The share never
// outlasts ctx's own deadline, and a ctx with no budget comes back unchanged.
func reapStageUntil(ctx context.Context, deadline time.Time) (context.Context, context.CancelFunc) {
	b, _ := ctx.Value(reapBudgetKey{}).(reapBudget)
	if b.deadline.IsZero() {
		return ctx, func() {}
	}
	if deadline.After(b.deadline) {
		deadline = b.deadline
	}
	passDeadline := b.passDeadline
	if passDeadline.IsZero() {
		passDeadline = b.deadline
	}
	stage, cancel := context.WithDeadlineCause(ctx, deadline, ErrReapRepoBudget)
	return context.WithValue(stage, reapBudgetKey{}, reapBudget{deadline: deadline, passDeadline: passDeadline}), cancel
}

func reapBudgetCheck(ctx context.Context, remaining string) error {
	b, _ := ctx.Value(reapBudgetKey{}).(reapBudget)
	if !b.deadline.IsZero() && !time.Now().Before(b.deadline) {
		if state, _ := ctx.Value(reapPassStateKey{}).(*reapPassState); state != nil {
			if stageShareEnded(ctx) {
				state.recordShare(remaining)
			} else {
				state.recordStage(remaining)
			}
		}
		return fmt.Errorf("%w; left: %s", ErrReapRepoBudget, remaining)
	}
	return nil
}

// reviewersOnly marks a Reap call that only wants an open PR's reviewer sweep:
// the call then ends without the "not a merged PR" refusal.
func reviewersOnly(ctx context.Context) bool { return ctx.Value(reviewersOnlyKey{}) != nil }

// Reap removes the worktrees and local branches of merged-PR head branches
// once the merge is older than reap.worktree_after and no watch recovery PR
// landed. It never closes a pane: panewire's node closes an ended job's pane
// on pane-id + harness-session proof, so a worktree still in use simply waits
// (pane-in-use) until that close lands. Anything dirty, unknown
// or ambiguous is skipped and reported, never forced.
func (s *Service) Reap(ctx context.Context, r config.Repo, prNum int, o Options) (retErr error) {
	run := &reapRun{s: s, r: r, prNum: prNum, o: o, ancestry: map[ancestryKey]bool{}, ancestryFailed: map[int]bool{}}
	pass := s.nextReapPass(r.Name, prNum == 0)
	ctx = context.WithValue(ctx, reapPassKey{}, pass)
	passState := &reapPassState{}
	ctx = context.WithValue(ctx, reapPassStateKey{}, passState)
	budgetText := s.Config.Reap.RepoBudget
	if budgetText == "" {
		budgetText = config.RepoBudgetDefault
	}
	budget, budgetErr := config.Duration(budgetText)
	if budgetErr != nil {
		return fmt.Errorf("reap.repo_budget: %w", budgetErr)
	}
	var budgetDeadline time.Time
	if budget > 0 {
		mutationParent := ctx
		budgetDeadline = time.Now().Add(budget)
		budgetCtx, cancel := context.WithDeadlineCause(ctx, budgetDeadline, ErrReapRepoBudget)
		defer cancel()
		ctx = context.WithValue(budgetCtx, reapBudgetKey{}, reapBudget{deadline: budgetDeadline})
		ctx = reap.WithMutationParent(ctx, mutationParent)
	}
	defer func() {
		failures := ReapNonBudgetErrors(retErr)
		if failures != nil {
			failures = errors.Join(failures, s.audit(r.Name, auditReapError, map[string]any{"error": failures.Error()}, o.DryRun))
		}
		left, inflight := passState.snapshot()
		// A budget error with no recorded stop is an external operation cut by
		// the pass's own deadline. One cut by a stage share (the pass still has
		// budget) is not the pass's stop, so it is left unrecorded.
		if errors.Is(retErr, ErrReapRepoBudget) && left == "" && inflight == "" && context.Cause(ctx) == ErrReapRepoBudget {
			// GitHub transport boundaries carry the budget cause directly; they
			// cannot update this package's pass state at the call site.
			passState.recordCut("external operation")
		}
		retErr = reapBudgetResult(passState, failures)
	}()
	if !s.Config.Reap.Enabled {
		return errors.New("reap requires reap.enabled in host config")
	}
	if prNum < 0 {
		return errors.New("--pr must be positive")
	}
	after, e := config.OptionalDuration(s.Config.Reap.WorktreeAfter)
	if e != nil {
		return e
	}
	scan, e := config.Duration(s.Config.Reap.ScanAfter)
	if e != nil {
		return e
	}
	if len(s.Config.Hosts) == 0 {
		return errors.New("reap requires configured hosts")
	}
	run.now = s.now()
	// reap.act is the role's own acting gate, separate from daemon.act:
	// without it every mode stays observational no matter what --apply says.
	run.acting = o.Acting() && s.Config.Reap.Act

	reapStage(ctx, "pr listing")
	receipts, e := s.reapReceipts(r.Name)
	if e != nil {
		return e
	}
	run.h = newReapHistory(receipts)
	// Legacy sweep receipts must not enter the regular replay.
	receipts = slices.DeleteFunc(receipts, legacyRow)
	if end := run.listPulls(ctx, scan, receipts); end != nil {
		return end.err
	}
	if end := run.scanHosts(ctx); end != nil {
		return end.err
	}
	// One hk job record read per job per pass, and the job-record source's
	// counters: the pane path and the worktree candidate source below share
	// both.
	if jobs, ok := s.Sink.(reapJobs); ok {
		run.records = newPassJobRecords(reapTimedJobs{base: jobs, telemetry: telemetryFrom(ctx)})
	}
	run.reach = newReapJobReach()
	// A call that wants only the reviewer sweep (the review path) never runs
	// the merged-PR cleanup, even if the PR merged while the review ran: a held
	// reviewer spawn must not remove the author's worktree, delete its branch
	// or archive its job.
	if reviewersOnly(ctx) && prNum > 0 {
		// The sweep's rows report through noteErr, which appends to errs:
		// evaluate it before the outer append reads errs.
		revErrs := s.reapReviewers(ctx, r, prNum, receipts, run.now, run.hosts, run.acting, !o.DryRun, run.reviewerNoteErr)
		return errors.Join(append(run.errs, revErrs...)...)
	}

	if end := run.sweepMerged(ctx, after, receipts); end != nil {
		return end.err
	}
	if end := run.sweepRest(ctx, receipts); end != nil {
		return end.err
	}
	reapStage(ctx, "final audit")
	if e := reapBudgetCheck(ctx, "final receipt and pass audit"); e != nil {
		return errors.Join(append(run.errs, e)...)
	}
	result := struct {
		Action   string `json:"action"`
		Repo     string `json:"repo"`
		Shadow   bool   `json:"shadow"`
		Scanned  int    `json:"prs_scanned"`
		Planned  int    `json:"planned"`
		Removed  int    `json:"removed"`
		Deleted  int    `json:"branches_deleted"`
		Archived int    `json:"jobs_archived"`
		Held     int    `json:"held"`
		Skipped  int    `json:"skipped"`
		ErrCount int    `json:"errors"`
		// JobRecords is what the third discovery source reached: the job
		// records of the tasks of the merged PRs past worktree_after. A
		// whole-repo pass counts no PR from a worker branch: it reads none.
		JobRecords reapJobReach `json:"job_records"`
		// ShareCut names the stage whose budget share ended before its work
		// did while the pass still had budget; the pass itself completed.
		ShareCut string `json:"share_cut,omitempty"`
	}{"reap", r.Name, !run.acting, run.scanned, run.planned, run.removed, run.deleted, run.archived, run.held, run.skipped, len(run.errs), run.reach, passState.shareCut()}
	return errors.Join(append(run.errs, s.audit(r.Name, auditReap, result, o.DryRun))...)
}

// listPulls reads the PR a run names, or the merged PRs of the scan window and
// the older ones the receipts name.
func (run *reapRun) listPulls(ctx context.Context, scan time.Duration, receipts []reapReceipt) *stepEnd {
	// A receipt-named PR beyond the listing horizon is refetched at most once
	// per day, measured from its newest row: each attempt appends a check-pr
	// row, so a persistent skip like reverted, unpushed or refused ignored
	// files stops costing a GitHub call every poll.
	const refetchAfter = 24 * time.Hour

	run.pulls = []github.Pull{}
	if run.prNum > 0 {
		p, e := run.s.GH.Pull(ctx, run.r.Name, run.prNum)
		if e != nil {
			return endStep(e)
		}
		run.pulls = append(run.pulls, p)
	} else {
		batch, e := run.s.GH.MergedPulls(ctx, run.r.Name, run.r.Branch, run.now.Add(-scan))
		if e != nil {
			return endStep(e)
		}
		known := map[int]bool{}
		for _, p := range batch {
			known[p.Number] = true
			run.pulls = append(run.pulls, p)
		}
		// Receipt-named PRs can be older than the listing horizon. A fetch
		// failure only loses that PR this pass; it never aborts the rest.
		for _, rec := range receipts {
			// The reviewer sweep covers its own hold rows and reviewer-reap rows
			// whatever the PR's state, so those never queue a refetch (hk 6864).
			// Any other reviewer-cleanup row names a PR whose bound job's worktree
			// the listing may have missed, and queues a refetch as before #618
			// (hk 6987). A check-pr stamp is the attempt a refetch already made,
			// so it never queues one itself; it still stamps lastPRCheck. A PR
			// any row names on a worker branch queues none either, whichever
			// row asks: the merged-PR stage below reads nothing for it
			// (hk 10919, hk 10933).
			if rec.PR == 0 || reviewerNoRefetch(rec) || rec.Action == "check-pr" || run.h.workerPR[rec.PR] || known[rec.PR] || run.h.prDone(rec.PR) || run.now.Sub(run.h.lastPRCheck[rec.PR]) < refetchAfter {
				continue
			}
			known[rec.PR] = true
			// Stamp the attempt before the call: identical outcomes are
			// deduped and never write a row, so without this a persistent
			// skip would refetch every pass once the newest row aged out.
			// The stamp persists even under --dry-run — it is bookkeeping for
			// the GitHub call that just happened, so repeated dry-run polls
			// stay bounded too.
			if e := run.s.reapNote(reapReceipt{Action: "check-pr", Repo: run.r.Name, PR: rec.PR, Result: "checked"}, false); e != nil {
				run.errs = append(run.errs, e)
			}
			p, e := run.s.GH.Pull(ctx, run.r.Name, rec.PR)
			if e != nil {
				run.errs = append(run.errs, fmt.Errorf("PR %d: %w", rec.PR, e))
				continue
			}
			run.pulls = append(run.pulls, p)
			// The rows that named the PR do not say it is a worker's. Record
			// the branch, so no later pass fetches it again (hk 10933). Like
			// the stamp, the row persists under --dry-run.
			if strings.HasPrefix(p.Head.Ref, workerBranchPrefix) {
				if e := run.s.reapNote(reapReceipt{Action: "check-pr", Repo: run.r.Name, PR: rec.PR, Branch: p.Head.Ref, Result: "checked"}, false); e != nil {
					run.errs = append(run.errs, e)
				}
			}
		}
	}
	sort.Slice(run.pulls, func(i, j int) bool { return run.pulls[i].Number < run.pulls[j].Number })
	return nil
}

// scanHosts reads each configured host's panes and worktrees.
func (run *reapRun) scanHosts(ctx context.Context) *stepEnd {
	var e error
	hub, e := run.s.reapHub()
	if e != nil {
		return endStep(errors.Join(append(run.errs, e)...))
	}
	reapStage(ctx, "host scan")
	run.hosts = []*reapHost{}
	run.byName = map[string]*reapHost{}
	for _, h := range run.s.Config.Hosts {
		if e := reapBudgetCheck(ctx, "host scans and cleanup"); e != nil {
			return endStep(errors.Join(append(run.errs, e)...))
		}
		hs, hostErrs := run.s.reapHostScan(ctx, hub, h)
		run.errs = append(run.errs, hostErrs...)
		for _, hostErr := range hostErrs {
			if errors.Is(hostErr, ErrReapRepoBudget) {
				return endStep(errors.Join(run.errs...))
			}
		}
		run.hosts = append(run.hosts, hs)
		run.byName[h.Name] = hs
	}
	return nil
}

// noteErr counts, prints and records a row. Errors are counted once, from errs:
// it appends every "error" row itself, so no row-level failure can be missing
// from the summary.
func (run *reapRun) noteErr(v reapReceipt) error {
	if v.Hold != nil {
		run.held++
	}
	switch v.Result {
	case "would-remove", "would-delete", "would-archive", "would-abandon":
		if !v.beforeRemoval {
			run.planned++
		}
	case "archived":
		run.archived++
	case "removed":
		run.removed++
	case "deleted":
		run.deleted++
	case "skipped", "kept", "pending-cleanup":
		run.skipped++
	case "error":
		subject := v.Worktree
		switch v.Action {
		case "archive-job":
			subject = "job " + v.Job
		case "reviewer-reap":
			subject = "reviewer " + v.Label
		}
		// A row-level error is the pass's report, not a failed write. A
		// row whose host the hub cannot serve reports that host skip instead.
		if v.hostSkip != nil {
			run.errs = append(run.errs, v.hostSkip)
			break
		}
		run.errs = append(run.errs, fmt.Errorf("%s %s %s: %s", v.Host, v.Action, subject, v.Reason))
	}
	// Every row prints; only changed outcomes append to the receipt file.
	// A failed or retained archive always appends: its time spaces the
	// next retry. So does a completed one, which carries its own Drive
	// and hk record. The day's process-scan-unavailable row always
	// appends too: its reason can stay identical for days while the
	// sweep stays blocked, and the day gate already limits it to one a
	// day (hk 4792). A clone's stale-only skip is the same kind of day
	// row (hk 7123). An acting prune row always appends too: a path that
	// is registered, deleted and pruned again is a new prune (reap_prune.go).
	// The row before a removal always appends: it must be in the file.
	repeat := run.h.lastRow[reapRowKey(v)] == reapRowSig(v) && !v.beforeRemoval && !dailyScanRow(v) && !inconclusiveCloneRow(v) && !pruneActingRow(v) && !(v.Action == "archive-job" && (v.Result == "error" || v.Result == "archived" || v.Result == "archived-retained"))
	run.h.lastRow[reapRowKey(v)] = reapRowSig(v)
	return run.s.reapNote(v, run.o.DryRun || repeat)
}

// note is noteErr with a failed write kept in errs.
func (run *reapRun) note(v reapReceipt) {
	if e := run.noteErr(v); e != nil {
		run.errs = append(run.errs, e)
	}
}

// reviewerNoteErr is note plus one reviewer-reap audit record per new row: a
// repeat of the stream's last result and reason writes neither, and is not
// printed either except by a dry run, whose output is the report. A repeated
// error still counts, so the pass reports it. The day's
// process-scan-unavailable row is never a repeat: see note. It returns the
// write error so the reviewer sweep can hold its journal checkpoint until
// the row is durable.
func (run *reapRun) reviewerNoteErr(v reapReceipt) error {
	repeat := run.h.lastRow[reapRowKey(v)] == reapRowSig(v) && !dailyScanRow(v)
	if repeat && !run.o.DryRun && v.Result != "error" {
		return nil
	}
	var out []error
	if e := run.noteErr(v); e != nil {
		out = append(out, e)
	}
	if !repeat {
		if e := run.s.audit(run.r.Name, auditReviewerReap, map[string]any{
			"pr": v.PR, "label": v.Label, "host": v.Host, "pane": v.Pane, "worktree": v.Worktree, "result": v.Result, "reason": v.Reason,
		}, run.o.DryRun); e != nil {
			out = append(out, e)
		}
	}
	return errors.Join(out...)
}

// reviewerNote is reviewerNoteErr with a failed write kept in errs.
func (run *reapRun) reviewerNote(v reapReceipt) {
	if e := run.reviewerNoteErr(v); e != nil {
		run.errs = append(run.errs, e)
	}
}

// matches reports whether a worktree is merged PR p's own: it is on the PR's
// branch in this repo and its head is the PR head, or an ancestor of it, so
// every commit in the worktree is in the merged PR. A head that is an
// ancestor is asked of GitHub once per PR head per pass; a head GitHub does
// not know (404) does not match and is not an error. Any other failed read
// matches nothing for the rest of the pass and is reported once. A worktree
// whose head is the PR head costs no GitHub call.
func (run *reapRun) matches(ctx context.Context, w *reap.Worktree, p github.Pull) bool {
	if w == nil || w.Branch == "" || w.Branch != p.Head.Ref || p.Head.SHA == "" || w.Head == "" || !strings.EqualFold(w.Repo, run.r.Name) {
		return false
	}
	if w.Head == p.Head.SHA {
		return true
	}
	k := ancestryKey{p.Number, w.Head}
	if ok, seen := run.ancestry[k]; seen {
		return ok
	}
	if run.ancestryFailed[p.Number] {
		return false
	}
	ok, e := run.s.GH.Ancestor(ctx, run.r.Name, w.Head, p.Head.SHA)
	switch {
	case github.NotFound(e):
		ok, e = false, nil
	case e != nil:
		run.ancestryFailed[p.Number] = true
		run.errs = append(run.errs, fmt.Errorf("PR %d head ancestry: %w", p.Number, e))
		return false
	}
	run.ancestry[k] = ok
	return ok
}

// sweepMerged removes the worktrees and branches of merged PRs.
func (run *reapRun) sweepMerged(ctx context.Context, after time.Duration, receipts []reapReceipt) *stepEnd {
	var e error
	reapStage(ctx, "merged PRs")
	for _, p := range run.pulls {
		run.p = p
		if e := reapBudgetCheck(ctx, "remaining merged PRs, cleanup, reviewer sweep and archive"); e != nil {
			return endStep(errors.Join(append(run.errs, e)...))
		}
		if e = ctx.Err(); e != nil {
			return endStep(errors.Join(append(run.errs, e)...))
		}
		if !(run.p.Merged || run.p.MergedAt != nil) || run.p.Base.Ref != run.r.Branch {
			if run.prNum > 0 {
				// A reviewer's job ends whatever its PR's state: sweep the
				// PR's reviewers before refusing the author's path.
				revErrs := run.s.reapReviewers(ctx, run.r, run.prNum, receipts, run.now, run.hosts, run.acting, !run.o.DryRun, run.reviewerNoteErr)
				run.errs = append(run.errs, revErrs...)
				return endStep(errors.Join(append(run.errs, fmt.Errorf("PR #%d is not a merged PR against %s", run.p.Number, run.r.Branch))...))
			}
			continue
		}
		run.scanned++
		// A PR from a worker branch leads to no removal here: only a worktree on
		// its head branch matches it, and every wk/ worktree belongs to the
		// worker-worktree pass. A whole-repo pass reads nothing for it and writes
		// no row; a --pr run still answers with this stage's rows (hk 10919).
		if run.prNum == 0 && strings.HasPrefix(run.p.Head.Ref, workerBranchPrefix) {
			continue
		}
		var mergedAt *time.Time
		if run.p.MergedAt != nil {
			mergedAt = parsedTime(*run.p.MergedAt)
		}
		// A PR bound to a job still resolves the binding here: the worktree
		// candidate source below reads the bound job's host and cwd, which
		// outlives any pane. A binding read error only loses that source
		// this pass.
		bound, bindErr := run.s.reapBind(ctx, run.r, run.p)
		if bindErr != nil {
			run.errs = append(run.errs, fmt.Errorf("PR %d job binding: %s", run.p.Number, integrations.Detail(bindErr)))
		}

		if mergedAt == nil {
			continue
		}
		// reap.worktree_after is an optional extra delay a host may set.
		// Zero, the default, leaves the watch verdict below as the only gate.
		if after > 0 && run.now.Sub(*mergedAt) < after {
			continue
		}

		run.findCandidates(ctx, receipts, bound, bindErr)
		if !run.gateRemoval(ctx, mergedAt) {
			continue
		}
		for _, c := range run.cands {
			if e := reapBudgetCheck(ctx, "remaining worktree candidates, reviewer sweep and archive"); e != nil {
				return endStep(errors.Join(append(run.errs, e)...))
			}
			if run.inspectCandidate(ctx, c) {
				run.removeCandidate(ctx, c)
			}
		}
	}
	return nil
}

// findCandidates collects the PR's worktrees from the panes, the receipts and
// the job record.
func (run *reapRun) findCandidates(ctx context.Context, receipts []reapReceipt, bound reapBinding, bindErr error) {
	run.cands = nil
	seen := map[string]bool{}
	add := func(hs *reapHost, path, source string) {
		if hs == nil || hs.failed || path == "" {
			return
		}
		k := hs.host.Name + "\x00" + path
		if !seen[k] {
			seen[k] = true
			run.cands = append(run.cands, reapCandidate{hs: hs, path: path, source: source})
		}
	}
	for _, hs := range run.hosts {
		for _, pane := range hs.panes {
			if w := hs.trees[pane.Cwd]; run.matches(ctx, w, run.p) {
				add(hs, w.Path, "pane")
			}
		}
	}
	for _, rec := range receipts {
		if rec.PR != run.p.Number || reviewerRow(rec) {
			continue
		}
		path := rec.Worktree
		if path == "" {
			path = rec.Cwd
		}
		// A worktree already removed or proven gone is terminal: re-adding
		// it as a candidate would only log the same skip every pass. Live
		// pane matches are never suppressed.
		sig := run.h.lastRow[reapRowKey(reapReceipt{Action: "remove-worktree", PR: run.p.Number, Host: rec.Host, Worktree: path})]
		if terminalWorktreeSig(sig) {
			continue
		}
		add(run.byName[rec.Host], path, "receipt")
	}
	// The job record is the third source: the task's bound job names the
	// host and cwd panewire wrote at spawn, which outlives a pane that
	// closed before reap saw it and a close row that recorded no cwd.
	if run.records != nil {
		settled := func(host, path string) bool {
			return terminalWorktreeSig(run.h.lastRow[reapRowKey(reapReceipt{Action: "remove-worktree", PR: run.p.Number, Host: host, Worktree: path})])
		}
		found, e := run.s.reapJobCandidates(ctx, run.p, bound, bindErr, run.records, run.byName, &run.reach, settled)
		if e != nil {
			run.errs = append(run.errs, e)
		}
		for _, jc := range found {
			// A removed or proven-gone worktree is terminal here too.
			sig := run.h.lastRow[reapRowKey(reapReceipt{Action: "remove-worktree", PR: run.p.Number, Host: jc.host, Worktree: jc.path})]
			if terminalWorktreeSig(sig) {
				continue
			}
			add(run.byName[jc.host], jc.path, "job-record")
		}
	}
}

// gateRemoval reports whether the PR's worktrees may go. It holds a PR whose
// merge was reverted or whose main has not passed since.
func (run *reapRun) gateRemoval(ctx context.Context, mergedAt *time.Time) bool {
	// A PR with no discovered worktree on any host leaves no rows and
	// costs no GitHub calls beyond the listing: the merge-commit and
	// revert checks only run when there is real work to gate.
	if len(run.cands) == 0 {
		return false
	}
	if run.p.MergeCommitSHA == "" {
		// The list body carries no merge_commit_sha under this client's API
		// version; Pull resolves it from GraphQL for the few PRs that name
		// work. It reads past the caches because a body cached while the PR
		// was open would not say it merged.
		fp, e := run.s.GH.Pull(github.Uncached(ctx), run.r.Name, run.p.Number)
		if e != nil {
			run.errs = append(run.errs, fmt.Errorf("PR %d merge commit: %w", run.p.Number, e))
			return false
		}
		run.p.MergeCommitSHA = fp.MergeCommitSHA
	}
	if run.p.MergeCommitSHA == "" {
		seenHost := map[string]bool{}
		for _, c := range run.cands {
			if seenHost[c.hs.host.Name] {
				continue
			}
			seenHost[c.hs.host.Name] = true
			run.note(reapReceipt{Action: "remove-worktree", Repo: run.r.Name, PR: run.p.Number, Host: c.hs.host.Name, Branch: run.p.Head.Ref, Result: "skipped", Reason: "merge-commit-unknown"})
		}
		return false
	}
	watcher, ok := run.s.GH.(interface {
		WatchRevert(context.Context, string, int, string) (*github.Pull, error)
	})
	if !ok {
		run.note(reapReceipt{Action: "remove-worktree", Repo: run.r.Name, PR: run.p.Number, Branch: run.p.Head.Ref, Result: "skipped", Reason: "revert-check-unavailable"})
		return false
	}
	recovery, e := watcher.WatchRevert(ctx, run.r.Name, run.p.Number, run.p.MergeCommitSHA)
	if e != nil {
		run.errs = append(run.errs, fmt.Errorf("PR %d revert check: %w", run.p.Number, e))
		return false
	}
	reverted := false
	if recovery != nil {
		reason := ""
		if recovery.MergedAt != nil {
			// Same convention as the watch role and outcomes ledger: a
			// recovery PR merged within seven days reverted this PR.
			if at := parsedTime(*recovery.MergedAt); at != nil && !at.Before(*mergedAt) && !at.After(mergedAt.Add(7*24*time.Hour)) {
				reason, reverted = "reverted", true
			}
		} else if recovery.State == "open" {
			reason = "recovery-open"
		}
		if reverted {
			// The follow-up ends when the revert itself is covered by a
			// healthy watch verdict; until then the worktree stays. The
			// head branch is never deleted, so reverted work stays
			// fetchable from GitHub.
			covers, e := run.s.watchCovers(ctx, run.r, recovery.MergeCommitSHA)
			if e != nil {
				run.errs = append(run.errs, fmt.Errorf("PR %d revert verdict: %w", run.p.Number, e))
			}
			if covers {
				reason = ""
			}
		}
		if reason != "" {
			run.note(reapReceipt{Action: "remove-worktree", Repo: run.r.Name, PR: run.p.Number, Branch: run.p.Head.Ref, Result: "skipped", Reason: reason})
			return false
		}
	}
	// The watch verdict for the merge commit on main is the gate: a PR
	// whose post-merge main has not passed CI keeps its worktree. A
	// reverted PR's own merge never turns green, so its follow-up above
	// decided instead.
	if !reverted {
		covers, e := run.s.watchCovers(ctx, run.r, run.p.MergeCommitSHA)
		if e != nil {
			run.errs = append(run.errs, fmt.Errorf("PR %d watch verdict: %w", run.p.Number, e))
		}
		if !covers {
			run.note(reapReceipt{Action: "remove-worktree", Repo: run.r.Name, PR: run.p.Number, Branch: run.p.Head.Ref, Result: "skipped", Reason: "watch-pending"})
			return false
		}
	}

	return true
}

// inspectCandidate reads a worktree and reports whether removeCandidate should
// go on. A worktree that is gone, changed or removed by its node is settled here.
func (run *reapRun) inspectCandidate(ctx context.Context, c reapCandidate) bool {
	run.rec = reapReceipt{Action: "remove-worktree", Repo: run.r.Name, PR: run.p.Number, Host: c.hs.host.Name, Cwd: c.path, Worktree: c.path, Branch: run.p.Head.Ref, Source: c.source}
	var e error
	run.w, e = c.hs.ops.Inspect(ctx, c.path)
	switch {
	case run.w != nil && strings.HasPrefix(run.w.Branch, workerBranchPrefix):
		// A worker checkout belongs to the worker-worktree pass, which
		// has its own discovery, rules and hub-only guard. This older
		// path neither removes nor records it.
		return false
	case e != nil:
		run.rec.Result, run.rec.Reason = "skipped", "worktree-inspect-error"
		run.rec.Error = receiptError(e)
		run.errs = append(run.errs, hostUnreachableFailure(c.hs.host.Name, fmt.Errorf("%s %s: %w", c.hs.host.Name, c.path, e)))
	case run.w == nil:
		run.rec.Result, run.rec.Reason = "skipped", "worktree-gone"
	case !run.matches(ctx, run.w, run.p):
		run.rec.Result, run.rec.Reason = "skipped", "worktree-changed"
	case c.hs.viaHub:
		// A worktree a pane still uses waits. The hub list is
		// checked for freshness before an acting
		// removal, and the node re-checks once more at removal.
		if c.hs.paneInUse(run.w.Path) {
			run.rec.Result, run.rec.Reason = "skipped", "pane-in-use"
			run.note(run.rec)
			return false
		}
		if !run.acting {
			run.rec.Result = "would-remove"
			run.note(run.rec)
			brec := reapReceipt{Action: "delete-branch", Repo: run.r.Name, PR: run.p.Number, Host: c.hs.host.Name, Worktree: run.w.Path, Branch: run.w.Branch, Result: "would-delete"}
			run.note(brec)
			return false
		}
		switch e := c.hs.refreshPanes(ctx); {
		case e != nil:
			run.rec.Result, run.rec.Reason = "skipped", "pane-scan-failed"
			run.errs = append(run.errs, fmt.Errorf("%s pane list: %w", c.hs.host.Name, e))
		case c.hs.paneInUse(run.w.Path):
			run.rec.Result, run.rec.Reason = "skipped", "pane-in-use"
		default:
			remover, ok := c.hs.ops.(interface {
				WorktreeRemove(context.Context, string, string, string, []string, bool) (reap.WorktreeRemoveResult, error)
			})
			if !ok {
				run.rec.Result, run.rec.Reason = "skipped", "cleanup-unknown:unsupported"
			} else if result, err := remover.WorktreeRemove(ctx, run.w.Path, run.w.Head, run.r.Branch, run.s.Config.ReapRegenerable(run.r), false); err != nil {
				run.rec.Result, run.rec.Reason = "error", err.Error()
			} else {
				run.rec.Files = result.Files
				run.rec.Result, run.rec.Reason = worktreeRemoveVerdict(result)
				run.rec.Error = boundReceiptError(result.Detail)
			}
		}
		run.note(run.rec)
		if run.rec.Result == "removed" {
			run.note(reapReceipt{Action: "delete-branch", Repo: run.r.Name, PR: run.p.Number, Host: c.hs.host.Name, Worktree: run.w.Path, Branch: run.w.Branch, Result: "deleted"})
		}
		return false
	}
	if run.rec.Result != "" {
		run.note(run.rec)
		return false
	}
	return true
}

// removeCandidate removes a worktree over ssh once every check passes, then its
// branch.
func (run *reapRun) removeCandidate(ctx context.Context, c reapCandidate) {
	run.rec.Worktree = run.w.Path
	main := filepath.Dir(run.w.Common)
	entries, e := c.hs.exec.WorktreeEntries(ctx, main)
	if e != nil {
		run.errs = append(run.errs, fmt.Errorf("%s %s: %w", c.hs.host.Name, run.w.Path, e))
		return
	}
	var entry *reap.Entry
	for i := range entries {
		if entries[i].Path == run.w.Path {
			entry = &entries[i]
		}
	}
	remove := false
	switch {
	case c.hs.usageUnknown:
		run.rec.Result, run.rec.Reason = "skipped", "pane-scan-failed"
	case entry == nil:
		run.rec.Result, run.rec.Reason = "skipped", "unregistered"
	case entry.Locked:
		run.rec.Result, run.rec.Reason = "skipped", "locked"
	case entry.Branch == "":
		run.rec.Result, run.rec.Reason = "skipped", "detached"
	default:
		clean, e := c.hs.exec.Clean(ctx, run.w.Path)
		var ignored []string
		if e == nil {
			ignored, e = c.hs.exec.Ignored(ctx, run.w.Path)
		}
		var unsafe []string
		for _, f := range ignored {
			if !reap.Regenerable(run.s.Config.ReapRegenerable(run.r), f) {
				unsafe = append(unsafe, f)
			}
		}
		switch {
		case e != nil:
			run.rec.Result, run.rec.Reason = "skipped", "status-check-failed"
			run.rec.Error = receiptError(e)
			run.errs = append(run.errs, fmt.Errorf("%s %s: %w", c.hs.host.Name, run.w.Path, e))
		case !clean:
			run.rec.Result, run.rec.Reason = "skipped", "dirty"
		case len(unsafe) > 0:
			// `status --porcelain` hides gitignored files but
			// `worktree remove` deletes them: regenerable output is
			// expendable, anything else refuses and is named in files.
			run.rec.Files = unsafe
			run.rec.Result, run.rec.Reason = "skipped", "ignored-files:"+filesSig(unsafe)
		case c.hs.paneInUse(run.w.Path):
			run.rec.Result, run.rec.Reason = "skipped", "pane-in-use"
		case !c.hs.exec.Pushed(ctx, main, entry.Branch, run.r.Branch):
			run.rec.Result, run.rec.Reason = "skipped", "unmerged-or-unpushed"
		case !run.acting:
			run.rec.Result = "would-remove"
			remove = true
		default:
			// The pane list is a stale snapshot by now; a worker
			// spawned into the worktree after discovery must stop
			// the removal. Re-scan first, then re-check.
			switch e := c.hs.refreshPanes(ctx); {
			case e != nil:
				run.rec.Result, run.rec.Reason = "skipped", "pane-scan-failed"
				run.errs = append(run.errs, fmt.Errorf("%s pane list: %w", c.hs.host.Name, e))
			case c.hs.paneInUse(run.w.Path):
				run.rec.Result, run.rec.Reason = "skipped", "pane-in-use"
			default:
				// A background process with no pane can hold the
				// checkout; fail closed when this machine cannot say.
				if reason := run.s.processInUse(ctx, run.w.Path); reason != "" {
					run.rec.Result, run.rec.Reason = "skipped", reason
					break
				}
				if e := budgetCut(ctx, c.hs.exec.RemoveWorktree(ctx, main, run.w.Path), "guarded worktree removal"); e != nil {
					run.rec.Result, run.rec.Reason = "error", e.Error()
				} else {
					run.rec.Result = "removed"
					remove = true
				}
			}
		}
	}
	run.note(run.rec)
	if !remove {
		return
	}
	// -d only: git itself refuses a branch that never merged anywhere.
	brec := reapReceipt{Action: "delete-branch", Repo: run.r.Name, PR: run.p.Number, Host: c.hs.host.Name, Worktree: run.w.Path, Branch: entry.Branch}
	if run.acting {
		if e := budgetCut(ctx, c.hs.exec.DeleteBranch(ctx, main, entry.Branch), "branch deletion"); e != nil {
			brec.Result, brec.Reason = "skipped", "refused: "+e.Error()
		} else {
			brec.Result = "deleted"
		}
	} else {
		brec.Result = "would-delete"
	}
	run.note(brec)
}

// sweepRest runs the stages after the merged PRs: workers, reviewers, balance,
// orphans and archive.
func (run *reapRun) sweepRest(ctx context.Context, receipts []reapReceipt) *stepEnd {
	// The worker-worktree pass runs on whole-repo passes only: it discovers
	// wk/ checkouts from the hosts' own worktree lists, so a worktree no pane,
	// receipt or job record names is still removed once its work is on GitHub.
	reapStage(ctx, "worker reap")
	if run.prNum == 0 {
		if e := reapBudgetCheck(ctx, "worker worktrees, reviewer sweep and archive"); e != nil {
			return endStep(errors.Join(append(run.errs, e)...))
		}
		// The worker stage gets two thirds of the budget the pass has left, so
		// the reviewer sweep and what follows keep the last third: a worker
		// stage that always fills the budget starves them on every pass.
		workerCtx, cancelWorker := reapStageShare(ctx, 2, 3)
		stageErrs := run.s.reapWorkerWorktrees(workerCtx, run.r, run.hosts, run.records, run.acting, !run.o.DryRun, run.noteErr)
		run.errs = append(run.errs, stageErrs...)
		cancelWorker()
		// Removals this pass made, and earlier ones whose notice failed.
		if run.acting && run.s.Config.Reap.LeftoverEdits && run.s.Config.Reap.KeepCommits {
			run.errs = append(run.errs, run.s.sendKeptNotices(ctx, run.r)...)
		}
		// The registration prune takes one eighth of what is left after the worker
		// stage, once a day per host (reap_prune.go); the reviewer sweep follows.
		reapStage(ctx, "worktree registration prune")
		pruneCtx, cancelPrune := reapStageShare(ctx, 1, 8)
		pruneErrs := run.s.reapRegistrationPrune(pruneCtx, run.r, run.hosts, run.acting, !run.o.DryRun, run.note)
		run.errs = append(run.errs, pruneErrs...)
		cancelPrune()
		// The kept-worktree report reads the record the worker stage saved
		// (kept_worktrees.go). It runs before the budget check below, which ends
		// a busy repository's pass.
		if run.acting {
			reapStage(ctx, "kept worktrees")
			stageErrs := run.s.reportKeptWorktrees(ctx, run.r)
			run.errs = append(run.errs, stageErrs...)
		}
	}
	reapStage(ctx, "reviewer sweep")
	if e := reapBudgetCheck(ctx, "reviewer sweep, balance, orphan scan and archive"); e != nil {
		return endStep(errors.Join(append(run.errs, e)...))
	}
	revErrs := run.s.reapReviewers(ctx, run.r, run.prNum, receipts, run.now, run.hosts, run.acting, !run.o.DryRun, run.reviewerNoteErr)
	run.errs = append(run.errs, revErrs...)
	// The fleet-wide reviewer balance runs on whole-repo passes only, once a
	// day: it counts checkouts created and removed per host across all
	// watched repos and notices when a host's removals stall (hk 5090).
	reapStage(ctx, "balance")
	if run.acting && run.prNum == 0 {
		if err := run.s.reviewerBalance(ctx, run.o); err != nil {
			run.errs = append(run.errs, err)
		}
		if err := run.s.liveness(ctx, run.o); err != nil {
			run.errs = append(run.errs, err)
		}
	}
	reapStage(ctx, "orphan checkouts")
	if run.prNum == 0 {
		if e := reapBudgetCheck(ctx, "orphan scan and archive"); e != nil {
			return endStep(errors.Join(append(run.errs, e)...))
		}
		stageErrs := run.s.reapOrphanCheckouts(ctx, run.r, receipts, run.hosts, run.acting, run.reviewerNote)
		run.errs = append(run.errs, stageErrs...)
	}
	reapStage(ctx, "archive")
	if run.s.Config.Reap.Archive.Enabled {
		if e := reapBudgetCheck(ctx, "archive jobs"); e != nil {
			return endStep(errors.Join(append(run.errs, e)...))
		}
		stageErrs := run.s.reapArchive(ctx, run.r, run.prNum, receipts, run.byName, run.records, run.acting, run.note, func(v reapReceipt) { delete(run.h.lastRow, reapRowKey(v)) })
		run.errs = append(run.errs, stageErrs...)
	}
	reapStage(ctx, "orphan worktrees")
	if run.prNum == 0 && run.s.Config.Reap.OrphanWorktrees.Enabled {
		if e := reapBudgetCheck(ctx, "orphan worktrees"); e != nil {
			return endStep(errors.Join(append(run.errs, e)...))
		}
		orphanCtx, cancelOrphan := reapStageShare(ctx, 1, 4)
		det := orphanDetached{passActing: run.acting, records: run.records, record: run.noteErr}
		stageErrs := run.s.reapOrphanWorktrees(orphanCtx, run.r, run.hosts, run.acting && run.s.Config.Reap.OrphanWorktrees.Act, !run.o.DryRun, det, run.note)
		run.errs = append(run.errs, stageErrs...)
		cancelOrphan()
	}
	return nil
}

// ancestryKey names a worktree head asked of GitHub against a merged PR's head.
type ancestryKey struct {
	pr   int
	head string
}

// reapRun is one reap pass of a repository: what its steps share.
type reapRun struct {
	s      *Service
	r      config.Repo
	prNum  int
	o      Options
	now    time.Time
	acting bool

	h       *reapHistory
	pulls   []github.Pull
	hosts   []*reapHost
	byName  map[string]*reapHost
	records *passJobRecords
	reach   reapJobReach

	// ancestry and ancestryFailed keep what matches asked GitHub in this pass.
	ancestry       map[ancestryKey]bool
	ancestryFailed map[int]bool

	errs                                                        []error
	scanned, planned, removed, deleted, skipped, archived, held int

	// The merged PR being swept, its worktrees, and the one being removed.
	p     github.Pull
	cands []reapCandidate
	rec   reapReceipt
	w     *reap.Worktree
}

// reapCandidate is a worktree that may be a merged PR's own, and the source that
// named it.
type reapCandidate struct {
	hs     *reapHost
	path   string
	source string
}
