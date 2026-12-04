package pipeline

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/mgh3326/mergewake/internal/config"
	"github.com/mgh3326/mergewake/internal/fleetevent"
	"github.com/mgh3326/mergewake/internal/github"
	"github.com/mgh3326/mergewake/internal/integrations"
	"github.com/mgh3326/mergewake/internal/reap"
)

// The reviewer sweep removes the reviewer worktrees of finished reviewer jobs
// once no pane uses them. A review pass already cleans up after itself
// (panewire_cleanup.go); this sweep picks up what a pass had to keep: a
// checkout whose pane was still running, a spawn whose wait timed out, an
// unconfirmed placement, or a refused removal. It runs whatever the PR's
// state, because a reviewer's job ends on its own clock, not on the merge.
// Panes are never closed here: panewire's node closes an ended job's pane, so
// a checkout still in use simply waits.
//
// Every action needs a reviewer label, a finished reviewer job and a pass
// that is over. A remote worktree goes only through the hub's guarded
// removal; a local checkout is removed only when it is clean, detached at
// the reviewed head and no local pane runs in it.
//
// A reviewer-only exception keeps finished checkouts from piling up; it
// applies to reviewer jobs only. A reviewer job that never left spawned, whose
// pane is idle and whose PR is closed or past the reviewed head, still has its
// job closed abandoned first (abandonSpawned); its pane is left for the node.
// A job still claimed or spawned with no result past review.panewire.stuck_after
// is treated the same way once its pane is proven gone (abandonStuck): panewire's
// node ends only finished records, so without the fallback its worktrees and its
// hk record would wait forever. While its pane is still present the label is
// marked stuck-reviewer once and everything waits.

// reviewerLabelPattern matches the original label form,
// mwr-<pr>-<sha7>-p<pass>-<unix seconds>, still found on hosts and in
// journals. reviewerLabelPatternT matches the compact form new reviewers get,
// mwr-<pr>-<sha7>p<pass>t<base36 seconds since reviewerLabelEpoch> (hk 5960).
// The original pattern rejects the compact form, so a release without it
// ignores compact labels instead of reading their stamp as a 1970s start.
// Both accept panewire's quota-replace chain: one -q<n> per replacement,
// appended to the label it replaces (-q1-q2).
var (
	reviewerLabelPattern  = regexp.MustCompile(`^mwr-(\d+)-([0-9a-f]{7})-p(\d+)-(\d+)((?:-q[1-9]\d*)*)$`)
	reviewerLabelPatternT = regexp.MustCompile(`^mwr-(\d+)-([0-9a-f]{7})p(\d+)t([0-9a-z]+)((?:-q[1-9]\d*)*)$`)
	reviewerQuotaSuffix   = regexp.MustCompile(`-q([1-9]\d*)`)
)

// reviewerLabelEpoch is the origin of a compact label's stamp. A label with a
// Unix-seconds stamp was 30 characters at a 4-digit PR, so panewire's -q<n>
// successors went past herdr's 32-character agent name. From this origin the
// base36 stamp has 6 digits from 2020-01-23 to 2089, so the compact form is 25
// characters at a 4-digit PR and 26 at a 5-digit PR, and two quota successors
// (-q1-q2, six characters) still fit in 32.
const reviewerLabelEpoch int64 = 1577836800 // 2020-01-01T00:00:00Z

// reviewerLabelName is the job id of a new reviewer for pr, head sha7 and
// pass, started at unix seconds.
func reviewerLabelName(pr int, sha7 string, pass int, unix int64) string {
	return fmt.Sprintf("mwr-%d-%sp%dt%s", pr, sha7, pass, strconv.FormatInt(max(unix-reviewerLabelEpoch, 0), 36))
}

type reviewerLabel struct {
	name    string
	pr      int
	sha7    string
	pass    int
	started time.Time
	// replacement is n of the last -q<n> suffix, 0 for an original label.
	replacement int
}

func parseReviewerLabel(name string) (reviewerLabel, bool) {
	var unix int64
	var e3 error
	m := reviewerLabelPattern.FindStringSubmatch(name)
	if m != nil {
		unix, e3 = strconv.ParseInt(m[4], 10, 64)
	} else if m = reviewerLabelPatternT.FindStringSubmatch(name); m != nil {
		var off int64
		off, e3 = strconv.ParseInt(m[4], 36, 64)
		unix = reviewerLabelEpoch + off
	} else {
		return reviewerLabel{}, false
	}
	pr, e1 := strconv.Atoi(m[1])
	pass, e2 := strconv.Atoi(m[3])
	repl := 0
	var e4 error
	if q := reviewerQuotaSuffix.FindAllStringSubmatch(m[5], -1); len(q) > 0 {
		repl, e4 = strconv.Atoi(q[len(q)-1][1])
	}
	if e1 != nil || e2 != nil || e3 != nil || e4 != nil || pr <= 0 {
		return reviewerLabel{}, false
	}
	return reviewerLabel{name: name, pr: pr, sha7: m[2], pass: pass, started: time.Unix(unix, 0), replacement: repl}, true
}

// reviewerStream names one receipt stream of a label: the pane stream (the
// gate row, no worktree) or one worktree on one host. rowKey dedupes
// reviewer-reap rows by it.
func reviewerStream(v reapReceipt) string {
	if v.Worktree == "" {
		return "pane"
	}
	return v.Host + "\x00" + v.Worktree
}

// hasWorktreeStream reports whether a label's streams include one that names a
// worktree, as opposed to the pane stream alone.
func hasWorktreeStream(streams map[string]reapReceipt) bool {
	for key := range streams {
		if key != "pane" {
			return true
		}
	}
	return false
}

// reviewerCheckoutSuffix ends the directory a hub node prepares for a
// spec-placed reviewer (panewire names it <job>-checkout). A local reviewer
// checkout is named for the label alone.
const reviewerCheckoutSuffix = "-checkout"

// reviewerCheckoutDir reports whether a checkout directory's base name is
// label's own: <label> locally, <label>-checkout on the node.
func reviewerCheckoutDir(base, label string) bool {
	return base == label || base == label+reviewerCheckoutSuffix
}

// reviewerCheckoutTTL: a checkout no pane uses is revisited until its label is
// this old, then released even if its job never reached a terminal state.
const reviewerCheckoutTTL = 24 * time.Hour

// reviewerAuditVisitMax bounds one pass's visits of labels found only in the
// audit journal. The first pass after an upgrade reads the whole journal and
// can name a large backlog; each label costs a job-record read, so the rest
// waits for the next pass, which reads the same window again.
const reviewerAuditVisitMax = 200

const (
	// reviewerPathUnknown formats the pending reason of a remote worktree whose
	// path no record names because the host names no work root. It is retried
	// every pass, so adding the setting releases the label.
	reviewerPathUnknown = "remote worktree path unknown: hosts[%s].work_root is not configured"
	// reviewerRefused starts the reason of a removal the hub's guard refused.
	reviewerRefused = "hub guarded removal refused: "
	// reviewerHostUnknown is the terminal reason of an aged label whose job
	// record is gone and whose receipts and audit rows name no host: nothing
	// can build a remote path for it. A terminal row may add the hosts it
	// never probed after reviewerHostUnprobed.
	reviewerHostUnknown  = "no record names a host for this reviewer label"
	reviewerHostUnprobed = "; never probed: "
	// reviewerHostlessNoCopy is the terminal reason of a host-less label whose
	// lookup completed: every host answered and none holds the checkout. It
	// starts with reviewerHostUnknown, so it stays terminal, but it is not the
	// bare reason an older sweep wrote, so the label is not requeued again.
	reviewerHostlessNoCopy = reviewerHostUnknown + "; every host answered and none holds the checkout"
	// reviewerHostsPendingPrefix and reviewerHostsPendingSuffix frame the
	// pending reason of a host-less label that names the hosts still owed a
	// probe; the next pass probes those hosts only.
	reviewerHostsPendingPrefix = "host checkout probe unavailable at "
	reviewerHostsPendingSuffix = "; the next pass probes only those hosts"
	// reviewerHostsSeveralPrefix frames the reason of a host-less label whose
	// checkout two or more reachable hosts hold: which copy is the spawn's is
	// not known, so nothing is removed, and the names follow the prefix. The
	// pending row keeps the label visited; an aged label settles terminal with
	// the same names after reviewerHostUnknown.
	reviewerHostsSeveralPrefix = "checkout found on several hosts: "
	// reviewerHostlessMaxAge is how long a host-less label's unanswered hosts
	// may stay failed or without a work root before the label settles. It counts
	// from the first pass that left them unanswered (FailedSince), or from the
	// spawn when every host answered.
	reviewerHostlessMaxAge = 7 * 24 * time.Hour
	// reviewerAlreadyClosed is the reason of a closed row: panewire refused the
	// job close because the job already has a terminal record, so the job has
	// ended and nothing is owed for it.
	reviewerAlreadyClosed = "already closed"
	// reviewerNotClosable is the reason of a kept row: panewire refused the job
	// close as job_unknown and no terminal kind is known yet. The close is backed
	// off and retried, so the row is not final.
	reviewerNotClosable = "hub does not know the job; not closable via hub"
	// reviewerOutOfScope is the reason of a kept row: the hub refused the close
	// as scope_forbidden, so the job belongs to a lane this credential may not
	// close (an old reviewer another lane already closed, typically).
	reviewerOutOfScope = "job is outside this credential's close scope; not closable via hub"
	// reviewerOtherRepo starts the reason of a skipped row: a journal-only label
	// whose job record names another repository is not this sweep's to close.
	reviewerOtherRepo = "job names another repository: "
	// reviewerDrainHold is the pending reason of a removal held back by
	// reap.reviewer_drain.per_host: the next pass takes it.
	reviewerDrainHold = "drain cap reached for this host; the next pass continues"
	// reviewerLegacyProbeHold bounds the extra refresh and inspect used to
	// check the pre-suffix worktree layout for an already-gone label.
	reviewerLegacyProbeHold = "legacy path probe cap reached for this host; the next pass continues"
	reviewerHostProbeHold   = "host checkout probe cap reached at %s; the next pass continues"
	// reviewerRecreatedRemoved is the reason of a removed row for a checkout a
	// same-label revival recreated at a path an earlier removed row names. It
	// differs from that row's reason, so the second removal is not a repeat.
	reviewerRecreatedRemoved = "recreated checkout at a removed path removed again"
	reviewerHostDiscovered   = "host discovery resolved; cleanup is tracked on the host stream"
	// reviewerLegacyProbesPerHost bounds the remote fallback probes independently
	// of guarded removals. The old-path backlog must not monopolize a pass.
	reviewerLegacyProbesPerHost = 5
	// reviewerRemovedProbesPerHost bounds the re-inspects of removed paths per
	// host and pass. They are their own allowance, so a backlog of removed rows
	// never takes the legacy-path probes' share (hk 6992).
	reviewerRemovedProbesPerHost = 5
	// reviewerRemovedReprobe is the pending reason of a removed stream whose
	// re-inspect was held by the allowance or failed: the label stays a
	// candidate and the next pass inspects the path again. It keeps the
	// removed proof, so the path is still re-inspected, not treated as new.
	reviewerRemovedReprobe = "removed path re-inspect not answered; the next pass inspects it again"
	// reviewerRemovedAbsent is the reason of a removed stream whose re-inspect
	// found no tree. It is terminal ("already gone"), so the label settles, and
	// the path is inspected again only after reviewerRemovedAbsentAfter: a
	// same-label revival still reaches the guarded removal. It is not
	// reviewerAlreadyGone, so it does not count as a removal again.
	reviewerRemovedAbsent      = "already gone: removed path re-inspected with no tree; inspected again later"
	reviewerRemovedAbsentAfter = 24 * time.Hour
	// reviewerRemovedAttempts bounds the re-inspects of a removed path after its
	// removal, absent answers and failed inspects alike (hk 7019). The last one
	// settles the stream with a terminal row, which is never due again.
	reviewerRemovedAttempts = 3
	// reviewerRemovedSettled prefixes the terminal row of a removed path that
	// was re-inspected reviewerRemovedAttempts times with no tree. It does not
	// start with reviewerRemovedAbsent, so nothing re-admits the stream.
	reviewerRemovedSettled = "already gone: removed path absent on "
	// reviewerRemovedUnreadable prefixes the terminal row of a removed path whose
	// re-inspects all failed; the row names the last error.
	reviewerRemovedUnreadable = "removed path re-inspect failed "
	// reviewerHostlessProbesPerHost bounds the probes of a host-less label's
	// checkout path per host and pass. It is its own allowance, so a backlog of
	// host-less labels never takes the legacy-path probes' share.
	reviewerHostlessProbesPerHost = 5
	// reviewerBudgetHold is the pending reason of a reviewer step the repo
	// budget cut: the checkout is kept for a later sweep, and the cut is not an
	// error row.
	reviewerBudgetHold = "repo budget ended this step; checkout kept for a later sweep"
	// reviewerRefusalRetry is how long a refused removal waits before the hub is
	// asked again; reviewerRefusalRetries is how many times it is asked again
	// before the refusal is final.
	reviewerRefusalRetry   = 24 * time.Hour
	reviewerRefusalRetries = 3
)

// reviewerTerminal reports whether a row ends its stream: nothing is left to
// do for that pane or worktree. A kept row is terminal only with the reason of
// an unknown remote path or a final hub refusal; any other kept row is waiting
// for something to change.
func reviewerTerminal(v reapReceipt) bool {
	switch v.Result {
	case "closed", "removed":
		return true
	case "skipped":
		return strings.Contains(v.Reason, "already gone") || strings.HasPrefix(v.Reason, reviewerRemovedUnreadable) || strings.HasPrefix(v.Reason, reviewerOtherRepo) || v.Reason == reviewerHostDiscovered
	case "kept":
		return v.Worktree != "" && (strings.HasPrefix(v.Reason, reviewerHostUnknown) || strings.HasPrefix(v.Reason, reviewerRefused))
	}
	return false
}

// closeOutcome reports whether a row records the outcome of a close attempt:
// a close, an abandon error that carries its backoff deadline, or a refusal
// kept for its backoff. A stuck marker never replaces such a row in its stream.
// An abandon error without a deadline (a pane read, or a row an older version
// wrote) is not kept: a one-off reap must not be blocked by it (hk 6964).
func closeOutcome(v reapReceipt) bool {
	switch v.Result {
	case "closed", "abandoned":
		return true
	case "error":
		return strings.HasPrefix(v.Reason, "abandon job:") && !v.RetryAfter.IsZero()
	case "kept":
		return v.Reason == reviewerNotClosable || v.Reason == reviewerOutOfScope
	}
	return false
}

// noCloseAttempt reports whether an abandon error row failed before any close
// was sent (the pane read, or no owner lane): there is no close to back off.
func noCloseAttempt(reason string) bool {
	return strings.HasPrefix(reason, "abandon job: pane read: ") || reason == "abandon job: owner lane unavailable"
}

// refusalRetries reports how many retries a pending refusal row records: the
// first refusal carries none, each later one ends its reason with
// " (retry n of 3)". ok is false for a row that is not a pending refusal.
func refusalRetries(v reapReceipt) (n int, ok bool) {
	if v.Result != "pending-cleanup" || !strings.HasPrefix(v.Reason, reviewerRefused) {
		return 0, false
	}
	if i := strings.LastIndex(v.Reason, " (retry "); i >= 0 {
		n, _ = strconv.Atoi(strings.TrimSuffix(strings.TrimPrefix(v.Reason[i:], " (retry "), fmt.Sprintf(" of %d)", reviewerRefusalRetries)))
	}
	return n, true
}

// reviewerWaiting reports whether a pending refusal row is younger than the
// retry interval: the hub is not asked again, and the label is not visited.
func reviewerWaiting(v reapReceipt, now time.Time) bool {
	_, ok := refusalRetries(v)
	return ok && now.Sub(v.Time) < reviewerRefusalRetry
}

// reviewerReprobe reports whether a removed stream's newest row keeps its
// removed proof while the path is re-inspected: a held or failed re-inspect's
// marker, or an absent answer that settled the label (hk 6992).
func reviewerReprobe(v reapReceipt) bool {
	return (v.Result == "pending-cleanup" && v.Reason == reviewerRemovedReprobe) ||
		(v.Result == "skipped" && strings.HasPrefix(v.Reason, reviewerRemovedAbsent))
}

// reviewerRecreatedProof reports whether a stream's newest row keeps the removed
// proof: a removal, a held or failed re-inspect, an absent answer, or a row that
// holds a tree a re-inspect found (hk 7019).
func reviewerRecreatedProof(v reapReceipt) bool {
	return v.Result == "removed" || reviewerReprobe(v) || v.Recreated
}

// markStepped names a label stream removeRemote handled this pass.
func (w *reviewerSweep) markStepped(label, key string) {
	if w.stepped == nil {
		w.stepped = map[string]bool{}
	}
	w.stepped[label+"\x00"+key] = true
}

// pathStepped reports whether removeRemote already handled the checkout at path
// on rec's host this pass (hk 7028).
func (w *reviewerSweep) pathStepped(l reviewerLabel, rec reapReceipt, path string) bool {
	probe := rec
	probe.Worktree = path
	return w.stepped[l.name+"\x00"+reviewerStream(probe)]
}

// reviewerRemovedAbsentReason is the reason of an absent answer at instant now.
// Each answer carries its instant, so a later absent answer is a new row: an
// identical reason would be dropped as a repeat and the stream would never
// settle again (hk 6992).
func reviewerRemovedAbsentReason(now time.Time) string {
	return reviewerRemovedAbsent + " (" + now.UTC().Format(time.RFC3339) + ")"
}

// reviewerAbsentSettled reports whether a removed path that re-inspected with no
// tree is not due for another inspect yet.
func reviewerAbsentSettled(v reapReceipt, now time.Time) bool {
	return v.Result == "skipped" && strings.HasPrefix(v.Reason, reviewerRemovedAbsent) && now.Sub(v.Time) < reviewerRemovedAbsentAfter
}

// reviewerRemovedDone reports whether a removed path's newest row is its settled
// end: its re-inspects are spent, and no later pass inspects it (hk 7019).
func reviewerRemovedDone(v reapReceipt) bool {
	return v.Result == "skipped" && (strings.HasPrefix(v.Reason, reviewerRemovedSettled) || strings.HasPrefix(v.Reason, reviewerRemovedUnreadable))
}

// reviewerLabelOf names the label a reviewer receipt is about. A
// reviewer-cleanup row carries it since the sweep stopped depending on a pane;
// an older row names the checkout or remote worktree whose directory base is
// the label — with the node's -checkout suffix for a spec-placed reviewer.
func reviewerLabelOf(v reapReceipt) string {
	if v.Label != "" {
		return v.Label
	}
	if v.Action == "reviewer-cleanup" {
		base := strings.TrimSuffix(filepath.Base(filepath.Clean(v.Worktree)), reviewerCheckoutSuffix)
		if base == "." || base == "/" || base == "" {
			return ""
		}
		return base
	}
	return ""
}

type reviewerSweep struct {
	s          *Service
	r          config.Repo
	hosts      []*reapHost
	acting     bool
	now        time.Time
	settle     time.Duration // review.timeout + 1m: a younger label's pass may still run
	stuckAfter time.Duration // review.panewire.stuck_after: a claimed/spawned job this old with no result is treated as ended once its pane is gone
	jobs       reapJobs
	note       func(reapReceipt) error
	errs       []error
	// streams is the newest reviewer-reap row per label and stream, as the
	// receipts stood when the pass started.
	streams map[string]map[string]reapReceipt
	local   *reapHost
	// remote is the newest remote worktree path a receipt recorded per label
	// and host, the fallback when the pane is gone and the job names no cwd.
	remote map[string]map[string]string
	// abandoned names labels an earlier pass closed abandoned. Their job record
	// still reads spawned until panewire's sweep ends the job (then lost), so
	// this receipt, not the record, stops a second abandon.
	abandoned map[string]bool
	// stuck names labels already marked stuck-reviewer: a reviewer job past
	// the stuck bound whose pane is still present. The mark is written once;
	// the label keeps being revisited for the pane or the fallback.
	stuck map[string]bool
	// pulls memoises the PR reads of one pass; a failed read is not kept.
	pulls map[int]github.Pull
	// audits names labels the repo's reviewer audit rows named, with the host
	// and pane each row recorded when it recorded them.
	audits map[string]reviewerAudit
	// auditOnly marks labels whose only source is those audit rows: no reap
	// receipt and no live pane. A label that is not visited this pass must be
	// read again, so the audit offset is not saved.
	auditOnly map[string]bool
	// pendingAudit reports that an audit-only label was left unvisited: the
	// scan offset stays put so the next pass sees it again.
	pendingAudit bool
	// drain is the guarded removals one host still takes this pass, and host
	// the names in host_order.
	drain        map[string]int
	legacyProbes map[string]int
	// removedProbes is the re-inspects of removed paths each host took this
	// pass, its own allowance apart from legacyProbes (hk 6992).
	removedProbes map[string]int
	// stepped names the label and stream keys removeRemote already handled this
	// pass, so the due re-inspects of other streams skip them (hk 7019).
	stepped map[string]bool
	// hostlessProbes is the probes of host-less checkout paths each host took
	// this pass.
	hostlessProbes map[string]int
	// ambiguousProbes is the probes a pending ambiguous host-less label took on
	// each host this pass. It is its own allowance, so revisits of ambiguous
	// labels never spend the one new labels are probed with.
	ambiguousProbes map[string]int
	hostRank        map[string]int
	// paneHost maps a PR and pane id to the host a receipt recorded for it,
	// the fallback when a leaked label's audit row names no host. A key two
	// hosts claim is not used: the pane id alone would be a guess.
	paneHost map[paneKey]string
	// paneConflict marks a PR and pane a receipt recorded on two hosts.
	paneConflict map[paneKey]bool
	// labelHost is the newest host a receipt recorded for a label.
	labelHost map[string]string
	// owedYield names the owed configured host a label's pin yielded to this
	// pass; the journal merge keeps it over the audit row's host (hk 7018).
	owedYield map[string]string
	// rowed names labels this pass wrote a durable row for.
	rowed map[string]bool
	// writeFailed reports that a row could not be written, so the journal
	// checkpoint must not pass the labels whose rows were lost.
	writeFailed bool
	// scopeForbidden counts the closes this pass the hub refused as
	// scope_forbidden, and scopeForbiddenSample names one of them. Three or
	// more mean the hub credential may have lost its close grant (hk 6010).
	scopeForbidden       int
	scopeForbiddenSample string
	// resumable marks a durable full sweep: only it resumes the visit order
	// from, and records where its budget stopped (reviewer_cursor.go).
	resumable bool
	// unreadable marks a corrupt sweep cursor the sweep can safely reset.
	unreadable       bool
	cursorReadFailed bool
	// probeHeld is the first label this pass left waiting on the legacy probe
	// allowance. The next full sweep starts there, so the labels the allowance
	// keeps waiting take turns (reviewer_cursor.go).
	probeHeld *reviewerCursor
}

// reviewerCandidate is one label to visit, the host it is known to run on and,
// when a pane drove it, the host and pane it was seen on.
type reviewerCandidate struct {
	label reviewerLabel
	host  string
	seen  *reapHost
	pane  *reap.Pane
}

// reapReviewers runs the sweep on every scanned host. prNum > 0 limits it to
// that PR's labels. durable reports that this pass writes its rows: only then
// is the audit scan's offset saved, so a dry run reads the same rows again.
// note writes one reviewer-reap row and its audit record.
func (s *Service) reapReviewers(ctx context.Context, r config.Repo, prNum int, receipts []reapReceipt, snapshot time.Time, hosts []*reapHost, acting, durable bool, note func(reapReceipt) error) []error {
	timeout := s.Config.Review.Timeout
	if timeout == "" {
		timeout = "10m" // config's default when the key is unset
	}
	d, e := config.Duration(timeout)
	if e != nil {
		return []error{fmt.Errorf("reviewer reap: review.timeout: %w", e)}
	}
	stuckAfter, e := reviewerStuckAfter(s.Config)
	if e != nil {
		return []error{fmt.Errorf("reviewer reap: review.panewire.stuck_after: %w", e)}
	}
	w := &reviewerSweep{s: s, r: r, hosts: hosts, acting: acting, now: s.now(), settle: d + time.Minute, stuckAfter: stuckAfter, note: note, streams: map[string]map[string]reapReceipt{}, remote: map[string]map[string]string{}, abandoned: map[string]bool{}, stuck: map[string]bool{}, pulls: map[int]github.Pull{}, audits: map[string]reviewerAudit{}, auditOnly: map[string]bool{}, rowed: map[string]bool{}, resumable: prNum == 0 && durable}
	if jobs, ok := s.Sink.(reapJobs); ok {
		w.jobs = reapTimedJobs{base: jobs, telemetry: telemetryFrom(ctx)}
	}
	for _, hs := range hosts {
		if hs.host.Local() && w.local == nil {
			w.local = hs
		}
	}
	w.initDrain()
	// A credential-wide close failure: several scope_forbidden refusals in one
	// pass mean the hub credential may have lost its close grant. One ERROR
	// line per pass names the count and a sample label (hk 6010). It is logged
	// on every exit once the sweep has started, an early return included (hk 6014).
	defer func() {
		if w.scopeForbidden >= 3 && s.Log != nil {
			s.Log.Error("reap: the hub credential may have lost its close grant: scope_forbidden closes refused", "repo", r.Name, "count", w.scopeForbidden, "sample", w.scopeForbiddenSample)
		}
	}()

	lastCleanup := w.collect(receipts)
	// The audit journal names labels whose rows predate the label field or
	// whose pass wrote no receipt the sweep can read. A single-PR sweep covers
	// only its own rows, so it does not consume the journal.
	var auditOffset int64
	auditRead := false
	scanAudit := prNum == 0
	if scanAudit {
		labels, off, err := s.reviewerAuditLabels(r.Name)
		if err != nil {
			w.errs = append(w.errs, fmt.Errorf("reviewer reap: audit journal: %w", err))
		} else {
			w.audits, auditOffset, auditRead = labels, off, true
		}
	}

	cands := w.candidates(lastCleanup, prNum)
	// A full sweep resumes after the candidate its last budget stopped at, so
	// a label behind a run of open ones is reached on a later pass.
	var from reviewerCursor
	if w.resumable {
		c, e := s.reviewerSweepCursor(r.Name)
		if e != nil {
			w.errs = append(w.errs, fmt.Errorf("reviewer reap: sweep cursor: %w", e))
			w.unreadable = cursorDecodeError(e)
			w.cursorReadFailed = !w.unreadable
		} else {
			from = c
		}
		cands = w.resume(cands, from)
	}
	visitCtx, cancelVisit := ctx, func() {}
	for _, c := range cands {
		if prNum == 0 && w.legacyFallback(c.label.name, c.host) {
			// Keep time for later reap stages while old or still-pending legacy
			// work is in the candidate set. The cursor resumes remaining labels.
			visitCtx, cancelVisit = reapStageShare(ctx, 2, 3)
			break
		}
	}
	defer cancelVisit()
	auditVisits := 0
	for i, c := range cands {
		if e := reapBudgetCheck(visitCtx, "reviewer labels and checkout cleanup"); e != nil {
			w.stopAt(cands[i])
			return append(w.errs, e)
		}
		if e := visitCtx.Err(); e != nil {
			w.stopAt(cands[i])
			return append(w.errs, e)
		}
		if w.auditOnly[c.label.name] {
			// A host whose scan failed can answer nothing this pass: its
			// labels must not spend the visit budget the healthy hosts need.
			if w.hostScanFailed(c.host) {
				w.pendingAudit = true
				continue
			}
			// Only a durable row spends a visit, so a label that is waiting
			// (settle, a spent drain cap) cannot starve the rest.
			if auditVisits >= reviewerAuditVisitMax {
				w.pendingAudit = true
				continue
			}
		}
		w.visit(visitCtx, c)
		// An audit-only label with no row of its own is read again next pass:
		// nothing else would name it.
		if w.auditOnly[c.label.name] {
			if !w.rowed[c.label.name] {
				w.pendingAudit = true
			} else {
				auditVisits++
			}
		}
	}
	w.finished(from)
	if acting {
		if e := s.reviewerDailySummary(r.Name, receipts, hosts, snapshot); e != nil {
			w.errs = append(w.errs, e)
		}
	}
	// Only a pass that wrote its rows, and that visited every audit-only
	// label it found, moves the journal offset: anything else is read again.
	if durable && auditRead && !w.pendingAudit && !w.writeFailed {
		if e := s.saveReviewerAuditOffset(r.Name, auditOffset); e != nil {
			w.errs = append(w.errs, e)
		}
	}
	return w.errs
}

// collect folds the repo's receipts into the sweep's state and returns the
// newest reviewer-cleanup row per label: the source a pass end leaves even when
// no pane outlives it.
func (w *reviewerSweep) collect(receipts []reapReceipt) map[string]reapReceipt {
	lastCleanup := map[string]reapReceipt{}
	for _, rec := range receipts {
		switch rec.Action {
		case "reviewer-reap":
			// An abandoned row, or a closed row for a job panewire already closed,
			// means the job close is not owed again: the restart keeps it so.
			if rec.Result == "abandoned" || (rec.Result == "closed" && strings.HasPrefix(rec.Reason, reviewerAlreadyClosed)) {
				w.abandoned[rec.Label] = true
			}
			if rec.Result == "stuck-reviewer" {
				w.stuck[rec.Label] = true
			}
			if w.streams[rec.Label] == nil {
				w.streams[rec.Label] = map[string]reapReceipt{}
			}
			// A stuck marker written after a close outcome does not replace it:
			// the outcome carries the close backoff, which the marker would hide.
			if prev := w.streams[rec.Label][reviewerStream(rec)]; rec.Result != "stuck-reviewer" || !closeOutcome(prev) {
				w.streams[rec.Label][reviewerStream(rec)] = rec
			}
			if rec.Worktree != "" && rec.Worktree != rec.Label {
				w.remember(rec.Label, rec.Host, rec.Cwd)
			}
			w.rememberHost(rec.Label, rec.Host)
			w.rememberPane(rec.PR, rec.Pane, rec.Host)
		case "reviewer-cleanup":
			// An orphan-sweep row (no PR) names a checkout no job record owns: the
			// orphan sweep's guards decide it, so it is no reviewer candidate here.
			if rec.PR == 0 {
				continue
			}
			// The pane-to-host record outlives the label: an older receipt
			// names the pane and host of a row whose label the journal keeps.
			w.rememberPane(rec.PR, rec.Pane, rec.Host)
			label := reviewerLabelOf(rec)
			if label == "" {
				continue
			}
			lastCleanup[label] = rec
			// Cwd holds the remote pane's cwd or the remote worktree. A row
			// written since the label field exists can name the node's
			// worktree in Worktree while its pane is still present (Cwd
			// empty); that path is remembered too. An older row's Worktree is
			// this machine's checkout, which is no remote path, and so is
			// <review.panewire.checkouts>/<label>.
			path := rec.Cwd
			if path == "" && rec.Label != "" && !w.isLocalCheckout(rec.Worktree, label) {
				path = rec.Worktree
			}
			w.remember(label, rec.Host, path)
			w.rememberHost(label, rec.Host)
		}
	}
	// A job host the configuration does not hold keeps the label's host while
	// its row is open. A discovery row for another host is newer, but it must
	// not replace that host, or its worktree is never targeted once it is
	// configured again (hk 7000).
	// The unconfigured host stays the label's host only while no other stream
	// owes work on a configured host: that stream's checkout must not wait for
	// a host that may never return (hk 7011). The unconfigured host's own row
	// stays open, so its checkout is still owed once the host is configured.
	for label, streams := range w.streams {
		if host := unconfiguredJobHost(streams); host != "" {
			name := w.hostName(host)
			w.labelHost[label] = name
			// The pin holds while its host is unconfigured, or configured and
			// still owing the checkout (hk 7000). A failed pinned host, or one
			// that already recorded the checkout gone, releases the label to an
			// owed host (hk 7018).
			hs := w.scannedHost(name)
			released := hs == nil || hs.failed || !pinOwes(streams, name, w)
			// A released pin's own rows owe nothing here, so the owed pick
			// falls through to the other hosts (hk 7018).
			if owed := w.owedConfiguredHost(streams, name); owed != "" && released {
				w.labelHost[label] = owed
				if w.owedYield == nil {
					w.owedYield = map[string]string{}
				}
				w.owedYield[label] = owed
			}
		}
	}
	return lastCleanup
}

// unconfiguredJobHost names the host of a label's open job-host-unconfigured
// row, the newest such row: the job host no configured host answered for. ""
// when no stream of the label holds one.
func unconfiguredJobHost(streams map[string]reapReceipt) string {
	host := ""
	var at time.Time
	for _, v := range streams {
		if v.Result == "kept" && v.Reason == "job-host-unconfigured" && v.Host != "" && (host == "" || v.Time.After(at)) {
			host, at = v.Host, v.Time
		}
	}
	return host
}

// pinOwes reports whether the pinned host still owes a checkout of the label:
// an open row on its own checkout path, not the pin row and not terminal. A
// pin whose host owes nothing releases the label once that host is configured
// (hk 7018).
func pinOwes(streams map[string]reapReceipt, name string, w *reviewerSweep) bool {
	for _, v := range streams {
		if w.hostName(v.Host) != name || v.Worktree == "" || v.Worktree == v.Label || reviewerTerminal(v) || reviewerCheckoutRemoved(v) {
			continue
		}
		if v.Result == "kept" && v.Reason == "job-host-unconfigured" {
			continue
		}
		return true
	}
	return false
}

// owedConfiguredHost names the configured host of a label's newest open
// worktree row that can progress this pass: a checkout the sweep still owes a
// removal on that host. A kept identity-changed row or a refusal inside its
// backoff cannot progress, so an older owed row on another host is chosen
// instead (hk 7024). Only a remote host that scanned readable this pass
// qualifies; a failed host or the local host owes nothing the remote visit
// could reach (hk 7018). "" when no stream of the label holds one on such a
// host. When no row can progress, the newest owed row is chosen as before.
func (w *reviewerSweep) owedConfiguredHost(streams map[string]reapReceipt, skip string) string {
	if host := w.newestOwedHost(streams, skip, true); host != "" {
		return host
	}
	return w.newestOwedHost(streams, skip, false)
}

// newestOwedHost is the configured host of the newest owed row; with progress
// set, rows that cannot progress this pass are passed over (hk 7024).
func (w *reviewerSweep) newestOwedHost(streams map[string]reapReceipt, skip string, progress bool) string {
	host := ""
	var at time.Time
	for _, v := range streams {
		name := w.hostName(v.Host)
		hs := w.scannedHost(name)
		if name == skip || v.Worktree == "" || reviewerTerminal(v) || reviewerCheckoutRemoved(v) || hs == nil || hs.failed || hs.host.Local() {
			continue
		}
		if progress && cannotProgress(v, w.now) {
			continue
		}
		if host == "" || v.Time.After(at) || (v.Time.Equal(at) && name < host) {
			host, at = name, v.Time
		}
	}
	return host
}

// cannotProgress reports whether a row's stream has nothing this pass can move
// forward: a kept identity-changed row, or a refusal or hold still inside its
// backoff (hk 7024).
func cannotProgress(v reapReceipt, now time.Time) bool {
	return (v.Result == "kept" && strings.HasSuffix(v.Reason, "identity changed")) || reviewerWaiting(v, now)
}

// initDrain bounds the pass's guarded removals per host and fixes the order
// the labels are visited in: reap.reviewer_drain.host_order first, then the
// configured hosts in config order.
func (w *reviewerSweep) initDrain() {
	w.drain = map[string]int{}
	w.hostRank = map[string]int{}
	w.paneHost = map[paneKey]string{}
	w.paneConflict = map[paneKey]bool{}
	w.labelHost = map[string]string{}
	per := w.s.Config.Reap.ReviewerDrain.PerHost
	if per == 0 {
		per = config.DefaultReviewerDrainPerHost
	}
	rank := 0
	for _, name := range w.s.Config.Reap.ReviewerDrain.HostOrder {
		if _, ok := w.hostRank[name]; !ok {
			w.hostRank[name] = rank
			rank++
		}
	}
	for _, hs := range w.hosts {
		if _, ok := w.hostRank[hs.host.Name]; !ok {
			w.hostRank[hs.host.Name] = rank
			rank++
		}
		w.drain[hs.host.Name] = per
	}
}

// paneKey identifies a pane a reviewer pass ran in; a PR and pane pair is
// what a receipt and an audit row can both name.
type paneKey struct {
	pr   int
	pane string
}

// rememberHost records the host a reviewer receipt named for a label, so an
// audit row without a host still resolves one.
func (w *reviewerSweep) rememberHost(label, host string) {
	if label == "" || host == "" {
		return
	}
	w.labelHost[label] = w.hostName(host)
}

// rememberPane records the host a receipt recorded for a PR's pane. Two hosts
// claiming one pane leave the key unresolved rather than guessed.
func (w *reviewerSweep) rememberPane(pr int, pane, host string) {
	if pane == "" || host == "" {
		return
	}
	k := paneKey{pr: pr, pane: pane}
	name := w.hostName(host)
	if prev, ok := w.paneHost[k]; ok && prev != name {
		w.paneConflict[k] = true
		return
	}
	w.paneHost[k] = name
}

// hostName resolves a recorded host name or machine id to the configured host
// name; a name no configured host answers to is kept as it is.
func (w *reviewerSweep) hostName(name string) string {
	for _, hs := range w.hosts {
		if hs.host.Name == name || hs.host.MachineID() == name {
			return hs.host.Name
		}
	}
	return name
}

// rank orders hosts for the visit: the configured drain order, then the rest.
func (w *reviewerSweep) rank(host string) int {
	if r, ok := w.hostRank[host]; ok {
		return r
	}
	return len(w.hostRank)
}

// drained reports whether host has no guarded removal left this pass.
func (w *reviewerSweep) drained(host string) bool {
	n, ok := w.drain[host]
	return ok && n <= 0
}

// takeDrain spends one of host's guarded removals for this pass.
func (w *reviewerSweep) takeDrain(host string) bool {
	n, ok := w.drain[host]
	if !ok || n <= 0 {
		return false
	}
	w.drain[host] = n - 1
	return true
}

// takeLegacyProbe spends one host's bounded legacy-path probe for this pass.
func (w *reviewerSweep) takeLegacyProbe(host string) bool {
	if w.legacyProbes == nil {
		w.legacyProbes = map[string]int{}
	}
	if w.legacyProbes[host] >= reviewerLegacyProbesPerHost {
		return false
	}
	w.legacyProbes[host]++
	return true
}

// takeRemovedProbe spends one host's re-inspect of a removed path for this pass.
func (w *reviewerSweep) takeRemovedProbe(host string) bool {
	if w.removedProbes == nil {
		w.removedProbes = map[string]int{}
	}
	if w.removedProbes[host] >= reviewerRemovedProbesPerHost {
		return false
	}
	w.removedProbes[host]++
	return true
}

// noteReprobe leaves the pending marker a removed stream's re-inspect needs when
// the allowance held it: the label stays a candidate for the next pass (hk
// 6992). A held re-inspect is not an attempt.
func (w *reviewerSweep) noteReprobe(rec reapReceipt, prior reapReceipt) {
	if prior.Result == "pending-cleanup" && prior.Reason == reviewerRemovedReprobe {
		return
	}
	w.noteRemovedHold(rec, prior, reviewerRemovedReprobe)
}

// noteRemovedHold writes the pending row that keeps a removed stream open without
// an attempt. It keeps the removed proof and the count. A pending hub refusal
// keeps its own reason, so its retry count and daily wait are not lost (hk 7019).
func (w *reviewerSweep) noteRemovedHold(rec reapReceipt, prior reapReceipt, reason string) {
	rec.Recreated, rec.Reinspects = true, prior.Reinspects
	if _, refused := refusalRetries(prior); refused {
		reason = prior.Reason
	}
	w.record(rec, "pending-cleanup", reason)
}

// noteInspectFailed records a failed re-inspect of a removed path. A repo-budget
// cut or an unreachable node says nothing about the path, so it holds the stream
// without counting. Any other error is an attempt: the stream keeps its pending
// marker until the attempts are spent, and the last one settles it with a
// terminal row naming the error (hk 6992, hk 7019).
func (w *reviewerSweep) noteInspectFailed(ctx context.Context, rec reapReceipt, prior reapReceipt, e error) remoteStep {
	switch {
	case reviewerBudgetCut(ctx, e):
		w.noteRemovedHold(rec, prior, reviewerBudgetHold)
		return remoteStop
	case isHostUnreachable(e):
		w.noteRemovedHold(rec, prior, reviewerRemovedReprobe)
		return remotePathUnknown
	}
	rec.Recreated, rec.Reinspects = true, prior.Reinspects+1
	if rec.Reinspects >= reviewerRemovedAttempts {
		w.record(rec, "skipped", fmt.Sprintf("%s%d times; last error: %s", reviewerRemovedUnreadable, rec.Reinspects, e))
		return remotePathUnknown
	}
	// A pending refusal keeps its reason and retry count; the count above is
	// what changes, so the rewritten row is not an identical repeat (hk 7028).
	reason := reviewerRemovedReprobe
	if _, refused := refusalRetries(prior); refused {
		reason = prior.Reason
	}
	w.record(rec, "pending-cleanup", reason)
	return remotePathUnknown
}

// noteAbsent records a removed path's absent re-inspect: the answer that stands
// for a day, or, once the path was re-inspected reviewerRemovedAttempts times
// since its removal, the terminal row that is never due again (hk 7019).
func (w *reviewerSweep) noteAbsent(rec reapReceipt, prior reapReceipt) {
	rec.Recreated, rec.Reinspects = true, prior.Reinspects+1
	if rec.Reinspects >= reviewerRemovedAttempts {
		w.record(rec, "skipped", fmt.Sprintf("%s%d re-inspects", reviewerRemovedSettled, rec.Reinspects))
		return
	}
	w.record(rec, "skipped", reviewerRemovedAbsentReason(w.now))
}

// removedDue reports whether one stream's removed path is due its re-inspect: an
// absent answer or a recreated removal a day old, on a host this pass scanned.
// Admission and the visit both use it, so the label is revisited for exactly the
// streams that are due (hk 7017, hk 7019).
func (w *reviewerSweep) removedDue(v reapReceipt) bool {
	if w.now.Sub(v.Time) < reviewerRemovedAbsentAfter || !w.scannedStream(v) {
		return false
	}
	if v.Result == "skipped" && strings.HasPrefix(v.Reason, reviewerRemovedAbsent) {
		return true
	}
	return v.Result == "removed" && strings.HasPrefix(v.Reason, reviewerRecreatedRemoved)
}

// scannedStream reports whether a stream's host was scanned this pass and read.
func (w *reviewerSweep) scannedStream(v reapReceipt) bool {
	hs := w.scannedHost(v.Host)
	return hs != nil && !hs.failed
}

// removedOpen reports whether a stream's newest row keeps a removed path open
// without being due: a held or failed re-inspect, or a row holding a tree a
// re-inspect found. Its next step is still owed, so removeRemote's own guards
// decide whether it runs this pass (hk 7017).
func removedOpen(v reapReceipt) bool {
	return v.Worktree != "" && !reviewerTerminal(v) && !reviewerRemovedDone(v) && reviewerRecreatedProof(v)
}

// removeDueRemoved re-inspects the label's other removed streams that are due.
// The visit steps the stream its job names; a label is admitted for any due
// stream, so the rest are stepped here (hk 7017).
func (w *reviewerSweep) removeDueRemoved(ctx context.Context, l reviewerLabel) remoteStep {
	keys := make([]string, 0, len(w.streams[l.name]))
	for key := range w.streams[l.name] {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	stopped := false
	for _, key := range keys {
		v := w.streams[l.name][key]
		if !(w.removedDue(v) || removedOpen(v) && w.scannedStream(v)) || w.stepped[l.name+"\x00"+key] {
			continue
		}
		hs := w.scannedHost(v.Host)
		if hs.host.Local() {
			continue
		}
		// A stream that stops keeps the checkout (L2), but does not hold the
		// others back; a spent repo budget ends the loop.
		if w.removeRemote(ctx, hs, l, v.Worktree) == remoteStop {
			stopped = true
		}
		if context.Cause(ctx) == ErrReapRepoBudget {
			return remoteStop
		}
	}
	if stopped {
		return remoteStop
	}
	return remoteDone
}

// noteProbeHeld records the first label the legacy probe allowance held this
// pass. Labels held later keep their own rows; only the first one moves the
// next full sweep's cursor.
func (w *reviewerSweep) noteProbeHeld(label, host string) {
	if w.probeHeld == nil {
		w.probeHeld = &reviewerCursor{Host: host, Label: label}
	}
}

// hostScanFailed reports whether a host named by a candidate could not be read
// this pass, so nothing about it can be proven.
func (w *reviewerSweep) hostScanFailed(name string) bool {
	hs := w.scannedHost(name)
	return hs != nil && hs.failed
}

// hostUnknownTerminal reports whether every stream of a label ended and one of
// them ended because no host was named for it.
func (w *reviewerSweep) hostUnknownTerminal(label string) bool {
	found := false
	for _, v := range w.streams[label] {
		if !reviewerTerminal(v) {
			return false
		}
		if v.Result == "kept" && strings.HasPrefix(v.Reason, reviewerHostUnknown) {
			found = true
		}
	}
	return found
}

// hostIsLocal reports whether a candidate host is this machine, whose
// checkouts are removed without the hub's guard and so without the cap.
func (w *reviewerSweep) hostIsLocal(name string) bool {
	for _, hs := range w.hosts {
		if hs.host.Name == name {
			return hs.host.Local()
		}
	}
	return false
}

// finishedLabel reports whether every receipt stream of a label ended, and no
// checkout is left on disk to confirm: the label needs no visit.
func (w *reviewerSweep) finishedLabel(label string, lastCleanup map[string]reapReceipt) bool {
	// A checkout still on disk keeps the label open until its own removal
	// is confirmed.
	streams := w.streams[label]
	waiting := false
	for _, v := range streams {
		switch {
		case reviewerTerminal(v):
		case reviewerWaiting(v, w.now):
			waiting = true
		default:
			return false
		}
	}
	// A close recorded on the pane stream alone has not reached the remote
	// worktree yet, so a restart between the two leaves it stranded: the label
	// stays eligible until one of its worktree streams records an outcome. Any
	// other pane-only row (an other-repository skip, for one) is terminal.
	if !hasWorktreeStream(streams) && streams["pane"].Result == "closed" && w.labelHost[label] != "" && !w.hostIsLocal(w.labelHost[label]) {
		return false
	}
	// A refused removal that still waits keeps the local checkout too
	// (L2): the label is not visited until the hub is due to be asked.
	if waiting {
		return true
	}
	if w.localCheckout(label) != "" {
		return false
	}
	if len(streams) > 0 {
		return true
	}
	v, ok := lastCleanup[label]
	return !ok || reviewerTerminal(v)
}

// candidates names every label this pass visits, in host order then label
// order: a pane named <label> on a host, a receipt stream or cleanup row, and
// a reviewer audit row. A label with a live pane is visited through that pane;
// a label whose streams all ended is not visited at all.
func (w *reviewerSweep) candidates(lastCleanup map[string]reapReceipt, prNum int) []reviewerCandidate {
	keep := func(name string) (reviewerLabel, bool) {
		l, ok := parseReviewerLabel(name)
		return l, ok && (prNum == 0 || l.pr == prNum)
	}
	var cands []reviewerCandidate
	paned := map[string]bool{}
	for _, hs := range w.hosts {
		if hs.failed {
			continue
		}
		// The agent list names panes; the full pane list serves the in-use
		// check that keeps a checkout its pane still uses.
		for i := range hs.panes {
			pane := hs.panes[i]
			l, ok := keep(pane.Name)
			if !ok || pane.ID == "" {
				continue
			}
			// A label names a PR number, not a repo: every repo's sweep sees
			// every reviewer pane on the host. Only a pane standing in a
			// worktree of this repo is this sweep's; an unknown worktree is
			// not, so another repo's reviewer is never receipted here.
			if tree := hs.trees[pane.Cwd]; tree == nil || !strings.EqualFold(tree.Repo, w.r.Name) {
				continue
			}
			paned[l.name] = true
			cands = append(cands, reviewerCandidate{label: l, host: hs.host.Name, seen: hs, pane: &pane})
		}
	}
	labels := map[string]bool{}
	labelCandidate := map[string]bool{}
	for label := range w.streams {
		labels[label] = true
	}
	for label := range lastCleanup {
		labels[label] = true
	}
	// A bare-unknown label is queued after the journal merge below, once that
	// merge has named its host for this pass if a journal row did (hk 6999).
	var bare []string
	for label := range labels {
		if paned[label] {
			continue
		}
		if w.bareUnknown(label) {
			bare = append(bare, label)
			continue
		}
		// A label whose absent answer is due is visited again (hk 6992).
		if w.absentDue(label) {
			if l, ok := keep(label); ok {
				cands = append(cands, reviewerCandidate{label: l, host: w.labelHost[label]})
				labelCandidate[label] = true
			}
			continue
		}
		if w.finishedLabel(label, lastCleanup) && !w.oldPathRetry(label, w.labelHost[label]) {
			continue
		}
		if l, ok := keep(label); ok {
			cands = append(cands, reviewerCandidate{label: l, host: w.labelHost[label]})
			labelCandidate[label] = true
		}
	}
	// The journal names labels whose receipts predate the label field, and a
	// later row can name the host an older row did not: merge what any row
	// recorded before the receipts order and open the candidates below.
	for name, a := range w.audits {
		l, ok := keep(name)
		if !ok {
			continue
		}
		host := w.hostName(a.host)
		if host == "" && a.pane != "" {
			k := paneKey{pr: l.pr, pane: a.pane}
			if !w.paneConflict[k] {
				host = w.paneHost[k]
			}
		}
		if host == "" {
			host = w.labelHost[name]
		}
		if y := w.owedYield[name]; y != "" {
			host = y
		}
		if host != "" {
			w.labelHost[name] = host
		}
		switch {
		case w.streams[name] == nil:
			if _, ok := lastCleanup[name]; ok {
				continue // the receipts own it
			}
			// The label is named by the journal and has no receipt yet: even
			// a live pane's candidate must not consume the window until a row
			// of its own exists, or a crash could take the pane away unseen.
			w.auditOnly[name] = true
			if !paned[name] {
				cands = append(cands, reviewerCandidate{label: l, host: host})
			}
		case host != "" && !paned[name] && !labelCandidate[name] && (w.hostUnknownTerminal(name) || w.oldPathRetry(name, host)):
			// The label once ended because no host was named; a later journal
			// row named one, so it is a candidate again.
			cands = append(cands, reviewerCandidate{label: l, host: host})
			labelCandidate[name] = true
		}
	}
	for _, label := range bare {
		if l, ok := keep(label); ok && !labelCandidate[label] {
			cands = append(cands, reviewerCandidate{label: l, host: w.labelHost[label]})
			labelCandidate[label] = true
		}
	}
	sort.SliceStable(cands, func(i, j int) bool {
		if ri, rj := w.rank(cands[i].host), w.rank(cands[j].host); ri != rj {
			return ri < rj
		}
		return cands[i].label.name < cands[j].label.name
	})
	return cands
}

// absentDue reports whether a label's removed path needs its 24h re-inspect: an
// absent answer a day old, or a recreated checkout removed again a day ago, which
// shadows the absent row and must not end the re-inspect (hk 6992). Its streams
// have all ended, so it is visited again only for this.
func (w *reviewerSweep) absentDue(label string) bool {
	for _, v := range w.streams[label] {
		if w.removedDue(v) {
			return true
		}
	}
	return false
}

// oldPathRetry reopens a label whose last attempt found the spec-format path
// missing. Older placements used <work root>/<label>, so that terminal row
// must not hide the legacy path from a later sweep.
func (w *reviewerSweep) oldPathRetry(label, host string) bool {
	if host == "" {
		return false
	}
	host = w.hostName(host)
	missingSuffixedPath := false
	legacyPathVisited := false
	for _, row := range w.streams[label] {
		if w.hostName(row.Host) != host {
			continue
		}
		if row.Result == "skipped" && row.Reason == reviewerAlreadyGone &&
			filepath.Base(filepath.Clean(row.Worktree)) == label+reviewerCheckoutSuffix {
			missingSuffixedPath = true
		}
		if row.Action == "reviewer-reap" && filepath.Base(filepath.Clean(row.Worktree)) == label {
			legacyPathVisited = true
		}
	}
	return missingSuffixedPath && !legacyPathVisited
}

// legacyFallback reports whether the sweep will refresh and inspect the
// pre-suffix path of a label: a fresh retry or a pending one. Both spend the
// host's legacy probe allowance.
func (w *reviewerSweep) legacyFallback(label, host string) bool {
	return w.oldPathRetry(label, host) || w.legacyPathPendingRetry(label, host)
}

// legacyPathPendingRetry reports a reopened already-gone label whose legacy
// probe has started but left nonterminal work. Keep its reviewer share on
// later passes even though the legacy-path receipt suppresses oldPathRetry.
func (w *reviewerSweep) legacyPathPendingRetry(label, host string) bool {
	if host == "" {
		return false
	}
	host = w.hostName(host)
	missingSuffixedPath, pendingLegacyPath := false, false
	for _, row := range w.streams[label] {
		if w.hostName(row.Host) != host {
			continue
		}
		base := filepath.Base(filepath.Clean(row.Worktree))
		if row.Result == "skipped" && row.Reason == reviewerAlreadyGone && base == label+reviewerCheckoutSuffix {
			missingSuffixedPath = true
		}
		if row.Action == "reviewer-reap" && base == label && !reviewerTerminal(row) {
			pendingLegacyPath = true
		}
	}
	return missingSuffixedPath && pendingLegacyPath
}

// reviewerStuckAfter is review.panewire.stuck_after: how old a claimed or
// spawned reviewer job with no result may get before it counts as stuck. Six
// hours when unset.
func reviewerStuckAfter(c config.Config) (time.Duration, error) {
	if v := c.Review.Panewire.StuckAfter; v != "" {
		return config.Duration(v)
	}
	return 6 * time.Hour, nil
}

// remember records a remote path a receipt named for a label on a host; only
// an absolute path whose base is the label — or the node's <label>-checkout —
// counts.
func (w *reviewerSweep) remember(label, host, path string) {
	if label == "" || host == "" || !filepath.IsAbs(path) || !reviewerCheckoutDir(filepath.Base(filepath.Clean(path)), label) {
		return
	}
	if w.remote[label] == nil {
		w.remote[label] = map[string]string{}
	}
	w.remote[label][host] = path
}

// isLocalCheckout reports whether path is the label's local reviewer checkout,
// the one thing a receipt's Worktree names that is not on a remote host.
func (w *reviewerSweep) isLocalCheckout(path, label string) bool {
	dir := config.Expand(w.s.Config.Review.Panewire.Checkouts)
	if path == "" || dir == "" {
		return false
	}
	return filepath.Clean(path) == filepath.Clean(filepath.Join(dir, label))
}

// localCheckout is the label's local reviewer checkout
// <review.panewire.checkouts>/<label>, or "" when it is not on disk.
func (w *reviewerSweep) localCheckout(label string) string {
	dir := config.Expand(w.s.Config.Review.Panewire.Checkouts)
	if dir == "" {
		return ""
	}
	path := filepath.Join(dir, label)
	if _, e := os.Lstat(path); e != nil {
		return ""
	}
	return path
}

// row starts a reviewer-reap receipt for a label.
func (w *reviewerSweep) row(l reviewerLabel) reapReceipt {
	return reapReceipt{Action: "reviewer-reap", Repo: w.r.Name, PR: l.pr, Label: l.name}
}

func (w *reviewerSweep) record(v reapReceipt, result, reason string) {
	v.Result, v.Reason = result, fleetevent.Redact(reason)
	if e := w.note(v); e != nil {
		w.errs = append(w.errs, e)
		w.writeFailed = true
		return
	}
	if v.Label != "" {
		w.rowed[v.Label] = true
	}
}

// visit applies the sweep to one label: the gates (I2–I4), the remote
// worktree (I6) and the local checkout (I7), in that order. The pane itself
// is never closed here: panewire's node closes an ended job's pane, and a
// pane still using a worktree keeps it through the pane-in-use guards below.
// Any step that does not finish stops the later ones.
func (w *reviewerSweep) visit(ctx context.Context, c reviewerCandidate) {
	l := c.label
	// I3: the pass that spawned the pane may still be waiting on it.
	if !l.started.Add(w.settle).Before(w.now) {
		return
	}
	// A host whose guarded removals for this pass are spent waits for the next
	// one: its labels keep their streams or their audit rows until then.
	if c.host != "" && !w.hostIsLocal(c.host) && w.drained(c.host) {
		if hs := w.scannedHost(c.host); hs != nil && w.oldPathRetry(l.name, c.host) {
			if path := reviewerLegacyWorktreePath(hs, l); path != "" {
				rec := w.row(l)
				rec.Host, rec.Cwd, rec.Worktree = hs.host.Name, path, path
				w.record(rec, "pending-cleanup", reviewerDrainHold)
			}
		}
		return
	}
	gate := w.row(l)
	gate.Host = c.host
	if c.seen != nil {
		gate.Host, gate.Pane, gate.Cwd = c.seen.host.Name, c.pane.ID, c.pane.Cwd
	}
	// I2: only a completed reviewer job (or the worker seat a refused reviewer
	// role retries as) is ever acted on.
	if w.jobs == nil {
		w.record(gate, "kept", "job records unavailable")
		return
	}
	job, e := w.jobs.Job(ctx, l.name)
	// A label no pane uses is revisited on its own: an ended job, or a label
	// older than reviewerCheckoutTTL, releases the checkout it holds.
	unused := c.seen == nil
	aged := unused && !l.started.Add(reviewerCheckoutTTL).After(w.now)
	switch {
	case errors.Is(e, integrations.ErrJobNotFound) && aged:
		// No record names the host any more: the receipts and audit rows still
		// name it, and a host's work root builds the node's path.
		w.removeUnrecorded(ctx, l, c)
		return
	case errors.Is(e, integrations.ErrJobNotFound):
		w.record(gate, "kept", "job-record-missing")
		return
	case reviewerBudgetCut(ctx, e):
		w.record(gate, "pending-cleanup", reviewerBudgetHold)
		return
	case e != nil:
		w.record(gate, "error", "job record: "+integrations.Detail(e))
		return
	}
	// A journal-only label (no pane in this repo's worktree) whose job record
	// names another repository is that repository's reviewer: nothing here is
	// owed for it, so it gets no close and no removal, only a terminal row.
	if c.seen == nil {
		if other := jobOtherRepo(job, w.r.Name); other != "" {
			w.record(gate, "skipped", reviewerOtherRepo+other)
			return
		}
	}
	// A reviewer job stuck in spawned is closed abandoned when its review can
	// no longer matter; its pane is left for panewire's node to close, and the
	// worktree cleanup below runs once no pane uses it.
	reaped := job.State == "completed"
	stuck := w.stuckJob(job, l)
	if job.State == "spawned" && job.Role == "reviewer" && c.pane != nil && !w.abandoned[l.name] {
		if !w.abandonSpawned(ctx, c, gate, job) {
			if stuck {
				w.noteStuck(gate, l, job)
			}
			return
		}
		reaped = true
	}
	// stuckEnded marks a stuck job whose pane is proven gone: it is treated
	// as ended below, and its record is closed abandoned once every keep-gate
	// has passed, just before the worktrees go.
	stuckEnded := false
	if stuck && !reaped {
		switch {
		case !unused:
			// The pane is still there: panewire's node owns its close and
			// the worktrees wait for it. The label is marked once so the
			// owner sees it.
			w.noteStuck(gate, l, job)
			return
		case !w.abandoned[l.name] && !w.stuckPaneGone(ctx, l, job):
			// No pane carries the label, but the job's own pane still
			// lists — or no host could prove it absent: same mark, same
			// wait.
			w.noteStuck(gate, l, job)
			return
		default:
			stuckEnded = true
		}
	}
	held := !reaped && !stuckEnded && !w.abandoned[l.name]
	// A lost reviewer job cannot be holding anyone's work either: its pane is
	// left for panewire's node to close. Only reviewer jobs get this; a lost
	// worker or implementer keeps its hold.
	if held && job.Role == "reviewer" && job.State == "lost" && c.pane != nil && paneFinished(c.pane.Status) {
		held = false
	}
	if held && unused && (job.State == "escalated" || job.State == "lost" || aged) {
		held = false
	}
	switch {
	case held:
		st := job.State
		if st == "" {
			st = "unknown"
		}
		w.record(gate, "kept", "job:"+st)
		return
	case !reviewerReapRole(job.Role):
		w.record(gate, "kept", "role:"+job.Role)
		return
	}
	// I4: the pane must be on the host the job names.
	var hs *reapHost
	if job.Host == "" && c.seen != nil {
		w.record(gate, "kept", "job record and pane disagree")
		return
	}
	if job.Host != "" {
		for _, h := range w.hosts {
			if h.host.Name == job.Host || h.host.MachineID() == job.Host {
				hs = h
				break
			}
		}
		switch {
		case c.seen != nil && c.seen != hs:
			w.record(gate, "kept", "job record and pane disagree")
			return
		case hs == nil:
			gate.Host = job.Host
			w.record(gate, "kept", "job-host-unconfigured")
			// The record's host is not configured, but the label's owed
			// checkout on a healthy configured host is still reached (hk 7018).
			w.removeOwedHost(ctx, l, c.host)
			return
		case hs.failed:
			// The host's scan already reported its error.
			return
		}
		gate.Host = hs.host.Name
	} else if c.host != "" {
		// The record names no host; the receipts, the audit row or the pane
		// does, and the visit goes on only with a scanned host.
		hs = w.scannedHost(c.host)
		if hs != nil {
			gate.Host = hs.host.Name
			if hs.failed {
				// The host's scan already reported its error.
				return
			}
		}
	}
	cwd := job.Cwd
	if cwd == "" && hs != nil {
		cwd = w.remote[l.name][hs.host.Name]
		if cwd == "" {
			cwd = w.remote[l.name][hs.host.MachineID()]
		}
	}
	if cwd == "" && c.pane != nil {
		// A pane still around names the worktree it uses; the pane-in-use
		// guards below keep it until panewire's node closes the pane.
		cwd = c.pane.Cwd
	}
	if stuckEnded && !w.abandoned[l.name] {
		switch {
		case aged && w.acting && w.notClosableBackoff(l.name) && w.closeRetryBlocked(l.name, reapPass(ctx)):
			// A close still backing off does not hold a label past the checkout
			// TTL: its terminal evidence is read once more, then cleanup goes on.
			w.settleBackedOff(ctx, gate, l, hs)
		case !w.abandonStuck(ctx, gate, job, l, hs):
			return
		}
	}
	// L1: an unknown remote path is recorded as pending-cleanup and does not
	// block the local checkout. L2: a refused or failed removal does. The due
	// removed streams of the label are stepped whatever the job's own stream did.
	stop := false
	if hs != nil && !hs.host.Local() && w.removeRemote(ctx, hs, l, cwd) == remoteStop {
		stop = true
	}
	if w.removeDueRemoved(ctx, l) == remoteStop {
		stop = true
	}
	if stop {
		return
	}
	w.removeLocal(ctx, l)
}

func reviewerReapRole(role string) bool {
	switch role {
	case "reviewer", "worker", "implementer", "tester", "counsel", "consult":
		return true
	default:
		return false
	}
}

// paneFinished reports whether a pane is idle or done: it is not running work
// and is not waiting at a prompt, so a person is not typing in it.
func paneFinished(status string) bool {
	return status == "idle" || status == "done"
}

// abandonSpawned closes a reviewer job that is still spawned when its pane is
// idle or done and its review is over: the PR merged or closed, or the head
// the label reviewed is no longer the PR head. It reports whether the sweep may
// go on to the pane. The close is panewire's job close, the path a lost
// reviewer's replacement takes; a PR still open at the reviewed head, an
// unreadable PR or a busy pane leaves the job spawned.
func (w *reviewerSweep) abandonSpawned(ctx context.Context, c reviewerCandidate, gate reapReceipt, job integrations.JobRecord) bool {
	hs := c.seen
	keep := func() bool {
		w.record(gate, "kept", "job:spawned")
		return false
	}
	if !paneFinished(c.pane.Status) {
		return keep()
	}
	l := c.label
	pr, ok := w.pulls[l.pr]
	if !ok {
		var e error
		if pr, e = w.s.GH.Pull(ctx, w.r.Name, l.pr); e != nil {
			return keep()
		}
		w.pulls[l.pr] = pr
	}
	var reason string
	switch {
	case pr.Merged || pr.MergedAt != nil:
		reason = fmt.Sprintf("PR #%d merged", l.pr)
	case pr.State != "open":
		reason = fmt.Sprintf("PR #%d closed", l.pr)
	case pr.Head.SHA != "" && !strings.HasPrefix(pr.Head.SHA, l.sha7):
		reason = fmt.Sprintf("PR #%d head moved past reviewed %s", l.pr, l.sha7)
	default:
		return keep()
	}
	if !w.acting {
		w.record(gate, "would-abandon", reason)
		return true
	}
	// The pane's status came from a host scan that an earlier repository of the
	// pass may have taken. Read the pane again before the close, so a pane that
	// started work since the scan keeps its job.
	if fresh, e := freshPaneFinished(ctx, c); e != nil {
		if reviewerBudgetCut(ctx, e) {
			w.record(gate, "pending-cleanup", reviewerBudgetHold)
			return false
		}
		w.record(gate, "error", "abandon job: pane read: "+e.Error())
		return false
	} else if !fresh {
		return keep()
	}
	if w.closeRetryBlocked(l.name, reapPass(ctx)) {
		return w.settleBackedOff(ctx, gate, l, hs)
	}
	if job.OwnerLane == "" {
		w.record(gate, "error", "abandon job: owner lane unavailable")
		return false
	}
	cmd := w.s.Config.Review.Panewire.Command
	argv := integrations.HubArgv(w.s.Config.Reap.Hub, "job", "close", l.name, "--lane", job.OwnerLane, "--outcome", "abandoned", "--reason", reason)
	if _, e := reapRunner(ctx, w.s.Runner).Run(ctx, cmd, argv, "", ""); e != nil {
		if alreadyClosedRefusal(e) {
			return w.alreadyClosed(gate, l)
		}
		if unknownJobRefusal(e) {
			return w.unknownJob(ctx, gate, l, hs)
		}
		if scopeForbiddenRefusal(e) {
			return w.settleScopeForbidden(ctx, gate, l, hs, job, e)
		}
		if reviewerBudgetCut(ctx, e) {
			w.record(gate, "pending-cleanup", reviewerBudgetHold)
			return false
		}
		// The retry key is the failure id, not the reason: the reason keeps
		// stderr, which can change per call. The row carries the id so a
		// restart restores the same backoff (closeRetryBlocked).
		key := abandonRetryKey(e)
		gate.RetryAfter = w.s.reapRetryFailed(w.r.Name, l.name, key, reapPass(ctx))
		gate.RetryKey = key
		w.record(gate, "error", "abandon job: "+fleetevent.Redact(integrations.Detail(e)))
		return false
	}
	w.s.reapRetrySucceeded(w.r.Name, l.name)
	w.abandoned[l.name] = true
	w.record(gate, "abandoned", reason)
	return true
}

// alreadyClosed settles a close panewire refused because the job already has a
// terminal record: the job has ended, so the label gets a closed row, its retry
// state clears and no later pass closes it again. The sweep goes on to cleanup
// as after a close.
func (w *reviewerSweep) alreadyClosed(gate reapReceipt, l reviewerLabel) bool {
	w.s.reapRetrySucceeded(w.r.Name, l.name)
	w.abandoned[l.name] = true
	w.record(gate, "closed", reviewerAlreadyClosed)
	return true
}

// unknownJob settles a close panewire refused as job_unknown: the hub does not
// know the job. A terminal event in the job's node dir means the job has ended:
// the label gets a closed row that names the event, as alreadyClosed does, and
// the sweep goes on to cleanup. Without one the close is backed off like a failed
// close, with no error row, and the label gets one kept row. Nothing is
// recorded as permanent: a later pass retries once the backoff passes, so the
// label settles when the node reports a terminal kind.
func (w *reviewerSweep) unknownJob(ctx context.Context, gate reapReceipt, l reviewerLabel, hs *reapHost) bool {
	return w.notClosable(ctx, gate, l, hs, "job_unknown", reviewerNotClosable)
}

// settleScopeForbidden settles a close the hub refused as scope_forbidden: the
// credential may not close jobs of that lane. A terminal event in the job's
// node dir means the job has ended and the label is closed, whatever lane
// owns it. Otherwise a job owned by the lane mergewake closes under (the
// configured review.panewire.owner) is an error, as before hk 6009, plus one
// notice a day; any other lane's job takes the benign kept path (hk 6010).
// Every refusal counts toward the pass's credential-wide failure.
func (w *reviewerSweep) settleScopeForbidden(ctx context.Context, gate reapReceipt, l reviewerLabel, hs *reapHost, job integrations.JobRecord, closeErr error) bool {
	w.scopeForbidden++
	if w.scopeForbiddenSample == "" {
		w.scopeForbiddenSample = l.name
	}
	if kind := w.terminalEvent(ctx, hs, l.name); kind != "" {
		w.s.reapRetrySucceeded(w.r.Name, l.name)
		w.abandoned[l.name] = true
		w.record(gate, "closed", "already closed (scope_forbidden, terminal event "+kind+")")
		return true
	}
	if w.ownsJob(job) {
		// The retry key is the failure id (abandonRetryKey), kept on the row.
		key := abandonRetryKey(closeErr)
		gate.RetryAfter = w.s.reapRetryFailed(w.r.Name, l.name, key, reapPass(ctx))
		gate.RetryKey = key
		w.record(gate, "error", "abandon job: "+fleetevent.Redact(integrations.Detail(closeErr)))
		w.noteScopeForbidden(ctx, l, job, closeErr)
		return false
	}
	gate.RetryAfter = w.s.reapRetryFailed(w.r.Name, l.name, reviewerOutOfScope, reapPass(ctx))
	w.record(gate, "kept", reviewerOutOfScope)
	return false
}

// ownsJob reports whether job belongs to the lane mergewake closes under (the
// configured review.panewire.owner). Only that lane's scope_forbidden refusal
// is mergewake's own failure; another lane's job is benign (hk 6010).
func (w *reviewerSweep) ownsJob(job integrations.JobRecord) bool {
	owner := w.s.Config.Review.Panewire.Owner
	return owner != "" && job.OwnerLane == owner
}

// reapScopeNoticeWithin bounds the delivery of a scope_forbidden notice, inside
// the reap context, so the serial repo sweep is not held past its deadline (hk 6014).
const reapScopeNoticeWithin = 10 * time.Second

// noteScopeForbidden counts one own-lane scope_forbidden refusal by its cause.
// The gate in notice_cause.go sends at most one notice a day. A counting
// failure is logged, not returned: it must not change the close.
func (w *reviewerSweep) noteScopeForbidden(ctx context.Context, l reviewerLabel, job integrations.JobRecord, closeErr error) {
	detail := fmt.Sprintf("close of %s refused: scope_forbidden (own lane %s)", l.name, job.OwnerLane)
	if d := fleetevent.Redact(integrations.Detail(closeErr)); d != "" {
		detail += ": " + d
	}
	ev := causeEvent{Cause: causeReapCloseScopeForbidden, PR: l.pr, Head: l.sha7, Pass: l.pass, Detail: detail, Within: reapScopeNoticeWithin}
	if err := w.s.noteCause(ctx, w.r, ev); err != nil && w.s.Log != nil {
		w.s.Log.Warn("reap close-scope-forbidden notice failed", "repo", w.r.Name, "label", l.name, "cause", ev.Cause, "error", err)
	}
}

// notClosable settles a close the hub refused for a reason no retry changes
// (job_unknown): a terminal event in the job's node dir means it has ended
// and the label is closed; otherwise one kept row with why, no error, and the
// close backs off like a failed one. A scope_forbidden refusal for another
// lane's job settles the same way through scopeForbidden.
func (w *reviewerSweep) notClosable(ctx context.Context, gate reapReceipt, l reviewerLabel, hs *reapHost, code, why string) bool {
	if kind := w.terminalEvent(ctx, hs, l.name); kind != "" {
		w.s.reapRetrySucceeded(w.r.Name, l.name)
		w.abandoned[l.name] = true
		w.record(gate, "closed", "already closed ("+code+", terminal event "+kind+")")
		return true
	}
	gate.RetryAfter = w.s.reapRetryFailed(w.r.Name, l.name, why, reapPass(ctx))
	w.record(gate, "kept", why)
	return false
}

// settleBackedOff runs while a job's close backs off after a refusal. The close
// itself is not repeated, but the job's terminal evidence is read again on every
// pass: a node or hub that now reports an end settles the label as closed, as
// notClosable does. It reports whether the label was settled.
func (w *reviewerSweep) settleBackedOff(ctx context.Context, gate reapReceipt, l reviewerLabel, hs *reapHost) bool {
	if !w.notClosableBackoff(l.name) {
		return false
	}
	kind := w.terminalEvent(ctx, hs, l.name)
	if kind == "" {
		return false
	}
	w.s.reapRetrySucceeded(w.r.Name, l.name)
	w.abandoned[l.name] = true
	w.record(gate, "closed", "already closed (terminal event "+kind+")")
	return true
}

// notClosableBackoff reports whether a label's close backs off after a
// job_unknown refusal: its kept row names that refusal. Other refusals keep
// their own retry and are never settled by the node's terminal evidence.
func (w *reviewerSweep) notClosableBackoff(label string) bool {
	for _, row := range w.streams[label] {
		if row.Result == "kept" && row.Reason == reviewerNotClosable {
			return true
		}
	}
	return false
}

// terminalEvent names the terminal event in a job's node dir, "" when none can
// be read. A host the daemon reaches directly is read in its job dir, which
// holds every terminal kind. A hub host's job dir belongs to its node, which the
// daemon cannot read: the node's job.result answers for it. Its terminal_event
// field, when the node sends one, is the authority, and "" there means none.
// A node that predates the field answers only completed, read as job.completed.
func (w *reviewerSweep) terminalEvent(ctx context.Context, hs *reapHost, label string) string {
	switch {
	case hs == nil:
		return ""
	case !hs.viaHub:
		// A local host with no jobs path (the documented default) keeps its
		// reviewer ledgers under the reviewer jobs root, as the close does.
		ex := hs.exec
		if ex.Host.Jobs == "" && ex.Host.Local() {
			ex.Host.Jobs = config.Expand(w.s.Config.Review.Panewire.Jobs)
		}
		kind, e := ex.TerminalEvent(ctx, label)
		if e != nil {
			return ""
		}
		return kind
	}
	hub, e := w.s.reapHub()
	if e != nil || hub == nil {
		return ""
	}
	var v struct {
		Completed     bool    `json:"completed"`
		TerminalEvent *string `json:"terminal_event"`
	}
	if e := hub.Command(ctx, hs.host.MachineID(), "job.result", map[string]string{"job": label}, &v); e != nil {
		return ""
	}
	if v.TerminalEvent != nil {
		if reap.IsTerminalJobEvent(*v.TerminalEvent) {
			return *v.TerminalEvent
		}
		return ""
	}
	if v.Completed {
		return "job.completed"
	}
	return ""
}

// jobOtherRepo is the repository a job record's worktree origin names when it
// is not repo, "" when the record names no repository or names repo itself.
func jobOtherRepo(job integrations.JobRecord, repo string) string {
	if job.Worktree == nil {
		return ""
	}
	origin := reap.RepoFromRemote(job.Worktree.Origin)
	if origin == "" || strings.EqualFold(origin, repo) {
		return ""
	}
	return origin
}

// closeRetryBlocked also honors the last durable close failure after a daemon
// restart. The in-memory schedule provides increasing delays; the receipt
// keeps a restart from immediately repeating the same failing CLI call. An
// abandon-job error row's own deadline governs (hk 6964); one without a
// deadline is expired (hk 6983). A kept not-closable row (reviewerNotClosable
// or reviewerOutOfScope) restores its backoff from the row (hk 6010).
func (w *reviewerSweep) closeRetryBlocked(label string, pass uint64) bool {
	if !w.s.reapRetryAllowed(w.r.Name, label, pass) {
		return true
	}
	for _, row := range w.streams[label] {
		if row.Result == "error" && strings.HasPrefix(row.Reason, "abandon job:") && !noCloseAttempt(row.Reason) {
			key := row.RetryKey
			if key == "" {
				// A row an older version wrote has no id: its reason is the key.
				key = strings.TrimPrefix(row.Reason, "abandon job: ")
			}
			if !row.RetryAfter.IsZero() {
				// The row's own deadline governs, as for a kept refusal, so a fresh
				// one-off reap retries once it has passed (hk 6964).
				return w.s.reapRetryResume(w.r.Name, label, key, row.RetryAfter)
			}
			// A row an older version wrote has no deadline: it is expired, so the
			// close is tried again rather than blocking every fresh reap (hk 6983).
			continue
		}
		if row.Result == "kept" && (row.Reason == reviewerNotClosable || row.Reason == reviewerOutOfScope) {
			if !row.RetryAfter.IsZero() {
				// The row's own deadline governs, so a standalone reap in a fresh
				// process retries once it has passed (hk 6014). Nothing is restored
				// in memory: the row is read again on every visit.
				return w.s.now().Before(row.RetryAfter)
			}
			return w.s.reapRetryRestore(w.r.Name, label, row.Reason, pass)
		}
	}
	return false
}

// reviewerStuckRole reports whether role is a reviewer seat or the worker seat
// a refused reviewer role is retried as. workerSeatArgs appends --role
// implementer, and a panewire that knows only the older spelling records that
// same seat as worker (panewireSpawnArgs, oldPanewireSpawnArgs). No other role
// writes a reviewer label, so no other role takes the stuck fallback.
func reviewerStuckRole(role string) bool {
	switch role {
	case "reviewer", "implementer", "worker":
		return true
	default:
		return false
	}
}

// stuckJob reports whether job is a reviewer job that never left claimed or
// spawned, carries no result, and is older than the stuck bound: panewire's
// node ends only jobs whose record finished, so such a job's pane and
// worktrees would otherwise wait forever.
func (w *reviewerSweep) stuckJob(job integrations.JobRecord, l reviewerLabel) bool {
	if job.State != "spawned" && job.State != "claimed" {
		return false
	}
	return len(job.Result) == 0 && reviewerStuckRole(job.Role) && !l.started.Add(w.stuckAfter).After(w.now)
}

// noteStuck marks a stuck reviewer once per label: its job is past the stuck
// bound with no result and its pane is still present, so the owner can see
// it. The pane is left for panewire's node and the worktrees keep waiting;
// the row is not terminal, so the label stays a candidate.
func (w *reviewerSweep) noteStuck(gate reapReceipt, l reviewerLabel, job integrations.JobRecord) {
	if w.stuck[l.name] {
		return
	}
	w.stuck[l.name] = true
	w.record(gate, "stuck-reviewer", fmt.Sprintf("job %s with no result for %s; pane left for panewire's node", job.State, w.now.Sub(l.started).Round(time.Minute)))
}

// paneListed reports whether id is in the host's agent or full pane list.
func paneListed(hs *reapHost, id string) bool {
	for _, list := range [][]reap.Pane{hs.panes, hs.all} {
		for _, p := range list {
			if p.ID == id {
				return true
			}
		}
	}
	return false
}

// labelListed reports whether any pane on the host carries the label. It is
// the absence proof for a job record that names no pane: the label, not an id,
// is then the only thing tying the sweep to a live reviewer.
func labelListed(hs *reapHost, name string) bool {
	for _, list := range [][]reap.Pane{hs.panes, hs.all} {
		for _, p := range list {
			if p.Name == name {
				return true
			}
		}
	}
	return false
}

// refreshPaneLists re-reads the host's full pane list and its agent list, so
// an absence is proven on a current scan rather than the discovery snapshot.
// Both are read because a label lives on the agent list; the full list answers
// a recorded pane id and may not name every pane.
func refreshPaneLists(ctx context.Context, hs *reapHost) error {
	if e := hs.refreshPanes(ctx); e != nil {
		return e
	}
	panes, e := hs.ops.Panes(ctx)
	if e != nil {
		return e
	}
	hs.panes = panes
	return nil
}

// freshPaneFinished re-reads the candidate's host and reports whether the same
// pane (id and cwd) is still idle or done on that read.
func freshPaneFinished(ctx context.Context, c reviewerCandidate) (bool, error) {
	if c.seen == nil || c.pane == nil {
		return false, nil
	}
	if e := refreshPaneLists(ctx, c.seen); e != nil {
		return false, e
	}
	for _, p := range c.seen.panes {
		if p.ID == c.pane.ID {
			return p.Cwd == c.pane.Cwd && paneFinished(p.Status), nil
		}
	}
	return false, nil
}

// stuckHosts names the hosts a stuck job could be on: the one it records, or
// every configured host plus this machine when it records none.
func (w *reviewerSweep) stuckHosts(ctx context.Context, job integrations.JobRecord) []*reapHost {
	if job.Host == "" && w.local == nil {
		// The job names no host: this machine's panes count too, so the local
		// fallback host must exist before an absence can be proven.
		w.localHost(ctx)
	}
	hosts := w.hosts
	if w.local != nil {
		found := false
		for _, hs := range hosts {
			if hs == w.local {
				found = true
				break
			}
		}
		if !found {
			hosts = append(append([]*reapHost{}, hosts...), w.local)
		}
	}
	var targets []*reapHost
	for _, hs := range hosts {
		if job.Host != "" && hs.host.Name != job.Host && hs.host.MachineID() != job.Host {
			continue
		}
		targets = append(targets, hs)
	}
	return targets
}

// stuckPaneGone reports whether the job's pane is absent from the pane lists
// of the host the job names — every scanned host when it names none. A job
// record that names no pane has its label scanned instead: a recorded id no
// longer names anything, so only a successful scan of every host the job could
// be on can prove that no pane carries the label. The discovery lists can be
// stale — a stuck job's pane may have spawned since the scan — so an absence is
// proven on a refreshed list, and a host that failed its scan, could not read
// its full list or could not be refreshed cannot prove it.
func (w *reviewerSweep) stuckPaneGone(ctx context.Context, l reviewerLabel, job integrations.JobRecord) bool {
	listed := func(hs *reapHost) bool {
		if job.PaneID != "" {
			return paneListed(hs, job.PaneID)
		}
		return labelListed(hs, l.name)
	}
	targets := w.stuckHosts(ctx, job)
	if len(targets) == 0 {
		return false
	}
	for _, hs := range targets {
		if hs.failed || hs.usageUnknown || listed(hs) {
			return false
		}
	}
	for _, hs := range targets {
		if e := refreshPaneLists(ctx, hs); e != nil || listed(hs) {
			return false
		}
	}
	return true
}

// abandonStuck closes a reviewer job that is still claimed or spawned, has no
// result and is past the stuck bound once its pane is proven gone: the job
// can never report, so the close is what lets panewire's sweep end the
// record and the archive finish. It reports whether the sweep may go on to
// the worktrees.
func (w *reviewerSweep) abandonStuck(ctx context.Context, gate reapReceipt, job integrations.JobRecord, l reviewerLabel, hs *reapHost) bool {
	reason := fmt.Sprintf("stuck reviewer job %s with no result for %s and no pane", job.State, w.now.Sub(l.started).Round(time.Minute))
	if !w.acting {
		w.record(gate, "would-abandon", reason)
		return true
	}
	if w.closeRetryBlocked(l.name, reapPass(ctx)) {
		return w.settleBackedOff(ctx, gate, l, hs)
	}
	if job.OwnerLane == "" {
		w.record(gate, "error", "abandon job: owner lane unavailable")
		return false
	}
	// The label is past the checkout TTL when its pane is gone: the stuck
	// sweep runs only for an unused label, so this is the aged release.
	aged := !l.started.Add(reviewerCheckoutTTL).After(w.now)
	cmd := w.s.Config.Review.Panewire.Command
	argv := integrations.HubArgv(w.s.Config.Reap.Hub, "job", "close", l.name, "--lane", job.OwnerLane, "--outcome", "abandoned", "--reason", reason)
	if _, e := reapRunner(ctx, w.s.Runner).Run(ctx, cmd, argv, "", ""); e != nil {
		if alreadyClosedRefusal(e) {
			return w.alreadyClosed(gate, l)
		}
		if unknownJobRefusal(e) {
			// An aged label's refusal keeps its kept row and backoff, and its
			// cleanup goes on: the checkout TTL releases it, not the backoff.
			if w.unknownJob(ctx, gate, l, hs) {
				return true
			}
			return aged
		}
		if scopeForbiddenRefusal(e) {
			return w.settleScopeForbidden(ctx, gate, l, hs, job, e)
		}
		if reviewerBudgetCut(ctx, e) {
			w.record(gate, "pending-cleanup", reviewerBudgetHold)
			return false
		}
		// The retry key is the failure id, not the reason: the reason keeps
		// stderr, which can change per call. The row carries the id so a
		// restart restores the same backoff (closeRetryBlocked).
		key := abandonRetryKey(e)
		gate.RetryAfter = w.s.reapRetryFailed(w.r.Name, l.name, key, reapPass(ctx))
		gate.RetryKey = key
		w.record(gate, "error", "abandon job: "+fleetevent.Redact(integrations.Detail(e)))
		return false
	}
	w.s.reapRetrySucceeded(w.r.Name, l.name)
	w.abandoned[l.name] = true
	w.record(gate, "abandoned", reason)
	return true
}

// reviewerWorktreePath is the worktree panewire's node prepares for a
// spec-placed reviewer: <work root>/<label>-checkout. The node names it
// checkoutWorktreeName (panewire internal/fleet/checkout_spec.go): the job id
// plus "-checkout" under the node's work root, unless the id is longer than
// 110 characters and gets hashed. A reviewer label is far shorter than that,
// so its directory name is exactly <label>-checkout. "" means this host's
// config names no work root, so no path can be built there.
func reviewerWorktreePath(hs *reapHost, l reviewerLabel) string {
	root := hs.host.WorkRoot
	if root == "" || !filepath.IsAbs(root) {
		return ""
	}
	name := l.name + reviewerCheckoutSuffix
	if len(l.name) > 110 {
		// Panewire hashes a long job id; no built label reaches this, and a
		// guess would be a wrong path.
		return ""
	}
	return filepath.Join(root, name)
}

// scannedHost is the scanned host a recorded name or machine id names, nil
// when no configured host answers to it.
func (w *reviewerSweep) scannedHost(name string) *reapHost {
	if name == "" {
		return nil
	}
	for _, hs := range w.hosts {
		if hs.host.Name == name || hs.host.MachineID() == name {
			return hs
		}
	}
	return nil
}

// remembered is the remote worktree path a receipt recorded for a label on a
// host, "" when none did.
func (w *reviewerSweep) remembered(l reviewerLabel, hs *reapHost) string {
	if p := w.remote[l.name][hs.host.Name]; p != "" {
		return p
	}
	return w.remote[l.name][hs.host.MachineID()]
}

// removeUnrecorded releases the worktrees of a label whose job record is gone
// and which no pane uses. The host comes from the receipts, the audit row or
// the pane; when none names one, the configured work roots are searched. A
// host-less discovery that an earlier pass left open is resumed even when a
// later receipt named a host for the label.
func (w *reviewerSweep) removeUnrecorded(ctx context.Context, l reviewerLabel, c reviewerCandidate) {
	hs := w.scannedHost(c.host)
	if c.host != "" && hs == nil {
		// A record names a host this pass could not scan, because it is not
		// configured right now: keep the label pending so a restored host
		// still gets its worktree.
		rec := w.row(l)
		rec.Host, rec.Worktree = c.host, l.name
		w.record(rec, "kept", "job-host-unconfigured")
		// An open host-less discovery still owes its probes to the configured
		// hosts, whichever host a receipt names (hk 6971).
		if only, open := w.hostlessPending(l); open {
			if !w.discoverUnrecorded(ctx, l, only) {
				return
			}
		}
		w.removeLocal(ctx, l)
		return
	}
	only, open := w.hostlessPending(l)
	if hs != nil {
		switch {
		case hs.failed && !open:
			// The host's scan already reported its error; nothing about it
			// can be inspected or proven, so the label waits for a pass that
			// reads the host.
			return
		case hs.failed:
			// Open discovery still owes probes to other hosts, which a failed
			// host does not block: its own removal waits for a pass that reads it.
		case !hs.host.Local() && w.removeRemote(ctx, hs, l, w.remembered(l, hs)) == remoteStop:
			return
		}
	}
	if w.removeDueRemoved(ctx, l) == remoteStop {
		return
	}
	if c.host == "" || open {
		if !w.discoverUnrecorded(ctx, l, only) {
			return
		}
	}
	w.removeLocal(ctx, l)
}

// removeOwedHost runs the guarded removal of a label's checkout on host, the
// configured host the candidate names, when that host is a remote one that
// scanned readable this pass. Any other host owes no remote removal here.
func (w *reviewerSweep) removeOwedHost(ctx context.Context, l reviewerLabel, host string) {
	hs := w.scannedHost(host)
	if hs == nil || hs.failed || hs.host.Local() {
		return
	}
	w.removeRemote(ctx, hs, l, w.remembered(l, hs))
}

// discoverUnrecorded searches the configured work roots for the checkout of a
// label no record names a host for. only, when set, limits the probes to the
// hosts a pass left uncertain. It reports false when the visit ends here.
func (w *reviewerSweep) discoverUnrecorded(ctx context.Context, l reviewerLabel, only map[string]bool) bool {
	prior := w.ambiguousCopies(l)
	found, uncertain, blocked, capped, copies, unreached := w.findUnrecordedCheckout(ctx, l, only)
	ambiguous := len(copies) > 1 || (len(prior) > 0 && (len(uncertain) > 0 || blocked))
	names := w.ambiguousNames(prior, copies, uncertain)
	switch {
	case ambiguous && len(names) > 0:
		// Two or more reachable hosts hold a checkout, or a label that was
		// ambiguous has a host that still cannot answer: which copy is the
		// spawn's is not known, so nothing is removed. The label stays pending
		// and names the hosts holding a copy and the named hosts still unanswered.
		switch {
		case len(unreached) > 0:
			w.recordSeveral(l, names, true)
		case blocked:
			// Only probe caps hold the label: a cap is not a failed host, so it
			// neither settles the label nor starts the bound.
			w.recordCapHeld(l, reviewerHostsSeveralPrefix+strings.Join(names, ", "))
		default:
			w.recordSeveral(l, names, false)
		}
	case ambiguous:
		// No copy is seen and no named host is left to report, so only the hosts
		// that could not answer remain: they are the owed hosts. A row never
		// names an empty list (hk 6998).
		if len(unreached) > 0 {
			w.recordUncertain(l, uncertain)
		} else {
			w.recordCapHeld(l, hostsPendingReason(uncertain))
		}
	case found != nil && !blocked:
		// Exactly one reachable host holds the checkout, and the only doubt is
		// hosts that failed or have no work root: the checkout is removed there.
		// The label stays pending for those hosts alone.
		// The owed hosts are written before the removal, so they survive a
		// removal that stops; the placeholder settles only when none are owed.
		if len(uncertain) > 0 {
			w.recordOpen(l, hostsPendingReason(uncertain), w.hostlessBound(l, true))
		} else {
			w.settleHostlessStream(l)
		}
		if w.removeRemote(ctx, found, l, "") == remoteStop {
			return false
		}
	case blocked:
		// A probe cap or an inspect error that is not a down host leaves the
		// label pending for every host; the next pass probes them all again.
		reason := "host checkout probe unavailable"
		if capped != "" {
			reason = fmt.Sprintf(reviewerHostProbeHold, capped)
		}
		w.recordCapHeld(l, reason)
	case len(uncertain) > 0:
		w.recordUncertain(l, uncertain)
	default:
		// Nothing holds the checkout and no host is left to ask: the label
		// ends with its terminal row. A dry run leaves it pending.
		if w.acting {
			w.recordHostless(l, "kept", reviewerHostlessNoCopy)
		} else {
			w.recordHostless(l, "pending-cleanup", "remote host unavailable")
		}
	}
	return true
}

// recordSeveral writes the row of a host-less label whose checkout two or more
// hosts hold, naming them. It stays pending; once its bound passes
// reviewerHostlessMaxAge it settles terminal with the same names. unanswered
// reports whether a named or other host could not be read this pass, which
// starts or continues the bound the failed-host case uses.
func (w *reviewerSweep) recordSeveral(l reviewerLabel, hosts []string, unanswered bool) {
	names := reviewerHostsSeveralPrefix + strings.Join(hosts, ", ")
	since := w.hostlessBound(l, unanswered)
	if since.Add(reviewerHostlessMaxAge).Before(w.now) {
		w.recordHostless(l, "kept", reviewerHostUnknown+"; "+names)
		return
	}
	if unanswered {
		w.recordOpen(l, names, since)
		return
	}
	w.recordHostless(l, "pending-cleanup", names)
}

// hostlessBound is when the reviewerHostlessMaxAge bound of a host-less label
// counts from. While hosts are unanswered it is the first pass that left them
// unanswered, which the pending row keeps as FailedSince: a single failed pass
// never settles a label, and a label whose hosts all answered keeps the spawn.
func (w *reviewerSweep) hostlessBound(l reviewerLabel, unanswered bool) time.Time {
	if !unanswered {
		return l.started
	}
	if since := w.carriedSince(l); !since.IsZero() {
		return since
	}
	return w.now
}

// carriedSince is the FailedSince of the label's open host-less row: the bound
// a failed pass already started, zero when none is running.
func (w *reviewerSweep) carriedSince(l reviewerLabel) time.Time {
	if v, ok := w.streams[l.name][reviewerStream(reapReceipt{Worktree: l.name})]; ok && !reviewerTerminal(v) {
		return v.FailedSince
	}
	return time.Time{}
}

// recordCapHeld writes the pending row of a host-less label that a probe cap or
// an inspect error that is not a down host holds. The row keeps the bound a
// failed pass started, if one is running (hk 7001), and never settles the label.
func (w *reviewerSweep) recordCapHeld(l reviewerLabel, reason string) {
	rec := w.row(l)
	rec.Worktree = l.name
	rec.FailedSince = w.carriedSince(l)
	w.record(rec, "pending-cleanup", reason)
}

// recordUncertain writes the row of a host-less label that only hosts which
// could not answer still owe. The label stays pending naming them; once they
// have failed past reviewerHostlessMaxAge from the first failed pass, it
// settles with them named as never probed.
func (w *reviewerSweep) recordUncertain(l reviewerLabel, hosts []string) {
	since := w.hostlessBound(l, true)
	if since.Add(reviewerHostlessMaxAge).Before(w.now) {
		w.recordHostless(l, "kept", reviewerHostUnknown+reviewerHostUnprobed+strings.Join(hosts, ", "))
		return
	}
	w.recordOpen(l, hostsPendingReason(hosts), since)
}

// recordOpen writes the pending row of a host-less label whose unanswered hosts
// keep it open. since is the bound's start, kept on the row for the next pass.
func (w *reviewerSweep) recordOpen(l reviewerLabel, reason string, since time.Time) {
	rec := w.row(l)
	rec.Worktree = l.name
	rec.FailedSince = since
	w.record(rec, "pending-cleanup", reason)
}

// bareUnknown reports whether a host-less label ended with the bare reason an
// older sweep wrote: no record named a host and its lookup never completed. The
// label is visited once through the lookup, which then writes a distinct row.
func (w *reviewerSweep) bareUnknown(label string) bool {
	if w.labelHost[label] != "" {
		return false
	}
	for _, v := range w.streams[label] {
		if v.Result == "kept" && v.Worktree != "" && v.Reason == reviewerHostUnknown {
			return true
		}
	}
	return false
}

// ambiguousCopies names the hosts the pending several-hosts row of a host-less
// label holds, in host order; nil when the label is not ambiguous.
func (w *reviewerSweep) ambiguousCopies(l reviewerLabel) []string {
	v, ok := w.streams[l.name][reviewerStream(reapReceipt{Worktree: l.name})]
	if !ok || reviewerTerminal(v) || v.Result != "pending-cleanup" {
		return nil
	}
	rest, ok := strings.CutPrefix(v.Reason, reviewerHostsSeveralPrefix)
	if !ok {
		return nil
	}
	// An empty tail names no host (hk 6998): it is not an ambiguous label.
	var names []string
	for _, n := range strings.Split(rest, ", ") {
		if n != "" {
			names = append(names, n)
		}
	}
	return names
}

// ambiguousNames are the names an ambiguous host-less label keeps: the hosts
// that hold a copy this pass, plus the hosts the earlier row named that could
// not be probed this pass. A named host seen without a copy is dropped, and a
// newly seen copy host is added. Named hosts that are no longer configured
// cannot be probed, so they stay named, after the configured hosts in host order.
func (w *reviewerSweep) ambiguousNames(prior, copies, uncertain []string) []string {
	keep := map[string]bool{}
	for _, n := range copies {
		keep[n] = true
	}
	for _, n := range prior {
		if slices.Contains(uncertain, n) || w.scannedHost(n) == nil {
			keep[n] = true
		}
	}
	var out []string
	for _, hs := range w.hosts {
		if keep[hs.host.Name] {
			out = append(out, hs.host.Name)
		}
	}
	for _, n := range prior {
		if w.scannedHost(n) == nil && keep[n] && !slices.Contains(out, n) {
			out = append(out, n)
		}
	}
	return out
}

// recordHostless writes a row on the label's host-less stream, the one a
// discovery that named no host keeps.
func (w *reviewerSweep) recordHostless(l reviewerLabel, result, reason string) {
	rec := w.row(l)
	rec.Worktree = l.name
	w.record(rec, result, reason)
}

// hostsPendingReason is the pending reason of a host-less label whose
// remaining probes are owed to the named hosts.
func hostsPendingReason(hosts []string) string {
	return reviewerHostsPendingPrefix + strings.Join(hosts, ", ") + reviewerHostsPendingSuffix
}

// hostlessPending reports whether a label's host-less discovery is still open
// and, when its pending row names the hosts still owed a probe, those hosts.
// A nil set with open true means every host is probed again.
func (w *reviewerSweep) hostlessPending(l reviewerLabel) (map[string]bool, bool) {
	v, ok := w.streams[l.name][reviewerStream(reapReceipt{Worktree: l.name})]
	if !ok || reviewerTerminal(v) {
		return nil, false
	}
	var only map[string]bool
	if rest, ok := strings.CutPrefix(v.Reason, reviewerHostsPendingPrefix); ok {
		if names, ok := strings.CutSuffix(rest, reviewerHostsPendingSuffix); ok {
			for _, n := range strings.Split(names, ", ") {
				if hs := w.scannedHost(n); hs != nil && !hs.host.Local() {
					if only == nil {
						only = map[string]bool{}
					}
					only[hs.host.Name] = true
				}
			}
		}
	}
	return only, true
}

// settleHostlessStream closes a prior discovery placeholder once a unique
// host is known. The concrete host stream then owns the remaining cleanup.
func (w *reviewerSweep) settleHostlessStream(l reviewerLabel) {
	rec := w.row(l)
	rec.Worktree = l.name
	key := reviewerStream(rec)
	prior, ok := w.streams[l.name][key]
	// A terminal kept row is the placeholder of an earlier discovery that named
	// no host, bare or with its completed reason: a host found now settles it.
	if !ok || (reviewerTerminal(prior) && prior.Result != "kept") {
		return
	}
	w.record(rec, "skipped", reviewerHostDiscovered)
}

// findUnrecordedCheckout probes the spec checkout path <work root>/<label>-checkout
// on the remote hosts, or only on the hosts in only when it is set. It returns the one host that holds
// the checkout, the hosts it could not answer for (failed, without a work root,
// or past the probe allowance), and whether an uncertainty a removal cannot be
// proven past remains: a probe cap or an inspect error. copies names every
// host that holds a checkout, in host order; found is set only when exactly one
// does, since two or more copies name no host to remove. Uncertainty is
// returned alongside copies, so a caller sees the hosts that could not answer
// even when several copies were found. The host-less probes have their own
// allowance, so they never take the legacy-path probes' share. Dry runs probe
// nothing.
func (w *reviewerSweep) findUnrecordedCheckout(ctx context.Context, l reviewerLabel, only map[string]bool) (found *reapHost, uncertain []string, blocked bool, capped string, copies, unreached []string) {
	if !w.acting {
		return nil, nil, false, "", nil, nil
	}
	take := w.takeHostlessProbe
	if w.ambiguousCopies(l) != nil {
		take = w.takeAmbiguousProbe
	}
	for _, hs := range w.hosts {
		if hs.host.Local() || (only != nil && !only[hs.host.Name]) {
			continue
		}
		path := reviewerWorktreePath(hs, l)
		if path == "" || hs.failed {
			uncertain = append(uncertain, hs.host.Name)
			unreached = append(unreached, hs.host.Name)
			continue
		}
		if !take(hs.host.Name) {
			// A probe cap is not a failed host: it holds the label pending
			// without starting the bound a failed host starts.
			uncertain = append(uncertain, hs.host.Name)
			blocked = true
			if capped == "" {
				capped = hs.host.Name
			}
			continue
		}
		tree, err := hs.ops.Inspect(ctx, path)
		if err != nil {
			uncertain = append(uncertain, hs.host.Name)
			unreached = append(unreached, hs.host.Name)
			if isHostUnreachable(err) {
				hs.failed = true
			} else {
				blocked = true
			}
			continue
		}
		if tree != nil {
			copies = append(copies, hs.host.Name)
			found = hs
		}
	}
	if len(copies) != 1 {
		found = nil
	}
	return found, uncertain, blocked, capped, copies, unreached
}

// takeAmbiguousProbe spends one host's probe for a revisit of an ambiguous
// host-less label. Its allowance is separate from the probes of labels not yet
// probed, so new labels are never starved by ambiguous revisits.
func (w *reviewerSweep) takeAmbiguousProbe(host string) bool {
	if w.ambiguousProbes == nil {
		w.ambiguousProbes = map[string]int{}
	}
	if w.ambiguousProbes[host] >= reviewerHostlessProbesPerHost {
		return false
	}
	w.ambiguousProbes[host]++
	return true
}

// takeHostlessProbe spends one host's probe of the spec checkout path for
// labels no record names a host for. Its allowance is separate from the
// legacy-path probes.
func (w *reviewerSweep) takeHostlessProbe(host string) bool {
	if w.hostlessProbes == nil {
		w.hostlessProbes = map[string]int{}
	}
	if w.hostlessProbes[host] >= reviewerHostlessProbesPerHost {
		return false
	}
	w.hostlessProbes[host]++
	return true
}

// remoteStep is how the remote worktree step ended, as the local step needs it.
type remoteStep int

const (
	// remoteStop: removal was refused or failed for a known path; the visit ends.
	remoteStop remoteStep = iota
	// remoteDone: the worktree is removed, would be, or is gone.
	remoteDone
	// remotePathUnknown: no remote path is known, so nothing remote was tried.
	// The remote side stays pending-cleanup; the local checkout is independent.
	remotePathUnknown
)

// removeRemote removes the reviewer's detached worktree on a remote host,
// only through the hub's guarded removal (I6). A path no record names falls
// back to the node's own name for a spec-placed reviewer,
// <host work root>/<label>-checkout.
func (w *reviewerSweep) removeRemote(ctx context.Context, hs *reapHost, l reviewerLabel, cwd string) remoteStep {
	if cwd == "" || !reviewerCheckoutDir(filepath.Base(filepath.Clean(cwd)), l.name) {
		cwd = reviewerWorktreePath(hs, l)
	}
	rec := w.row(l)
	rec.Host, rec.Cwd, rec.Worktree = hs.host.Name, cwd, cwd
	if cwd == "" {
		// No record and no work root name the worktree. This is a missing
		// configuration, not a dead end: the row stays pending with the key
		// that is missing, retried every pass, so adding the work root
		// releases the label and it never counts against the drain cap.
		rec.Worktree = l.name
		w.record(rec, "pending-cleanup", fmt.Sprintf(reviewerPathUnknown, hs.host.Name))
		return remotePathUnknown
	}
	// The stream's newest row says whether the hub was asked already: a final
	// refusal is not asked again, and a pending one waits out its interval.
	w.markStepped(l.name, reviewerStream(rec))
	prior := w.streams[l.name][reviewerStream(rec)]
	switch {
	case reviewerTerminal(prior) && prior.Result == "kept":
		return remoteDone
	case reviewerRemovedDone(prior):
		// The removed path's re-inspects are spent: no inspect, no row (hk 7019).
		return remoteDone
	case reviewerWaiting(prior, w.now):
		return remoteStop
	case reviewerAbsentSettled(prior, w.now):
		// Inside the day the absent answer stands: no probe and no row. A label
		// whose streams all ended is visited again once the answer is due, so
		// a revival that came back in the meantime is still found (hk 6992).
		return remoteDone
	}
	// A removed stream's worktree may be recreated at the same path by a
	// same-label revival (hk 6964). The probe below is a hub call, so it spends
	// the host's removed-path allowance (hk 6992), never the legacy one. A probe
	// that is held or fails leaves a pending marker that keeps the label a
	// candidate, and the marker keeps the removed proof for the next pass. The
	// remote side is unknown, so the local checkout is still cleaned (L1). A
	// stream holding a tree already found keeps the proof, so its removal is
	// still a recreated one (hk 7019).
	recreated := reviewerRecreatedProof(prior)
	rec.Recreated = recreated
	if recreated {
		if !w.takeRemovedProbe(hs.host.Name) {
			// The hold is the sweep's first waiting removed label: the next
			// full sweep starts with it, so held labels take turns (hk 6992).
			w.noteProbeHeld(l.name, hs.host.Name)
			w.noteReprobe(rec, prior)
			return remotePathUnknown
		}
		tree, e := hs.ops.Inspect(ctx, cwd)
		if e != nil {
			return w.noteInspectFailed(ctx, rec, prior, e)
		}
		// An absent tree is an answer of the re-inspect, counted toward its
		// attempts (hk 6992, hk 7019).
		if tree == nil {
			w.noteAbsent(rec, prior)
			return remoteDone
		}
	}
	remover, ok := hs.ops.(interface {
		WorktreeRemove(context.Context, string, string, string, []string, bool) (reap.WorktreeRemoveResult, error)
	})
	if !hs.viaHub || !ok {
		w.record(rec, "pending-cleanup", "no hub for guarded removal")
		return remoteStop
	}
	if hs.usageUnknown {
		w.record(rec, "kept", "pane-scan-failed")
		return remoteStop
	}
	if filepath.Base(filepath.Clean(cwd)) == l.name && w.legacyFallback(l.name, hs.host.Name) && !w.takeLegacyProbe(hs.host.Name) {
		// A label already recorded on the pre-suffix path (a pending legacy
		// retry) probes that path here, so it spends the allowance too.
		rec.Action = "reviewer-cleanup"
		w.noteProbeHeld(l.name, hs.host.Name)
		w.record(rec, "pending-cleanup", reviewerLegacyProbeHold)
		return remoteStop
	}
	if w.acting {
		// A pane may have moved into the worktree since discovery.
		if e := hs.refreshPanes(ctx); e != nil {
			w.record(rec, "kept", "pane-scan-failed")
			return remoteStop
		}
	}
	if hs.paneInUse(cwd) {
		w.record(rec, "kept", "pane-in-use")
		return remoteStop
	}
	tree, e := hs.ops.Inspect(ctx, cwd)
	// A suffix path is the current placement. If it is absent, try the
	// pre-suffix work-root layout once. Preserve that path in the receipt so
	// the source of this cleanup is visible and terminal rows stop repeating.
	if e == nil && tree == nil && filepath.Base(filepath.Clean(cwd)) == l.name+reviewerCheckoutSuffix {
		// A legacy path this pass already stepped is not inspected or removed
		// again: the spec path stays absent (hk 7028).
		if legacy := reviewerLegacyWorktreePath(hs, l); legacy != "" && !w.pathStepped(l, rec, legacy) {
			if w.legacyFallback(l.name, hs.host.Name) && !w.takeLegacyProbe(hs.host.Name) {
				// Keep the hold separate from the reviewer-reap stream so the
				// original already-gone row continues to make this label a candidate.
				rec.Action = "reviewer-cleanup"
				w.noteProbeHeld(l.name, hs.host.Name)
				w.record(rec, "pending-cleanup", reviewerLegacyProbeHold)
				return remoteStop
			}
			cwd = legacy
			rec.Cwd, rec.Worktree = cwd, cwd
			w.markStepped(l.name, reviewerStream(rec))
			prior = w.streams[l.name][reviewerStream(rec)]
			// The proof belongs to the stream now probed: the legacy path's
			// own rows decide whether it was a removed path (hk 7019).
			recreated = reviewerRecreatedProof(prior)
			rec.Recreated = recreated
			if (reviewerTerminal(prior) && prior.Result == "kept") || reviewerRemovedDone(prior) {
				return remoteDone
			}
			if reviewerWaiting(prior, w.now) {
				return remoteStop
			}
			// The legacy path's own absent answer stands for a day, and its
			// re-inspect spends the removed-path allowance like any other (hk 7019).
			if reviewerAbsentSettled(prior, w.now) {
				return remoteDone
			}
			if recreated && !w.takeRemovedProbe(hs.host.Name) {
				w.noteProbeHeld(l.name, hs.host.Name)
				w.noteReprobe(rec, prior)
				return remotePathUnknown
			}
			if w.acting {
				if e := hs.refreshPanes(ctx); e != nil {
					w.record(rec, "kept", "pane-scan-failed")
					return remoteStop
				}
			}
			if hs.paneInUse(cwd) {
				w.record(rec, "kept", "pane-in-use")
				return remoteStop
			}
			tree, e = hs.ops.Inspect(ctx, cwd)
		}
	}
	switch {
	case e != nil && recreated:
		// The first probe showed a tree, so an error here is not an absent
		// tree: the stream keeps a pending marker for the next pass, until its
		// attempts are spent (hk 6992, hk 7019). The host is not failed by it
		// (hk 6983).
		return w.noteInspectFailed(ctx, rec, prior, e)
	case reviewerBudgetCut(ctx, e):
		w.record(rec, "pending-cleanup", reviewerBudgetHold)
		return remoteStop
	case e != nil:
		if isHostUnreachable(e) {
			// The node cannot be served now: the host is skipped for this
			// pass, so its other labels wait, and the row reports that skip
			// rather than a repository error.
			hs.failed = true
			rec.hostSkip = hostUnreachableFailure(hs.host.Name, fmt.Errorf("%s %s: %w", hs.host.Name, cwd, e))
		}
		w.record(rec, "error", "worktree inspect: "+e.Error())
		return remoteStop
	case tree == nil && recreated:
		w.noteAbsent(rec, prior)
		return remoteDone
	case tree == nil:
		w.record(rec, "skipped", reviewerAlreadyGone)
		return remoteDone
	case !w.reviewedTree(tree, cwd, l):
		w.record(rec, "kept", "worktree identity changed")
		return remoteStop
	case !w.acting:
		w.record(rec, "would-remove", "")
		return remoteDone
	}
	// The drain cap bounds how many guarded removals one host takes in a pass;
	// the rest waits with a row of their own, so the label stays a candidate.
	if !w.takeDrain(hs.host.Name) {
		w.record(rec, "pending-cleanup", reviewerDrainHold)
		return remoteStop
	}
	removed, e := remover.WorktreeRemove(ctx, tree.Path, tree.Head, w.r.Branch, w.s.Config.ReapRegenerable(w.r), true)
	if reviewerBudgetCut(ctx, e) {
		w.record(rec, "pending-cleanup", reviewerBudgetHold)
		return remoteStop
	}
	if e != nil {
		w.record(rec, "error", "worktree remove: "+e.Error())
		return remoteStop
	}
	result, reason := worktreeRemoveVerdict(removed)
	switch {
	case result == "removed" && recreated:
		// The earlier removed row has the same key and result, so a plain
		// "removed" would be dropped as a repeat. This row names the recreated
		// checkout, so the second removal is recorded and counted (hk 6983).
		// The instant keeps a third removal at this path from repeating the
		// second row's reason. The count restarts from this removal (hk 7019).
		rec.Reinspects = 0
		w.record(rec, "removed", fmt.Sprintf("%s (%s)", reviewerRecreatedRemoved, w.now.UTC().Format(time.RFC3339)))
		return remoteDone
	case result == "removed":
		w.record(rec, "removed", "")
		return remoteDone
	case reason == "worktree-gone":
		w.record(rec, "skipped", reviewerAlreadyGone)
		return remoteDone
	}
	rec.Files = removed.Files
	// The hub's refusal is never overridden. It is asked again once a day, and
	// the refusal after the last retry is final.
	retries, refused := refusalRetries(prior)
	switch {
	case !refused:
		w.record(rec, "pending-cleanup", reviewerRefused+reason)
	case retries >= reviewerRefusalRetries-1:
		w.record(rec, "kept", reviewerRefused+reason)
	default:
		w.record(rec, "pending-cleanup", fmt.Sprintf("%s%s (retry %d of %d)", reviewerRefused, reason, retries+1, reviewerRefusalRetries))
	}
	return remoteStop
}

func reviewerLegacyWorktreePath(hs *reapHost, l reviewerLabel) string {
	root := hs.host.WorkRoot
	if root == "" || !filepath.IsAbs(root) {
		return ""
	}
	return filepath.Join(root, l.name)
}

// reviewerBudgetCut reports whether a reviewer step's error is the repo budget
// (or a stage share of it) ending the step, not the step failing. Such a step
// holds its checkout for a later sweep and writes no error row, so the pass's
// only stop is its budget stop.
func reviewerBudgetCut(ctx context.Context, err error) bool {
	return err != nil && (errors.Is(err, ErrReapRepoBudget) || context.Cause(ctx) == ErrReapRepoBudget)
}

// reviewedTree reports whether a worktree is the reviewer's own: at path, in
// this repo, detached at a head with the label's sha7.
func (w *reviewerSweep) reviewedTree(tree *reap.Worktree, path string, l reviewerLabel) bool {
	return filepath.Clean(tree.Path) == filepath.Clean(path) && strings.EqualFold(tree.Repo, w.r.Name) && tree.Branch == "" && strings.HasPrefix(tree.Head, l.sha7)
}

// localHost is the configured local host, or a scan of this machine's panes
// when none is configured, so the in-use check always reads real panes.
func (w *reviewerSweep) localHost(ctx context.Context) *reapHost {
	if w.local != nil {
		return w.local
	}
	ex := reap.Exec{Runner: w.s.Runner, Host: reap.Host{Name: "local"}}
	w.local = &reapHost{host: ex.Host, exec: ex, ops: ex, trees: map[string]*reap.Worktree{}}
	if e := w.local.refreshPanes(ctx); e != nil {
		w.local.usageUnknown = true
	}
	return w.local
}

// removeLocal removes the reviewer's checkout <review.panewire.checkouts>/<label>
// on this machine (I7): clean, detached at the label's head, and no local
// pane in it. A checkout that is not there writes nothing.
func (w *reviewerSweep) removeLocal(ctx context.Context, l reviewerLabel) {
	path := w.localCheckout(l.name)
	if path == "" {
		return
	}
	hs := w.localHost(ctx)
	rec := w.row(l)
	rec.Host, rec.Cwd, rec.Worktree = hs.host.Name, path, path
	if hs.failed || hs.usageUnknown {
		w.record(rec, "kept", "pane-scan-failed")
		return
	}
	if hs.paneInUse(path) {
		w.record(rec, "kept", "pane-in-use")
		return
	}
	tree, e := hs.exec.Inspect(ctx, path)
	switch {
	case reviewerBudgetCut(ctx, e):
		w.record(rec, "pending-cleanup", reviewerBudgetHold)
		return
	case e != nil:
		w.record(rec, "error", "checkout inspect: "+e.Error())
		return
	case tree == nil:
		w.record(rec, "kept", "checkout is not a linked worktree")
		return
	case !w.reviewedTree(tree, path, l):
		w.record(rec, "kept", "checkout identity changed")
		return
	}
	clean, e := hs.exec.Clean(ctx, path)
	var ignored []string
	if e == nil {
		ignored, e = hs.exec.Ignored(ctx, path)
	}
	var unsafe []string
	for _, f := range ignored {
		if !reap.Regenerable(w.s.Config.ReapRegenerable(w.r), f) {
			unsafe = append(unsafe, f)
		}
	}
	switch {
	case e != nil:
		rec.Error = receiptError(e)
		w.record(rec, "kept", "status-check-failed")
		return
	case !clean:
		w.record(rec, "kept", "dirty")
		return
	case len(unsafe) > 0:
		rec.Files = unsafe
		w.record(rec, "kept", "ignored-files:"+filesSig(unsafe))
		return
	case !w.acting:
		w.record(rec, "would-remove", "")
		return
	}
	// The discovery scan is stale: re-read the panes before removing.
	if e := hs.refreshPanes(ctx); e != nil {
		w.record(rec, "kept", "pane-scan-failed")
		return
	}
	if hs.paneInUse(path) {
		w.record(rec, "kept", "pane-in-use")
		return
	}
	if e := hs.exec.RemoveWorktree(ctx, filepath.Dir(tree.Common), path); e != nil {
		if reviewerBudgetCut(ctx, e) {
			w.record(rec, "pending-cleanup", reviewerBudgetHold)
			return
		}
		w.record(rec, "error", "checkout remove: "+e.Error())
		return
	}
	w.record(rec, "removed", "")
}

// reviewerRow reports whether a receipt is about a reviewer, not the PR's
// author: the PR scan and its worktree candidates ignore these rows.
func reviewerRow(v reapReceipt) bool {
	return v.Action == "reviewer-cleanup" || v.Action == "reviewer-reap"
}

// reviewerNoRefetch reports whether a receipt must never queue a PR refetch:
// every reviewer-reap row, and a reviewer-cleanup row that is one of the
// sweep's holds. The sweep rescans those itself.
func reviewerNoRefetch(v reapReceipt) bool {
	if v.Action == "reviewer-reap" {
		return true
	}
	return v.Action == "reviewer-cleanup" && reviewerSweepHold(v.Reason)
}

// reviewerSweepHold reports whether a pending reason on a reviewer-cleanup row
// is one of the sweep's probe or host holds: a bounded step the next pass
// takes. The drain and budget holds are written on reviewer-reap rows, which
// reviewerNoRefetch already exempts, so they are not named here. A
// reviewer-cleanup row holding a budget cut (closeReviewerPane) still refetches
// its PR (hk 6987).
func reviewerSweepHold(reason string) bool {
	switch {
	case reason == reviewerLegacyProbeHold,
		strings.HasPrefix(reason, "host checkout probe cap reached at "),
		strings.HasPrefix(reason, reviewerHostsPendingPrefix),
		strings.HasPrefix(reason, reviewerHostsSeveralPrefix):
		return true
	}
	return false
}

// reviewerAlreadyGone is the reason a guarded removal records when the
// checkout was already gone before mergewake's removal ran.
const reviewerAlreadyGone = "worktree already gone"

// reviewerCheckoutRemoved reports whether a reviewer receipt proves its
// checkout left the disk: a reviewer-reap removal, or a removal that found the
// worktree already gone (hk 5665: another actor removed it first). A pane
// already gone is not a checkout removal.
func reviewerCheckoutRemoved(v reapReceipt) bool {
	if v.Action == "reviewer-reap" && v.Result == "removed" {
		return true
	}
	return v.Result == "skipped" && v.Reason == reviewerAlreadyGone
}
