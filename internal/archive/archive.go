// Package archive moves a finished panewire job directory off its session host.
// The job's regular files are copied into a locally synced Google Drive folder
// on the archive host, uncompressed or, with Pack, as one job.tar.gz; every
// copy is verified by sha256 against the source, a manifest.json is written
// beside them, and an hk document records
// its summary. No file bytes are sent to hk; the task gets a short comment.
// Only after every step succeeded, and a re-listing shows
// the job dir unchanged, is the local job dir deleted. Credential-like files
// are never copied or uploaded; they are named in the record instead.
package archive

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/mgh3326/mergewake/internal/fleetevent"
	"github.com/mgh3326/mergewake/internal/integrations"
	"github.com/mgh3326/mergewake/internal/reap"
)

// Secret patterns are pinned copies of handoffkeep@8673725 internal/guard/guard.go:20-41.
// Keep hk as the single source of these patterns; archive reports only names.
var secretPatterns = []struct {
	name string
	re   *regexp.Regexp
}{
	{"openai_key", regexp.MustCompile(`\bsk-(?:proj-|svcacct-|admin-)?[A-Za-z0-9]{20,}\b`)},
	{"anthropic_key", regexp.MustCompile(`\bsk-ant-(?:api03-)?[A-Za-z0-9]{20,}\b`)},
	{"github_token", regexp.MustCompile(`\bghp_[A-Za-z0-9]{36}\b`)},
	{"slack_token", regexp.MustCompile(`\bxoxb-[0-9]{10,13}-[0-9]{10,13}-[A-Za-z0-9]{20,}\b`)},
	{"aws_access_key", regexp.MustCompile(`\b(?:AKIA|ASIA)[A-Z0-9]{16}\b`)},
	{"private_key", regexp.MustCompile(strings.Join([]string{"-----", "BEGIN"}, ""))},
	{"bearer_token", regexp.MustCompile(`(?i)\bBearer [A-Za-z0-9._-]{20,}`)},
	{"token_assignment", regexp.MustCompile(`(?m)\b[A-Z_]*(?:TOKEN|SECRET|KEY)=[^\s]{12,}`)},
	{"github_fine_grained_token", regexp.MustCompile(`\bgithub_pat_[A-Za-z0-9_]{82}\b`)},
}

// RedactSecretLike replaces every secret-pattern match in text with a named
// marker. It returns the number of matches and the matching pattern names in
// pattern-list order. Callers decide which parts of their data may be redacted.
func RedactSecretLike(text string) (string, int, []string) {
	count := 0
	var names []string
	seen := map[string]bool{}
	for _, pattern := range secretPatterns {
		matches := pattern.re.FindAllStringIndex(text, -1)
		if len(matches) == 0 {
			continue
		}
		var out strings.Builder
		last := 0
		for _, match := range matches {
			out.WriteString(text[last:match[0]])
			out.WriteString("[redacted " + pattern.name + "]")
			last = match[1]
			count++
		}
		out.WriteString(text[last:])
		text = out.String()
		if !seen[pattern.name] {
			names = append(names, pattern.name)
			seen[pattern.name] = true
		}
	}
	return text, count, names
}

// Skip is a refusal that keeps the local job dir: the reason is stable so a
// receipt row can dedupe on it.
type Skip struct{ Reason string }

func (s *Skip) Error() string { return "skipped: " + s.Reason }

// Unreadable records a confirmed per-file read failure. It remains an error
// by default; archive-jobs alone converts it to a skipped receipt.
type Unreadable struct {
	Path string
	Err  error
}

func (u *Unreadable) Error() string {
	return fmt.Sprintf("unreadable: cat %s: %v", u.Path, u.Err)
}

// UnreadableReason identifies a confirmed per-file read failure for the
// archive-jobs receipt path without changing other callers' error semantics.
func UnreadableReason(err error) (string, bool) {
	var unreadable *Unreadable
	if errors.As(err, &unreadable) {
		return unreadable.Error(), true
	}
	return "", false
}

// Archiver holds the archive destination. SSH is the archive host as an
// ssh(1) destination reachable from this machine; empty or "local" means the
// Drive folder is on this machine. DriveDir must be absolute on that host.
// The attachments and the task comment go to hk over HTTP with mergewake's
// own hk credential (integrations.Handoffkeep), never through the hk CLI.
type Archiver struct {
	// BeforeRemove checks whether the source may still be deleted. It runs
	// after publishing and on resume, twice: before the last content comparison
	// and again after it. Refusal preserves the published result.
	BeforeRemove func(context.Context) error

	HoldFiles, HoldFilesExcept []string
	HoldCheckouts              bool
	HoldLane                   string
	Runner                     reap.Runner
	DriveDir                   string
	SSH                        string
	Exclude                    []string
	// CachePaths are the cache directory names. A non-nil empty slice turns
	// off the cache paths and the rebuildable-tree rules (rebuildableRules).
	CachePaths        []string
	TextMax           int64
	DriveMaxFileBytes int64
	// DriveReadTimeout bounds each Drive read the planner makes; zero means
	// DefaultDriveReadTimeout.
	DriveReadTimeout time.Duration
	// OmitMedia leaves a job folder's media on the job host (see keepWhole).
	OmitMedia bool
	// MediaKeep lists shell globs on the job name whose folders are copied whole.
	MediaKeep []string
	// Pack writes a job as job.tar.gz plus manifest.json (see packs).
	Pack bool
	// PackDir is the work directory of a packed job on the archive host.
	PackDir string
}

// keepWholeMarker is the root file a lane writes to have its folder's media copied.
const keepWholeMarker = "KEEP-WHOLE"

// mediaExtensions are the lower-case extensions of media files, matched in any case.
var mediaExtensions = map[string]bool{
	".png": true, ".jpg": true, ".jpeg": true, ".gif": true, ".webp": true, ".bmp": true,
	".tif": true, ".tiff": true, ".heic": true, ".heif": true, ".avif": true, ".tga": true,
	".exr": true, ".hdr": true, ".psd": true,
	".mp4": true, ".mov": true, ".m4v": true, ".webm": true, ".mkv": true, ".avi": true,
}

// isMedia reports whether a listed entry is a regular file with a media extension.
func isMedia(f File) bool {
	return f.kind == 'f' && mediaExtensions[strings.ToLower(path.Ext(f.Path))]
}

// keepWhole reports whether a job folder's media is copied with the rest. A
// folder with no entry under events/ was not made by a panewire job, a job name
// matching media_keep was named by its owner, and a KEEP-WHOLE file at the root
// was marked by the lane that made it. The job name uses the same globs as exclude.
func (a *Archiver) keepWhole(job string, files []File) bool {
	if ExcludedName(a.MediaKeep, job) {
		return true
	}
	hasEvents := false
	for _, f := range files {
		if strings.HasPrefix(f.Path, "events/") {
			hasEvents = true
		}
		if f.kind == 'f' && f.Path == keepWholeMarker {
			return true
		}
	}
	return !hasEvents
}

// manifestCopies reports whether a finished manifest copied the file to Drive.
func manifestCopies(m *manifest, rel string) bool {
	if m == nil {
		return false
	}
	for _, f := range m.Files {
		if f.Path == rel {
			return true
		}
	}
	return false
}

// DefaultDriveReadTimeout bounds one planner read of a Drive file: an existence
// probe or the manifest cat. A healthy read of a local file takes well under a
// second. A file the Drive mount has not fetched yet can block far longer, and
// that job alone should give way to the rest of the run.
const DefaultDriveReadTimeout = time.Minute

// ExcludedName reports whether a job name matches any configured shell glob.
func ExcludedName(patterns []string, job string) bool {
	for _, pattern := range patterns {
		if ok, _ := path.Match(pattern, job); ok {
			return true
		}
	}
	return false
}

// File is one non-directory entry of a job dir, relative to it.
type File struct {
	Path   string `json:"path"`
	Size   int64  `json:"size"`
	SHA256 string `json:"sha256,omitempty"`
	Mtime  int64  `json:"-"`
	kind   byte   // f regular, l symlink, o anything else
}

// HostJobSummary is the compact metadata needed to decide host-wide skips.
type HostJobSummary struct {
	Kind         byte
	HasEvents    bool
	Finished     bool
	Newest       int64
	NeedsRefresh bool
}

// Plan is what archiving one job would do; it is printed as-is for dry runs.
type Plan struct {
	Action         string `json:"action"`
	Job            string `json:"job"`
	Host           string `json:"host"`
	Dir            string `json:"dir"`
	Task           string `json:"task"`
	Dest           string `json:"drive_dir"`
	Files          int    `json:"files"`
	Bytes          int64  `json:"bytes"`
	OversizedBytes int64  `json:"oversized_bytes"`
	Oversized      []File `json:"oversized"`
	// OmittedMedia lists the media left on the job host (path and size only).
	OmittedMedia      []File `json:"omitted_media,omitempty"`
	OmittedMediaBytes int64  `json:"omitted_media_bytes,omitempty"`
	// EmptyLockFiles counts the zero-byte lock and count files left out. They
	// are in no list and not in Files or Bytes.
	EmptyLockFiles  int         `json:"empty_lock_files,omitempty"`
	Move            []string    `json:"move"`
	Text            []string    `json:"hk"`
	Excluded        []string    `json:"excluded"`
	ExcludedEntries []Exclusion `json:"excluded_entries,omitempty"`
	Skipped         []string    `json:"skipped"`
	AppleDouble     []string    `json:"appledouble"`
	Delete          string      `json:"delete"`
	Newest          int64       `json:"newest_mtime"`
	// Resume marks a job whose Drive copy and hk record already completed
	// but whose local delete did not: applying it only deletes.
	Resume bool `json:"resume,omitempty"`
	// Pack marks a job written as job.tar.gz plus manifest.json.
	Pack            bool `json:"pack,omitempty"`
	host            reap.Host
	entries         []File
	oversizedHashes map[string]string
	textSnapshots   map[string][]byte
	checkouts       []string
	// checkoutRoots identifies the checkout directories as the plan saw them.
	checkoutRoots string
	// done is the manifest as published on Drive, and doneRaw its bytes; a
	// republish from remove starts from done. doneView is the cache-filtered
	// view of done (see manifest.matches) that the Result counts report.
	done     *manifest
	doneRaw  []byte
	doneView *manifest
}

type Exclusion struct {
	Path   string `json:"path"`
	Reason string `json:"reason"`
	Files  int    `json:"files,omitempty"`
	State  string `json:"state,omitempty"`
}

type Retention struct {
	Path   string `json:"path"`
	Class  string `json:"class"`
	Reason string `json:"reason"`
}

// Attachment is one handoffkeep attachment id and the job path it holds.
type Attachment struct {
	Path   string `json:"path"`
	SHA256 string `json:"sha256"`
}

// Result is a completed archive; Deleted reports the final local delete.
type Result struct {
	Dest        string       `json:"drive_dir"`
	Task        string       `json:"task"`
	Files       int          `json:"files"`
	Bytes       int64        `json:"bytes"`
	Manifest    string       `json:"manifest_sha256"`
	Attachments []Attachment `json:"attachments,omitempty"`
	Excluded    []string     `json:"excluded,omitempty"`
	Retained    []Retention  `json:"retained,omitempty"`
	// OmittedMediaFiles and OmittedMediaBytes count the media left on the job host.
	OmittedMediaFiles int   `json:"omitted_media_files,omitempty"`
	OmittedMediaBytes int64 `json:"omitted_media_bytes,omitempty"`
	// PackBytes and PackSHA256 describe the job.tar.gz of a packed job.
	PackBytes  int64  `json:"pack_bytes,omitempty"`
	PackSHA256 string `json:"pack_sha256,omitempty"`
	Deleted    bool   `json:"deleted"`
}

func (r *Result) setPack(f *packFile) {
	if f != nil {
		r.PackBytes, r.PackSHA256 = f.Bytes, f.SHA256
	}
}

func local(ssh string) bool { return ssh == "" || ssh == "local" }

// wrap runs argv on an ssh destination. Unlike reap.Exec it keeps stdin open
// (no -n): these commands read their file lists from it. BatchMode still
// keeps a remote prompt from ever blocking.
func wrap(ssh string, argv []string) []string {
	if local(ssh) {
		return argv
	}
	return []string{"ssh", "-o", "BatchMode=yes", "-T", ssh, reap.Join(argv)}
}

func (a *Archiver) on(ctx context.Context, ssh, input string, argv ...string) ([]byte, error) {
	argv = wrap(ssh, argv)
	return a.Runner.Run(ctx, argv[0], argv[1:], input, "")
}

// Credential reports whether any segment of a job-relative path looks like a
// credential: .env*, *token*, *.pem or *key*, case-insensitively. A matching
// directory excludes everything below it.
func Credential(p string) bool {
	for _, seg := range strings.Split(p, "/") {
		s := strings.ToLower(seg)
		if strings.HasPrefix(s, ".env") || strings.Contains(s, "token") || strings.HasSuffix(s, ".pem") || strings.Contains(s, "key") {
			return true
		}
	}
	return false
}

func cacheRoot(file string, roots []string) (string, bool) {
	segs := strings.Split(file, "/")
	bestEnd := len(segs) + 1
	best := ""
	for _, root := range roots {
		rootSegs := strings.Split(strings.TrimSuffix(root, "/"), "/")
		if root == "" || len(rootSegs) == 0 {
			continue
		}
		// A root is a directory, so something must sit below its last segment:
		// a regular file named like a cache directory matches nothing.
		for i := 0; i+len(rootSegs) < len(segs); i++ {
			matches := true
			for j := range rootSegs {
				if segs[i+j] != rootSegs[j] {
					matches = false
					break
				}
			}
			end := i + len(rootSegs)
			if matches && end < bestEnd {
				bestEnd = end
				best = strings.Join(segs[:end], "/")
			}
		}
	}
	return best, best != ""
}

func isCachePath(file string, roots []string) bool {
	_, ok := cacheRoot(file, roots)
	return ok
}

// text names the job files stored in hk: markdown and JSON (brief, report,
// events) under the size cap.
func text(f File, max int64) bool {
	ext := strings.ToLower(path.Ext(f.Path))
	return f.kind == 'f' && (ext == ".md" || ext == ".json") && f.Size <= max
}

func secretPattern(b []byte) string {
	for _, p := range secretPatterns {
		if p.re.Match(b) {
			return p.name
		}
	}
	return ""
}

const gitDirScript = `cd "$1" || exit 1
find . -name .git -print0`

func gitCheckouts(ctx context.Context, a *Archiver, h reap.Host, dir string) (map[string]bool, error) {
	b, err := a.on(ctx, h.SSH, "", "sh", "-c", gitDirScript, "sh", dir)
	if err != nil {
		return nil, fmt.Errorf("find git metadata %s: %w", dir, err)
	}
	out := map[string]bool{}
	for _, p := range strings.Split(string(b), "\x00") {
		if p != "" {
			out[strings.TrimPrefix(path.Dir(strings.TrimPrefix(p, "./")), "./")] = true
		}
	}
	return out, nil
}

func inCheckout(p string, checkouts map[string]bool) bool {
	for root := range checkouts {
		if root == "." || p == root || strings.HasPrefix(p, root+"/") {
			return true
		}
	}
	return false
}

// listScript prints one NUL-terminated "kind size mtime ./path" record per
// non-directory entry. GNU stat is tried first so a BSD -f is never parsed as
// GNU's --file-system; neither follows symlinks.
const listScript = `cd "$1" || exit 1
find . ! -type d -exec sh -c 'for f; do if [ -L "$f" ]; then t=l; elif [ -f "$f" ]; then t=f; else t=o; fi; m=$(stat -c "%s %Y" "$f" 2>/dev/null || stat -f "%z %m" "$f") || { if [ -e "$f" ] || [ -L "$f" ]; then exit 1; fi; continue; }; printf "%s %s %s\0" "$t" "$m" "$f"; done' sh {} +`

// refreshListScript treats entries that vanish during the eligible-job
// refresh as absent from that snapshot. listScript skips such entries too,
// but still fails when an entry that exists cannot be stat'ed.
const refreshListScript = `cd "$1" || exit 1
find . ! -type d -exec sh -c 'for f; do if [ -L "$f" ]; then t=l; elif [ -f "$f" ]; then t=f; else t=o; fi; m=$(stat -c "%s %Y" "$f" 2>/dev/null || stat -f "%z %m" "$f") || continue; printf "%s %s %s\0" "$t" "$m" "$f"; done' sh {} +`

// hostListScript emits one compact summary per job, avoiding output growth with
// each job's file count. Per-job refresh supplies full file metadata only for
// jobs that pass these skip checks. The stat flavour is probed once per run
// (GNU stat -c, else BSD stat -f), and each find batch hands many paths to one
// stat. Its exit status is dropped, so a file that vanishes mid-scan is skipped
// as before; only the find's own failure marks a job uncertain.
const hostListScript = `cd "$1" || exit 1
if stat -c %Y . >/dev/null 2>&1; then sf=gnu; else sf=bsd; fi
for d in *; do
  if [ -L "$d" ]; then printf '%s\0%s\0%s\0%s\0%s\0%s\0' "$d" l 0 0 0 0; continue; fi
  [ -d "$d" ] || continue
  has=0; done=0; uncertain=0; invalidEvents=0
  if [ ! -r "$d" ] || [ ! -x "$d" ]; then uncertain=1; fi
  if [ -e "$d/events" ] || [ -L "$d/events" ]; then
    has=1
    if [ ! -d "$d/events" ] || [ ! -r "$d/events" ] || [ ! -x "$d/events" ]; then
      done=0; invalidEvents=1
    else
      eventSummary=$({ find "$d/events" -type f -exec sh -c 'for f; do b=${f##*/}; seq=${b%%-*}; [ ${#seq} -eq 5 ] || continue; case "$seq" in *[!0-9]*) continue;; esac; rest=${b#*-}; case "$rest" in *.json) kind=${rest%.json};; *) continue;; esac; case "$kind" in job.completed|job.lost|job.revoked|job.reaped) printf "%s T\n" "$seq";; job.claim|job.claimed|job.reclaim|job.placement) printf "%s S\n" "$seq";; job.spawned|job.joined) printf "%s L\n" "$seq";; quota_pool.release|job.spawn_retryable) printf "%s N\n" "$seq";; job.cleanup_pending) printf "%s C\n" "$seq";; esac; done' sh {} + 2>/dev/null; rc=$?; printf 'R %s\n' "$rc"; } | awk '$1 == "R" {rc=$2; next} $2 == "S" {if ($1+0 > start) start=$1+0} $2 == "L" {landed=1; if ($1+0 > start) start=$1+0} $2 == "T" {if ($1+0 > terminal) terminal=$1+0} $2 == "N" {if ($1+0 > neverLanded) neverLanded=$1+0} $2 == "C" {if ($1+0 > cleanup) cleanup=$1+0} END {print ((terminal > start && terminal > cleanup) || (!landed && neverLanded > start && neverLanded > cleanup)), rc+0}')
      set -- $eventSummary; done=$1; rc=$2
      if [ "$rc" -ne 0 ]; then uncertain=1; fi
    fi
  fi
  newestSummary=$({ find "$d" ! -type d -exec sh -c 'f=$1; shift; if [ "$f" = gnu ]; then stat -c %Y "$@"; else stat -f %m "$@"; fi 2>/dev/null; exit 0' sh "$sf" {} + 2>/dev/null; rc=$?; printf 'R %s\n' "$rc"; } | awk '$1 == "R" {rc=$2; next} NR == 1 || $1+0 > max {max=$1+0} END {printf "%.0f %d\n", max, rc+0}')
  set -- $newestSummary; newest=$1; rc=$2
  if [ "$rc" -ne 0 ]; then uncertain=1; fi
  if [ "$uncertain" -eq 1 ]; then
    has=1; newest=0
    if [ "$invalidEvents" -eq 1 ]; then done=0; else done=1; fi
  fi
  printf '%s\0d\0%s\0%s\0%s\0%s\0' "$d" "$has" "$done" "$newest" "$uncertain"
done`

// HostJobs returns compact per-job summaries from one host call.
func (a *Archiver) HostJobs(ctx context.Context, h reap.Host, root string) (map[string]HostJobSummary, error) {
	b, err := a.on(ctx, h.SSH, "", "sh", "-c", hostListScript, "sh", root)
	if err != nil {
		return nil, fmt.Errorf("list jobs tree %s: %w", root, err)
	}
	return parseHostJobs(root, b)
}

// parseHostJobs decodes hostListScript's NUL-separated six-field records.
func parseHostJobs(root string, b []byte) (map[string]HostJobSummary, error) {
	fields := strings.Split(string(b), "\x00")
	if fields[len(fields)-1] == "" {
		fields = fields[:len(fields)-1]
	}
	if len(fields)%6 != 0 {
		return nil, fmt.Errorf("list jobs tree %s: malformed summary", root)
	}
	out := make(map[string]HostJobSummary, len(fields)/6)
	for i := 0; i < len(fields); i += 6 {
		job, kind, hasEvents, finished, newest, uncertain := fields[i], fields[i+1], fields[i+2], fields[i+3], fields[i+4], fields[i+5]
		if job == "" || len(kind) != 1 || (kind[0] != 'd' && kind[0] != 'l') || (hasEvents != "0" && hasEvents != "1") || (finished != "0" && finished != "1") || (uncertain != "0" && uncertain != "1") {
			return nil, fmt.Errorf("list jobs tree %s: malformed summary %q", root, fields[i:i+6])
		}
		mtime, e := strconv.ParseInt(newest, 10, 64)
		if e != nil {
			return nil, fmt.Errorf("list jobs tree %s: malformed summary", root)
		}
		out[job] = HostJobSummary{Kind: kind[0], HasEvents: hasEvents == "1", Finished: finished == "1", Newest: mtime, NeedsRefresh: uncertain == "1"}
	}
	return out, nil
}

// hashScript reads NUL-separated ./paths on stdin and prints "sha256 ./path"
// records, using sha256sum or macOS shasum. A path that cannot be hashed
// prints "!./path" and exits 0: the runner drops the output of a failed
// command, so the name must travel on stdout for the error to carry it.
const hashScript = `cd "$1" || exit 1
xargs -0 sh -c 'for f; do s=$(sha256sum "$f" 2>/dev/null || shasum -a 256 "$f" 2>/dev/null) || { printf "!%s\0" "$f"; exit 0; }; printf "%s %s\0" "${s%% *}" "$f"; done' sh`

func (a *Archiver) list(ctx context.Context, h reap.Host, dir string) ([]File, error) {
	b, err := a.on(ctx, h.SSH, "", "sh", "-c", listScript, "sh", dir)
	if err != nil {
		return nil, fmt.Errorf("list %s: %w", dir, err)
	}
	return parseFiles(dir, b)
}

func (a *Archiver) refreshList(ctx context.Context, h reap.Host, dir string) ([]File, error) {
	b, err := a.on(ctx, h.SSH, "", "sh", "-c", refreshListScript, "sh", dir)
	if err != nil {
		return nil, fmt.Errorf("list %s: %w", dir, err)
	}
	return parseFiles(dir, b)
}

func parseFiles(dir string, b []byte) ([]File, error) {
	var out []File
	for _, rec := range strings.Split(string(b), "\x00") {
		if rec == "" {
			continue
		}
		parts := strings.SplitN(rec, " ", 4)
		if len(parts) != 4 || len(parts[0]) != 1 || !strings.HasPrefix(parts[3], "./") {
			return nil, fmt.Errorf("list %s: malformed record", dir)
		}
		size, e1 := strconv.ParseInt(parts[1], 10, 64)
		mtime, e2 := strconv.ParseInt(parts[2], 10, 64)
		if e1 != nil || e2 != nil {
			return nil, fmt.Errorf("list %s: malformed record", dir)
		}
		out = append(out, File{Path: strings.TrimPrefix(parts[3], "./"), Size: size, Mtime: mtime, kind: parts[0][0]})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Path < out[j].Path })
	return out, nil
}

// safeName refuses paths whose hash or listing output would be ambiguous:
// sha256sum escapes backslashes and newlines, and records split on NUL.
func safeName(p string) bool {
	return p != "" && utf8.ValidString(p) && !strings.ContainsAny(p, "\\\n\r")
}

var taskID = regexp.MustCompile(`^[1-9][0-9]*$`)

// task reads the hk task id from the job's panewire events: the newest
// job.task_link event wins, with job.claim as a fallback for older jobs.
func (a *Archiver) task(ctx context.Context, h reap.Host, dir string, files []File) (string, error) {
	for _, kind := range []string{"job.task_link", "job.claim"} {
		var names []string
		for _, f := range files {
			if f.kind == 'f' && path.Dir(f.Path) == "events" && strings.HasSuffix(f.Path, "-"+kind+".json") {
				names = append(names, f.Path)
			}
		}
		for i := len(names) - 1; i >= 0; i-- {
			b, err := a.on(ctx, h.SSH, "", "cat", filepath.Join(dir, names[i]))
			if err != nil {
				return "", a.readFailure(names[i], err)
			}
			var v struct {
				Payload struct {
					TaskID json.RawMessage `json:"task_id"`
				} `json:"payload"`
			}
			if json.Unmarshal(b, &v) != nil {
				continue
			}
			id := strings.Trim(string(v.Payload.TaskID), `"`)
			if taskID.MatchString(id) {
				return id, nil
			}
		}
	}
	return "", nil
}

// jobDir reports whether p is a real directory. A symlinked job dir is
// refused: cd and tar would follow it and archive, then the record would
// describe, a directory outside the jobs tree.
func (a *Archiver) jobDir(ctx context.Context, ssh, p string) (string, error) {
	b, err := a.on(ctx, ssh, "", "sh", "-c", `if [ -L "$1" ]; then echo link; elif [ -d "$1" ]; then echo dir; else echo none; fi`, "sh", p)
	if err != nil {
		return "", err
	}
	switch k := strings.TrimSpace(string(b)); k {
	case "link":
		return "", &Skip{"job-dir-symlink"}
	case "dir", "none":
		return k, nil
	}
	return "", fmt.Errorf("check %s: unexpected output", p)
}

func (a *Archiver) exists(ctx context.Context, ssh, p string) (bool, error) {
	b, err := a.on(ctx, ssh, "", "sh", "-c", `test -e "$1" && echo yes || echo no`, "sh", p)
	if err != nil {
		return false, err
	}
	return strings.TrimSpace(string(b)) == "yes", nil
}

// driveRead runs one planner read of a Drive file under its own bound. A read
// that outlives the bound while ctx is still live is a skip of this job, with
// the reason "drive-read-timeout". The run's own deadline or a cancellation
// passes through unchanged, so the run's max_run classification still holds.
func (a *Archiver) driveRead(ctx context.Context, read func(context.Context) error) error {
	d := a.DriveReadTimeout
	if d <= 0 {
		d = DefaultDriveReadTimeout
	}
	rctx, cancel := context.WithTimeout(ctx, d)
	defer cancel()
	err := read(rctx)
	if err != nil && ctx.Err() == nil && rctx.Err() != nil {
		return &Skip{"drive-read-timeout"}
	}
	return err
}

// driveExists is exists under the Drive read bound.
func (a *Archiver) driveExists(ctx context.Context, p string) (bool, error) {
	var done bool
	err := a.driveRead(ctx, func(rctx context.Context) error {
		var err error
		done, err = a.exists(rctx, a.SSH, p)
		return err
	})
	return done, err
}

// driveManifest reads a finished manifest.json under the Drive read bound.
func (a *Archiver) driveManifest(ctx context.Context, mpath string) ([]byte, error) {
	var raw []byte
	err := a.driveRead(ctx, func(rctx context.Context) error {
		var err error
		raw, err = a.on(rctx, a.SSH, "", "cat", mpath)
		if err != nil {
			return a.readFailure(path.Base(mpath), err)
		}
		return nil
	})
	return raw, err
}

const archiveLockTTL = int64(24 * 60 * 60)

// lockGuard serializes every change to the lock, including release. The
// arguments are lock path, guard TTL and a unique owner. A guard is never
// broken by age: its holder may still be alive, and breaking it would let two
// critical sections overlap. A guard held past the TTL is reported as
// "guard-held <guard>" and the script stops; an operator removes it by hand
// once no archive run is live. The EXIT trap removes the guard only while it
// still carries this holder's token. The shell ignores SIGPIPE, so a write to
// a gone stdout (the ssh client closed) fails and the script runs on to its
// EXIT trap; HUP, INT and TERM exit through that trap too. Only SIGKILL, a
// host crash, or a signal between the mkdir and the EXIT trap line can still
// leave a guard. The EXIT trap reads the owner file with `read`, not a command
// substitution: on bash 3.2 (macOS /bin/sh and /bin/bash) a write that failed
// with EPIPE leaves its bytes pending, and a later $( ) captures them, which
// would make the token comparison fail and strand the guard.
const lockGuard = `guard="$1.guard"
trap '' PIPE
trap 'exit 1' HUP INT TERM
now=$(date +%s) || exit 1
tries=0
until mkdir "$guard" 2>/dev/null; do
  held=$(stat -c %Y "$guard" 2>/dev/null || stat -f %m "$guard" 2>/dev/null)
  case "$held" in ''|*[!0-9]*) held= ;; esac
  if [ -n "$held" ] && [ "$((now-held))" -ge "$guard_ttl" ]; then echo "guard-held $guard"; exit 0; fi
  tries=$((tries+1))
  if [ "$tries" -ge 200 ]; then echo busy; exit 0; fi
  sleep 0.05
done
guard_token="$guard_owner.$$.$now"
if ! printf '%s\n' "$guard_token" > "$guard/owner"; then rm -rf "$guard"; echo busy; exit 0; fi
trap 'guard_seen=; IFS= read -r guard_seen 2>/dev/null < "$guard/owner"; [ "$guard_seen" = "$guard_token" ] && rm -rf "$guard"' EXIT
`

// claimScript is one claim attempt. It never moves or removes an existing lock:
// it takes a free lock, reports a live one as busy, and reports an expired one
// as "stale <born> <owner>" so claim can confirm it under the guard in
// reclaimScript. Args: $1 lock dir, $2 locks dir, $3 this claim's owner,
// $4 TTL seconds.
const claimScript = `mkdir -p "$2" || exit 1
guard_ttl="$4"; guard_owner="$3"
` + lockGuard + `
if mkdir "$1" 2>/dev/null; then
  if printf '%s %s\n' "$3" "$now" > "$1/owner"; then echo acquired; else echo busy; fi
  exit 0
fi
old_owner=; born=
if [ -r "$1/owner" ]; then read old_owner born < "$1/owner"; else born=$(stat -c %Y "$1" 2>/dev/null || stat -f %m "$1") || { echo busy; exit 0; }; fi
case "$born" in ''|*[!0-9]*) echo busy; exit 0;; esac
if [ "$((now-born))" -lt "$4" ]; then echo busy; exit 0; fi
echo "stale $born $old_owner"`

// reclaimScript takes the lock's guard, then moves the lock aside with a single
// rename. A rename of a directory is atomic, so only one reclaimer can move a
// given lock, and the moved copy is checked against the expired claim before it
// is removed. A moved copy that is not that claim was a live lock; it is put
// back when the lock path is still free. Args: $1 lock dir, $2 the stale claim's
// owner, $3 its time, $4 this claim's owner, $5 TTL seconds (the age after which
// a held guard is reported, not broken).
const reclaimScript = `guard_ttl="$5"; guard_owner="$4"
` + lockGuard + `take() { mkdir "$1" 2>/dev/null || return 1; printf '%s %s\n' "$2" "$3" > "$1/owner"; }
result=busy
if take "$1" "$4" "$now"; then
  result=acquired
else
  cur_owner=; cur_born=
  if [ -r "$1/owner" ]; then read cur_owner cur_born < "$1/owner"; else cur_born=$(stat -c %Y "$1" 2>/dev/null || stat -f %m "$1"); fi
  case "$cur_born" in ''|*[!0-9]*) ;; *)
    if [ "$cur_owner" = "$2" ] && [ "$cur_born" = "$3" ] && [ "$((now-cur_born))" -ge "$5" ]; then
      parked="$1.reclaim.$4"
      if mv "$1" "$parked" 2>/dev/null; then
        p_owner=; p_born=
        if [ -r "$parked/owner" ]; then read p_owner p_born < "$parked/owner"; else p_born=$(stat -c %Y "$parked" 2>/dev/null || stat -f %m "$parked"); fi
        if [ "$p_owner" = "$2" ] && [ "$p_born" = "$3" ]; then
          if rm -rf "$parked" && take "$1" "$4" "$now"; then result=acquired; fi
        elif [ ! -e "$1" ]; then
          mv "$parked" "$1" 2>/dev/null
        fi
      fi
    fi;;
  esac
fi
echo "$result"`

// claim serializes publication for one task/job destination across hosts.
// Locks live outside the task/job namespace and carry an owner and creation
// time so a later run can reclaim one left by a dead process. Only a lock older
// than archiveLockTTL is reclaimable, and reclaiming it happens under the guard
// in reclaimScript, so one expired lock has exactly one winner and a live lock
// is never moved or removed by another claim. A guard held past the TTL is
// reported as an error and never broken.
var claimSeq uint64

func (a *Archiver) claim(ctx context.Context, dest string) (func(), error) {
	sum := sha256.Sum256([]byte(dest))
	locks := path.Join(a.DriveDir, ".locks")
	lock := path.Join(locks, hex.EncodeToString(sum[:]))
	owner := fmt.Sprintf("%d-%d-%d", time.Now().UnixNano(), os.Getpid(), atomic.AddUint64(&claimSeq, 1))
	ttl := strconv.FormatInt(archiveLockTTL, 10)
	b, err := a.on(ctx, a.SSH, "", "sh", "-c", claimScript, "sh", lock, locks, owner, ttl)
	if err != nil {
		return nil, fmt.Errorf("claim archive destination: %w", err)
	}
	out := strings.TrimRight(string(b), "\n")
	if err := guardHeldError(out); err != nil {
		return nil, err
	}
	if rest, ok := strings.CutPrefix(out, "stale "); ok {
		// rest is "<born> <owner>"; the owner is empty for a lock dir without one.
		born, staleOwner, _ := strings.Cut(rest, " ")
		b, err = a.on(ctx, a.SSH, "", "sh", "-c", reclaimScript, "sh", lock, staleOwner, born, owner, ttl)
		if err != nil {
			return nil, fmt.Errorf("claim archive destination: %w", err)
		}
		out = strings.TrimRight(string(b), "\n")
		if err := guardHeldError(out); err != nil {
			return nil, err
		}
	}
	if out != "acquired" {
		return nil, &Skip{"archive-lock-busy"}
	}
	return func() {
		_, _ = a.on(context.Background(), a.SSH, "", "sh", "-c", `guard_ttl="$3"; guard_owner="$2"
`+lockGuard+`if [ -r "$1/owner" ]; then read current created < "$1/owner"; if [ "$current" = "$2" ]; then rm -rf "$1"; fi; fi`, "sh", lock, owner, ttl)
	}, nil
}

// guardHeldError turns a "guard-held" reply into an error. It is not a busy
// skip: the guard's holder may still be alive, so the guard stays until an
// operator removes it.
func guardHeldError(out string) error {
	guard, ok := strings.CutPrefix(out, "guard-held ")
	if !ok {
		return nil
	}
	return fmt.Errorf("archive lock guard %s is held past %d s; once no archive run is live, remove it by hand (rm -r) and rerun", guard, archiveLockTTL)
}

func (a *Archiver) existingManifest(ctx context.Context, p *Plan) (bool, error) {
	mpath := path.Join(p.Dest, "manifest.json")
	done, err := a.driveExists(ctx, mpath)
	if err != nil || !done {
		return done, err
	}
	raw, err := a.driveManifest(ctx, mpath)
	if err != nil {
		return false, err
	}
	var m manifest
	if json.Unmarshal(raw, &m) != nil {
		return false, &Skip{"drive-dir-exists"}
	}
	filtered, ok := m.matches(p, a.CachePaths)
	if !ok {
		return false, &Skip{"drive-dir-exists"}
	}
	p.Resume, p.done, p.doneRaw, p.doneView = true, &m, raw, filtered
	return true, nil
}

// Jobs returns h.Jobs as an absolute path on its own host. Every path is
// passed to the host shell quoted, and a quoted ~ never expands, so a leading
// ~/ is replaced with that host's $HOME here. config.Load already refuses ~
// for ssh hosts; this keeps callers that build a Host themselves safe too.
func (a *Archiver) Jobs(ctx context.Context, h reap.Host) (string, error) {
	j := h.Jobs
	if j == "~" || strings.HasPrefix(j, "~/") {
		b, err := a.on(ctx, h.SSH, "", "sh", "-c", `printf '%s' "$HOME"`)
		if err != nil {
			return "", fmt.Errorf("%s: resolve $HOME: %w", h.Name, err)
		}
		home := strings.TrimSpace(string(b))
		if !path.IsAbs(home) {
			return "", fmt.Errorf("%s: $HOME is not an absolute path", h.Name)
		}
		j = path.Join(home, strings.TrimPrefix(j, "~"))
	}
	if !path.IsAbs(j) || path.Clean(j) == "/" {
		return "", &Skip{"jobs-dir-not-absolute"}
	}
	return path.Clean(j), nil
}

// Plan lists one job dir read-only and decides what moves where. A refusal is
// returned as *Skip.
func (a *Archiver) Plan(ctx context.Context, h reap.Host, job string) (*Plan, error) {
	switch {
	case h.Jobs == "":
		return nil, &Skip{"jobs-dir-unset"}
	case !reap.ValidJobName(job):
		return nil, &Skip{"job-name-invalid"}
	case ExcludedName(a.Exclude, job):
		return nil, &Skip{"excluded-name"}
	}
	jobs, err := a.Jobs(ctx, h)
	if err != nil {
		return nil, err
	}
	dir := path.Join(jobs, job)
	kind, err := a.jobDir(ctx, h.SSH, dir)
	if err != nil {
		return nil, err
	}
	if kind != "dir" {
		return nil, &Skip{"job-gone"}
	}
	files, err := a.list(ctx, h, dir)
	if err != nil {
		return nil, err
	}
	hasEvents, err := a.exists(ctx, h.SSH, path.Join(dir, "events"))
	if err != nil {
		return nil, err
	}
	if hasEvents && !finished(files) {
		return nil, &Skip{"not-finished"}
	}
	return a.planListed(ctx, h, job, dir, files)
}

// RefreshJob rechecks a preliminarily eligible host-scan job immediately
// before planning, so a job that restarted after HostJobs cannot use stale
// completion or age metadata to publish an archive.
func (a *Archiver) RefreshJob(ctx context.Context, h reap.Host, job, dir string) ([]File, string, int64, error) {
	kind, err := a.jobDir(ctx, h.SSH, dir)
	if err != nil {
		return nil, "", 0, err
	}
	if kind != "dir" {
		reason, newest := HostSkipReason(HostJobSummary{})
		return nil, reason, newest, nil
	}
	files, err := a.refreshList(ctx, h, dir)
	if err != nil {
		return nil, "", 0, err
	}
	hasEvents, err := a.exists(ctx, h.SSH, path.Join(dir, "events"))
	if err != nil {
		return nil, "", 0, err
	}
	summary := HostJobSummary{Kind: 'd', HasEvents: hasEvents, Finished: finished(files)}
	for _, f := range files {
		if f.Mtime > summary.Newest {
			summary.Newest = f.Mtime
		}
	}
	reason, newest := HostSkipReason(summary)
	return files, reason, newest, nil
}

// DropInfo returns file totals only for a job tree containing regular files
// and directories, with no git metadata. Drop rechecks the listing at delete.
func (a *Archiver) DropInfo(ctx context.Context, h reap.Host, dir string) (int, int64, []File, error) {
	git, err := a.on(ctx, h.SSH, "", "sh", "-c", `find "$1" -name .git -print -quit`, "sh", dir)
	if err != nil {
		return 0, 0, nil, err
	}
	if len(bytes.TrimSpace(git)) != 0 {
		return 0, 0, nil, &Skip{"drop-git-checkout"}
	}
	files, err := a.refreshList(ctx, h, dir)
	if err != nil {
		return 0, 0, nil, err
	}
	hasEvents, err := a.exists(ctx, h.SSH, path.Join(dir, "events"))
	if err != nil {
		return 0, 0, nil, err
	}
	if hasEvents && !finished(files) {
		return 0, 0, nil, &Skip{"not-finished"}
	}
	var bytes int64
	for _, f := range files {
		if f.kind != 'f' || hasGitSegment(f.Path) {
			return 0, 0, nil, &Skip{"drop-unsafe-tree"}
		}
		bytes += f.Size
	}
	return len(files), bytes, files, nil
}

func hasGitSegment(p string) bool {
	for _, part := range strings.Split(p, "/") {
		if part == ".git" {
			return true
		}
	}
	return false
}

// Drop deletes a previously classified tree only if the listing is unchanged.
func (a *Archiver) Drop(ctx context.Context, h reap.Host, dir string, files []File) error {
	again, err := a.refreshList(ctx, h, dir)
	if err != nil {
		return err
	}
	if len(again) != len(files) {
		return &Skip{"job-changed"}
	}
	for i := range files {
		if again[i].Path != files[i].Path || again[i].Size != files[i].Size || again[i].Mtime != files[i].Mtime || again[i].kind != files[i].kind {
			return &Skip{"job-changed"}
		}
	}
	if !path.IsAbs(dir) {
		return errors.New("drop path is not absolute")
	}
	_, err = a.on(ctx, h.SSH, "", "sh", "-c", `
rm -rf "$1" || {
	# chmod never follows symlinks; find does not descend through symlinks.
	# Restore owner write/search only within the checked job tree, then retry.
	chmod u+rwx "$1" &&
	find "$1" -type d -exec chmod u+rwx {} \; &&
	find "$1" ! -type l -type f -exec chmod u+rw {} + &&
	rm -rf "$1"
}
`, "sh", dir)
	return err
}

// PlanListed performs the expensive planning from refreshed listing metadata at an already-resolved job
// path, avoiding another remote tilde expansion for eligible jobs.
func (a *Archiver) PlanListed(ctx context.Context, h reap.Host, job, dir string, files []File) (*Plan, error) {
	return a.planListed(ctx, h, job, dir, files)
}

func (a *Archiver) planListed(ctx context.Context, h reap.Host, job, dir string, files []File) (*Plan, error) {
	checkouts, err := gitCheckouts(ctx, a, h, dir)
	if err != nil {
		return nil, err
	}
	if hold := a.hold(ctx, h, job, dir, files, checkouts, nil); hold != nil {
		return nil, hold
	}
	// A .git entry at the job root makes the whole job dir a checkout. There
	// is no safe archive subset to infer, so keep the source for explicit cleanup.
	if checkouts["."] {
		return nil, &Skip{"job-root-git-checkout"}
	}
	p := &Plan{Action: "archive-plan", Job: job, Host: h.Name, Dir: dir, Delete: dir, host: h, entries: files,
		Move: []string{}, Text: []string{}, Excluded: []string{}, ExcludedEntries: []Exclusion{}, Skipped: []string{}, AppleDouble: []string{}, textSnapshots: map[string][]byte{}}
	for checkout := range checkouts {
		p.checkouts = append(p.checkouts, checkout)
		count := 0
		for _, f := range files {
			if f.Path == checkout || strings.HasPrefix(f.Path, checkout+"/") {
				count++
			}
		}
		p.ExcludedEntries = append(p.ExcludedEntries, Exclusion{Path: checkout, Reason: "git-tracked", Files: count})
	}
	sort.Strings(p.checkouts)
	if p.checkoutRoots, err = a.checkoutRoots(ctx, h.SSH, dir, p.checkouts); err != nil {
		return nil, err
	}
	sort.Slice(p.ExcludedEntries, func(i, j int) bool { return p.ExcludedEntries[i].Path < p.ExcludedEntries[j].Path })
	var marked bool
	for _, f := range files {
		if f.kind == 'f' && f.Path == keepWholeMarker {
			marked = true
		}
		if f.Mtime > p.Newest {
			p.Newest = f.Mtime
		}
	}
	// The destination and any finished manifest are read before the entries
	// are classified: a resumed archive's manifest says which media was
	// copied, and that decides how the media is split below.
	if p.Task, err = a.task(ctx, h, dir, files); err != nil {
		return nil, err
	}
	if p.Task == "" {
		p.Dest = path.Join(a.DriveDir, "no-task", time.Unix(p.Newest, 0).UTC().Format("2006-01"), h.Name+"-"+job)
	} else {
		p.Dest = path.Join(a.DriveDir, "tasks", p.Task, job)
	}
	mpath := path.Join(p.Dest, "manifest.json")
	written, err := a.driveExists(ctx, mpath)
	if err != nil {
		return nil, err
	}
	var prior *manifest
	var priorRaw []byte
	if written {
		// manifest.json is written last, after the hk comment, so it marks a
		// finished archive. Only the same job with the same files may resume
		// to the delete; anything else never overwrites it.
		priorRaw, err = a.driveManifest(ctx, mpath)
		if err != nil {
			return nil, err
		}
		var m manifest
		if json.Unmarshal(priorRaw, &m) != nil {
			return nil, &Skip{"drive-dir-exists"}
		}
		prior = &m
	}
	rules := a.rebuildableRules(files, checkouts, prior)
	p.ExcludedEntries = append(p.ExcludedEntries, rules.exclusions(a, files, checkouts)...)
	sort.Slice(p.ExcludedEntries, func(i, j int) bool { return p.ExcludedEntries[i].Path < p.ExcludedEntries[j].Path })
	omit := a.OmitMedia && !a.keepWhole(job, files)
	// Every entry is classified before any content is read, so the job's text
	// candidates go to the host as one read. The exclusion entries and the
	// move list are still built in listing order below, once the read has
	// judged each body.
	type decision struct {
		file        File
		reason      string // exclusion reason; empty when the entry is archived
		skip        bool   // non-regular entry, named in Skipped
		appleDouble bool   // macOS metadata, named in AppleDouble
		omitted     bool   // media left on the job host, named in OmittedMedia
		move        bool   // copied to Drive
		text        bool   // content read and inspected
	}
	var metadata []string
	var decisions []decision
	var candidates []File
	for _, f := range files {
		d := decision{file: f}
		switch {
		case !safeName(f.Path):
			return nil, &Skip{"unsafe-file-name"}
		case f.Path == "manifest.json":
			// The archive's own manifest goes there; never overwrite one.
			return nil, &Skip{"manifest-collision"}
		case inCheckout(f.Path, checkouts):
			continue
		case rules.covers(a, f.Path):
			continue
		case Credential(f.Path):
			d.reason = "credential-path"
			p.Excluded = append(p.Excluded, f.Path)
		case f.kind != 'f':
			// Symlinks and special files are not copied: following a link
			// could archive a secret that lives outside the job dir.
			d.skip = true
		case appleDouble(f.Path):
			// macOS writes ._X beside X. Copied to a Drive folder, a ._X
			// whose X is absent can fold into X's metadata and vanish.
			d.reason, d.appleDouble = "appledouble", true
		case rules.lockRule && emptyLockFile(f):
			// A lock or count file with no bytes carries no state worth a copy.
			metadata = append(metadata, f.Path)
			p.EmptyLockFiles++
			continue
		case omit && isMedia(f) && !manifestCopies(prior, f.Path):
			// Media stays on the job host and leaves with the folder. A
			// resumed archive that copied this file keeps it copied.
			d.omitted = true
		case a.DriveMaxFileBytes > 0 && f.Size > a.DriveMaxFileBytes:
			d.reason = "oversized"
			p.Oversized = append(p.Oversized, f)
			p.OversizedBytes += f.Size
		default:
			d.move = true
			if text(f, a.TextMax) {
				d.text = true
				candidates = append(candidates, f)
			}
		}
		decisions = append(decisions, d)
	}
	bodies, err := a.readText(ctx, h.SSH, dir, candidates)
	if err != nil {
		return nil, err
	}
	for _, d := range decisions {
		switch {
		case d.omitted:
			p.OmittedMedia = append(p.OmittedMedia, d.file)
			p.OmittedMediaBytes += d.file.Size
		case d.skip:
			p.Skipped = append(p.Skipped, d.file.Path)
			p.ExcludedEntries = append(p.ExcludedEntries, Exclusion{Path: d.file.Path, Reason: "non-regular"})
		case d.reason != "":
			if d.appleDouble {
				metadata = append(metadata, d.file.Path)
				p.AppleDouble = append(p.AppleDouble, d.file.Path)
			}
			p.ExcludedEntries = append(p.ExcludedEntries, Exclusion{Path: d.file.Path, Reason: d.reason})
		case d.move:
			if d.text {
				body := bodies[d.file.Path]
				if int64(len(body)) != d.file.Size {
					return nil, &Skip{"job-changed"}
				}
				if name := secretPattern(body); name != "" {
					p.ExcludedEntries = append(p.ExcludedEntries, Exclusion{Path: d.file.Path, Reason: "secret-like:" + name})
					continue
				}
				p.Text = append(p.Text, d.file.Path)
				p.textSnapshots[d.file.Path] = body
			}
			p.Move = append(p.Move, d.file.Path)
			p.Files++
			p.Bytes += d.file.Size
		}
	}
	// KEEP-WHOLE releases copied matches and metadata omitted by the
	// planner. Other exclusions, including text inspection failures, still hold.
	if marked && len(a.HoldFiles) > 0 {
		planned := p.Move
		if len(metadata) > 0 {
			planned = append(metadata, p.Move...)
			sort.Strings(planned)
		}
		if hold := a.hold(ctx, h, job, dir, files, checkouts, planned); hold != nil {
			return nil, hold
		}
	}
	if len(p.Oversized) > 0 {
		paths := filePaths(p.Oversized)
		p.oversizedHashes, err = a.hashes(ctx, h.SSH, dir, paths)
		if err != nil {
			return nil, err
		}
	}
	if prior != nil {
		filtered, ok := prior.matches(p, a.CachePaths)
		if !ok {
			return nil, &Skip{"drive-dir-exists"}
		}
		p.Resume, p.done, p.doneRaw, p.doneView = true, prior, priorRaw, filtered
	}
	p.Pack = a.packs(p, marked, prior)
	return p, nil
}

// appleDouble reports whether the base name of a job-relative path starts with
// "._", the AppleDouble metadata file macOS writes beside every file it tags.
func appleDouble(p string) bool {
	return strings.HasPrefix(path.Base(p), "._")
}

func finished(files []File) bool {
	type event struct {
		seq  int
		kind string
	}
	var events []event
	for _, f := range files {
		if f.kind != 'f' || path.Dir(f.Path) != "events" {
			continue
		}
		base := path.Base(f.Path)
		parts := strings.SplitN(base, "-", 2)
		if len(parts) != 2 || len(parts[0]) != 5 {
			continue
		}
		seq, err := strconv.Atoi(parts[0])
		if err != nil {
			continue
		}
		if !strings.HasSuffix(parts[1], ".json") {
			continue
		}
		kind := strings.TrimSuffix(parts[1], ".json")
		events = append(events, event{seq, kind})
	}
	sort.Slice(events, func(i, j int) bool { return events[i].seq < events[j].seq })
	terminal, terminalSeq, startSeq, cleanupSeq := false, -1, -1, -1
	for _, e := range events {
		switch e.kind {
		case "job.completed", "job.lost", "job.revoked", "job.reaped":
			terminal, terminalSeq = true, e.seq
		case "job.claim", "job.claimed", "job.reclaim", "job.spawned", "job.joined", "job.placement":
			startSeq = e.seq
		case "job.cleanup_pending":
			cleanupSeq = e.seq
		}
	}
	if terminal && terminalSeq > startSeq && terminalSeq > cleanupSeq {
		return true
	}
	landed, neverLandedSeq := false, -1
	for _, e := range events {
		switch e.kind {
		case "job.spawned", "job.joined":
			landed = true
			neverLandedSeq = -1
		case "quota_pool.release", "job.spawn_retryable":
			neverLandedSeq = e.seq
		case "job.claim", "job.claimed", "job.reclaim", "job.placement":
			neverLandedSeq = -1
		}
	}
	return !landed && neverLandedSeq > startSeq && neverLandedSeq > cleanupSeq
}

// HostSkipReason applies the archive-jobs checks that can be decided from a
// host-wide listing. newest is zero when the job has no non-directory entries.
func HostSkipReason(job HostJobSummary) (reason string, newest int64) {
	if job.Kind == 'l' {
		return "job-dir-symlink", 0
	}
	if job.Kind != 'd' {
		return "job-gone", 0
	}
	if job.NeedsRefresh {
		return "", 0
	}
	if job.HasEvents && !job.Finished {
		return "not-finished", 0
	}
	return "", job.Newest
}

func (m *manifest) matches(p *Plan, cachePaths []string) (*manifest, bool) {
	files := make([]File, 0, len(m.Files))
	for _, f := range m.Files {
		if !isCachePath(f.Path, cachePaths) {
			files = append(files, f)
		}
	}
	filterPaths := func(paths []string) []string {
		filtered := make([]string, 0, len(paths))
		for _, name := range paths {
			if !isCachePath(name, cachePaths) {
				filtered = append(filtered, name)
			}
		}
		return filtered
	}
	excluded := filterPaths(m.Excluded)
	skipped := filterPaths(m.Skipped)
	appleDouble := filterPaths(m.AppleDouble)
	oversized := make([]File, 0, len(m.Oversized))
	for _, f := range m.Oversized {
		if !isCachePath(f.Path, cachePaths) {
			oversized = append(oversized, f)
		}
	}
	omitted := make([]File, 0, len(m.OmittedMedia))
	var omittedBytes int64
	for _, f := range m.OmittedMedia {
		if !isCachePath(f.Path, cachePaths) {
			omitted = append(omitted, f)
			omittedBytes += f.Size
		}
	}
	if m.Job != p.Job || m.Host != p.Host || m.Task != p.Task || len(files) != len(p.Move) || len(oversized) != len(p.Oversized) || !sameStrings(excluded, p.Excluded) || !sameStrings(skipped, p.Skipped) || !sameStrings(appleDouble, p.AppleDouble) || !sameSizedFiles(omitted, p.OmittedMedia) {
		return nil, false
	}
	// The directories left out and the lock count are part of what the record
	// says was left out, so a resume must find the same ones.
	if m.EmptyLockFiles != p.EmptyLockFiles || !sameExclusions(detectedEntries(m.ExcludedEntries), detectedEntries(p.ExcludedEntries)) {
		return nil, false
	}
	for i, f := range oversized {
		if f.Path != p.Oversized[i].Path || f.Size != p.Oversized[i].Size || f.SHA256 == "" || f.SHA256 != p.oversizedHashes[f.Path] {
			return nil, false
		}
	}
	size := map[string]int64{}
	for _, f := range p.entries {
		size[f.Path] = f.Size
	}
	for i, f := range files {
		if f.Path != p.Move[i] || f.Size != size[f.Path] || len(f.SHA256) != 64 {
			return nil, false
		}
	}
	filtered := *m
	filtered.Files = files
	filtered.Oversized = oversized
	filtered.OmittedMedia = omitted
	filtered.OmittedMediaBytes = omittedBytes
	filtered.Excluded = excluded
	filtered.Skipped = skipped
	filtered.AppleDouble = appleDouble
	filtered.TotalBytes = 0
	for _, f := range files {
		filtered.TotalBytes += f.Size
	}
	return &filtered, true
}

// sameSizedFiles compares two lists by path and size; sha256 is not part of it.
func sameSizedFiles(a, b []File) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Path != b[i].Path || a[i].Size != b[i].Size {
			return false
		}
	}
	return true
}

func sameStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func listInput(paths []string) string {
	var b strings.Builder
	for _, p := range paths {
		b.WriteString("./")
		b.WriteString(p)
		b.WriteByte(0)
	}
	return b.String()
}

func (a *Archiver) hashes(ctx context.Context, ssh, dir string, paths []string) (map[string]string, error) {
	b, err := a.on(ctx, ssh, listInput(paths), "sh", "-c", hashScript, "sh", dir)
	if err != nil {
		return nil, fmt.Errorf("sha256 %s: %w", dir, err)
	}
	want := map[string]bool{}
	for _, p := range paths {
		want[p] = true
	}
	out := map[string]string{}
	for _, rec := range strings.Split(string(b), "\x00") {
		if rec == "" {
			continue
		}
		if bad, failed := strings.CutPrefix(rec, "!"); failed {
			return nil, fmt.Errorf("sha256 %s: cannot hash %s", dir, fleetevent.Redact(strings.TrimPrefix(bad, "./")))
		}
		sum, p, ok := strings.Cut(rec, " ")
		p = strings.TrimPrefix(p, "./")
		switch {
		case !ok || len(sum) != 64:
			return nil, fmt.Errorf("sha256 %s: malformed record", dir)
		case !want[p]:
			return nil, fmt.Errorf("sha256 %s: unexpected record for %s", dir, p)
		case out[p] != "":
			return nil, fmt.Errorf("sha256 %s: duplicate record for %s", dir, p)
		}
		out[p] = sum
	}
	// Fail closed: every requested file must have exactly one hash.
	if len(out) != len(want) {
		return nil, fmt.Errorf("sha256 %s: %d of %d files hashed", dir, len(out), len(want))
	}
	return out, nil
}

// readText reads every text candidate of one job with one host command: the
// listed paths go to tar on stdin, NUL-separated, so spaces, unicode and
// leading dashes need no quoting and the command count does not grow with the
// file count. COPYFILE_DISABLE keeps macOS tar from adding ._ entries.
func (a *Archiver) readText(ctx context.Context, ssh, dir string, files []File) (map[string][]byte, error) {
	if len(files) == 0 {
		return map[string][]byte{}, nil
	}
	b, err := a.on(ctx, ssh, listInput(filePaths(files)), "env", "COPYFILE_DISABLE=1", "tar", "-C", dir, "--null", "-T", "-", "-cf", "-")
	if err != nil {
		if exitCode(err) == 1 {
			if rel, ok := a.unreadableText(ctx, ssh, dir, files); ok {
				return nil, &Unreadable{Path: rel, Err: errors.New("cat exit status 1")}
			}
		}
		return nil, fmt.Errorf("read %s: %w", dir, err)
	}
	return parseText(dir, files, b)
}

// unreadableProbeTimeout bounds the one remote command that names an
// unreadable text candidate after a failed batch read.
const unreadableProbeTimeout = time.Minute

// unreadableProbeScript runs under sh -c with the job dir as $1 and one
// job-relative path per stdin line. It cats each path and prints the first
// failing one as "<status> <path>", exiting 0; a clean run prints nothing.
// Only POSIX sh features are used, so dash and bash hosts run it alike.
const unreadableProbeScript = `cd "$1" || exit 2
while IFS= read -r p; do
  cat -- "$p" >/dev/null 2>&1
  rc=$?
  if [ "$rc" -ne 0 ]; then printf '%s %s\n' "$rc" "$p"; exit 0; fi
done
`

// unreadableText names the candidate a failed batch read could not open, with
// one remote command rather than a bisection of the batch. Only a cat that
// exits exactly 1 on a candidate the batch listed confirms it as unreadable;
// no answer, any other status, a probe failure or a name that needs a newline
// to list keeps the batch error as a run error.
func (a *Archiver) unreadableText(ctx context.Context, ssh, dir string, files []File) (string, bool) {
	paths := filePaths(files)
	known := make(map[string]bool, len(paths))
	for _, p := range paths {
		if strings.Contains(p, "\n") {
			return "", false
		}
		known[p] = true
	}
	pctx, cancel := context.WithTimeout(ctx, unreadableProbeTimeout)
	defer cancel()
	out, err := a.on(pctx, ssh, strings.Join(paths, "\n")+"\n", "sh", "-c", unreadableProbeScript, "sh", dir)
	if err != nil {
		return "", false
	}
	line, ok := strings.CutSuffix(string(out), "\n")
	if !ok {
		return "", false
	}
	status, rel, ok := strings.Cut(line, " ")
	if !ok || status != "1" || !known[rel] {
		return "", false
	}
	return rel, true
}

// readFailure classifies a single-file read: a cat that exits exactly 1 is an
// unreadable file, and any other failure stays a run error.
func (a *Archiver) readFailure(rel string, err error) error {
	if exitCode(err) != 1 {
		return err
	}
	return &Unreadable{Path: rel, Err: err}
}

// exitCode returns the exit status of a command that ran and exited with one,
// found through the runner's wrapping, or -1 when err carries none (a start,
// transport or context failure). Callers compare the number; no message is
// parsed.
func exitCode(err error) int {
	var coded interface{ ExitCode() int }
	if errors.As(err, &coded) {
		return coded.ExitCode()
	}
	return -1
}

// parseText maps a tar stream's regular entries to their bytes. A candidate
// the stream does not carry could not be read, and is reported like the
// single-file read it replaces. Each entry is read only up to the size the
// listing recorded, so a file that grew cannot allocate without bound.
func parseText(dir string, files []File, b []byte) (map[string][]byte, error) {
	size := make(map[string]int64, len(files))
	for _, f := range files {
		size[f.Path] = f.Size
	}
	out := make(map[string][]byte, len(files))
	tr := tar.NewReader(bytes.NewReader(b))
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", dir, err)
		}
		name := strings.TrimPrefix(path.Clean(hdr.Name), "./")
		want, ok := size[name]
		if !ok || hdr.Typeflag != tar.TypeReg {
			continue
		}
		body, err := io.ReadAll(io.LimitReader(tr, want+1))
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", name, err)
		}
		out[name] = body
	}
	for _, f := range files {
		if _, ok := out[f.Path]; !ok {
			return nil, fmt.Errorf("read %s: not in stream", fleetevent.Redact(f.Path))
		}
	}
	return out, nil
}

// copy streams uncaptured regular files as an uncompressed tar from the job
// host and writes inspected text snapshots directly to dest, a directory on the
// archive host that errors call what. COPYFILE_DISABLE keeps macOS tar from
// adding ._ metadata entries.
func (a *Archiver) copy(ctx context.Context, p *Plan, dest, what string) error {
	snapshots := map[string]bool{}
	for _, name := range p.Text {
		snapshots[name] = true
	}
	var bulk []string
	for _, name := range p.Move {
		if !snapshots[name] {
			bulk = append(bulk, name)
		}
	}
	if len(bulk) > 0 {
		prod := wrap(p.host.SSH, []string{"env", "COPYFILE_DISABLE=1", "tar", "-C", p.Dir, "--null", "-T", "-", "-cf", "-"})
		cons := wrap(a.SSH, []string{"sh", "-c", `mkdir -p "$1" && tar -C "$1" -xf -`, "sh", dest})
		script := "set -o pipefail; " + reap.Join(prod) + " | " + reap.Join(cons)
		if _, err := a.Runner.Run(ctx, "bash", []string{"-c", script}, listInput(bulk), ""); err != nil {
			return fmt.Errorf("copy to %s: %w", what, err)
		}
	}
	if len(p.Text) == 0 {
		return nil
	}
	body, err := textArchive(p)
	if err != nil {
		return err
	}
	if _, err := a.on(ctx, a.SSH, string(body), "sh", "-c", writeTextScript, "sh", dest); err != nil {
		return fmt.Errorf("copy inspected files to %s: %w", what, err)
	}
	return nil
}

// textArchive packs every inspected snapshot of one job as a tar stream in
// plan order, so one command can write them all. Each entry keeps its source
// mtime, as the bulk tar path does.
func textArchive(p *Plan) ([]byte, error) {
	mtime := make(map[string]int64, len(p.entries))
	for _, f := range p.entries {
		mtime[f.Path] = f.Mtime
	}
	var b bytes.Buffer
	tw := tar.NewWriter(&b)
	for _, name := range p.Text {
		body := p.textSnapshots[name]
		hdr := &tar.Header{Name: name, Mode: 0o644, Size: int64(len(body)), ModTime: time.Unix(mtime[name], 0), Typeflag: tar.TypeReg}
		if err := tw.WriteHeader(hdr); err != nil {
			return nil, fmt.Errorf("pack inspected file %s: %w", name, err)
		}
		if _, err := tw.Write(body); err != nil {
			return nil, fmt.Errorf("pack inspected file %s: %w", name, err)
		}
	}
	if err := tw.Close(); err != nil {
		return nil, fmt.Errorf("pack inspected files: %w", err)
	}
	return b.Bytes(), nil
}

// writeTextScript unpacks the tar on stdin into a unique staging directory
// beside the destination and renames each file into place. The destination
// claim makes it safe to clean stale stages from a crashed prior run. Arg: $1
// destination.
const writeTextScript = `dest="$1"
parent=$(dirname "$dest")
base=$(basename "$dest")
mkdir -p "$parent" "$dest" || exit 1
for stale in "$parent/.$base.text-stage."*; do
  [ -d "$stale" ] || continue
  rm -rf "$stale" || exit 1
done
stage=$(mktemp -d "$parent/.$base.text-stage.XXXXXX") || exit 1
cleanup() { rm -rf "$stage"; }
trap cleanup EXIT HUP INT TERM
tar -xf - -C "$stage" || exit 1
export dest stage
find "$stage" ! -type d -print0 | xargs -0 sh -c '
for f; do
  rel=${f#"$stage"/}
  case "$rel" in ""|/*|..|../*|*/..|*/../*) exit 1;; esac
  mkdir -p "$dest/$(dirname "$rel")" || exit 1
  mv -f "$f" "$dest/$rel" || exit 1
done' sh`

// manifest is written beside the archived files.
type manifest struct {
	Version         int         `json:"version"`
	Job             string      `json:"job"`
	Host            string      `json:"host"`
	Task            string      `json:"task"`
	Source          string      `json:"source"`
	SourceInstance  string      `json:"source_instance,omitempty"`
	ArchivedAt      string      `json:"archived_at"`
	Files           []File      `json:"files"`
	TotalBytes      int64       `json:"total_bytes"`
	Oversized       []File      `json:"oversized,omitempty"`
	Excluded        []string    `json:"excluded"`
	ExcludedEntries []Exclusion `json:"excluded_entries,omitempty"`
	Skipped         []string    `json:"skipped"`
	AppleDouble     []string    `json:"appledouble"`
	Retained        []Retention `json:"retained,omitempty"`
	// OmittedMedia lists the media left on the job host (path and size only).
	OmittedMedia      []File `json:"omitted_media,omitempty"`
	OmittedMediaBytes int64  `json:"omitted_media_bytes,omitempty"`
	// EmptyLockFiles counts the zero-byte lock and count files left out; absent when 0.
	EmptyLockFiles int `json:"empty_lock_files,omitempty"`
	// Pack records the job.tar.gz of a packed job (version 3), whose Files are
	// inside it; a plain job's manifest has none.
	Pack *packFile `json:"pack,omitempty"`
}

// commentFiles bounds the per-file sha256 list in the hk comment; the full
// list is always in manifest.json.
const commentFiles = 200
const maxHKCommentBytes = 64 << 10

const commentTruncationNotice = "\n[comment details truncated; complete file lists are in manifest.json]\n"

// comment is the task comment; more lines are added before it is bounded.
func comment(p *Plan, more ...string) string {
	var b strings.Builder
	if p.Task == "" {
		fmt.Fprintf(&b, "mergewake archived job %s to Drive: %s\nrecord: archive/no-task/%s-%s\n", p.Job, p.Dest, p.Host, p.Job)
	} else {
		fmt.Fprintf(&b, "mergewake archived job %s to Drive: %s\nrecord: archive/%s/%s\n", p.Job, p.Dest, p.Task, p.Job)
	}
	if len(p.OmittedMedia) > 0 {
		fmt.Fprintf(&b, "omitted_media: %d files %d bytes\n", len(p.OmittedMedia), p.OmittedMediaBytes)
	}
	for _, line := range more {
		b.WriteString(line)
	}
	return boundComment(b.String())
}

func boundComment(s string) string {
	if len(s) <= maxHKCommentBytes {
		return s
	}
	limit := maxHKCommentBytes - len(commentTruncationNotice)
	for limit > 0 && !utf8.ValidString(s[:limit]) {
		limit--
	}
	return s[:limit] + commentTruncationNotice
}

func filePaths(files []File) []string {
	paths := make([]string, len(files))
	for i, f := range files {
		paths[i] = f.Path
	}
	return paths
}

func sumFileBytes(files []File) int64 {
	var total int64
	for _, f := range files {
		total += f.Size
	}
	return total
}

func snapshotSHA(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// checkoutSafety checks Git state immediately before source deletion.
func (a *Archiver) checkoutSafety(ctx context.Context, p *Plan) ([]Retention, error) {
	var retained []Retention
	for _, checkout := range p.checkouts {
		dir := path.Join(p.Dir, checkout)
		b, err := a.on(ctx, p.host.SSH, "", "sh", "-c", `
set -eu
expected=$(CDPATH= cd "$1" && pwd -P) || { echo git-error; exit 0; }
GIT_CEILING_DIRECTORIES=$(dirname "$expected")
export GIT_CEILING_DIRECTORIES
top=$(git -C "$expected" rev-parse --show-toplevel 2>/dev/null) || { echo git-error; exit 0; }
[ "$top" = "$expected" ] || { echo git-error; exit 0; }
status=$(git -C "$expected" status --porcelain --untracked-files=all 2>/dev/null) || { echo git-error; exit 0; }
[ -z "$status" ] || { echo dirty; exit 0; }
stash=$(git -C "$expected" stash list 2>/dev/null) || { echo git-error; exit 0; }
[ -z "$stash" ] || { echo stash; exit 0; }
unpushed=$(git -C "$expected" rev-list --all --not --remotes 2>/dev/null) || { echo git-error; exit 0; }
[ -z "$unpushed" ] || { echo unpushed; exit 0; }
echo safe
`, "sh", dir)
		reason := strings.TrimSpace(string(b))
		if err != nil || (reason != "safe" && reason != "dirty" && reason != "stash" && reason != "unpushed" && reason != "git-error") {
			reason = "git-error"
		}
		if reason != "safe" {
			retained = append(retained, Retention{Path: checkout, Class: "checkout-unsafe", Reason: reason})
		}
	}
	return retained, nil
}

func sameRetained(a, b []Retention) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func (a *Archiver) publish(ctx context.Context, p *Plan, m *manifest, addComment bool) (string, error) {
	mb, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return "", err
	}
	mb = append(mb, '\n')
	sum := sha256.Sum256(mb)
	manifestSHA := hex.EncodeToString(sum[:])
	var summary strings.Builder
	fmt.Fprintf(&summary, "job: %s\ntask: %s\ndrive_dir: %s\nmanifest_sha256: %s\nfiles: %d\ntotal_bytes: %d\n", p.Job, p.Task, p.Dest, manifestSHA, len(m.Files), m.TotalBytes)
	if len(m.OmittedMedia) > 0 {
		fmt.Fprintf(&summary, "omitted_media: %d files %d bytes\n", len(m.OmittedMedia), m.OmittedMediaBytes)
	}
	if m.EmptyLockFiles > 0 {
		fmt.Fprintf(&summary, "empty_lock_files: %d\n", m.EmptyLockFiles)
	}
	var packed []string
	if m.Pack != nil {
		packed = append(packed, packLine(m.Pack))
		summary.WriteString(packed[0])
	}
	fmt.Fprintf(&summary, "excluded (%d):\n", len(m.ExcludedEntries))
	for _, x := range m.ExcludedEntries {
		fmt.Fprintf(&summary, "- %s %s", x.Path, x.Reason)
		if x.Files > 0 {
			fmt.Fprintf(&summary, " files=%d", x.Files)
		}
		if x.State != "" {
			fmt.Fprintf(&summary, " state=%s", x.State)
		}
		summary.WriteByte('\n')
	}
	key := "archive/" + p.Task + "/" + p.Job
	if p.Task == "" {
		key = "archive/no-task/" + p.Host + "-" + p.Job
	}
	if err := (integrations.Handoffkeep{}).Record(ctx, key, []byte(summary.String())); err != nil {
		return "", fmt.Errorf("hk archive document: %w", err)
	}
	if addComment && p.Task != "" {
		if err := (integrations.Handoffkeep{}).Comment(ctx, p.Task, comment(p, packed...)); err != nil {
			return "", fmt.Errorf("hk comment: %w", err)
		}
	}
	if _, err := a.on(ctx, a.SSH, string(mb), "sh", "-c", `mkdir -p "$2" && cat > "$1.partial" && mv -f "$1.partial" "$1"`, "sh", path.Join(p.Dest, "manifest.json"), p.Dest); err != nil {
		return "", fmt.Errorf("write manifest: %w", err)
	}
	return manifestSHA, nil
}

func same(a, b []File) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Path != b[i].Path || a[i].Size != b[i].Size || a[i].Mtime != b[i].Mtime || a[i].kind != b[i].kind {
			return false
		}
	}
	return true
}

func sameOutsideCheckouts(a, b []File, checkouts []string) bool {
	filter := func(files []File) []File {
		out := files[:0]
		for _, f := range files {
			excluded := false
			for _, checkout := range checkouts {
				if strings.HasPrefix(f.Path, checkout+"/") {
					excluded = true
					break
				}
			}
			if !excluded {
				out = append(out, f)
			}
		}
		return out
	}
	return same(filter(append([]File(nil), a...)), filter(append([]File(nil), b...)))
}

// Apply runs a plan under an exclusive destination claim: copy (or pack),
// verify, hk summary document/comment, manifest, then delete. Any failure before
// the delete keeps the job dir; a job that changed since the plan is kept as
// *Skip{"job-changed"}.
func (a *Archiver) Apply(ctx context.Context, p *Plan, now time.Time) (*Result, error) {
	// A planned packed resume can remove work left by the publisher. Hold
	// the same claim as a resume discovered after planning, even with pack off.
	if p.done != nil && (p.done.Pack == nil || a.PackDir == "") {
		src, err := a.hashes(ctx, p.host.SSH, p.Dir, p.Move)
		if err != nil {
			return nil, err
		}
		return a.resume(ctx, p, src)
	}
	if p.done == nil && p.Pack {
		// The claim itself can create drive_dir and its lock directory.
		if _, err := a.packWork(ctx, p.Dest, packCheck); err != nil {
			return nil, err
		}
	}
	release, err := a.claim(ctx, p.Dest)
	if err != nil {
		return nil, err
	}
	defer release()
	if p.done == nil {
		if _, err := a.existingManifest(ctx, p); err != nil {
			return nil, err
		}
	}
	src, err := a.hashes(ctx, p.host.SSH, p.Dir, p.Move)
	if err != nil {
		return nil, err
	}
	if p.done != nil {
		return a.resume(ctx, p, src)
	}
	instance, err := a.instance(ctx, p.host.SSH, p.Dir)
	if err != nil {
		return nil, err
	}
	for _, rel := range p.Text {
		if src[rel] != snapshotSHA(p.textSnapshots[rel]) {
			return nil, &Skip{"job-changed"}
		}
	}
	want := map[string]string{}
	for _, rel := range p.Move {
		want[rel] = src[rel]
		if snapshot, ok := p.textSnapshots[rel]; ok {
			want[rel] = snapshotSHA(snapshot)
		}
	}
	dst := map[string]string{}
	var packed *packFile
	switch {
	case len(p.Move) == 0:
		// Nothing but excluded or non-regular entries: there is nothing to copy,
		// and an empty tar is not something every tar will create.
	case p.Pack:
		work, err := a.packWork(ctx, p.Dest, packCreate)
		if err != nil {
			return nil, err
		}
		defer a.removePackWork(ctx, work)
		if packed, err = a.pack(ctx, p, work, want); err != nil {
			return nil, err
		}
		// Every file read back from the packed file hashed to want.
		dst = want
	default:
		if err := a.copy(ctx, p, p.Dest, "drive"); err != nil {
			return nil, err
		}
		if dst, err = a.hashes(ctx, a.SSH, p.Dest, p.Move); err != nil {
			return nil, err
		}
	}
	oversized := append([]File(nil), p.Oversized...)
	for i := range oversized {
		oversized[i].SHA256 = p.oversizedHashes[oversized[i].Path]
	}
	m := manifest{Version: 2, Job: p.Job, Host: p.Host, Task: p.Task, Source: p.Dir, SourceInstance: instance, ArchivedAt: now.UTC().Format(time.RFC3339),
		Files: []File{}, Oversized: oversized, Excluded: p.Excluded, ExcludedEntries: p.ExcludedEntries, Skipped: p.Skipped, AppleDouble: p.AppleDouble,
		OmittedMedia: p.OmittedMedia, OmittedMediaBytes: p.OmittedMediaBytes, EmptyLockFiles: p.EmptyLockFiles, Pack: packed}
	if packed != nil {
		m.Version = 3
	}
	moving := map[string]bool{}
	for _, rel := range p.Move {
		moving[rel] = true
	}
	for _, f := range p.entries {
		if !moving[f.Path] {
			continue
		}
		if want[f.Path] == "" || want[f.Path] != dst[f.Path] {
			return nil, fmt.Errorf("verify %s: sha256 mismatch on drive copy", f.Path)
		}
		f.SHA256 = want[f.Path]
		m.Files = append(m.Files, f)
		m.TotalBytes += f.Size
	}

	checkoutStates, err := a.checkoutSafety(ctx, p)
	if err != nil {
		return nil, err
	}
	for _, state := range checkoutStates {
		for i := range m.ExcludedEntries {
			if m.ExcludedEntries[i].Path == state.Path && m.ExcludedEntries[i].Reason == "git-tracked" {
				m.ExcludedEntries[i].State = state.Reason
			}
		}
	}
	manifestSHA, err := a.publish(ctx, p, &m, true)
	if err != nil {
		return nil, err
	}
	res := &Result{Dest: p.Dest, Task: p.Task, Files: len(m.Files), Bytes: m.TotalBytes, Manifest: manifestSHA, Excluded: p.Excluded, Retained: m.Retained,
		OmittedMediaFiles: len(m.OmittedMedia), OmittedMediaBytes: m.OmittedMediaBytes}
	res.setPack(m.Pack)
	return a.remove(ctx, p, res, &m)
}

// resume finishes an archive whose Drive copy and hk record completed but
// whose delete did not: the job's files must still hash to the manifest, and
// the job.tar.gz of a packed one must still be the file it records.
func (a *Archiver) resume(ctx context.Context, p *Plan, src map[string]string) (*Result, error) {
	m, view := p.done, p.doneView
	sum := sha256.Sum256(p.doneRaw)
	res := &Result{Dest: p.Dest, Task: p.Task, Files: len(view.Files), Bytes: view.TotalBytes, Manifest: hex.EncodeToString(sum[:]), Excluded: view.Excluded, Retained: view.Retained,
		OmittedMediaFiles: len(view.OmittedMedia), OmittedMediaBytes: view.OmittedMediaBytes}
	res.setPack(view.Pack)
	kept, err := a.keptUnchanged(ctx, p, m)
	if err != nil {
		return nil, err
	}
	if !kept {
		return res, &Skip{"drive-dir-exists"}
	}
	for _, f := range view.Files {
		if src[f.Path] != f.SHA256 && !isCachePath(f.Path, a.CachePaths) {
			cur, err := a.instance(ctx, p.host.SSH, p.Dir)
			if err != nil {
				return nil, err
			}
			if m.SourceInstance != "" && cur != "" && m.SourceInstance != cur {
				// A reused job name: the directory was recreated after this
				// manifest was published, so the manifest describes an earlier job.
				return nil, &Skip{"drive-dir-exists"}
			}
			// Same job instance, or reuse cannot be established: the manifest is
			// already published, so carry it so the caller records it.
			return res, &Skip{"drive-dir-exists"}
		}
	}
	// The manifest decides, whatever the key says now: without the packed file
	// it records there is no copy of the job on the Drive.
	if m.Pack != nil {
		intact, err := a.packOnDrive(ctx, p.Dest, m.Pack)
		if err != nil {
			return nil, err
		}
		if !intact {
			return res, &Skip{"drive-dir-exists"}
		}
		if a.PackDir != "" {
			if _, err := a.packWork(ctx, p.Dest, packResume); err != nil {
				return res, err
			}
		}
	}
	return a.remove(ctx, p, res, m)
}

// instanceScript prints the job directory's inode and birth time. Both change
// when a job name is recreated, not when files inside it are rewritten. GNU
// stat is tried first; BSD stat takes over where -c is not understood.
const instanceScript = `stat -c '%i %W' "$1" 2>/dev/null || stat -f '%i %B' "$1"`

// instance returns "<inode>:<birth>" for a job directory, or "" when the
// platform reports no birth time. An empty instance never proves reuse.
func (a *Archiver) instance(ctx context.Context, ssh, dir string) (string, error) {
	b, err := a.on(ctx, ssh, "", "sh", "-c", instanceScript, "sh", dir)
	if err != nil {
		return "", fmt.Errorf("stat %s: %w", dir, err)
	}
	f := strings.Fields(string(b))
	if len(f) != 2 {
		return "", nil
	}
	ino, err1 := strconv.ParseInt(f[0], 10, 64)
	birth, err2 := strconv.ParseInt(f[1], 10, 64)
	if err1 != nil || err2 != nil || birth <= 0 {
		return "", nil
	}
	return fmt.Sprintf("%d:%d", ino, birth), nil
}

// checkoutRootsScript prints the inode, birth time and mode (which holds the
// type) of each checkout and of its .git, or "gone" for one that is not there.
// The checkouts come NUL-separated on stdin: as arguments they would reach ssh
// as one command line, which has a length limit.
const checkoutRootsScript = `cd "$1" || exit 1
if stat -c %Y . >/dev/null 2>&1; then
	flag=-c format='%i %.9W %f %n'
else
	flag=-f format='%i %B %p %N'
fi
xargs -0 sh -c '
flag=$1 format=$2
shift 2
for c do
	for e in "$c" "$c/.git"; do
		stat "$flag" "$format" "$e" 2>/dev/null && continue
		if [ -e "$e" ] || [ -L "$e" ]; then exit 1; fi
		printf "gone %s\n" "$e"
	done
done' sh "$flag" "$format"`

// checkoutRoots identifies the checkout directories of a job and their .git:
// everything inside a checkout is left out of the archive, so it must still be
// the same checkout when the job is deleted.
func (a *Archiver) checkoutRoots(ctx context.Context, ssh, dir string, checkouts []string) (string, error) {
	if len(checkouts) == 0 {
		return "", nil
	}
	b, err := a.on(ctx, ssh, listInput(checkouts), "sh", "-c", checkoutRootsScript, "sh", dir)
	if err != nil {
		return "", fmt.Errorf("stat checkouts %s: %w", dir, err)
	}
	return string(b), nil
}

// outsideUnchanged compares what needs no content read with the plan: the
// listing outside checkouts, then the checkouts themselves. A difference is
// *Skip{"job-changed"}.
func (a *Archiver) outsideUnchanged(ctx context.Context, p *Plan) error {
	again, err := a.list(ctx, p.host, p.Dir)
	if err != nil {
		return err
	}
	if !sameOutsideCheckouts(again, p.entries, p.checkouts) {
		return &Skip{"job-changed"}
	}
	roots, err := a.checkoutRoots(ctx, p.host.SSH, p.Dir, p.checkouts)
	if err != nil {
		return err
	}
	if roots != p.checkoutRoots {
		return &Skip{"job-changed"}
	}
	return nil
}

// sourceUnchanged is outsideUnchanged followed by the content of the oversized
// files and of every file copied to Drive, compared with what m archived. The
// listing comes first so that a path that is no longer a regular file (a pipe
// would block its reader) is not opened.
func (a *Archiver) sourceUnchanged(ctx context.Context, p *Plan, m *manifest) error {
	if err := a.outsideUnchanged(ctx, p); err != nil {
		return err
	}
	if len(p.Oversized) > 0 {
		current, err := a.hashes(ctx, p.host.SSH, p.Dir, filePaths(p.Oversized))
		if err != nil {
			return err
		}
		for name, sum := range p.oversizedHashes {
			if current[name] != sum {
				return &Skip{"job-changed"}
			}
		}
	}
	// Copies a resume leaves out as cache files are compared with the copies.
	names := append(append([]string(nil), p.Move...), a.keptCopies(p, m)...)
	if len(names) > 0 {
		current, err := a.hashes(ctx, p.host.SSH, p.Dir, names)
		if err != nil {
			return err
		}
		archived := map[string]string{}
		for _, f := range m.Files {
			archived[f.Path] = f.SHA256
		}
		for _, name := range names {
			if current[name] != archived[name] {
				return &Skip{"job-changed"}
			}
		}
	}
	return nil
}

// remove deletes the job dir only when it still matches what was archived and
// BeforeRemove still allows it: a file written after the plan was never
// archived. The last check reads no content, so a write between it and the rm,
// or one after a file was hashed that keeps its size and mtime, is not seen,
// and neither is a pane opened after the last BeforeRemove.
func (a *Archiver) remove(ctx context.Context, p *Plan, res *Result, m *manifest) (*Result, error) {
	if _, err := a.jobDir(ctx, p.host.SSH, p.Dir); err != nil {
		return res, err
	}
	// A job that already changed stops here, before any second publish.
	if err := a.sourceUnchanged(ctx, p, m); err != nil {
		return res, err
	}
	// Checkout state can change while the manifest is being published. Record
	// the final state before deletion, while still applying the archive policy
	// that removes the job directory after a successful copy.
	checkoutStates, err := a.checkoutSafety(ctx, p)
	if err != nil {
		return res, err
	}
	stateChanged := false
	for _, state := range checkoutStates {
		for i := range m.ExcludedEntries {
			if m.ExcludedEntries[i].Path == state.Path && m.ExcludedEntries[i].Reason == "git-tracked" && m.ExcludedEntries[i].State != state.Reason {
				m.ExcludedEntries[i].State = state.Reason
				stateChanged = true
			}
		}
	}
	if stateChanged {
		sum, err := a.publish(ctx, p, m, false)
		if err != nil {
			return res, err
		}
		res.Manifest = sum
	}
	// p.Dir is absolute (Jobs), so it can never be read as an rm option and
	// no "--" is needed.
	if !path.IsAbs(p.Dir) {
		return res, fmt.Errorf("delete %s: not an absolute path", p.Dir)
	}
	if a.BeforeRemove != nil {
		if err := a.BeforeRemove(ctx); err != nil {
			return res, err
		}
	}
	// BeforeRemove takes time (it can read every running session of the host)
	// and the job can change meanwhile, so compare the content again. That
	// takes time too, in which a pane can open in the job: ask once more, and
	// leave only the comparison without content between that answer and the
	// delete.
	if err := a.sourceUnchanged(ctx, p, m); err != nil {
		return res, err
	}
	if a.BeforeRemove != nil {
		if err := a.BeforeRemove(ctx); err != nil {
			return res, err
		}
	}
	if err := a.outsideUnchanged(ctx, p); err != nil {
		return res, err
	}
	if _, err := a.on(ctx, p.host.SSH, "", "sh", "-c", `
rm -rf "$1" || {
	# chmod never follows symlinks; find does not descend through symlinks.
	# Restore owner write/search only within the checked job tree, then retry.
	chmod u+rwx "$1" &&
	find "$1" -type d -exec chmod u+rwx {} \; &&
	find "$1" ! -type l -type f -exec chmod u+rw {} + &&
	rm -rf "$1"
}
`, "sh", p.Dir); err != nil {
		return res, fmt.Errorf("delete %s: %w", p.Dir, err)
	}
	res.Deleted = true
	// A deleted job retains nothing under current policy. A legacy manifest may
	// still list retained checkouts, so drop them here rather than report them.
	res.Retained = nil
	return res, nil
}

// Reason maps an archive error to a receipt reason: a *Skip keeps its stable
// reason, anything else is reported verbatim.
func Reason(err error) (result, reason string) {
	var s *Skip
	if errors.As(err, &s) {
		return "skipped", s.Reason
	}
	return "error", err.Error()
}
