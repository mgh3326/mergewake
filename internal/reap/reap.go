// Package reap discovers herdr agent panes inside git worktrees and performs
// the local, ssh or panewire-hub command boundary for merged-PR session and
// worktree cleanup.
// A pane is never identified by its title or name alone: only an inspected
// linked worktree whose checked-out branch equals the PR head branch, in a
// clone whose origin remote is the configured repository, qualifies.
package reap

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"path"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/mgh3326/mergewake/internal/policy"
)

// Runner is satisfied by integrations.Exec without this package importing it.
type Runner interface {
	Run(context.Context, string, []string, string, string) ([]byte, error)
}

type mutationParentContextKey struct{}

type mutationParent struct {
	ctx     context.Context
	timeout time.Duration
}

const mutationTimeout = time.Minute

// RemovalTimeout bounds one worktree.remove through the hub, in the hub client
// and in the mutation context. The hub waits up to 125 s for a worktree.remove
// with leftovers (the node's 90 s command, then the drop's own 30 s) and 95 s
// without; its caller has to wait longer than it does (panewire
// docs/node-commands.md).
const RemovalTimeout = 140 * time.Second

// WithMutationParent gives guarded mutations a bounded context independent of
// the repository budget, while retaining daemon shutdown cancellation.
func WithMutationParent(ctx, parent context.Context, timeout ...time.Duration) context.Context {
	// Zero leaves each mutation its own default.
	var limit time.Duration
	if len(timeout) > 0 && timeout[0] > 0 {
		limit = timeout[0]
	}
	return context.WithValue(ctx, mutationParentContextKey{}, mutationParent{ctx: parent, timeout: limit})
}

func mutationContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return boundedMutation(ctx, mutationTimeout)
}

func boundedMutation(ctx context.Context, limit time.Duration) (context.Context, context.CancelFunc) {
	if parent, ok := ctx.Value(mutationParentContextKey{}).(mutationParent); ok && parent.ctx != nil {
		if parent.timeout > 0 {
			limit = parent.timeout
		}
		return context.WithTimeout(parent.ctx, limit)
	}
	return ctx, func() {}
}

// RemovalContext is MutationContext for a worktree.remove through the hub,
// bounded by RemovalTimeout.
func RemovalContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return boundedMutation(ctx, RemovalTimeout)
}

// MutationContext returns a bounded context for one guarded mutation. Its
// deadline is independent of the repository budget, but daemon cancellation
// still propagates.
func MutationContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return mutationContext(ctx)
}

// Host is one configured session host. An empty or "local" SSH value with no
// Machine means the commands run directly on this machine; otherwise the host
// is remote, reached by ssh(1) to SSH (a destination such as user@host) or,
// under the panewire transport, through the hub as panewire machine Machine
// (default Name). Jobs is the base directory holding one job directory per
// named pane; it must be absolute on ssh hosts and is unused through the hub,
// where the node owns its jobs directory.
type Host struct {
	Name    string `yaml:"name" json:"name"`
	SSH     string `yaml:"ssh" json:"ssh"`
	Machine string `yaml:"machine" json:"machine,omitempty"`
	Jobs    string `yaml:"jobs" json:"jobs"`
	// WorkRoot is the node's work root: the directory panewire prepares a
	// spec-placed job's checkout in, as <work_root>/<label>-checkout. Empty
	// means the sweep cannot build that path on this host.
	WorkRoot string `yaml:"work_root" json:"work_root,omitempty"`
}

func (h Host) Local() bool { return (h.SSH == "" || h.SSH == "local") && h.Machine == "" }

// MachineID is the panewire machine a remote host is reached as.
func (h Host) MachineID() string {
	if h.Machine != "" {
		return h.Machine
	}
	return h.Name
}

// JobDir resolves a valid job name within this host's configured jobs root.
func (h Host) JobDir(name string) string {
	if h.Jobs == "" || !ValidJobName(name) {
		return ""
	}
	return filepath.Join(h.Jobs, name)
}

// Ops is one host's pane discovery and worktree inspection surface. Exec
// implements it locally or over ssh, HubHost through the panewire hub.
type Ops interface {
	Panes(context.Context) ([]Pane, error)
	AllPanes(context.Context) ([]Pane, error)
	Inspect(context.Context, string) (*Worktree, error)
}

// ValidJobName keeps a pane name inside a single safe path segment.
func ValidJobName(name string) bool {
	if name == "" || name[0] == '-' || name[0] == '.' {
		return false
	}
	return !strings.ContainsAny(name, "/\\") && !strings.Contains(name, "..") &&
		!strings.ContainsAny(name, " \t\r\n\x00")
}

// Pane is one row of `herdr agent list`. cwd is the pane's working directory
// and agent_status is the reported lifecycle state (working, idle, done).
// Focused is herdr's own flag for the pane the operator has in front of them.
type Pane struct {
	ID      string `json:"pane_id"`
	Name    string `json:"name"`
	Status  string `json:"agent_status"`
	Agent   string `json:"agent"`
	Cwd     string `json:"cwd"`
	Focused bool   `json:"focused"`
}

// Worktree describes a pane cwd resolved to its linked worktree.
type Worktree struct {
	Path   string // worktree toplevel
	Branch string // checked-out branch; empty on a detached HEAD
	Head   string // checked-out commit; branches can be reused, heads cannot
	Repo   string // owner/name of the origin remote; empty when unknown
	Common string // absolute git common dir, <main>/.git
}

// WorktreeRemoveResult is the node's worktree.remove verdict.
type WorktreeRemoveResult struct {
	Job           string
	Snapshot      string
	Saved         []SavedFile
	SavedTotal    int
	SavedDocument string
	Reason        string
	Outcome       string
	// LeftoversDocument and Patch are where a `leftovers` removal saved the
	// edits.
	LeftoversDocument string
	Patch             *Patch
	// Files are the paths a refusal names, and FilesTotal how many there are
	// when the node counts them (a dirty answer to `expendable`).
	Files      []string
	FilesTotal int
	// Changed are the changed paths an `expendable` removal deleted with the
	// worktree, at most as many as the node lists, and ChangedTotal all of them.
	Changed      []string
	ChangedTotal int
	RetryAfterS  int
	// Detail is the node's one-line reason for a refusal or failure, when its
	// answer carries one; an answer without it leaves Detail empty.
	Detail string
	// KeptRef is the name of its own a `keep_commits` removal gave the
	// commits GitHub did not have, and KeptCommits how many those were.
	KeptRef     string
	KeptCommits int
}

// ListedWorktree is one row of the node's worktree.list: a worktree of one
// common git dir, with the node's own read of its status.
type ListedWorktree struct {
	Path     string
	Branch   string
	Head     string
	Detached bool
	Status   WorktreeStatus
}

// WorktreeStatus is the node's status read of a listed worktree. Dirty includes
// tracked changes and untracked entries; Error is set when the status could not
// be read (a missing worktree stays in the list with an error).
type WorktreeStatus struct {
	Dirty     bool
	Untracked int
	Ignored   int
	Error     string
}

// Clean reports whether the node read the status and found nothing to lose.
func (s WorktreeStatus) Clean() bool { return s.Error == "" && !s.Dirty && s.Untracked == 0 }

// WorktreePage is one page of worktree.list; NextCursor is empty on the last.
type WorktreePage struct {
	Worktrees  []ListedWorktree
	NextCursor string
	Total      int
}

// WorktreeLister reads one page of a common git dir's worktrees.
type WorktreeLister interface {
	WorktreeList(ctx context.Context, common, cursor string) (WorktreePage, error)
}

// StatusFreeLister reads one page of a common git dir's worktrees without the
// node's status probes. Each row's Status.Error says the status was not read,
// so Clean is false for every row.
type StatusFreeLister interface {
	WorktreeListWithoutStatus(ctx context.Context, common, cursor string) (WorktreePage, error)
}

// maxListPages bounds a listing so a node that keeps answering a cursor cannot
// hold the sweep: 100 rows a page is far beyond any host's worktree count.
const maxListPages = 200

// ListWorktrees reads every page of common. A cursor that does not advance, or
// a listing that never ends, is an error, never a short list.
func ListWorktrees(ctx context.Context, l WorktreeLister, common string) ([]ListedWorktree, error) {
	rows, err := ListWorktreesPartial(ctx, l, common)
	if err != nil {
		return nil, err
	}
	return rows, nil
}

// ListWorktreesPartial is ListWorktrees for a caller that can act on a part of
// the list: when a page read fails because ctx has ended, the rows of the pages
// already read come back with the error. Every other error returns no rows.
func ListWorktreesPartial(ctx context.Context, l WorktreeLister, common string) ([]ListedWorktree, error) {
	return listPages(ctx, l.WorktreeList, common)
}

// ListWorktreesPartialWithoutStatus is ListWorktreesPartial over the status-free
// read: the same pages and the same partial-list rule, with rows that carry no
// status.
func ListWorktreesPartialWithoutStatus(ctx context.Context, l StatusFreeLister, common string) ([]ListedWorktree, error) {
	return listPages(ctx, l.WorktreeListWithoutStatus, common)
}

func listPages(ctx context.Context, read func(ctx context.Context, common, cursor string) (WorktreePage, error), common string) ([]ListedWorktree, error) {
	var all []ListedWorktree
	cursor := ""
	for page := 0; page < maxListPages; page++ {
		p, err := read(ctx, common, cursor)
		if err != nil {
			if ctx.Err() != nil {
				return all, err
			}
			return nil, err
		}
		all = append(all, p.Worktrees...)
		if p.NextCursor == "" {
			return all, nil
		}
		if p.NextCursor == cursor {
			return nil, errors.New("worktree.list cursor did not advance")
		}
		cursor = p.NextCursor
	}
	return nil, fmt.Errorf("worktree.list of %s did not end after %d pages", common, maxListPages)
}

// Exec runs herdr/git commands for one host, locally or over ssh.
type Exec struct {
	Runner Runner
	Host   Host
}

// Join quotes argv for the remote shell that ssh invokes.
func Join(args []string) string {
	var b strings.Builder
	for i, a := range args {
		if i > 0 {
			b.WriteByte(' ')
		}
		b.WriteByte('\'')
		b.WriteString(strings.ReplaceAll(a, "'", `'\''`))
		b.WriteByte('\'')
	}
	return b.String()
}

// Run executes argv locally, or through `ssh` with batch mode, no tty and no
// stdin so a remote prompt can never block the daemon.
func (e Exec) Run(ctx context.Context, args ...string) ([]byte, error) {
	if e.Host.Local() {
		return e.Runner.Run(ctx, args[0], args[1:], "", "")
	}
	return e.Runner.Run(ctx, "ssh", []string{"-o", "BatchMode=yes", "-T", "-n", e.Host.SSH, Join(args)}, "", "")
}

// Panes decodes the `herdr agent list` JSON envelope.
func (e Exec) Panes(ctx context.Context) ([]Pane, error) {
	b, err := e.Run(ctx, "herdr", "agent", "list")
	if err != nil {
		return nil, err
	}
	var v struct {
		Result struct {
			Agents []Pane `json:"agents"`
		} `json:"result"`
	}
	if err := json.Unmarshal(b, &v); err != nil {
		return nil, fmt.Errorf("herdr agent list: %w", err)
	}
	if v.Result.Agents == nil {
		return nil, errors.New("herdr agent list: missing agents")
	}
	return v.Result.Agents, nil
}

// AllPanes decodes `herdr pane list`, which also reports plain shell and job
// panes without an agent. Only pane_id and cwd are needed for usage checks.
func (e Exec) AllPanes(ctx context.Context) ([]Pane, error) {
	b, err := e.Run(ctx, "herdr", "pane", "list")
	if err != nil {
		return nil, err
	}
	var v struct {
		Result struct {
			Panes []Pane `json:"panes"`
		} `json:"result"`
	}
	if err := json.Unmarshal(b, &v); err != nil {
		return nil, fmt.Errorf("herdr pane list: %w", err)
	}
	if v.Result.Panes == nil {
		return nil, errors.New("herdr pane list: missing panes")
	}
	return v.Result.Panes, nil
}

// ResolveDir returns the physical path of an existing directory on this host
// (symlinks expanded), so it can be compared with paths git prints.
func (e Exec) ResolveDir(ctx context.Context, path string) (string, error) {
	b, err := e.Run(ctx, "sh", "-c", `cd "$1" && pwd -P`, "sh", path)
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(b)), nil
}

// terminalJobEvents are the events that end a job on its node.
var terminalJobEvents = map[string]bool{"job.revoked": true, "job.reaped": true, "job.completed": true, "job.lost": true}

// IsTerminalJobEvent reports whether kind is an event that ends a job.
func IsTerminalJobEvent(kind string) bool { return terminalJobEvents[kind] }

// TerminalEvent names the terminal event of a job's directory on this host:
// the newest events/NNNNN-<kind>.json whose kind ends the job, "" when the
// directory holds none. It only reads; an unreadable directory is an error.
func (e Exec) TerminalEvent(ctx context.Context, job string) (string, error) {
	dir := e.Host.JobDir(job)
	if dir == "" {
		return "", errors.New("job dir unavailable")
	}
	b, err := e.Run(ctx, "sh", "-c", `ls -1 "$1/events"`, "sh", dir)
	if err != nil {
		return "", err
	}
	return newestTerminalEvent(string(b)), nil
}

// jobRevivalEvents are the lifecycle events that start an attempt again: panewire
// clears a job's end on each of them, so a terminal event before one does not
// end the attempt that follows.
var jobRevivalEvents = map[string]bool{
	"job.claim": true, "job.claimed": true, "job.reclaim": true, "job.placement": true,
	"job.spawned": true, "job.joined": true, "job.reprompted": true,
}

// newestTerminalEvent evaluates an events directory listing through its latest
// lifecycle transition and returns the kind of that transition when it is
// terminal, "" otherwise. The listing is one NNNNN-<kind>.json name per line,
// the sequence padded to five digits, so the names order by sequence as strings.
// A revival after a terminal event leaves the job open until its own terminal
// event lands.
func newestTerminalEvent(listing string) string {
	var last, kind string
	for _, name := range strings.Fields(listing) {
		seq, rest, ok := strings.Cut(name, "-")
		if !ok || len(seq) != 5 || strings.Trim(seq, "0123456789") != "" {
			continue
		}
		k, ok := strings.CutSuffix(rest, ".json")
		if !ok || !(terminalJobEvents[k] || jobRevivalEvents[k]) || seq <= last {
			continue
		}
		last, kind = seq, k
	}
	if !terminalJobEvents[kind] {
		return ""
	}
	return kind
}

// Pushed reports whether every commit on branch is reachable from the default
// branch (remote-tracking first, then local) or fully pushed to an upstream
// remote ref. Unknown evidence is not pushed: callers skip and report.
func (e Exec) Pushed(ctx context.Context, main, branch, base string) bool {
	for _, ref := range []string{"origin/" + base, base} {
		if _, err := e.Run(ctx, "git", "-C", main, "merge-base", "--is-ancestor", branch, ref); err == nil {
			return true
		}
	}
	for _, ref := range []string{branch + "@{upstream}", "origin/" + branch} {
		out, err := e.Run(ctx, "git", "-C", main, "rev-list", "--count", "--left-right", branch+"..."+ref)
		if err == nil && strings.TrimSpace(strings.SplitN(string(out), "\t", 2)[0]) == "0" {
			return true
		}
	}
	return false
}

// Inspect resolves a pane cwd to a linked git worktree. It returns (nil, nil)
// only when the path is proven not to be one: git ran and refused it (exit
// 128, "not a git repository" or a missing directory), or it resolved to an
// ordinary directory, a bare repo, a submodule, or a clone's canonical
// checkout. Any other failure — the command could not run, ssh exit 255, a
// timeout, a cancelled context — is an error: an unknown state is never gone.
func (e Exec) Inspect(ctx context.Context, cwd string) (*Worktree, error) {
	b, err := e.Run(ctx, "git", "-C", cwd, "rev-parse", "--absolute-git-dir", "--git-common-dir", "--show-toplevel")
	if err != nil {
		if ctx.Err() == nil && gitRefused(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("inspect %s: %w", cwd, err)
	}
	lines := strings.Split(strings.TrimSpace(string(b)), "\n")
	if len(lines) != 3 {
		return nil, fmt.Errorf("unexpected rev-parse output for %s", cwd)
	}
	gitDir, common, top := lines[0], lines[1], lines[2]
	if !filepath.IsAbs(common) {
		// git prints a relative common dir against the directory it ran in.
		common = filepath.Join(cwd, common)
	}
	// A linked worktree keeps its git dir under <main>/.git/worktrees; the
	// canonical checkout's git dir is the common dir itself.
	if !strings.Contains(filepath.ToSlash(gitDir), "/.git/worktrees/") {
		return nil, nil
	}
	w := &Worktree{Path: top, Common: common}
	if b, err = e.Run(ctx, "git", "-C", cwd, "branch", "--show-current"); err == nil {
		w.Branch = strings.TrimSpace(string(b))
	}
	if b, err = e.Run(ctx, "git", "-C", cwd, "rev-parse", "HEAD"); err == nil {
		w.Head = strings.TrimSpace(string(b))
	}
	if b, err = e.Run(ctx, "git", "-C", cwd, "remote", "get-url", "origin"); err == nil {
		w.Repo = RepoFromRemote(string(b))
	}
	return w, nil
}

// gitRefused reports whether err is git itself exiting 128, its status for a
// fatal error such as "not a git repository" or a -C directory that does not
// exist. ssh passes a remote command's status through and reserves 255 for its
// own failures; a process killed by a signal has no status (-1). The status is
// used rather than git's stderr text, which is translated on localized hosts.
func gitRefused(err error) bool {
	var ex interface{ ExitCode() int }
	return errors.As(err, &ex) && ex.ExitCode() == 128
}

// Entry is one `git worktree list --porcelain` record.
type Entry struct {
	Path     string
	Branch   string // short branch name; empty when detached or bare
	Detached bool
	Bare     bool
	Locked   bool
}

// Entries parses `git worktree list --porcelain`.
func Entries(b []byte) ([]Entry, error) {
	var out []Entry
	var cur *Entry
	flush := func() {
		if cur != nil {
			out = append(out, *cur)
			cur = nil
		}
	}
	for _, line := range strings.Split(string(b), "\n") {
		switch {
		case strings.HasPrefix(line, "worktree "):
			flush()
			cur = &Entry{Path: strings.TrimPrefix(line, "worktree ")}
		case cur == nil:
			if strings.TrimSpace(line) != "" {
				return nil, errors.New("malformed worktree list")
			}
		case strings.HasPrefix(line, "branch "):
			cur.Branch = strings.TrimPrefix(strings.TrimPrefix(line, "branch "), "refs/heads/")
		case line == "detached":
			cur.Detached = true
		case line == "bare":
			cur.Bare = true
		case strings.HasPrefix(line, "locked"):
			cur.Locked = true
		}
	}
	flush()
	return out, nil
}

func (e Exec) WorktreeEntries(ctx context.Context, path string) ([]Entry, error) {
	b, err := e.Run(ctx, "git", "-C", path, "worktree", "list", "--porcelain")
	if err != nil {
		return nil, err
	}
	return Entries(b)
}

// Clean reports whether the worktree has no modified or untracked files.
func (e Exec) Clean(ctx context.Context, path string) (bool, error) {
	b, err := e.Run(ctx, "git", "-C", path, "status", "--porcelain")
	if err != nil {
		return false, err
	}
	return strings.TrimSpace(string(b)) == "", nil
}

// TrackedClean reports whether the worktree has no modified tracked file.
// Untracked entries are judged separately, because a disposable one is
// allowed to go with the worktree.
func (e Exec) TrackedClean(ctx context.Context, path string) (bool, error) {
	b, err := e.Run(ctx, "git", "-C", path, "status", "--porcelain", "--untracked-files=no")
	if err != nil {
		return false, err
	}
	return strings.TrimSpace(string(b)) == "", nil
}

// Ignored lists gitignored files inside the worktree. `git status --porcelain`
// hides them, but `git worktree remove` deletes them anyway — callers refuse
// the removal rather than silently lose an .env or notes file. `-z` keeps
// names unquoted and NUL-separated, the same listing the node checks, so both
// sides see the same entries. A wholly ignored directory arrives as one
// collapsed `dir/` entry.
func (e Exec) Ignored(ctx context.Context, path string) ([]string, error) {
	b, err := e.Run(ctx, "git", "-C", path, "status", "--porcelain", "--ignored", "-z")
	if err != nil {
		return nil, err
	}
	var out []string
	for _, f := range strings.Split(string(b), "\x00") {
		if strings.HasPrefix(f, "!! ") {
			out = append(out, f[3:])
		}
	}
	return out, nil
}

func (e Exec) RemoveWorktree(ctx context.Context, main, path string) error {
	mutationCtx, cancel := mutationContext(ctx)
	defer cancel()
	_, err := e.Run(mutationCtx, "git", "-C", main, "worktree", "remove", path)
	return err
}

func (e Exec) DeleteBranch(ctx context.Context, main, branch string) error {
	// -d, never -D: git still refuses a branch that is not merged into its
	// upstream or HEAD, so an unpushed or unmerged branch is retained.
	mutationCtx, cancel := mutationContext(ctx)
	defer cancel()
	_, err := e.Run(mutationCtx, "git", "-C", main, "branch", "-d", branch)
	return err
}

// RepoFromRemote normalizes an origin remote URL to owner/name. It returns ""
// for non-GitHub-style remotes: local paths, file:// URLs, or layouts that are
// not exactly two path segments.
func RepoFromRemote(raw string) string {
	u := strings.TrimSpace(raw)
	var path string
	if i := strings.Index(u, "://"); i >= 0 {
		v, err := url.Parse(u)
		if err != nil || v.Host == "" {
			return ""
		}
		path = v.Path
	} else if i := strings.Index(u, ":"); i >= 0 && !strings.Contains(u[:i], "/") {
		// scp-style remote: [user@]host:owner/name.git
		path = u[i+1:]
	} else {
		return ""
	}
	path = strings.TrimSuffix(strings.Trim(path, "/"), ".git")
	parts := strings.Split(path, "/")
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		return ""
	}
	return parts[0] + "/" + parts[1]
}

// Regenerable reports whether an ignored path inside a worktree matches the
// regenerable allowlist, using the node's rule (panewire
// `panewire@d2501b1 node_worktree.go nodeRegenerable`, documented under
// `worktree.remove` in docs/node-commands.md), so the precheck and the node
// refuse the same worktrees. The node reads each glob without its trailing
// `/` for the slash test: a glob with no other `/` (`name/`, `logs/`,
// `node_modules`) matches the entry's last segment at any depth, while a glob
// with an inner `/` (`a/b/`, `dotnet/*/bin/`) matches the whole path. A
// leading `/` is refused at load (ValidRegenerableGlob), so it never reaches
// this rule. A trailing-slash glob approves only a `dir/` entry, and a
// `dir/` entry needs a trailing-slash glob, so a slash-free `name/` approves
// a wholly ignored directory at any depth (`a/b/__pycache__/`) but never an
// ignored file of that name. A slash-free glob matches only the last segment
// of an ignored file, never a `dir/` entry: matching an ancestor would let a
// tracked bin/ or Logs/ dir smuggle an ignored file like bin/local.env past
// the refusal. Globs use path.Match, as the node does, so `*` never crosses a
// `/` and `**` is not a recursive wildcard.
func Regenerable(globs []string, entry string) bool {
	dirEntry := strings.HasSuffix(entry, "/")
	p := strings.Trim(entry, "/")
	base := p
	if i := strings.LastIndex(p, "/"); i >= 0 {
		base = p[i+1:]
	}
	for _, raw := range globs {
		g := strings.Trim(raw, "/")
		if g == "" || dirEntry != strings.HasSuffix(raw, "/") {
			continue
		}
		match := base
		if strings.Contains(strings.TrimSuffix(raw, "/"), "/") {
			match = p
		}
		if ok, _ := path.Match(g, match); ok {
			return true
		}
	}
	return false
}

// globClass strips bracket character classes for the wildcard-only check.
var globClass = regexp.MustCompile(`\[[^\]]*\]`)

// ValidRegenerableGlob reports whether the node accepts a regenerable glob,
// mirroring its validNodeGlob rule: the pattern must be non-empty, relative,
// at most 128 bytes with no control bytes, must not be wildcard-only (after
// stripping character classes, trimming `*?/` leaves nothing), and may end
// in `/` as an explicit directory approval. Anything it refuses
// fails every `worktree.remove`, so the config refuses it at load.
func ValidRegenerableGlob(g string) error {
	if g == "" || strings.HasPrefix(g, "/") {
		return fmt.Errorf("invalid path glob %q", g)
	}
	if len(g) > 128 {
		return fmt.Errorf("invalid path glob %q", g)
	}
	for i := range len(g) {
		if g[i] < 0x20 || g[i] == 0x7f {
			return fmt.Errorf("invalid path glob %q", g)
		}
	}
	if strings.Trim(globClass.ReplaceAllString(g, ""), "*?/") == "" {
		return fmt.Errorf("invalid path glob %q", g)
	}
	if _, err := policy.Match(strings.TrimSuffix(g, "/"), "probe"); err != nil {
		return err
	}
	return nil
}
