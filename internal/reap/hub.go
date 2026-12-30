package reap

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/mgh3326/mergewake/internal/fleetevent"
)

// Hub reaches session hosts through the panewire hub's node commands
// (panewire docs/node-commands.md) instead of ssh. One Hub serves one reap
// pass. Hosts share a fixed discovery list and a bounded-age removal check.
type Hub struct {
	URL      string // origin only, e.g. https://hub.example.invalid
	Client   string // service client id, sent as X-Panewire-Machine-ID
	Token    string // that client's bearer
	CFID     string // optional Cloudflare Access service token pair
	CFSecret string
	HTTP     *http.Client

	Now func() time.Time

	once      sync.Once
	gate      chan struct{} // serializes inventory reads, including the GET
	discovery *hubInventory
	latest    *hubInventory
}

type hubNodeAgents struct {
	MachineID string `json:"machine_id"`
	State     string `json:"state"`
	Agents    []Pane `json:"agents"`
	Panes     []Pane `json:"panes"`
	PanesOK   bool   `json:"panes_ok"`
	Error     string `json:"error"`
}

// HubOrigin validates a hub URL: https, or http only on a loopback host, with
// no userinfo, path, query or fragment. Credentials go to this origin only.
func HubOrigin(raw string) (string, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Path != "" && u.Path != "/") {
		return "", errors.New("reap.hub.url must be a bare https origin")
	}
	switch u.Scheme {
	case "https":
	case "http":
		host := u.Hostname()
		if ip := net.ParseIP(host); host != "localhost" && (ip == nil || !ip.IsLoopback()) {
			return "", errors.New("reap.hub.url must use https off loopback")
		}
	default:
		return "", errors.New("reap.hub.url must be a bare https origin")
	}
	return u.Scheme + "://" + u.Host, nil
}

// ReadEnvFile reads KEY=VALUE lines from an operator-owned credential file.
// The file must be a regular file no other user can read: the same mode-0600
// files the panewire operator CLI takes (HUB_TOKEN, CF_ACCESS_CLIENT_ID,
// CF_ACCESS_CLIENT_SECRET).
func ReadEnvFile(path string) (map[string]string, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Mode().Perm()&0o077 != 0 {
		return nil, fmt.Errorf("%s must be a regular file with mode 0600", path)
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	values := map[string]string{}
	scanner := bufio.NewScanner(bytes.NewReader(b))
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		k, v, ok := strings.Cut(line, "=")
		if !ok {
			return nil, fmt.Errorf("%s: malformed line", path)
		}
		values[strings.TrimSpace(k)] = strings.Trim(strings.TrimSpace(v), `"'`)
	}
	return values, scanner.Err()
}

// HubOperatorID is the hub's full-access client. Reap never runs as it: a
// leaked daemon credential must be limited to the reap scopes.
const HubOperatorID = "operator"

var hubClientPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,62}$`)

// HubCredential reads a scoped hub service credential: HUB_MACHINE_ID names
// the client (svc-mergewake) and HUB_TOKEN is its bearer. The operator
// credential is refused, so it cannot come back to the daemon host through a
// config edit.
func HubCredential(path string) (client, token string, err error) {
	values, err := ReadEnvFile(path)
	if err != nil {
		return "", "", err
	}
	client, token = values["HUB_MACHINE_ID"], values["HUB_TOKEN"]
	switch {
	case client == HubOperatorID:
		return "", "", fmt.Errorf("%s holds the hub operator credential (HUB_MACHINE_ID=operator); reap takes a scoped service credential such as svc-mergewake", path)
	case client == "":
		return "", "", fmt.Errorf("%s has no HUB_MACHINE_ID; reap takes a scoped service credential such as svc-mergewake", path)
	case !hubClientPattern.MatchString(client):
		return "", "", fmt.Errorf("%s: HUB_MACHINE_ID is not a hub client id", path)
	case token == "":
		return "", "", fmt.Errorf("%s has no HUB_TOKEN", path)
	}
	return client, token, nil
}

// callTimeout bounds every hub call but worktree.remove (RemovalTimeout).
const callTimeout = 45 * time.Second

func (h *Hub) client(timeout time.Duration) *http.Client {
	if h.HTTP != nil {
		return h.HTTP
	}
	// No redirects: the bearer must never follow a Location to another origin.
	return &http.Client{Timeout: timeout, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
}

// ErrHubAuth matches a hub 401 or 403: the credential is unknown, or its
// scopes do not cover the request (scope_forbidden). It says nothing about
// the host's panes, so a caller must fail that host rather than read it empty.
var ErrHubAuth = errors.New("hub refused the credential")

// hubDetailMax bounds the detail a hub error shows, in bytes.
const hubDetailMax = 240

// hubError is a hub answer that carries an error code: a non-200 status, or a
// 200 whose body holds `error` (a node that answered with an error). Detail is
// the node's optional explanation.
type hubError struct {
	Status int
	Code   string
	Detail string
	Client string
	Path   string
}

// detailSuffix is ": <detail>" with the detail redacted and cut to hubDetailMax
// bytes on a rune boundary, or "" when there is none. Redaction runs first so a
// cut never leaves the front of a secret.
func (e *hubError) detailSuffix() string {
	d := fleetevent.Redact(strings.TrimSpace(e.Detail))
	if d == "" {
		return ""
	}
	if len(d) > hubDetailMax {
		d = d[:hubDetailMax]
		for !utf8.ValidString(d) {
			d = d[:len(d)-1]
		}
	}
	return ": " + d
}

func (e *hubError) auth() bool {
	return e.Status == http.StatusUnauthorized || e.Status == http.StatusForbidden
}

func (e *hubError) Error() string {
	if e.auth() {
		return fmt.Sprintf("hub scope/auth error: %s for client %s on %s (%d %s)%s", ErrHubAuth, e.Client, e.Path, e.Status, e.Code, e.detailSuffix())
	}
	return fmt.Sprintf("hub %d %s%s", e.Status, e.Code, e.detailSuffix())
}

// InvalidArgs matches a node answer of invalid_args: for worktree.list, a common
// that is not a git dir on that node.
func InvalidArgs(err error) bool {
	var h *hubError
	return errors.As(err, &h) && h.Code == "invalid_args"
}

// UnsupportedArg reports an argument the far side refused before dispatch: a
// node that predates the field answers invalid_args, and the hub's own strict
// validation answers invalid_request. Either way the argument must be
// dropped, not the whole removal.
func UnsupportedArg(err error) bool {
	var h *hubError
	return errors.As(err, &h) && (h.Code == "invalid_args" || h.Code == "invalid_request")
}

func (e *hubError) Is(target error) bool { return target == ErrHubAuth && e.auth() }

func (h *Hub) do(ctx context.Context, method, path string, body any, out any) error {
	return h.doWithin(ctx, callTimeout, method, path, body, out)
}

// doWithin is do with the client's limit for this one call.
func (h *Hub) doWithin(ctx context.Context, timeout time.Duration, method, path string, body any, out any) error {
	var reader io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return err
		}
		reader = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, h.URL+path, reader)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+h.Token)
	if h.Client != "" {
		req.Header.Set("X-Panewire-Machine-ID", h.Client)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if h.CFID != "" {
		req.Header.Set("CF-Access-Client-Id", h.CFID)
		req.Header.Set("CF-Access-Client-Secret", h.CFSecret)
	}
	res, err := h.client(timeout).Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	b, err := io.ReadAll(io.LimitReader(res.Body, 4<<20))
	if err != nil {
		return err
	}
	if res.StatusCode != http.StatusOK {
		var v struct {
			Error  string `json:"error"`
			Detail string `json:"detail"`
		}
		_ = json.Unmarshal(b, &v)
		if v.Error == "" {
			v.Error = "unexpected-response"
		}
		return &hubError{Status: res.StatusCode, Code: v.Error, Detail: v.Detail, Client: h.Client, Path: path}
	}
	if err := json.Unmarshal(b, out); err != nil {
		return fmt.Errorf("hub %s: %w", path, err)
	}
	return nil
}

// ConsultRow is the hub's consult row (panewire docs/consult-on-request.md).
type ConsultRow struct {
	ID        string `json:"id"`
	State     string `json:"state"`
	AnswerDoc string `json:"answer_doc"`
	Reason    string `json:"reason"`
	Verdict   string `json:"verdict"`
	Job       string `json:"job"`
	Seat      struct {
		Profile string `json:"profile"`
		Family  string `json:"family"`
		Grade   string `json:"grade"`
	} `json:"seat"`
}

// Consult returns one consult row, GET /v1/consults/{id}. It never changes
// the row: re-POSTing a refused or failed consult would retry it (contract
// §Idempotency), so a caller that only wants the state reads it here.
func (h *Hub) Consult(ctx context.Context, id string) (ConsultRow, error) {
	var row ConsultRow
	e := h.do(ctx, http.MethodGet, "/v1/consults/"+url.PathEscape(id), nil, &row)
	return row, e
}

// HostUnreachable is the hub's answer that a machine cannot be served right
// now, so its panes cannot be read or changed: its node is lost, unavailable or
// timed out, the hub is draining, the hub does not know the machine (Reason
// "unknown"), or the hub's front proxy answered 502/503/504 with no hub body
// ("unexpected-response"). A scan that fails this way skipped the host; any
// other failure is a real error.
type HostUnreachable struct {
	Machine string
	Reason  string
}

func (e *HostUnreachable) Error() string {
	return fmt.Sprintf("hub: machine %s %s", e.Machine, e.Reason)
}

// unreachableCode reports whether a hub error code, as a call's error or a
// node's inventory row, means the machine cannot be served right now.
func unreachableCode(code string) bool {
	switch code {
	case "node_lost", "node_unavailable", "node_timeout", "hub_draining":
		return true
	}
	return false
}

// unreachableNode is err as a HostUnreachable when the hub answered that the
// machine cannot be served now (see HostUnreachable), and err unchanged for
// every other answer: auth (ErrHubAuth), a cwd's invalid_args, or a body error
// a caller must read itself. A node answers every command the same way, so a
// worktree inspect that reports it is a host answer, not a cwd answer. Every
// HubHost command classifies its error here.
func unreachableNode(machine string, err error) error {
	var h *hubError
	if !errors.As(err, &h) {
		return err
	}
	gateway := h.Code == "unexpected-response" &&
		(h.Status == http.StatusBadGateway || h.Status == http.StatusServiceUnavailable || h.Status == http.StatusGatewayTimeout)
	if unreachableCode(h.Code) || gateway {
		return &HostUnreachable{Machine: machine, Reason: h.Code}
	}
	return err
}

type hubInventory struct {
	at    time.Time
	nodes map[string]hubNodeAgents
	err   error
}

func (h *Hub) now() time.Time {
	if h.Now != nil {
		return h.Now()
	}
	return time.Now()
}

func (h *Hub) readInventory(ctx context.Context) *hubInventory {
	var v struct {
		// Only an explicit empty array means there are no hosts.
		Nodes *[]hubNodeAgents `json:"nodes"`
	}
	err := h.do(ctx, http.MethodGet, "/v1/nodes/agents", nil, &v)
	snapshot := &hubInventory{at: h.now(), err: err}
	if snapshot.err != nil {
		return snapshot
	}
	if v.Nodes == nil {
		snapshot.err = errors.New("hub: agents response has no nodes array")
		return snapshot
	}
	snapshot.nodes = make(map[string]hubNodeAgents, len(*v.Nodes))
	for _, n := range *v.Nodes {
		snapshot.nodes[n.MachineID] = n
	}
	return snapshot
}

// inventory pins discovery for the pass. A removal can reuse that read or a
// later one for less than a minute. Waiters can leave on their own budgets.
func (h *Hub) inventory(ctx context.Context, discovery bool) *hubInventory {
	h.once.Do(func() { h.gate = make(chan struct{}, 1) })
	select {
	case <-ctx.Done():
		return &hubInventory{err: ctx.Err()}
	case h.gate <- struct{}{}:
		defer func() { <-h.gate }()
	}

	if err := ctx.Err(); err != nil {
		return &hubInventory{err: err}
	}
	if discovery && h.discovery != nil {
		return h.discovery
	}
	v := h.latest
	if v == nil || h.now().Sub(v.at) >= time.Minute {
		v = h.readInventory(ctx)
		// Cache hub failures too, but a caller's budget belongs only to it.
		if v.err != nil && ctx.Err() != nil {
			return v
		}
		h.latest = v
	}
	if discovery {
		h.discovery = v
	}
	return v
}

// Agents returns one machine's discovery row, shared for the pass.
func (h *Hub) Agents(ctx context.Context, machine string) (hubNodeAgents, error) {
	return h.inventory(ctx, true).machine(machine)
}

func (v *hubInventory) machine(machine string) (hubNodeAgents, error) {
	if v.err != nil {
		return hubNodeAgents{}, unreachableNode(machine, v.err)
	}
	row, ok := v.nodes[machine]
	switch {
	case !ok:
		return hubNodeAgents{}, &HostUnreachable{Machine: machine, Reason: "unknown"}
	case unreachableCode(row.Error):
		return hubNodeAgents{}, &HostUnreachable{Machine: machine, Reason: row.Error}
	case row.Error != "":
		return hubNodeAgents{}, fmt.Errorf("hub: machine %s %s", machine, row.Error)
	case row.State != "connected":
		// Only a connected node's list is current; never trust another
		// state's rows even without an error code.
		return hubNodeAgents{}, fmt.Errorf("hub: machine %s %s", machine, row.State)
	case row.Agents == nil:
		return hubNodeAgents{}, fmt.Errorf("hub: machine %s missing agents", machine)
	}
	return row, nil
}

// Command runs one node command and decodes its result. A node that answers
// with an error comes back as HTTP 200 carrying `error` (and optionally
// `detail`) and no result; that is a hubError, never a missing result.
func (h *Hub) Command(ctx context.Context, machine, op string, args any, out any) error {
	var v struct {
		Result json.RawMessage `json:"result"`
		Error  string          `json:"error"`
		Detail string          `json:"detail"`
	}
	path := "/v1/nodes/" + url.PathEscape(machine) + "/command"
	timeout := callTimeout
	if op == "worktree.remove" {
		timeout = RemovalTimeout
	}
	if err := h.doWithin(ctx, timeout, http.MethodPost, path, map[string]any{"op": op, "args": args}, &v); err != nil {
		return err
	}
	if v.Error != "" {
		return &hubError{Status: http.StatusOK, Code: v.Error, Detail: v.Detail, Client: h.Client, Path: path}
	}
	if len(v.Result) == 0 {
		return fmt.Errorf("hub %s: missing result", op)
	}
	return json.Unmarshal(v.Result, out)
}

// HubHost is one session host reached through the hub. The node owns its jobs
// directory, so Host.Jobs is not used.
type HubHost struct {
	Hub     *Hub
	Machine string
}

func (h HubHost) Panes(ctx context.Context) ([]Pane, error) {
	row, err := h.Hub.Agents(ctx, h.Machine)
	if err != nil {
		return nil, err
	}
	return row.Agents, nil
}

func (h HubHost) AllPanes(ctx context.Context) ([]Pane, error) {
	return fullPanes(h.Hub.Agents(ctx, h.Machine))
}

// FreshAllPanes checks the shared inventory age before a removal.
func (h HubHost) FreshAllPanes(ctx context.Context) ([]Pane, error) {
	return fullPanes(h.Hub.inventory(ctx, false).machine(h.Machine))
}

// SnapshotPanes must observe panes opened since the ordinary refusal.
func (h HubHost) SnapshotPanes(ctx context.Context) ([]Pane, error) {
	return fullPanes(h.Hub.readInventory(ctx).machine(h.Machine))
}

func fullPanes(row hubNodeAgents, err error) ([]Pane, error) {
	if err != nil {
		return nil, err
	}
	if !row.PanesOK || row.Panes == nil {
		return nil, fmt.Errorf("hub: machine %s pane list unavailable", row.MachineID)
	}
	return row.Panes, nil
}

// WorktreeEvidence is the node's read-only snapshot for orphan worktrees.
type WorktreeEvidence struct {
	Locked           bool     `json:"locked"`
	Modified         bool     `json:"modified"`
	Ignored          []string `json:"ignored"`
	IgnoredTruncated bool     `json:"ignored_truncated"`
	Merged           bool     `json:"merged"`
	Upstream         string   `json:"upstream"`
	UpstreamHead     string   `json:"upstream_head"`
	TouchedAt        int64    `json:"touched_at"`
	ProcessInUse     *bool    `json:"process_in_use"`
	Error            string   `json:"error"`
	// Job is the newest job the node knows for this checkout.
	Job JobName `json:"job"`
}

// JobName is a `job` a node names. A value of another JSON type reads as none,
// so it never loses the answer that carries it (hk 11923).
type JobName string

func (n *JobName) UnmarshalJSON(b []byte) error {
	var s string
	if json.Unmarshal(b, &s) != nil {
		s = ""
	}
	*n = JobName(s)
	return nil
}

// WorktreeEvidenceInspector is the optional node-backed evidence read.
type WorktreeEvidenceInspector interface {
	InspectWithEvidence(ctx context.Context, cwd, base string) (*Worktree, *WorktreeEvidence, error)
}

type worktreeInspectReply struct {
	Worktree *struct {
		Path      string `json:"path"`
		Branch    string `json:"branch"`
		Head      string `json:"head"`
		OriginURL string `json:"origin_url"`
		Common    string `json:"common"`
	} `json:"worktree"`
}

func (v worktreeInspectReply) worktree() *Worktree {
	if v.Worktree == nil {
		return nil
	}
	w := v.Worktree
	return &Worktree{Path: w.Path, Branch: w.Branch, Head: w.Head, Repo: RepoFromRemote(w.OriginURL), Common: w.Common}
}

// Inspect matches Exec.Inspect: nil for a path that is not a linked worktree.
func (h HubHost) Inspect(ctx context.Context, cwd string) (*Worktree, error) {
	var v worktreeInspectReply
	if err := h.inspect(ctx, cwd, nil, &v); err != nil {
		return nil, err
	}
	return v.worktree(), nil
}

func (h HubHost) InspectWithEvidence(ctx context.Context, cwd, base string) (*Worktree, *WorktreeEvidence, error) {
	var v struct {
		worktreeInspectReply
		Evidence *WorktreeEvidence `json:"evidence"`
	}
	if err := h.inspect(ctx, cwd, map[string]string{"base": base}, &v); err != nil {
		return nil, nil, err
	}
	return v.worktree(), v.Evidence, nil
}

func (h HubHost) inspect(ctx context.Context, cwd string, evidence map[string]string, out any) error {
	args := map[string]any{"cwd": cwd}
	if evidence != nil {
		args["evidence"] = evidence
	}
	return unreachableNode(h.Machine, h.Hub.Command(ctx, h.Machine, "worktree.inspect", args, out))
}

// WorktreeList reads one page of the worktrees of a common git dir (panewire's
// read-only worktree.list). The node picks the page size; an empty cursor is
// the first page.
func (h HubHost) WorktreeList(ctx context.Context, common, cursor string) (WorktreePage, error) {
	return h.worktreePage(ctx, common, cursor, true)
}

// statusNotRead is the Status.Error of a row from a status-free page: the row's
// status was never read, so it must not read as clean.
const statusNotRead = "status not read: listed without status"

// WorktreeListWithoutStatus reads the same page as WorktreeList with
// `status: false`, so the node skips its per-row git probes. Its rows carry no
// status: each Status.Error is statusNotRead, so Clean is false. A node or hub
// that does not know the argument (invalid_args or invalid_request, detail not
// common_dir_missing) gets the same page once more with the plain call, and
// that answer is returned as it is, rows and error included. Any other error,
// and common_dir_missing, is returned at once.
func (h HubHost) WorktreeListWithoutStatus(ctx context.Context, common, cursor string) (WorktreePage, error) {
	page, err := h.worktreePage(ctx, common, cursor, false)
	switch {
	case err == nil:
		for i := range page.Worktrees {
			page.Worktrees[i].Status.Error = statusNotRead
		}
		return page, nil
	case UnsupportedArg(err) && !commonDirMissing(err) && ctx.Err() == nil:
		return h.WorktreeList(ctx, common, cursor)
	}
	return WorktreePage{}, err
}

// commonDirMissing matches the node's invalid_args answer for a clone that is not
// on that node: the detail a hub that supports it adds.
func commonDirMissing(err error) bool {
	var h *hubError
	return errors.As(err, &h) && strings.TrimSpace(h.Detail) == "common_dir_missing"
}

// worktreePage is one worktree.list page; status false asks the node to skip
// the status probes and is left out of the request otherwise.
func (h HubHost) worktreePage(ctx context.Context, common, cursor string, status bool) (WorktreePage, error) {
	var v struct {
		Worktrees []struct {
			Path     string `json:"path"`
			Branch   string `json:"branch"`
			Head     string `json:"head"`
			Detached bool   `json:"detached"`
			Status   struct {
				Dirty     bool   `json:"dirty"`
				Untracked int    `json:"untracked"`
				Ignored   int    `json:"ignored"`
				Error     string `json:"error"`
			} `json:"status"`
		} `json:"worktrees"`
		NextCursor string `json:"next_cursor"`
		Total      int    `json:"total"`
	}
	args := map[string]any{"common": common}
	if cursor != "" {
		args["cursor"] = cursor
	}
	if !status {
		args["status"] = false
	}
	if err := h.Hub.Command(ctx, h.Machine, "worktree.list", args, &v); err != nil {
		return WorktreePage{}, unreachableNode(h.Machine, err)
	}
	page := WorktreePage{NextCursor: v.NextCursor, Total: v.Total}
	for _, w := range v.Worktrees {
		page.Worktrees = append(page.Worktrees, ListedWorktree{Path: w.Path, Branch: w.Branch, Head: w.Head, Detached: w.Detached,
			Status: WorktreeStatus{Dirty: w.Status.Dirty, Untracked: w.Status.Untracked, Ignored: w.Status.Ignored, Error: w.Status.Error}})
	}
	return page, nil
}

// WorktreeRemove asks the node to apply the same guarded cleanup checks used
// by Exec before removing a merged worktree. detached marks a reviewer
// checkout (no branch): the node refuses a detached worktree unless the
// request says so, and refuses a branch worktree when it does.
func (h HubHost) WorktreeRemove(ctx context.Context, cwd, expectHead, base string, regenerable []string, detached bool) (WorktreeRemoveResult, error) {
	return h.WorktreeRemoveDisposable(ctx, cwd, expectHead, base, regenerable, nil, nil, detached)
}

// WorktreeRemoveDisposable sends the disposable untracked list and the
// expendable change globs with the same guarded removal; an empty list is left
// out. expendable is for a branch worktree only: the node refuses it with
// detached. A node that predates an argument refuses the whole request; the
// call is then retried without expendable first and, if still refused, without
// disposable too. That node's own dirty check decides, so a worktree with such
// a file waits for the node upgrade instead of removing anything unguarded.
func (h HubHost) WorktreeRemoveDisposable(ctx context.Context, cwd, expectHead, base string, regenerable, disposable, expendable []string, detached bool) (WorktreeRemoveResult, error) {
	// The node refuses a null list as invalid_request, so "no regenerable
	// globs" is sent as an empty list. The list goes as configured: a
	// slash-free name never becomes a directory approval, only an explicit
	// pattern ending in `/` approves a wholly ignored `dir/` entry.
	if regenerable == nil {
		regenerable = []string{}
	}
	args := map[string]any{"cwd": cwd, "expect_head": expectHead, "base": base, "regenerable": regenerable, "detached": detached}
	if len(disposable) > 0 {
		args["disposable"] = disposable
	}
	if len(expendable) > 0 {
		args["expendable"] = expendable
	}
	v, err := h.removeCommand(ctx, args)
	// The newer argument goes first, so a node that only lacks expendable
	// still honours disposable.
	for _, name := range []string{"expendable", "disposable"} {
		if _, sent := args[name]; sent && err != nil && UnsupportedArg(err) {
			delete(args, name)
			v, err = h.removeCommand(ctx, args)
		}
	}
	if err != nil {
		return WorktreeRemoveResult{}, err
	}
	return v, nil
}

// WorktreeRemoveUntouched asks the node to remove a detached worktree of any
// name that nothing has touched for untouchedS seconds (panewire
// docs/node-commands.md, untouched_s). The node does not check that expectHead
// is on a remote: the caller proves that. A node or hub that refuses an argument
// is returned as it is (see UnsupportedArg), and the request is never sent again
// without untouched_s: the node would then judge it by the reviewer-checkout
// name rule, with no age.
func (h HubHost) WorktreeRemoveUntouched(ctx context.Context, cwd, expectHead, base string, regenerable []string, untouchedS int64) (WorktreeRemoveResult, error) {
	// The node refuses a null list, as in WorktreeRemoveDisposable.
	if regenerable == nil {
		regenerable = []string{}
	}
	return h.removeCommand(ctx, map[string]any{"cwd": cwd, "expect_head": expectHead, "base": base,
		"regenerable": regenerable, "detached": true, "untouched_s": untouchedS})
}

// Snapshot binds a branch removal to a remotely recoverable hand-over.
type Snapshot struct {
	Commit string `json:"commit"`
	Ref    string `json:"ref"`
	Job    string `json:"job"`
	Task   int64  `json:"task"`
}

type SavedFile struct {
	Path       string `json:"path"`
	SHA256     string `json:"sha256"`
	Attachment string `json:"attachment"`
}

type SnapshotRemover interface {
	WorktreeRemoveSnapshot(context.Context, string, string, string, []string, Snapshot) (WorktreeRemoveResult, error)
}

// Leftovers names the merged work whose uncommitted edits the node saves
// before it removes the checkout.
type Leftovers struct {
	Task int64 `json:"task"`
	Pull int   `json:"pull"`
	// KeepCommits asks the node to give the commits GitHub does not have a
	// name of their own first. A node that predates it answers invalid_args.
	KeepCommits *KeepCommits `json:"keep_commits,omitempty"`
}

// KeepCommits names the checkout's job, under which the node keeps its commits:
// refs/panewire/kept/<job>/<HEAD>.
type KeepCommits struct {
	Job string `json:"job"`
}

// Patch is the saved binary diff of a checkout's edits, new files included.
type Patch struct {
	SHA256     string `json:"sha256"`
	Attachment string `json:"attachment"`
	Size       int64  `json:"size"`
}

type LeftoversRemover interface {
	WorktreeRemoveLeftovers(context.Context, string, string, string, []string, Leftovers) (WorktreeRemoveResult, error)
}

// WorktreeRemoveLeftovers is for a branch worktree. The node refuses
// `leftovers` beside detached, snapshot, expendable or disposable, even empty
// ones, so none is sent, and it is never retried without `leftovers`.
func (h HubHost) WorktreeRemoveLeftovers(ctx context.Context, cwd, head, base string, regenerable []string, leftovers Leftovers) (WorktreeRemoveResult, error) {
	if regenerable == nil {
		regenerable = []string{}
	}
	return h.removeCommand(ctx, map[string]any{"cwd": cwd, "expect_head": head, "base": base, "regenerable": regenerable, "leftovers": leftovers})
}

// WorktreeRemoveSnapshot never relaxes the content check or retries without it.
func (h HubHost) WorktreeRemoveSnapshot(ctx context.Context, cwd, head, base string, regenerable []string, snapshot Snapshot) (WorktreeRemoveResult, error) {
	if regenerable == nil {
		regenerable = []string{}
	}
	return h.removeCommand(ctx, map[string]any{"cwd": cwd, "expect_head": head, "base": base, "regenerable": regenerable, "snapshot": snapshot})
}

func (h HubHost) removeCommand(ctx context.Context, args map[string]any) (WorktreeRemoveResult, error) {
	var v struct {
		Snapshot      string      `json:"snapshot"`
		Saved         []SavedFile `json:"saved"`
		SavedTotal    int         `json:"saved_total"`
		SavedDocument string      `json:"saved_document"`
		Reason        string      `json:"reason"`
		Job           JobName     `json:"job"`
		KeptRef       string      `json:"kept_ref"`
		KeptCommits   int         `json:"kept_commits"`
		LeftoversDoc  string      `json:"leftovers_document"`
		Patch         *Patch      `json:"patch"`
		Outcome       string      `json:"outcome"`
		Files         []string    `json:"files"`
		FilesTotal    int         `json:"files_total"`
		Changed       []string    `json:"changed"`
		ChangedTotal  int         `json:"changed_total"`
		RetryAfterS   int         `json:"retry_after_s"`
		Detail        string      `json:"detail"`
		Error         string      `json:"error"`
	}
	if err := h.Hub.Command(ctx, h.Machine, "worktree.remove", args, &v); err != nil {
		return WorktreeRemoveResult{}, unreachableNode(h.Machine, err)
	}
	detail := v.Detail
	if detail == "" {
		detail = v.Error
	}
	return WorktreeRemoveResult{Snapshot: v.Snapshot, Saved: v.Saved,
		SavedTotal: v.SavedTotal, SavedDocument: v.SavedDocument, Reason: v.Reason,
		Job: string(v.Job), KeptRef: v.KeptRef, KeptCommits: v.KeptCommits, LeftoversDocument: v.LeftoversDoc, Patch: v.Patch,
		Outcome: v.Outcome, Files: v.Files, FilesTotal: v.FilesTotal,
		Changed: v.Changed, ChangedTotal: v.ChangedTotal, RetryAfterS: v.RetryAfterS, Detail: detail}, nil
}

// WorktreePruner is the node's worktree.prune: it removes the stale
// registrations of one clone (panewire docs/node-commands.md, worktree.prune).
type WorktreePruner interface {
	WorktreePrune(ctx context.Context, common string, olderThanS int64, dryRun bool) (WorktreePruneResult, error)
}

// PruneKept is one registration the node kept, with the node's reason.
type PruneKept struct {
	Path   string
	Reason string
}

// WorktreePruneResult is the node's worktree.prune answer. Outcome is the
// node's result outcome; only ok reports what the node pruned and kept.
type WorktreePruneResult struct {
	Outcome   string
	Pruned    []string
	Kept      []PruneKept
	Truncated bool
}

// pruneOutcomes is the result outcome set worktree.prune answers with.
var pruneOutcomes = map[string]bool{"ok": true, "busy": true, "outside-work-root": true, "git-failed": true, "git_too_old": true}

// WorktreePrune asks the node to prune the stale registrations of the clone at
// common, removing them when dryRun is false. A node error (invalid_args for a
// clone that is not on the node) comes back as the Command error, as does an
// unknown command (see UnknownCommand).
func (h HubHost) WorktreePrune(ctx context.Context, common string, olderThanS int64, dryRun bool) (WorktreePruneResult, error) {
	var v struct {
		Outcome string   `json:"outcome"`
		Pruned  []string `json:"pruned"`
		Kept    []struct {
			Path   string `json:"path"`
			Reason string `json:"reason"`
		} `json:"kept"`
		Truncated bool `json:"truncated"`
	}
	args := map[string]any{"common": common, "older_than_s": olderThanS, "dry_run": dryRun}
	if err := h.Hub.Command(ctx, h.Machine, "worktree.prune", args, &v); err != nil {
		return WorktreePruneResult{}, unreachableNode(h.Machine, err)
	}
	if !pruneOutcomes[v.Outcome] {
		return WorktreePruneResult{}, fmt.Errorf("hub worktree.prune: unknown outcome %q", v.Outcome)
	}
	res := WorktreePruneResult{Outcome: v.Outcome, Pruned: v.Pruned, Truncated: v.Truncated}
	for _, k := range v.Kept {
		res.Kept = append(res.Kept, PruneKept{Path: k.Path, Reason: k.Reason})
	}
	return res, nil
}

// UnknownCommand reports a hub answer that does not know the op: the hub's own
// 400 invalid_request for an op outside its known list (panewire
// hub_node_command.go, handleNodeCommand). The arguments mergewake sends for
// worktree.prune are always well formed, so that answer names the op.
func UnknownCommand(err error) bool {
	var h *hubError
	return errors.As(err, &h) && h.Status == http.StatusBadRequest && h.Code == "invalid_request"
}
