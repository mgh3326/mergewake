package pipeline

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/mgh3326/mergewake/internal/config"
	"github.com/mgh3326/mergewake/internal/reap"
)

const (
	orphanHubRoot = "/work"
	orphanHubPath = orphanHubRoot + "/candidate"
)

var orphanHubNow = time.Unix(1_800_000_000, 0)

type orphanHubNode struct {
	root          string
	inspectPath   string
	also          []string // further paths inspect answers with a copy of tree
	list          []map[string]any
	tree          map[string]any
	evidence      map[string]any
	inspectError  string
	panes         []reap.Pane
	panesOK       bool
	disconnected  bool
	beforeInspect func(*http.Request)
	// worktree.remove answers removeError as a node error, else removeAnswer
	// (removed when nil); removeArgs keeps what each call sent.
	removeAnswer map[string]any
	removeError  string
	removeArgs   []map[string]any
	beforeRemove func(*http.Request)
}

func cleanOrphanHubNode(root string) *orphanHubNode {
	return &orphanHubNode{
		root: root, inspectPath: root + "/candidate",
		list: []map[string]any{{"path": root + "/project"}, {"path": root + "/candidate", "branch": "feat/x"}},
		tree: map[string]any{
			"path": root + "/candidate", "branch": "feat/x", "head": "abcd",
			"origin_url": "https://github.com/example/project.git",
		},
		evidence: map[string]any{
			"merged": true, "process_in_use": false,
			"touched_at": orphanHubNow.Add(-30 * 24 * time.Hour).Unix(),
		},
		panes: []reap.Pane{}, panesOK: true,
	}
}

type orphanHubFixture struct {
	s           *Service
	hosts       []*reapHost
	mu          sync.Mutex
	calls       []string
	panesStatus int
}

func newOrphanHubFixture(t *testing.T, nodes map[string]*orphanHubNode) *orphanHubFixture {
	t.Helper()
	cfg := config.Config{
		StateDir: t.TempDir(), Repos: []config.Repo{testRepo},
		Reap: config.Reap{Act: true, Regenerable: []string{"cache/"}, OrphanWorktrees: config.OrphanWorktrees{Enabled: true, Act: true}},
	}
	f := &orphanHubFixture{s: &Service{Config: cfg, Out: &bytes.Buffer{}, Now: func() time.Time { return orphanHubNow }}}
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		write := func(v any) { _ = json.NewEncoder(w).Encode(v) }
		record := func(call string) {
			f.mu.Lock()
			defer f.mu.Unlock()
			f.calls = append(f.calls, call)
		}
		if r.Method == http.MethodGet && r.URL.Path == "/v1/nodes/agents" {
			record("panes")
			if f.panesStatus != 0 {
				w.WriteHeader(f.panesStatus)
				return
			}
			var rows []map[string]any
			for name, n := range nodes {
				state := "connected"
				if n.disconnected {
					state = "disconnected"
				}
				rows = append(rows, map[string]any{"machine_id": name, "state": state, "agents": []any{}, "panes": n.panes, "panes_ok": n.panesOK})
			}
			write(map[string]any{"nodes": rows})
			return
		}
		name := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/v1/nodes/"), "/command")
		n := nodes[name]
		var cmd struct {
			Op   string
			Args map[string]any
		}
		if n == nil || r.Method != http.MethodPost || r.URL.Path != "/v1/nodes/"+name+"/command" || json.NewDecoder(r.Body).Decode(&cmd) != nil {
			t.Errorf("unexpected hub request %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		record(name + " " + cmd.Op)
		switch cmd.Op {
		case "worktree.list":
			if !reflect.DeepEqual(cmd.Args, map[string]any{"common": n.root + "/project/.git"}) {
				t.Errorf("list args = %v", cmd.Args)
			}
			write(map[string]any{"result": map[string]any{"worktrees": n.list}})
		case "worktree.inspect":
			path, tree := n.inspectPath, n.tree
			if cwd, _ := cmd.Args["cwd"].(string); slices.Contains(n.also, cwd) {
				path, tree = cwd, maps.Clone(n.tree)
				tree["path"] = cwd
			}
			want := map[string]any{"cwd": path, "evidence": map[string]any{"base": "main"}}
			if !reflect.DeepEqual(cmd.Args, want) {
				t.Errorf("inspect args = %v, want %v", cmd.Args, want)
			}
			f.mu.Lock()
			before := n.beforeInspect
			f.mu.Unlock()
			if before != nil {
				before(r)
				if r.Context().Err() != nil {
					return
				}
			}
			if n.inspectError != "" {
				write(map[string]any{"error": n.inspectError})
				return
			}
			result := map[string]any{"worktree": tree}
			if n.evidence != nil {
				result["evidence"] = n.evidence
			}
			write(map[string]any{"result": result})
		case "worktree.remove":
			f.mu.Lock()
			n.removeArgs = append(n.removeArgs, cmd.Args)
			before := n.beforeRemove
			f.mu.Unlock()
			if before != nil {
				before(r)
				if r.Context().Err() != nil {
					return
				}
			}
			switch {
			case n.removeError != "":
				write(map[string]any{"error": n.removeError})
			case n.removeAnswer != nil:
				write(map[string]any{"result": n.removeAnswer})
			default:
				write(map[string]any{"result": map[string]any{"outcome": "removed"}})
			}
		default:
			t.Errorf("unexpected hub operation %s", cmd.Op)
			w.WriteHeader(http.StatusBadRequest)
		}
	})
	origin, client := hubTransport(t, handler)
	hub := &reap.Hub{URL: origin, HTTP: client, Now: f.s.now}
	for name, n := range nodes {
		host := reap.Host{Name: name, WorkRoot: n.root}
		f.s.Config.Hosts = append(f.s.Config.Hosts, host)
		f.hosts = append(f.hosts, &reapHost{host: host, viaHub: true, trees: map[string]*reap.Worktree{},
			ops: timedHubOps{Ops: reap.HubHost{Hub: hub, Machine: name}}})
	}
	return f
}

func TestOrphanWorktreeHubRefreshBeforeRemoval(t *testing.T) {
	for _, tc := range []struct {
		name, reason string
		status       int
	}{
		{"new pane", "pane-in-use", 0},
		{"failed refresh", "pane-scan-failed", http.StatusServiceUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, n := detachedFixture(t)
			ctx := context.Background()
			ops := f.hosts[0].ops
			if panes, err := ops.AllPanes(ctx); err != nil || len(panes) != 0 {
				t.Fatalf("discovery: %v %v", panes, err)
			}
			f.s.Now = func() time.Time { return orphanHubNow.Add(time.Minute) }
			n.panes = []reap.Pane{{ID: "p1", Cwd: orphanHubPath}}
			f.panesStatus = tc.status
			for range 2 {
				rows, errs := detachedSweep{}.run(ctx, f)
				if len(rows) != 1 || rows[0].Result != "kept" || rows[0].Reason != tc.reason ||
					(len(errs) != 0) != (tc.status != 0) || len(n.removeArgs) != 0 {
					t.Fatalf("rows=%+v errors=%v removals=%v, want kept %s", rows, errs, n.removeArgs, tc.reason)
				}
			}
			f.assertCalls(t, "panes", "node worktree.list", "node worktree.inspect", "panes", "node worktree.list", "node worktree.inspect")
			if panes, err := ops.AllPanes(ctx); err != nil || len(panes) != 0 {
				t.Fatalf("discovery changed: %v %v", panes, err)
			}
		})
	}
}

func TestOrphanWorktreeHubRefreshDisconnectedHost(t *testing.T) {
	a := detachOrphan(cleanOrphanHubNode("/a"))
	b := detachOrphan(cleanOrphanHubNode("/b"))
	f := newOrphanHubFixture(t, map[string]*orphanHubNode{"a": a, "b": b})
	f.s.Config.Reap.OrphanWorktrees = config.OrphanWorktrees{Enabled: true, ActDetached: true}
	ctx := context.Background()
	for _, host := range f.hosts {
		if _, err := host.ops.AllPanes(ctx); err != nil {
			t.Fatal(err)
		}
	}
	f.s.Now = func() time.Time { return orphanHubNow.Add(time.Minute) }
	a.disconnected = true
	rows, errs := detachedSweep{}.run(ctx, f)
	if len(errs) != 1 || len(a.removeArgs) != 0 || len(b.removeArgs) != 1 {
		t.Fatalf("rows=%+v errors=%v removals a=%v b=%v", rows, errs, a.removeArgs, b.removeArgs)
	}
	for _, row := range rows {
		if row.Host == "a" && row.Result == "kept" && row.Reason == "pane-scan-failed" {
			return
		}
	}
	t.Fatalf("missing kept row for a: %+v", rows)
}

func (f *orphanHubFixture) sweep(ctx context.Context, acting, durable bool) (rows []reapReceipt, errs []error) {
	errs = f.s.reapOrphanWorktrees(ctx, testRepo, f.hosts, acting && f.s.Config.Reap.Act && f.s.Config.Reap.OrphanWorktrees.Act, durable, orphanDetached{}, func(r reapReceipt) { rows = append(rows, r) })
	return rows, errs
}

func (f *orphanHubFixture) assertCalls(t *testing.T, want ...string) {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	if !reflect.DeepEqual(f.calls, want) {
		t.Fatalf("hub calls = %v, want %v", f.calls, want)
	}
}

func TestOrphanWorktreeHubWouldRemove(t *testing.T) {
	f := newOrphanHubFixture(t, map[string]*orphanHubNode{"node": cleanOrphanHubNode(orphanHubRoot)})
	rows, errs := f.sweep(context.Background(), false, false)
	if len(errs) != 0 || len(rows) != 1 || rows[0].Worktree != orphanHubPath || rows[0].Result != "would-remove" || rows[0].Reason != "" {
		t.Fatalf("rows=%+v errors=%v, want one would-remove for %s", rows, errs, orphanHubPath)
	}
	f.assertCalls(t, "node worktree.list", "node worktree.inspect", "panes")
}

type orphanHubVerdict struct {
	name, reason string
	change       func(*orphanHubNode)
	wantError    bool
}

// orphanHubVerdicts are the guards of the hub branch, one case each.
func orphanHubVerdicts() []orphanHubVerdict {
	return []orphanHubVerdict{
		{name: "clean with process false"},
		{name: "old node", reason: "host-evidence-unavailable", change: func(n *orphanHubNode) { n.inspectError = "invalid_args" }},
		{name: "old hub", reason: "host-evidence-unavailable", change: func(n *orphanHubNode) { n.inspectError = "invalid_request" }},
		{name: "inspect error", reason: "inspect-failed", wantError: true, change: func(n *orphanHubNode) { n.inspectError = "herdr_failed" }},
		{name: "null worktree", reason: "worktree-identity-unknown", change: func(n *orphanHubNode) { n.tree = nil }},
		{name: "different path", reason: "worktree-identity-unknown", change: func(n *orphanHubNode) { n.tree["path"] = "/other" }},
		{name: "different repo", reason: "worktree-identity-unknown", change: func(n *orphanHubNode) { n.tree["origin_url"] = "https://github.com/example/other.git" }},
		{name: "missing evidence", reason: "host-evidence-unavailable", change: func(n *orphanHubNode) { n.evidence = nil }},
		{name: "error takes precedence", reason: "evidence-status-unreadable", change: func(n *orphanHubNode) {
			n.evidence["error"] = "status-unreadable"
			n.evidence["locked"] = true
		}},
		{name: "locked", reason: "locked", change: func(n *orphanHubNode) { n.evidence["locked"] = true }},
		{name: "modified", reason: "modified-file", change: func(n *orphanHubNode) { n.evidence["modified"] = true }},
		{name: "ignored truncated", reason: "ignored-list-truncated", change: func(n *orphanHubNode) { n.evidence["ignored_truncated"] = true }},
		{name: "ignored not regenerable", reason: "ignored-file-not-regenerable", change: func(n *orphanHubNode) { n.evidence["ignored"] = []string{"local.env"} }},
		{name: "ignored regenerable", change: func(n *orphanHubNode) { n.evidence["ignored"] = []string{"cache/"} }},
		{name: "unmerged", reason: "commits-not-proven-pushed", change: func(n *orphanHubNode) { n.evidence["merged"] = false }},
		{name: "upstream head matches", change: func(n *orphanHubNode) {
			n.evidence["merged"], n.evidence["upstream"], n.evidence["upstream_head"] = false, "refs/remotes/origin/feat/x", "abcd"
		}},
		{name: "upstream head differs", reason: "commits-not-proven-pushed", change: func(n *orphanHubNode) {
			n.evidence["merged"], n.evidence["upstream"], n.evidence["upstream_head"] = false, "refs/remotes/origin/feat/x", "dcba"
		}},
		{name: "detached and unmerged", reason: "commits-not-proven-pushed", change: func(n *orphanHubNode) {
			n.list[1]["detached"], n.list[1]["branch"], n.tree["branch"] = true, "", ""
			n.evidence["merged"] = false
		}},
		{name: "unknown age", reason: "younger-than-min-age-or-age-unknown", change: func(n *orphanHubNode) { n.evidence["touched_at"] = 0 }},
		{name: "future timestamp", reason: "younger-than-min-age-or-age-unknown", change: func(n *orphanHubNode) { n.evidence["touched_at"] = orphanHubNow.Add(time.Hour).Unix() }},
		{name: "exactly min age", reason: "younger-than-min-age-or-age-unknown", change: func(n *orphanHubNode) {
			n.evidence["touched_at"] = orphanHubNow.Add(-config.OrphanWorktreeMinAgeDefault).Unix()
		}},
		{name: "process field absent", reason: "process-scan-unavailable", change: func(n *orphanHubNode) { delete(n.evidence, "process_in_use") }},
		{name: "process uses tree", reason: "process-in-use", change: func(n *orphanHubNode) { n.evidence["process_in_use"] = true }},
		{name: "pane scan fails", reason: "pane-scan-failed", wantError: true, change: func(n *orphanHubNode) { n.panesOK = false }},
		{name: "pane uses tree", reason: "pane-in-use", change: func(n *orphanHubNode) { n.panes = []reap.Pane{{ID: "p1", Cwd: orphanHubPath}} }},
	}
}

func TestOrphanWorktreeHubEvidenceVerdicts(t *testing.T) {
	for _, tc := range orphanHubVerdicts() {
		t.Run(tc.name, func(t *testing.T) {
			n := cleanOrphanHubNode(orphanHubRoot)
			if tc.change != nil {
				tc.change(n)
			}
			f := newOrphanHubFixture(t, map[string]*orphanHubNode{"node": n})
			rows, errs := f.sweep(context.Background(), false, false)
			result := "would-remove"
			calls := []string{"node worktree.list", "node worktree.inspect"}
			if tc.reason != "" {
				result = "kept"
			}
			if result == "would-remove" || tc.reason == "pane-scan-failed" || tc.reason == "pane-in-use" {
				calls = append(calls, "panes")
			}
			if len(rows) != 1 || rows[0].Result != result || rows[0].Reason != tc.reason || (len(errs) != 0) != tc.wantError || len(errs) > 1 {
				t.Fatalf("rows=%+v errors=%v, want %s %q (error=%v)", rows, errs, result, tc.reason, tc.wantError)
			}
			f.assertCalls(t, calls...)
		})
	}
}

func TestOrphanWorktreeHubActingOnlyRecordsWouldRemove(t *testing.T) {
	f := newOrphanHubFixture(t, map[string]*orphanHubNode{"node": cleanOrphanHubNode(orphanHubRoot)})
	rows, errs := f.sweep(context.Background(), true, true)
	if len(errs) != 0 || len(rows) != 1 || rows[0].Result != "would-remove" {
		t.Fatalf("rows=%+v errors=%v", rows, errs)
	}
	f.assertCalls(t, "node worktree.list", "node worktree.inspect", "panes")
}

func TestOrphanWorktreeHubPhysicalRoot(t *testing.T) {
	const physical = "/physical/work"
	for _, tc := range []struct {
		name     string
		clones   []string
		wantRoot string
	}{
		{"one clone", []string{physical + "/project"}, physical},
		{"two clones", []string{physical + "/project", orphanHubRoot + "/project"}, orphanHubRoot},
	} {
		t.Run(tc.name, func(t *testing.T) {
			n := cleanOrphanHubNode(orphanHubRoot)
			n.list = []map[string]any{
				{"path": physical + "/candidate", "branch": "feat/x"},
				{"path": orphanHubPath, "branch": "feat/x"},
				{"path": "/unrelated/other/project"},
			}
			for _, path := range tc.clones {
				n.list = append(n.list, map[string]any{"path": path})
			}
			n.inspectPath = tc.wantRoot + "/candidate"
			n.tree["path"] = n.inspectPath
			f := newOrphanHubFixture(t, map[string]*orphanHubNode{"node": n})
			rows, errs := f.sweep(context.Background(), false, false)
			if len(errs) != 0 || len(rows) != 1 || rows[0].Worktree != n.inspectPath || rows[0].Result != "would-remove" {
				t.Fatalf("rows=%+v errors=%v, want only %s", rows, errs, n.inspectPath)
			}
			f.assertCalls(t, "node worktree.list", "node worktree.inspect", "panes")
		})
	}
}

func TestOrphanWorktreeHubInspectErrorContinuesAtNextHost(t *testing.T) {
	bad := cleanOrphanHubNode(orphanHubRoot)
	bad.inspectError = "herdr_failed"
	bad.list = append(bad.list, map[string]any{"path": "/work/later", "branch": "feat/y"})
	f := newOrphanHubFixture(t, map[string]*orphanHubNode{"a": bad, "b": cleanOrphanHubNode(orphanHubRoot)})
	rows, errs := f.sweep(context.Background(), false, false)
	if len(errs) != 1 || !strings.Contains(errs[0].Error(), "a orphan worktrees inspect") {
		t.Fatalf("errors=%v, want one inspect error on a", errs)
	}
	if len(rows) != 2 || rows[0].Host != "a" || rows[0].Reason != "inspect-failed" || rows[1].Host != "b" || rows[1].Result != "would-remove" {
		t.Fatalf("rows=%+v, want failed candidate on a and would-remove on b", rows)
	}
	f.assertCalls(t, "a worktree.list", "a worktree.inspect", "b worktree.list", "b worktree.inspect", "panes")
}

func TestOrphanWorktreeHubInspectShareCutRetriesCandidate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		useInProcessHub(t)
		n := cleanOrphanHubNode(orphanHubRoot)
		var first sync.Once
		n.beforeInspect = func(r *http.Request) {
			first.Do(func() { <-r.Context().Done() })
		}
		n.list = append(n.list, map[string]any{"path": "/work/later", "branch": "feat/y"})
		f := newOrphanHubFixture(t, map[string]*orphanHubNode{"a": n, "b": cleanOrphanHubNode(orphanHubRoot)})
		f.s.Config.Reap.OrphanWorktrees.PerHost = 1
		prior := orphanWorktreeCursor{Hosts: map[string]string{"a": "/work/aaa"}}
		if err := f.s.saveOrphanWorktreeCursor(testRepo.Name, prior); err != nil {
			t.Fatal(err)
		}
		passDeadline := time.Now().Add(30 * time.Second)
		parent := context.WithValue(context.Background(), reapBudgetKey{}, reapBudget{deadline: passDeadline, passDeadline: passDeadline})
		ctx, cancel := reapStageUntil(parent, time.Now().Add(time.Second))
		defer cancel()
		rows, errs := f.sweep(ctx, false, true)
		if len(rows) != 0 || len(errs) != 1 || !errors.Is(errs[0], ErrReapRepoBudget) {
			t.Fatalf("rows=%+v errors=%v, want only a budget cut", rows, errs)
		}
		cursor, err := f.s.orphanWorktreeCursor(testRepo.Name)
		if err != nil || cursor.Hosts["a"] != prior.Hosts["a"] {
			t.Fatalf("cursor=%+v err=%v, want last completed path unchanged", cursor, err)
		}
		f.assertCalls(t, "a worktree.list", "a worktree.inspect")
		rows, errs = f.sweep(context.Background(), false, true)
		if len(errs) != 0 || len(rows) != 2 || rows[0].Host != "b" || rows[1].Host != "a" || rows[1].Worktree != orphanHubPath || rows[1].Result != "would-remove" {
			t.Fatalf("rows=%+v errors=%v, want b first and the cut candidate retried on a", rows, errs)
		}
	})
}

func TestOrphanWorktreeHubInspectCutRotatesHosts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		useInProcessHub(t)
		nodes := map[string]*orphanHubNode{}
		for _, name := range []string{"a", "b", "c"} {
			nodes[name] = cleanOrphanHubNode(orphanHubRoot)
		}
		nodes["a"].beforeInspect = func(r *http.Request) { <-r.Context().Done() }
		f := newOrphanHubFixture(t, nodes)
		for pass := 1; pass <= 4; pass++ {
			ctx := orphanShare(t, 300*time.Millisecond)
			rows, errs := f.sweep(ctx, false, true)
			if len(errs) != 1 || !errors.Is(errs[0], ErrReapRepoBudget) {
				t.Fatalf("pass %d: errors=%v, want inspection budget cut", pass, errs)
			}
			cursor, err := f.s.orphanWorktreeCursor(testRepo.Name)
			if err != nil || cursor.Hosts["a"] != "" {
				t.Fatalf("pass %d: cursor=%+v err=%v, want a's candidate unchanged", pass, cursor, err)
			}
			if pass == 1 && cursor.NextHost != "b" {
				t.Fatalf("pass %d: next host = %q, want b after a started this pass", pass, cursor.NextHost)
			}
			if pass == 2 && (len(rows) != 2 || rows[0].Host != "b" || rows[1].Host != "c") {
				t.Fatalf("pass %d: rows=%+v, want rows for b and c before a is cut", pass, rows)
			}
		}
	})
}

func TestOrphanWorktreeHubCutAfterEarlierHostStartsAtCutHost(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		useInProcessHub(t)
		nodes := map[string]*orphanHubNode{
			"a": cleanOrphanHubNode(orphanHubRoot),
			"b": cleanOrphanHubNode(orphanHubRoot),
			"c": cleanOrphanHubNode(orphanHubRoot),
		}
		nodes["b"].beforeInspect = func(r *http.Request) { <-r.Context().Done() }
		f := newOrphanHubFixture(t, nodes)
		if err := f.s.saveOrphanWorktreeCursor(testRepo.Name, orphanWorktreeCursor{NextHost: "a"}); err != nil {
			t.Fatal(err)
		}
		rows, errs := f.sweep(orphanShare(t, 300*time.Millisecond), false, true)
		if len(errs) != 1 || !errors.Is(errs[0], ErrReapRepoBudget) || len(rows) != 1 || rows[0].Host != "a" {
			t.Fatalf("first pass: rows=%+v errors=%v, want a row then b cut", rows, errs)
		}
		cursor, err := f.s.orphanWorktreeCursor(testRepo.Name)
		if err != nil || cursor.NextHost != "b" {
			t.Fatalf("cursor=%+v err=%v, want b after b was cut", cursor, err)
		}
		f.mu.Lock()
		nodes["b"].beforeInspect = nil
		f.mu.Unlock()
		rows, errs = f.sweep(context.Background(), false, true)
		if len(errs) != 0 || len(rows) != 3 || rows[0].Host != "b" || rows[1].Host != "c" || rows[2].Host != "a" {
			t.Fatalf("second pass: rows=%+v errors=%v, want b's cut candidate first", rows, errs)
		}
	})
}

// A work root that is a symlink to a directory with another name.
func TestOrphanWorktreeHubRenamedWorkRoot(t *testing.T) {
	const physical = "/mnt/disk/projects"
	n := cleanOrphanHubNode("/home/u/work")
	n.list = []map[string]any{{"path": physical + "/project"}, {"path": physical + "/candidate", "branch": "feat/x"}}
	n.inspectPath, n.tree["path"] = physical+"/candidate", physical+"/candidate"
	f := newOrphanHubFixture(t, map[string]*orphanHubNode{"node": n})
	rows, errs := f.sweep(context.Background(), false, false)
	if len(errs) != 0 || len(rows) != 1 || rows[0].Worktree != n.inspectPath || rows[0].Result != "would-remove" {
		t.Fatalf("rows=%+v errors=%v, want would-remove for %s", rows, errs, n.inspectPath)
	}
}

func TestOrphanWorktreeHubWorkRootChoice(t *testing.T) {
	const configured = "/home/u/work"
	for _, tc := range []struct {
		name  string
		paths []string
		want  string
	}{
		{"one, same parent name", []string{"/mnt/work/project"}, "/mnt/work"},
		{"one, other parent name", []string{"/mnt/disk/projects/project"}, "/mnt/disk/projects"},
		{"two, one under the configured name", []string{"/other/project", "/mnt/work/project"}, "/mnt/work"},
		{"two, neither under it", []string{"/other/project", "/mnt/projects/project"}, configured},
		{"two, both under it", []string{"/a/work/project", "/b/work/project"}, configured},
		{"none", []string{"/mnt/work/candidate"}, configured},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var entries []reap.Entry
			for _, path := range tc.paths {
				entries = append(entries, reap.Entry{Path: path})
			}
			if got := orphanHubWorkRoot(configured, "project", entries); got != tc.want {
				t.Fatalf("root = %s, want %s", got, tc.want)
			}
		})
	}
}

func TestOrphanWorktreeHubListingWithoutMainClone(t *testing.T) {
	for _, tc := range []struct {
		name   string
		list   []map[string]any
		errors int
	}{
		{"no main clone", []map[string]any{{"path": orphanHubPath, "branch": "feat/x"}}, 1},
		{"main clone at neither named root", []map[string]any{{"path": orphanHubPath}, {"path": "/a/project"}, {"path": "/b/project"}}, 1},
		{"empty listing", []map[string]any{}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bad := cleanOrphanHubNode(orphanHubRoot)
			bad.list = tc.list
			f := newOrphanHubFixture(t, map[string]*orphanHubNode{"a": bad, "b": cleanOrphanHubNode(orphanHubRoot)})
			rows, errs := f.sweep(context.Background(), false, false)
			if len(errs) != tc.errors || len(rows) != 1 || rows[0].Host != "b" || rows[0].Result != "would-remove" {
				t.Fatalf("rows=%+v errors=%v, want %d errors and only b's row", rows, errs, tc.errors)
			}
			for _, err := range errs {
				if msg := err.Error(); !strings.HasPrefix(msg, "a ") || !strings.Contains(msg, testRepo.Name) {
					t.Fatalf("error = %q, want host a and %s", msg, testRepo.Name)
				}
			}
			f.assertCalls(t, "a worktree.list", "b worktree.list", "b worktree.inspect", "panes")
		})
	}
}

// threeOrphanHubNode has three candidates that pass every evidence guard and a
// pane list that cannot be read.
func threeOrphanHubNode() *orphanHubNode {
	n := cleanOrphanHubNode(orphanHubRoot)
	for _, name := range []string{"second", "third"} {
		path := orphanHubRoot + "/" + name
		n.list = append(n.list, map[string]any{"path": path, "branch": "feat/x"})
		n.also = append(n.also, path)
	}
	n.panesOK = false
	return n
}

func TestOrphanWorktreeHubUnreadablePanesOneErrorPerHost(t *testing.T) {
	for _, names := range [][]string{{"a"}, {"a", "b"}} {
		t.Run(fmt.Sprint(len(names), " hosts"), func(t *testing.T) {
			nodes := map[string]*orphanHubNode{}
			for _, name := range names {
				nodes[name] = threeOrphanHubNode()
			}
			f := newOrphanHubFixture(t, nodes)
			// The second pass reports again: the limit is per pass.
			for pass := 1; pass <= 2; pass++ {
				rows, errs := f.sweep(context.Background(), false, false)
				if len(rows) != 3*len(names) || len(errs) != len(names) {
					t.Fatalf("pass %d: rows=%+v errors=%v, want %d errors", pass, rows, errs, len(names))
				}
				for _, row := range rows {
					if row.Result != "kept" || row.Reason != "pane-scan-failed" {
						t.Fatalf("pass %d: row=%+v", pass, row)
					}
				}
				for i, name := range names {
					if !strings.HasPrefix(errs[i].Error(), name+" orphan worktrees pane scan") {
						t.Fatalf("pass %d: errors=%v", pass, errs)
					}
				}
			}
		})
	}
}

// paneErrorOps answers each pane read with the next of errs.
type paneErrorOps struct {
	timedHubOps
	errs *[]error
}

func (o paneErrorOps) FreshAllPanes(context.Context) ([]reap.Pane, error) {
	err := (*o.errs)[0]
	*o.errs = (*o.errs)[1:]
	return nil, err
}

func TestOrphanWorktreeHubPaneBudgetStopIsNotARepeat(t *testing.T) {
	n := threeOrphanHubNode()
	n.list, n.also = n.list[:3], n.also[:1]
	f := newOrphanHubFixture(t, map[string]*orphanHubNode{"a": n})
	errs := []error{errors.New("unread"), fmt.Errorf("%w: host all-panes scan", ErrReapRepoBudget)}
	f.hosts[0].ops = paneErrorOps{f.hosts[0].ops.(timedHubOps), &errs}
	rows, got := f.sweep(context.Background(), false, false)
	if len(rows) != 2 || len(got) != 2 || !errors.Is(got[1], ErrReapRepoBudget) {
		t.Fatalf("rows=%+v errors=%v, want the pane failure and the budget stop", rows, got)
	}
}
