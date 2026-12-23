package pipeline

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"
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
	list          []map[string]any
	tree          map[string]any
	evidence      map[string]any
	inspectError  string
	panes         []reap.Pane
	panesOK       bool
	beforeInspect func(*http.Request)
}

func cleanOrphanHubNode(root string) *orphanHubNode {
	return &orphanHubNode{
		root: root,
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
	s     *Service
	hosts []*reapHost
	mu    sync.Mutex
	calls []string
}

func newOrphanHubFixture(t *testing.T, nodes map[string]*orphanHubNode) *orphanHubFixture {
	t.Helper()
	cfg := config.Config{
		StateDir: t.TempDir(), Repos: []config.Repo{testRepo},
		Reap: config.Reap{Act: true, Regenerable: []string{"cache/"}, OrphanWorktrees: config.OrphanWorktrees{Enabled: true, Act: true}},
	}
	f := &orphanHubFixture{s: &Service{Config: cfg, Out: &bytes.Buffer{}, Now: func() time.Time { return orphanHubNow }}}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		write := func(v any) { _ = json.NewEncoder(w).Encode(v) }
		record := func(call string) {
			f.mu.Lock()
			defer f.mu.Unlock()
			f.calls = append(f.calls, call)
		}
		if r.Method == http.MethodGet && r.URL.Path == "/v1/nodes/agents" {
			record("panes")
			var rows []map[string]any
			for name, n := range nodes {
				rows = append(rows, map[string]any{"machine_id": name, "state": "connected", "agents": []any{}, "panes": n.panes, "panes_ok": n.panesOK})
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
			want := map[string]any{"cwd": orphanHubPath, "evidence": map[string]any{"base": "main"}}
			if !reflect.DeepEqual(cmd.Args, want) {
				t.Errorf("inspect args = %v, want %v", cmd.Args, want)
			}
			if n.beforeInspect != nil {
				n.beforeInspect(r)
				if r.Context().Err() != nil {
					return
				}
			}
			if n.inspectError != "" {
				write(map[string]any{"error": n.inspectError})
				return
			}
			result := map[string]any{"worktree": n.tree}
			if n.evidence != nil {
				result["evidence"] = n.evidence
			}
			write(map[string]any{"result": result})
		default:
			t.Errorf("unexpected hub operation %s", cmd.Op)
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	t.Cleanup(server.Close)
	for name, n := range nodes {
		host := reap.Host{Name: name, WorkRoot: n.root}
		f.s.Config.Hosts = append(f.s.Config.Hosts, host)
		hub := &reap.Hub{URL: server.URL, HTTP: server.Client()}
		f.hosts = append(f.hosts, &reapHost{host: host, viaHub: true, trees: map[string]*reap.Worktree{},
			ops: timedHubOps{Ops: reap.HubHost{Hub: hub, Machine: name}}})
	}
	return f
}

func (f *orphanHubFixture) sweep(ctx context.Context, acting, durable bool) (rows []reapReceipt, errs []error) {
	errs = f.s.reapOrphanWorktrees(ctx, testRepo, f.hosts, acting && f.s.Config.Reap.Act && f.s.Config.Reap.OrphanWorktrees.Act, durable, func(r reapReceipt) { rows = append(rows, r) })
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
