package reap

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestHubOrigin(t *testing.T) {
	for raw, want := range map[string]string{
		"https://hub.example.invalid":      "https://hub.example.invalid",
		"https://hub.example.invalid/":     "https://hub.example.invalid",
		"http://127.0.0.1:8080":            "http://127.0.0.1:8080",
		"http://localhost:9":               "http://localhost:9",
		"http://hub.example.invalid":       "",
		"https://hub.example.invalid/v1":   "",
		"https://u:p@hub.example.invalid":  "",
		"https://hub.example.invalid/?x=1": "",
		"ftp://hub.example.invalid":        "",
		"hub.example.invalid":              "",
	} {
		got, err := HubOrigin(raw)
		if got != want || (err == nil) != (want != "") {
			t.Errorf("%s: got %q %v, want %q", raw, got, err, want)
		}
	}
}

func TestReadEnvFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "op.env")
	if err := os.WriteFile(path, []byte("# operator\nHUB_MACHINE_ID=operator\nHUB_TOKEN=\"tok\"\n\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	values, err := ReadEnvFile(path)
	if err != nil || values["HUB_TOKEN"] != "tok" || values["HUB_MACHINE_ID"] != "operator" {
		t.Fatalf("%v %v", values, err)
	}
	if err := os.Chmod(path, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadEnvFile(path); err == nil {
		t.Fatal("group/other-readable credential file accepted")
	}
	link := filepath.Join(dir, "link.env")
	if err := os.Symlink(path, link); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadEnvFile(link); err == nil {
		t.Fatal("symlinked credential file accepted")
	}
}

func TestHubCredential(t *testing.T) {
	dir := t.TempDir()
	for name, tt := range map[string]struct {
		body, want string
	}{
		"service":    {"HUB_MACHINE_ID=svc-mergewake\nHUB_TOKEN=tok\n", ""},
		"operator":   {"HUB_MACHINE_ID=operator\nHUB_TOKEN=tok\n", "hub operator credential"},
		"no id":      {"HUB_TOKEN=tok\n", "no HUB_MACHINE_ID"},
		"bad id":     {"HUB_MACHINE_ID=Svc Mergewake\nHUB_TOKEN=tok\n", "not a hub client id"},
		"no token":   {"HUB_MACHINE_ID=svc-mergewake\n", "no HUB_TOKEN"},
		"operator q": {"HUB_MACHINE_ID=\"operator\"\nHUB_TOKEN=tok\n", "hub operator credential"},
	} {
		path := filepath.Join(dir, strings.ReplaceAll(name, " ", "-")+".env")
		if err := os.WriteFile(path, []byte(tt.body), 0o600); err != nil {
			t.Fatal(err)
		}
		client, token, err := HubCredential(path)
		if tt.want == "" {
			if err != nil || client != "svc-mergewake" || token != "tok" {
				t.Errorf("%s: %q %q %v", name, client, token, err)
			}
		} else if err == nil || !strings.Contains(err.Error(), tt.want) || client != "" || token != "" {
			t.Errorf("%s: %q %q %v, want error %q", name, client, token, err, tt.want)
		}
	}
}

// The hub's scoped routes answer 403 scope_forbidden for a service whose
// scopes do not cover the request and 401 for an unknown credential. Either
// is an auth error for the host, never a host with no panes.
func TestHubScopeRefusalIsAnAuthError(t *testing.T) {
	for _, status := range []int{http.StatusForbidden, http.StatusUnauthorized} {
		hub, _ := fakeHub(t, func(hubRequest) (int, any) {
			return status, map[string]any{"error": "scope_forbidden"}
		})
		panes, err := (HubHost{Hub: hub, Machine: "node-a"}).Panes(context.Background())
		if panes != nil || !errors.Is(err, ErrHubAuth) || !strings.Contains(err.Error(), "scope/auth error") || !strings.Contains(err.Error(), "svc-mergewake") {
			t.Fatalf("%d: %v %v", status, panes, err)
		}
		if _, err := (HubHost{Hub: hub, Machine: "node-a"}).Inspect(context.Background(), "/w"); !errors.Is(err, ErrHubAuth) {
			t.Fatalf("%d inspect: %v", status, err)
		}
	}
	hub, _ := fakeHub(t, func(hubRequest) (int, any) { return http.StatusBadGateway, map[string]any{"error": "node_unavailable"} })
	if _, err := (HubHost{Hub: hub, Machine: "node-a"}).Panes(context.Background()); err == nil || errors.Is(err, ErrHubAuth) {
		t.Fatalf("502 read as an auth error: %v", err)
	}
}

type hubRequest struct {
	method, path, auth, client, cfID, cfSecret string
	body                                       map[string]any
}

func fakeHub(t *testing.T, answer func(hubRequest) (int, any)) (*Hub, *[]hubRequest) {
	t.Helper()
	var seen []hubRequest
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		req := hubRequest{method: r.Method, path: r.URL.Path, auth: r.Header.Get("Authorization"), client: r.Header.Get("X-Panewire-Machine-ID"), cfID: r.Header.Get("CF-Access-Client-Id"), cfSecret: r.Header.Get("CF-Access-Client-Secret")}
		if r.Body != nil {
			_ = json.NewDecoder(r.Body).Decode(&req.body)
		}
		seen = append(seen, req)
		status, body := answer(req)
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(body)
	}))
	t.Cleanup(server.Close)
	return &Hub{URL: server.URL, Client: "svc-mergewake", Token: "svc-token", CFID: "cf-id", CFSecret: "cf-secret"}, &seen
}

func TestHubAgentsFetchedOncePerPass(t *testing.T) {
	hub, seen := fakeHub(t, func(hubRequest) (int, any) {
		return http.StatusOK, map[string]any{"nodes": []any{
			map[string]any{"machine_id": "node-a", "state": "connected", "agents": []any{map[string]any{"pane_id": "w1:p1", "name": "job-a", "agent_status": "idle", "cwd": "/w"}}, "panes": []any{map[string]any{"pane_id": "w1:p1", "cwd": "/w"}}, "panes_ok": true},
			map[string]any{"machine_id": "node-b", "state": "connected", "agents": []any{}, "panes": nil, "panes_ok": false},
			map[string]any{"machine_id": "node-c", "state": "disconnected", "agents": nil, "error": "node_unavailable"},
			map[string]any{"machine_id": "node-d", "state": "disconnected", "agents": []any{}, "panes": []any{}, "panes_ok": true},
		}}
	})
	a := HubHost{Hub: hub, Machine: "node-a"}
	panes, err := a.Panes(context.Background())
	if err != nil || len(panes) != 1 || panes[0] != (Pane{ID: "w1:p1", Name: "job-a", Status: "idle", Cwd: "/w"}) {
		t.Fatalf("%+v %v", panes, err)
	}
	if all, err := a.AllPanes(context.Background()); err != nil || len(all) != 1 {
		t.Fatalf("%+v %v", all, err)
	}
	if _, err := (HubHost{Hub: hub, Machine: "node-b"}).AllPanes(context.Background()); err == nil {
		t.Fatal("unknown pane usage read as empty")
	}
	for _, machine := range []string{"node-c", "node-d", "node-z"} {
		if _, err := (HubHost{Hub: hub, Machine: machine}).Panes(context.Background()); err == nil {
			t.Fatalf("%s read as a host with no panes", machine)
		}
	}
	if len(*seen) != 1 {
		t.Fatalf("agent list fetched %d times", len(*seen))
	}
	got := (*seen)[0]
	if got.method != http.MethodGet || got.path != "/v1/nodes/agents" || got.auth != "Bearer svc-token" || got.client != "svc-mergewake" || got.cfID != "cf-id" || got.cfSecret != "cf-secret" {
		t.Fatalf("%+v", got)
	}
}

func TestHubHostCommands(t *testing.T) {
	var reply func(op string, args map[string]any) (int, any)
	hub, seen := fakeHub(t, func(r hubRequest) (int, any) {
		args, _ := r.body["args"].(map[string]any)
		return reply(r.body["op"].(string), args)
	})
	host := HubHost{Hub: hub, Machine: "node-a"}
	ctx := context.Background()
	result := func(v any) (int, any) { return http.StatusOK, map[string]any{"result": v} }

	reply = func(op string, args map[string]any) (int, any) {
		if op != "worktree.inspect" || args["cwd"] != "/w/repo.wt" {
			t.Fatalf("%s %v", op, args)
		}
		if _, sent := args["evidence"]; sent {
			t.Errorf("legacy inspect sent evidence: %v", args)
		}
		return result(map[string]any{"worktree": map[string]any{"path": "/w/repo.wt", "branch": "wk/x", "head": "aaaa", "origin_url": "https://github.com/example/project.git", "common": "/w/repo/.git"}})
	}
	w, err := host.Inspect(ctx, "/w/repo.wt")
	if err != nil || *w != (Worktree{Path: "/w/repo.wt", Branch: "wk/x", Head: "aaaa", Repo: "example/project", Common: "/w/repo/.git"}) {
		t.Fatalf("%+v %v", w, err)
	}
	if (*seen)[0].path != "/v1/nodes/node-a/command" || (*seen)[0].method != http.MethodPost {
		t.Fatalf("%+v", (*seen)[0])
	}
	reply = func(string, map[string]any) (int, any) { return result(map[string]any{"worktree": nil}) }
	if w, err := host.Inspect(ctx, "/w/plain"); w != nil || err != nil {
		t.Fatalf("%+v %v", w, err)
	}

}

func TestHubRefusesRedirect(t *testing.T) {
	var leaked bool
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		leaked = leaked || r.Header.Get("Authorization") != ""
	}))
	t.Cleanup(target.Close)
	hub, _ := fakeHub(t, func(hubRequest) (int, any) { return http.StatusOK, nil })
	redirect := httptest.NewServer(http.RedirectHandler(target.URL+"/v1/nodes/agents", http.StatusTemporaryRedirect))
	t.Cleanup(redirect.Close)
	hub.URL = redirect.URL
	if _, err := (HubHost{Hub: hub, Machine: "node-a"}).Panes(context.Background()); err == nil || leaked {
		t.Fatalf("redirect followed: err=%v leaked=%v", err, leaked)
	}
}

func TestWorktreeRemoveSendsListAsConfigured(t *testing.T) {
	hub, seen := fakeHub(t, func(r hubRequest) (int, any) {
		return http.StatusOK, map[string]any{"result": map[string]any{"outcome": "removed"}}
	})
	host := HubHost{Hub: hub, Machine: "node-a"}
	// A slash-free name never becomes a directory approval: only an
	// explicit pattern ending in `/` approves a wholly ignored `dir/`
	// entry at the node, so the list goes exactly as configured.
	want := []string{".venv", ".venv/", "node_modules/", "vendor/**"}
	if _, err := host.WorktreeRemove(context.Background(), "/w/repo.wt", "aaaa", "main", want, false); err != nil {
		t.Fatal(err)
	}
	if len(*seen) != 1 {
		t.Fatalf("saw %d requests", len(*seen))
	}
	args, _ := (*seen)[0].body["args"].(map[string]any)
	raw, _ := args["regenerable"].([]any)
	var sent []string
	for _, v := range raw {
		s, _ := v.(string)
		sent = append(sent, s)
	}
	if len(sent) != len(want) {
		t.Fatalf("worktree.remove regenerable = %v, want %v", sent, want)
	}
	for i := range want {
		if sent[i] != want[i] {
			t.Fatalf("worktree.remove regenerable = %v, want %v", sent, want)
		}
	}
}

// The removal of an untouched detached worktree sends untouched_s with
// detached, and a refused argument comes back after that one request.
func TestHubWorktreeRemoveUntouched(t *testing.T) {
	for _, code := range []string{"", "invalid_args", "invalid_request"} {
		hub, seen := fakeHub(t, func(hubRequest) (int, any) {
			if code != "" {
				return http.StatusOK, map[string]any{"error": code}
			}
			return http.StatusOK, map[string]any{"result": map[string]any{"outcome": "too-recent"}}
		})
		v, err := (HubHost{Hub: hub, Machine: "node-a"}).WorktreeRemoveUntouched(context.Background(), "/w/x", "abc", "main", nil, 86400)
		if code == "" && (err != nil || v.Outcome != "too-recent") || code != "" && !UnsupportedArg(err) {
			t.Fatalf("%q: %+v %v", code, v, err)
		}
		want := map[string]any{"op": "worktree.remove", "args": map[string]any{"cwd": "/w/x", "expect_head": "abc", "base": "main",
			"regenerable": []any{}, "detached": true, "untouched_s": float64(86400)}}
		if len(*seen) != 1 || !reflect.DeepEqual((*seen)[0].body, want) {
			t.Fatalf("%q: requests = %+v", code, *seen)
		}
	}
}

func connectedHubNode(machine, cwd string) map[string]any {
	return map[string]any{
		"machine_id": machine, "state": "connected", "agents": []any{},
		"panes": []Pane{{ID: machine + ":p1", Cwd: cwd}}, "panes_ok": true,
	}
}

func TestHubFreshAllPanesSharesOneAnswerWithinSixtySeconds(t *testing.T) {
	hub, seen := fakeHub(t, func(hubRequest) (int, any) {
		return http.StatusOK, map[string]any{"nodes": []any{
			connectedHubNode("a", "/a"), connectedHubNode("b", "/b"),
		}}
	})
	now := time.Unix(1_800_000_000, 0)
	hub.Now = func() time.Time { return now }
	a := HubHost{Hub: hub, Machine: "a"}
	b := HubHost{Hub: hub, Machine: "b"}
	ctx := t.Context()
	if _, err := a.AllPanes(ctx); err != nil {
		t.Fatal(err)
	}
	now = now.Add(59 * time.Second)
	for _, host := range []HubHost{a, b} {
		if _, err := host.FreshAllPanes(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if len(*seen) != 1 {
		t.Fatalf("discovery and two checks made %d GETs, want 1", len(*seen))
	}

	now = now.Add(time.Second)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for _, host := range []HubHost{a, b} {
		wg.Go(func() {
			<-start
			panes, err := host.FreshAllPanes(t.Context())
			if err != nil || len(panes) != 1 || panes[0].Cwd != "/"+host.Machine {
				t.Errorf("concurrent read: %+v %v", panes, err)
			}
		})
	}
	close(start)
	wg.Wait()
	if len(*seen) != 2 {
		t.Errorf("concurrent checks at 60 s made %d GETs, want 2 total", len(*seen))
	}
}

func TestHubFreshAllPanesReusesFailureButNeverAsStaleSuccess(t *testing.T) {
	status := http.StatusOK
	hub, seen := fakeHub(t, func(hubRequest) (int, any) {
		return status, map[string]any{"nodes": []any{connectedHubNode("a", "/a")}}
	})
	now := time.Unix(1_800_000_000, 0)
	hub.Now = func() time.Time { return now }
	host := HubHost{Hub: hub, Machine: "a"}
	if _, err := host.AllPanes(t.Context()); err != nil {
		t.Fatal(err)
	}
	now = now.Add(time.Minute)
	status = http.StatusServiceUnavailable
	for range 2 {
		if panes, err := host.FreshAllPanes(t.Context()); err == nil || panes != nil {
			t.Fatalf("failed read answered stale panes: %+v %v", panes, err)
		}
		now = now.Add(30 * time.Second)
	}
	if len(*seen) != 2 {
		t.Fatalf("failure within 60 s cost another GET, total %d", len(*seen))
	}
	status = http.StatusOK
	if panes, err := host.FreshAllPanes(t.Context()); err != nil || len(panes) != 1 || len(*seen) != 3 {
		t.Fatalf("retry after 60 s: panes=%v err=%v GETs=%d", panes, err, len(*seen))
	}
}

func TestHubFreshAllPanesDoesNotReuseCallerCancellation(t *testing.T) {
	for name, read := range map[string]func(HubHost, context.Context) ([]Pane, error){
		"discovery": HubHost.AllPanes,
		"refresh":   HubHost.FreshAllPanes,
	} {
		t.Run(name, func(t *testing.T) {
			entered := make(chan struct{})
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				select {
				case <-entered:
					_ = json.NewEncoder(w).Encode(map[string]any{"nodes": []any{connectedHubNode("a", "/a")}})
				default:
					close(entered)
					<-r.Context().Done()
				}
			}))
			defer server.Close()
			hub := &Hub{URL: server.URL, Now: func() time.Time { return time.Unix(1_800_000_000, 0) }}
			host := HubHost{Hub: hub, Machine: "a"}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			done := make(chan error, 1)
			go func() {
				_, err := read(host, ctx)
				done <- err
			}()
			<-entered
			cancel()
			if err := <-done; !errors.Is(err, context.Canceled) {
				t.Fatalf("cancelled read: %v", err)
			}
			if _, err := read(host, t.Context()); err != nil {
				t.Fatalf("next caller inherited the cancellation: %v", err)
			}
		})
	}
}
