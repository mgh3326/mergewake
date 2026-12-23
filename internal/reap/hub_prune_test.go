package reap

import (
	"context"
	"errors"
	"net/http"
	"testing"
)

// pruneAnswer is one node answer to worktree.prune: a result body, or a node
// error code (200 body error, as a node or hub answers), or a status and code.
type pruneAnswer struct {
	name   string
	status int
	body   any
	// wantOutcome is the decoded outcome when the call returns no error.
	wantOutcome string
	// wantErr is what the call's error must be: "" for none, "invalid_args",
	// "unknown", "unreachable", "auth" or "any".
	wantErr string
}

func pruneResult(outcome string, pruned []string, kept []map[string]any, truncated bool) any {
	res := map[string]any{"outcome": outcome, "truncated": truncated}
	if pruned != nil {
		res["pruned"] = pruned
	}
	if kept != nil {
		res["kept"] = kept
	}
	return map[string]any{"result": res}
}

var pruneAnswers = []pruneAnswer{
	{name: "ok", status: http.StatusOK, body: pruneResult("ok", []string{"/w/a"}, []map[string]any{{"path": "/w/b", "reason": "too-young"}}, false), wantOutcome: "ok"},
	{name: "ok-truncated", status: http.StatusOK, body: pruneResult("ok", nil, nil, true), wantOutcome: "ok"},
	{name: "busy", status: http.StatusOK, body: map[string]any{"result": map[string]any{"outcome": "busy", "retry_after_s": 30}}, wantOutcome: "busy"},
	{name: "outside-work-root", status: http.StatusOK, body: map[string]any{"result": map[string]any{"outcome": "outside-work-root"}}, wantOutcome: "outside-work-root"},
	{name: "git-failed", status: http.StatusOK, body: map[string]any{"result": map[string]any{"outcome": "git-failed"}}, wantOutcome: "git-failed"},
	{name: "git_too_old", status: http.StatusOK, body: map[string]any{"result": map[string]any{"outcome": "git_too_old"}}, wantOutcome: "git_too_old"},
	{name: "clone-missing", status: http.StatusOK, body: map[string]any{"error": "invalid_args"}, wantErr: "invalid_args"},
	{name: "unknown-command", status: http.StatusBadRequest, body: map[string]any{"error": "invalid_request"}, wantErr: "unknown"},
	{name: "unknown-outcome", status: http.StatusOK, body: map[string]any{"result": map[string]any{"outcome": "mystery"}}, wantErr: "any"},
	{name: "node-lost", status: http.StatusOK, body: map[string]any{"error": "node_lost"}, wantErr: "unreachable"},
	{name: "scope-forbidden", status: http.StatusForbidden, body: map[string]any{"error": "scope_forbidden"}, wantErr: "auth"},
}

// TestWorktreePruneAnswers sends worktree.prune with the three arguments the
// stage sends and classifies each node answer the way the pass reads it.
func TestWorktreePruneAnswers(t *testing.T) {
	for _, c := range pruneAnswers {
		t.Run(c.name, func(t *testing.T) {
			var sent map[string]any
			hub, reqs := fakeHub(t, func(req hubRequest) (int, any) {
				if req.body["op"] == "worktree.prune" {
					sent = req.body["args"].(map[string]any)
				}
				return c.status, c.body
			})
			res, err := HubHost{Hub: hub, Machine: "node-a"}.WorktreePrune(context.Background(), "/work/repo/.git", 86400, false)

			if len(*reqs) != 1 || (*reqs)[0].path != "/v1/nodes/node-a/command" {
				t.Fatalf("requests %#v, want one command to node-a", *reqs)
			}
			if sent["common"] != "/work/repo/.git" || sent["older_than_s"] != float64(86400) || sent["dry_run"] != false {
				t.Fatalf("args %#v, want common, older_than_s 86400 and dry_run false", sent)
			}
			switch c.wantErr {
			case "":
				if err != nil {
					t.Fatalf("err %v, want none", err)
				}
				if res.Outcome != c.wantOutcome {
					t.Fatalf("outcome %q, want %q", res.Outcome, c.wantOutcome)
				}
			case "invalid_args":
				if !InvalidArgs(err) {
					t.Fatalf("err %v, want invalid_args", err)
				}
			case "unknown":
				if !UnknownCommand(err) {
					t.Fatalf("err %v, want an unknown command", err)
				}
			case "unreachable":
				var unreachable *HostUnreachable
				if !errors.As(err, &unreachable) {
					t.Fatalf("err %v, want HostUnreachable", err)
				}
			case "auth":
				if !errors.Is(err, ErrHubAuth) {
					t.Fatalf("err %v, want ErrHubAuth", err)
				}
			case "any":
				if err == nil {
					t.Fatal("err nil, want an error")
				}
			}
			if c.wantErr != "" && c.wantErr != "any" && err == nil {
				t.Fatal("err nil, want one")
			}
			if c.name != "clone-missing" && InvalidArgs(err) {
				t.Fatalf("InvalidArgs(%v) on %s, want false", err, c.name)
			}
			if c.name != "unknown-command" && UnknownCommand(err) {
				t.Fatalf("UnknownCommand(%v) on %s, want false", err, c.name)
			}
		})
	}
}

// TestWorktreePruneKeptAndPruned decodes the pruned and kept lists of a result.
func TestWorktreePruneKeptAndPruned(t *testing.T) {
	hub, _ := fakeHub(t, func(hubRequest) (int, any) {
		return http.StatusOK, pruneResult("ok", []string{"/w/a", "/w/c"},
			[]map[string]any{{"path": "/w/b", "reason": "head-unreachable"}}, true)
	})
	res, err := HubHost{Hub: hub, Machine: "node-a"}.WorktreePrune(context.Background(), "/work/repo/.git", 86400, true)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Pruned) != 2 || res.Pruned[0] != "/w/a" || res.Pruned[1] != "/w/c" {
		t.Fatalf("pruned %v", res.Pruned)
	}
	if len(res.Kept) != 1 || res.Kept[0] != (PruneKept{Path: "/w/b", Reason: "head-unreachable"}) {
		t.Fatalf("kept %+v", res.Kept)
	}
	if !res.Truncated {
		t.Fatal("truncated false, want true")
	}
}
