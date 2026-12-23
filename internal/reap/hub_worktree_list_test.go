package reap

import (
	"context"
	"errors"
	"net/http"
	"testing"
)

// nodePage answers one worktree.list page with one row. A node sends the row's
// status only for a request that did not ask for status false.
func nodePage(asked bool) (int, any) {
	row := map[string]any{"path": "/w/one", "branch": "wk/job", "head": "abc", "detached": false}
	if !asked {
		row["status"] = map[string]any{"dirty": true, "untracked": 0, "ignored": 0, "error": ""}
	}
	return http.StatusOK, map[string]any{"result": map[string]any{
		"worktrees": []any{row}, "next_cursor": "", "total": 1,
	}}
}

// nodeError answers a 200 body error, as a node or a hub does.
func nodeError(code, detail string) func(bool) (int, any) {
	return func(bool) (int, any) {
		body := map[string]any{"error": code}
		if detail != "" {
			body["detail"] = detail
		}
		return http.StatusOK, body
	}
}

// errAny stands for "some error": the case only checks that one came back.
var errAny = errors.New("any error")

// listCase is one hub behaviour for one status-free page read. answer gets
// asked, true when the request carries status false, and returns the node's
// answer.
type listCase struct {
	name   string
	answer func(asked bool) (int, any)
	// cancel ends the caller's context during the first call, as a budget does.
	cancel    bool
	wantCalls int
	// wantErr is the error the read returns (errAny for any), nil for none.
	wantErr error
	// wantInvalid is InvalidArgs of the returned error.
	wantInvalid bool
	// wantRows is the row count of a page that returns rows.
	wantRows int
	// wantNodeStatus marks rows that keep the node's status (the fallback), so
	// the dirty flag is the node's; otherwise rows are status-free and not clean.
	wantNodeStatus bool
}

var worktreeListCases = []listCase{
	{
		name: "supported",
		answer: func(asked bool) (int, any) {
			return nodePage(asked)
		},
		wantCalls: 1,
		wantRows:  1,
	},
	{
		name: "invalid_args without detail",
		answer: func(asked bool) (int, any) {
			if asked {
				return nodeError("invalid_args", "")(asked)
			}
			return nodePage(asked)
		},
		wantCalls:      2,
		wantRows:       1,
		wantNodeStatus: true,
	},
	{
		name: "invalid_request",
		answer: func(asked bool) (int, any) {
			if asked {
				return nodeError("invalid_request", "")(asked)
			}
			return nodePage(asked)
		},
		wantCalls:      2,
		wantRows:       1,
		wantNodeStatus: true,
	},
	{
		name: "invalid_args common_dir_missing",
		answer: func(bool) (int, any) {
			return nodeError("invalid_args", "common_dir_missing")(false)
		},
		wantCalls:   1,
		wantErr:     errAny,
		wantInvalid: true,
	},
	{
		name: "herdr_failed",
		answer: func(bool) (int, any) {
			return nodeError("herdr_failed", "")(false)
		},
		wantCalls: 1,
		wantErr:   errAny,
	},
	{
		name: "auth refusal",
		answer: func(bool) (int, any) {
			return http.StatusForbidden, map[string]any{"error": "scope_forbidden"}
		},
		wantCalls: 1,
		wantErr:   ErrHubAuth,
	},
	{
		// The node's answer is a failure and the caller's context has ended:
		// one call, and the error comes back with no second call.
		name: "ended context",
		answer: func(bool) (int, any) {
			return http.StatusInternalServerError, map[string]any{}
		},
		cancel:    true,
		wantCalls: 1,
		wantErr:   errAny,
	},
}

func TestWorktreeListWithoutStatusPageRead(t *testing.T) {
	for _, c := range worktreeListCases {
		t.Run(c.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var calls []map[string]any
			hub, _ := fakeHub(t, func(req hubRequest) (int, any) {
				args := req.body["args"].(map[string]any)
				calls = append(calls, args)
				if c.cancel {
					cancel()
				}
				_, asked := args["status"]
				return c.answer(asked)
			})
			page, err := HubHost{Hub: hub, Machine: "node-a"}.WorktreeListWithoutStatus(ctx, "/repo/.git", "")

			if len(calls) != c.wantCalls {
				t.Fatalf("calls %d, want %d: %#v", len(calls), c.wantCalls, calls)
			}
			if calls[0]["status"] != false {
				t.Fatalf("first call args %#v: want status false", calls[0])
			}
			if c.wantCalls == 2 {
				if _, has := calls[1]["status"]; has {
					t.Fatalf("fallback call args %#v: want no status key", calls[1])
				}
				if calls[1]["common"] != calls[0]["common"] || calls[1]["cursor"] != calls[0]["cursor"] {
					t.Fatalf("fallback page %#v differs from %#v", calls[1], calls[0])
				}
			}
			switch {
			case c.wantErr == nil && err != nil:
				t.Fatalf("err %v, want none", err)
			case c.wantErr == errAny && err == nil:
				t.Fatal("err nil, want an error")
			case c.wantErr != nil && c.wantErr != errAny && !errors.Is(err, c.wantErr):
				t.Fatalf("err %v, want %v", err, c.wantErr)
			}
			if InvalidArgs(err) != c.wantInvalid {
				t.Fatalf("InvalidArgs(%v) = %v, want %v", err, InvalidArgs(err), c.wantInvalid)
			}
			if c.wantErr != nil {
				return
			}
			if len(page.Worktrees) != c.wantRows {
				t.Fatalf("rows %d, want %d", len(page.Worktrees), c.wantRows)
			}
			row := page.Worktrees[0]
			if c.wantNodeStatus {
				if !row.Status.Dirty || row.Status.Error != "" || row.Status.Clean() {
					t.Fatalf("fallback row status %#v: want the node's dirty read", row.Status)
				}
			} else if row.Status.Clean() || row.Status.Error != statusNotRead {
				t.Fatalf("status-free row %#v: want Error %q and not clean", row, statusNotRead)
			}
		})
	}
}
