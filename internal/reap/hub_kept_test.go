package reap

import (
	"context"
	"net/http"
	"reflect"
	"testing"
)

// A `leftovers` removal carries keep_commits only when asked, and reads the
// kept name. A `job` of another JSON type, in the answer or in the evidence,
// reads as none and loses nothing else.
func TestHubKeepCommits(t *testing.T) {
	var result map[string]any
	hub, seen := fakeHub(t, func(hubRequest) (int, any) { return http.StatusOK, map[string]any{"result": result} })
	h := HubHost{Hub: hub, Machine: "node-a"}
	args := func() map[string]any { return (*seen)[len(*seen)-1].body["args"].(map[string]any) }

	result = map[string]any{"outcome": "removed", "job": "j1", "kept_ref": "refs/panewire/kept/j1/abc", "kept_commits": 3}
	got, err := h.WorktreeRemoveLeftovers(context.Background(), "/w", "abc", "main", nil, Leftovers{Task: 1, Pull: 2, KeepCommits: &KeepCommits{Job: "j1"}})
	if err != nil || got.Job != "j1" || got.KeptRef != "refs/panewire/kept/j1/abc" || got.KeptCommits != 3 {
		t.Fatalf("%+v %v", got, err)
	}
	want := map[string]any{"task": float64(1), "pull": float64(2), "keep_commits": map[string]any{"job": "j1"}}
	if !reflect.DeepEqual(args()["leftovers"], want) {
		t.Fatal(args())
	}

	result = map[string]any{"outcome": "leftovers-unsaved", "reason": "too_large", "job": 7, "files": []string{"a"}, "leftovers_document": "doc"}
	got, err = h.WorktreeRemoveLeftovers(context.Background(), "/w", "abc", "main", nil, Leftovers{Task: 1, Pull: 2})
	if err != nil || got.Job != "" || got.Reason != "too_large" || got.LeftoversDocument != "doc" || len(got.Files) != 1 {
		t.Fatalf("%+v %v", got, err)
	}
	if !reflect.DeepEqual(args()["leftovers"], map[string]any{"task": float64(1), "pull": float64(2)}) {
		t.Fatal(args())
	}

	for _, tc := range []struct {
		sent any
		want JobName
	}{{"j1", "j1"}, {7, ""}, {map[string]any{"id": "j1"}, ""}, {nil, ""}} {
		result = map[string]any{"worktree": nil, "evidence": map[string]any{"job": tc.sent, "locked": true}}
		_, evidence, err := h.InspectWithEvidence(context.Background(), "/w", "main")
		if err != nil || evidence == nil || evidence.Job != tc.want || !evidence.Locked {
			t.Fatalf("%v: %+v %v", tc.sent, evidence, err)
		}
	}
}
