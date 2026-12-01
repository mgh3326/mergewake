package pipeline

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/mergewake/internal/config"
	"github.com/mgh3326/mergewake/internal/github"
)

type roundReachFakePulls struct {
	pulls map[int]github.Pull
	err   error
	reads []int
}

func (f *roundReachFakePulls) Pull(_ context.Context, _ string, n int) (github.Pull, error) {
	f.reads = append(f.reads, n)
	return f.pulls[n], f.err
}

func roundReachState(t *testing.T, lines string) string {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "example", "project", "decisions.jsonl")
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(lines), 0o600); err != nil {
		t.Fatal(err)
	}
	return dir
}

func TestRoundReachMergedPullUsesOneRequest(t *testing.T) {
	var requests int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests++
		if r.URL.Path == "/graphql" {
			t.Errorf("unexpected merge commit GraphQL request")
			return
		}
		fmt.Fprint(w, `{"number":1,"created_at":"2026-11-25T10:00:00Z","merged":true,"merged_at":"2026-11-26T10:00:00Z","additions":7}`)
	}))
	defer server.Close()
	state := roundReachState(t, `{"command":"review","value":{"pr":1,"round":1,"pass":1,"seat":"seat-a"}}`)
	gh := github.New("test")
	gh.BaseURL, gh.HTTP = server.URL, server.Client()
	if _, err := RoundReachStats(context.Background(), state, []config.Repo{{Name: "example/project"}}, time.Time{}, time.Time{}, gh); err != nil {
		t.Fatal(err)
	}
	if requests != 1 {
		t.Fatalf("requests=%d, want one", requests)
	}
}

func TestRoundReachSinceSkipsUnreadableOlderPR(t *testing.T) {
	state := roundReachState(t, `{"time":"2026-11-01T10:00:00Z","command":"review","value":{"pr":1,"round":1,"pass":1,"seat":"seat-a"}}`)
	gh := &roundReachFakePulls{err: errors.New("404")}
	rows, err := RoundReachStats(context.Background(), state, []config.Repo{{Name: "example/project"}}, time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC), time.Time{}, gh)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 0 || len(gh.reads) != 0 {
		t.Fatalf("rows=%v reads=%v", rows, gh.reads)
	}
}

func TestRoundReachFirstSeatUsesFirstReviewedHead(t *testing.T) {
	state := roundReachState(t, strings.Join([]string{
		`{"command":"review","value":{"pr":1,"head":"head-a","round":1,"pass":2,"seat":"fallback-seat","first_round":true}}`,
		`{"command":"review","value":{"pr":1,"head":"head-a","round":1,"pass":1,"seat":"first-seat","first_round":true}}`,
		`{"command":"review","value":{"pr":1,"head":"head-b","round":1,"pass":1,"seat":"later-seat","first_round":false}}`,
	}, "\n"))
	gh := &roundReachFakePulls{pulls: map[int]github.Pull{1: {CreatedAt: "2026-11-25T10:00:00Z"}}}
	rows, err := RoundReachStats(context.Background(), state, []config.Repo{{Name: "example/project"}}, time.Time{}, time.Time{}, gh)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, row := range rows {
		if row.Table == "reviewer" {
			found = true
			if row.Key != "first-seat" {
				t.Fatalf("reviewer row=%+v", row)
			}
		}
	}
	if !found {
		t.Fatal("missing reviewer row")
	}
}

func TestRoundReachDuplicateTrailersUseAuditGrade(t *testing.T) {
	state := roundReachState(t, `{"command":"review","value":{"pr":1,"round":1,"pass":1,"seat":"seat-a","pr_grade":"B"}}`)
	gh := &roundReachFakePulls{pulls: map[int]github.Pull{1: {CreatedAt: "2026-11-25T10:00:00Z", Body: "Mergewake-Grade: A\nMergewake-Grade: C\nMergewake-Author-Profile: profile-a\nMergewake-Author-Profile: profile-b\n"}}}
	rows, err := RoundReachStats(context.Background(), state, []config.Repo{{Name: "example/project"}}, time.Time{}, time.Time{}, gh)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, row := range rows {
		if row.Table == "author_grade" {
			found = true
			if row.Key != "unknown / B" {
				t.Fatalf("author-grade row=%+v", row)
			}
		}
	}
	if !found {
		t.Fatal("missing author-grade row")
	}
}
