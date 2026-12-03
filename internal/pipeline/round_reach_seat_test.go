package pipeline

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/mergewake/internal/config"
	"github.com/mgh3326/mergewake/internal/github"
)

func roundReachReviewerKey(t *testing.T, state string, pull github.Pull) string {
	t.Helper()
	gh := &roundReachFakePulls{pulls: map[int]github.Pull{1: pull}}
	rows, err := RoundReachStats(context.Background(), state, []config.Repo{{Name: "example/project"}}, time.Time{}, time.Time{}, gh)
	if err != nil {
		t.Fatal(err)
	}
	for _, row := range rows {
		if row.Table == "reviewer" {
			return row.Key
		}
	}
	t.Fatal("missing reviewer row")
	return ""
}

func TestRoundReachPassOneSeatWinsInEitherAuditOrder(t *testing.T) {
	pass1 := `{"command":"review","value":{"pr":1,"head":"head-a","round":1,"pass":1,"seat":"pass1-seat","first_round":true}}`
	pass2 := `{"command":"review","value":{"pr":1,"head":"head-a","round":1,"pass":2,"seat":"pass2-seat","first_round":true}}`
	created := github.Pull{CreatedAt: "2026-11-25T10:00:00Z"}
	orders := map[string][]string{
		"pass1 audited first": {pass1, pass2},
		"pass2 audited first": {pass2, pass1},
	}
	for name, lines := range orders {
		t.Run(name, func(t *testing.T) {
			state := roundReachState(t, strings.Join(lines, "\n"))
			if got := roundReachReviewerKey(t, state, created); got != "pass1-seat" {
				t.Fatalf("reviewer=%q, want pass1-seat", got)
			}
		})
	}
}

func TestRoundReachRoundTwoPassTwoIsUnknown(t *testing.T) {
	state := roundReachState(t, `{"command":"review","value":{"pr":1,"head":"head-a","round":2,"pass":2,"seat":"round2-seat","first_round":false}}`)
	created := github.Pull{CreatedAt: "2026-11-25T10:00:00Z"}
	if got := roundReachReviewerKey(t, state, created); got != "unknown" {
		t.Fatalf("reviewer=%q, want unknown", got)
	}
}

func TestRoundReachCRLFBodyYieldsProfileAndGrade(t *testing.T) {
	state := roundReachState(t, `{"command":"review","value":{"pr":1,"round":1,"pass":1,"seat":"seat-a"}}`)
	gh := &roundReachFakePulls{pulls: map[int]github.Pull{1: {
		CreatedAt: "2026-11-25T10:00:00Z",
		Body:      "Summary\r\n\r\nMergewake-Author-Profile: profile-a\r\nMergewake-Grade: A\r\n",
	}}}
	rows, err := RoundReachStats(context.Background(), state, []config.Repo{{Name: "example/project"}}, time.Time{}, time.Time{}, gh)
	if err != nil {
		t.Fatal(err)
	}
	for _, row := range rows {
		if row.Table == "author_grade" {
			if row.Key != "profile-a / A" {
				t.Fatalf("author-grade row=%+v", row)
			}
			return
		}
	}
	t.Fatal("missing author-grade row")
}
