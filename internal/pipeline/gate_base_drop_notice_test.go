package pipeline

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/mergewake/internal/config"
	"github.com/mgh3326/mergewake/internal/github"
	"github.com/mgh3326/mergewake/internal/integrations"
)

// historyOverflowRunner answers the first-parent merge list the way a PR with
// more merges than baseDropMergeLimit does, so the check stops at history_limit.
type historyOverflowRunner struct{ *realGitRunner }

func (r historyOverflowRunner) Run(ctx context.Context, command string, args []string, input, dir string) ([]byte, error) {
	if command == "git" && strings.Contains(strings.Join(args, " "), "--first-parent --merges") {
		return []byte(strings.Repeat(shaA+"\n", baseDropMergeLimit+1)), nil
	}
	return r.realGitRunner.Run(ctx, command, args, input, dir)
}

// baseDropNoticesTo returns the base-change verification notices sent to the
// owner lane so far.
func baseDropNoticesTo(s *Service, r config.Repo, n *fakeNotifier) []integrations.Event {
	var out []integrations.Event
	for _, event := range n.events {
		if event.Lane == s.ownerLane(r) && strings.Contains(event.Text, "internal base-change verification failed") {
			out = append(out, event)
		}
	}
	return out
}

// Acceptance 2: a cause that never clears on an unchanged head is told on the
// first notify pass that sees the hold, once per head, with the reason, the
// detail and the way out.
func TestBaseDropNeverClearingCauseNoticesOnFirstPass(t *testing.T) {
	for _, tc := range []struct {
		cause, detail, way string
		runner             func(*realGitRunner) integrations.Runner
	}{
		{
			cause:  "history_limit",
			detail: "PR has more than 64 first-parent merges",
			way:    "put the PR's change on a fresh branch from origin/main as a new PR",
			runner: func(rr *realGitRunner) integrations.Runner { return historyOverflowRunner{rr} },
		},
		{
			cause:  "blame_limit",
			detail: "exceeds runner output limit",
			way:    "put the PR's change on a fresh branch from origin/main as a new PR",
			runner: func(rr *realGitRunner) integrations.Runner { return blameOverflowRunner{rr} },
		},
		{
			cause:  "shallow",
			detail: "checkout is shallow",
			way:    "the checkout mergewake reads must be unshallowed",
			runner: func(rr *realGitRunner) integrations.Runner { return shallowAuditRunner{realGitRunner: rr} },
		},
	} {
		t.Run(tc.cause, func(t *testing.T) {
			root, base, head := baseDropRepo(t, "drop")
			s, g, n, r := notifySetup(t)
			r.Root = root
			s.Runner = tc.runner(&realGitRunner{fakeRunner: *s.Runner.(*fakeRunner)})
			g.head = base
			g.pull.Base = github.Ref{Ref: "main", SHA: base}
			g.pull.Head = github.Ref{Ref: "feature", SHA: head}
			g.pull.Head.Repo.FullName = r.Name

			if err := s.NotifyPR(context.Background(), r, 7, Options{}); err != nil {
				t.Fatal(err)
			}
			got := baseDropNoticesTo(s, r, n)
			if len(got) != 1 {
				t.Fatalf("first pass sent %d owner-lane notices, want 1: %+v", len(got), n.events)
			}
			for _, want := range []string{"cause=" + tc.cause, tc.detail, "does not clear by itself", "way out: " + tc.way} {
				if !strings.Contains(got[0].Text, want) {
					t.Fatalf("notice %q lacks %q", got[0].Text, want)
				}
			}

			if err := s.NotifyPR(context.Background(), r, 7, Options{}); err != nil {
				t.Fatal(err)
			}
			if got := baseDropNoticesTo(s, r, n); len(got) != 1 {
				t.Fatalf("second pass on the same head sent again: %d notices", len(got))
			}

			// A new head is a new hold: one more notice. The same tree under a
			// new commit keeps the same base-drop verdict.
			newHead := baseDropGit(t, root, "-c", "user.name=test", "-c", "user.email=test@example.com", "commit-tree", head+"^{tree}", "-p", head, "-m", "same change, new head")
			g.pull.Head.SHA = newHead
			if err := s.NotifyPR(context.Background(), r, 7, Options{}); err != nil {
				t.Fatal(err)
			}
			got = baseDropNoticesTo(s, r, n)
			if len(got) != 2 || !strings.Contains(got[1].Text, "head="+short7(newHead)) {
				t.Fatalf("new head notices = %d, want 2 with the new head: %+v", len(got), got)
			}
		})
	}
}

// Acceptance 4: a notifier that refuses the first delivery of a history_limit
// notice gets it again on the next pass, and only once.
func TestBaseDropNeverClearingNoticeRetriedAfterRefusal(t *testing.T) {
	root, base, head := baseDropRepo(t, "drop")
	s, g, n, r := notifySetup(t)
	r.Root = root
	s.Runner = historyOverflowRunner{&realGitRunner{fakeRunner: *s.Runner.(*fakeRunner)}}
	g.head = base
	g.pull.Base = github.Ref{Ref: "main", SHA: base}
	g.pull.Head = github.Ref{Ref: "feature", SHA: head}
	g.pull.Head.Repo.FullName = r.Name

	n.failLanes = map[string]error{s.ownerLane(r): errors.New("notifier refused")}
	if err := s.NotifyPR(context.Background(), r, 7, Options{}); err != nil {
		t.Fatal(err)
	}
	if got := baseDropNoticesTo(s, r, n); len(got) != 0 {
		t.Fatalf("refused delivery was recorded as sent: %+v", got)
	}

	n.failLanes = nil
	for pass := 0; pass < 2; pass++ {
		if err := s.NotifyPR(context.Background(), r, 7, Options{}); err != nil {
			t.Fatal(err)
		}
	}
	if got := baseDropNoticesTo(s, r, n); len(got) != 1 || !strings.Contains(got[0].Text, "cause=history_limit") {
		t.Fatalf("after retry notices = %+v, want exactly one history_limit notice", got)
	}
}

// Acceptance 3: a cause that may clear by itself (fetch) is not told before
// reviewStallAfter, is told once after it, and the notice names the reason.
func TestBaseDropFetchNoticeWaitsReviewStallAfter(t *testing.T) {
	root, base, head := baseDropRepo(t, "drop")
	s, g, n, r := notifySetup(t)
	r.Root = root
	s.Runner = gitErrRunner{Runner: &realGitRunner{fakeRunner: *s.Runner.(*fakeRunner)}, fails: func(args []string) bool {
		return slices.Contains(args, "fetch")
	}, err: errors.New("transient fetch failure")}
	g.head = base
	g.pull.Base = github.Ref{Ref: "main", SHA: base}
	g.pull.Head = github.Ref{Ref: "feature", SHA: head}
	g.pull.Head.Repo.FullName = r.Name
	now := time.Now().UTC()
	s.Now = func() time.Time { return now }

	if err := s.NotifyPR(context.Background(), r, 7, Options{}); err != nil {
		t.Fatal(err)
	}
	if got := baseDropNoticesTo(s, r, n); len(got) != 0 {
		t.Fatalf("fetch hold was announced before reviewStallAfter: %+v", got)
	}

	now = now.Add(reviewStallAfter + time.Minute)
	if err := s.NotifyPR(context.Background(), r, 7, Options{}); err != nil {
		t.Fatal(err)
	}
	got := baseDropNoticesTo(s, r, n)
	if len(got) != 1 || !strings.Contains(got[0].Text, "cause=fetch") || !strings.Contains(got[0].Text, "transient fetch failure") {
		t.Fatalf("fetch notices after reviewStallAfter = %+v, want one notice naming cause=fetch", got)
	}

	if err := s.NotifyPR(context.Background(), r, 7, Options{}); err != nil {
		t.Fatal(err)
	}
	if got := baseDropNoticesTo(s, r, n); len(got) != 1 {
		t.Fatalf("fetch hold was announced twice: %d notices", len(got))
	}
}
