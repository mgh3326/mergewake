package webhookstate

import (
	"fmt"
	"testing"
)

func TestPRForHeadNamesTheLowestSharedHead(t *testing.T) {
	s := Open(t.TempDir())
	for n := 9; n >= 3; n-- {
		apply(t, s, "pull_request", fmt.Sprintf("d%d", n), pullRequestEvent("opened", n, "shared", "2026-11-06T01:00:00Z"))
	}
	for range 30 {
		if got := s.PRForHead("o/r", "shared"); got != 3 {
			t.Fatalf("PRForHead = %d, want 3", got)
		}
	}
}
