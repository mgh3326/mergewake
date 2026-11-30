package pipeline

import (
	"testing"

	"github.com/mgh3326/mergewake/internal/github"
)

// A block runs from its header to the first blank line or the end of the
// comment; text before the header is ignored; verbs are case-insensitive.
func TestDispositionsParseBlocks(t *testing.T) {
	body := "thanks for the review\n\nmergewake-dispositions:\nr101 FIXED abc1234\nr102 dismiss  not a bug\nr103 defer hk 7\nbogus line\n\nr104 fixed abcdef1\n\nMergewake-Dispositions:\nr105 defer 9\n"
	got := parseDispositionBlocks(body)
	want := []struct{ id, verb, arg string }{
		{"101", "fixed", "abc1234"},
		{"102", "dismiss", "not a bug"},
		{"103", "defer", "hk 7"},
		{"", "", ""},
		{"105", "defer", "9"},
	}
	if len(got) != len(want) {
		t.Fatalf("lines=%d, want %d: %+v", len(got), len(want), got)
	}
	for i, w := range want {
		if got[i].id != w.id || got[i].verb != w.verb || got[i].arg != w.arg {
			t.Fatalf("line %d = %+v, want id=%q verb=%q arg=%q", i, got[i], w.id, w.verb, w.arg)
		}
	}
}

// A line with no verb, or with a verb the gate does not know, does not parse.
func TestDispositionsParseRejectsUnknownVerbs(t *testing.T) {
	for _, line := range []string{"r101 approve", "r101", "101 fixed abc1234", "r101 fixedabc1234"} {
		if l := parseDispositionLine(line); l.verb != "" {
			t.Fatalf("%q parsed as verb %q, want refused", line, l.verb)
		}
	}
}

// The fold reads the feedback from a cache: a folded line must not change the
// thread the cache holds, and an accepted line joins its thread in time order.
func TestDispositionsFoldLeavesCachedFeedbackAlone(t *testing.T) {
	fb := github.ReviewFeedback{Threads: []github.ReviewThread{dispThread("101", "high", 3)}}
	before := len(fb.Threads[0].Comments)
	fixes := &fixVerifierState{cache: map[[2]string]bool{{shaB, shaA}: true}, rebuilt: map[string][]string{}}
	c := dispositionCheck{fixes: fixes, own: "review-bot", fleet: nil}
	folded, blocks := foldDispositionBlocks([]github.IssueComment{blockAt("dev", dispT0, "r101 fixed "+shaB)}, fb, c)
	if len(blocks) != 1 || blocks[0].refused() != 0 {
		t.Fatalf("blocks=%+v, want one block with no refusal", blocks)
	}
	if got := len(folded.Threads[0].Comments); got != before+1 {
		t.Fatalf("folded thread has %d comments, want %d", got, before+1)
	}
	if got := len(fb.Threads[0].Comments); got != before {
		t.Fatalf("the cached thread grew to %d comments", got)
	}
}
