package pipeline

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"unicode/utf8"
)

// The delta of a round-two brief: two text files around one file whose text
// header is followed by a hunk holding invalid UTF-8 and a NUL byte, as a
// baked binary asset's is.
const (
	utf8PlainFirst = "diff --git a/one.txt b/one.txt\nindex 1111111..2222222 100644\n--- a/one.txt\n+++ b/one.txt\n@@ -0,0 +1 @@\n+first line\n"
	utf8BadFile    = "diff --git a/game.baked.bytes b/game.baked.bytes\nindex 3333333..4444444 100644\n--- a/game.baked.bytes\n+++ b/game.baked.bytes\n@@ -0,0 +1,2 @@\n+header text\n+\xff\x00\xfe payload\n"
	utf8PlainLast  = "diff --git a/two.txt b/two.txt\nindex 5555555..6666666 100644\n--- a/two.txt\n+++ b/two.txt\n@@ -0,0 +1 @@\n+second line\n"
)

// utf8Brief renders the round-two brief of delta with the PR context given,
// through briefDelta, and returns the executor with the brief.
func utf8Brief(t *testing.T, delta, prContext string) (*panewireExecutor, string) {
	t.Helper()
	s, g, r := panewireSetup(t, &panewireRunner{})
	pr := g.pull
	pr.Base.SHA = shaB
	x := &panewireExecutor{s: s, repo: r, pr: pr, diff: delta, delta: true, round: 2, context: prContext}
	return x, x.brief(context.Background(), &passPlan{pass: 1, lens: "default"}, "label", "/tmp/job", "openai")
}

// A file whose text is not UTF-8 is left out of the brief as a whole: its
// header and a digest line stand in for it. The text blocks on either side
// stay byte-identical, in order.
func TestBriefLeavesOutAFileThatIsNotUTF8(t *testing.T) {
	_, got := utf8Brief(t, utf8PlainFirst+utf8BadFile+utf8PlainLast, "")
	if !utf8.ValidString(got) {
		t.Fatalf("brief is not valid UTF-8:\n%q", got)
	}
	if strings.Contains(got, "\x00") {
		t.Fatalf("brief holds a NUL byte")
	}
	left := "diff --git a/game.baked.bytes b/game.baked.bytes\nindex 3333333..4444444 100644\n" +
		"# mergewake: content left out of this brief because it is not UTF-8 text; read the file in the checkout; sha256 " +
		fmt.Sprintf("%x", elidedDigest(splitDiff(utf8BadFile)[0])) + "\n"
	for _, hunk := range []string{"+header text", "+\xff", "payload", "@@ -0,0 +1,2 @@"} {
		if strings.Contains(got, hunk) {
			t.Errorf("hunk line %q reached the brief", hunk)
		}
	}
	want := strings.TrimRight(utf8PlainFirst+left+utf8PlainLast, "\n")
	if !strings.Contains(got, want) {
		t.Fatalf("delta section is not the two text blocks around the left-out file:\nwant:\n%s\ngot:\n%s", want, got)
	}
}

// Leaving a file out of the brief does not change the delta the rest of the
// run reads: x.diff is the same before and after the brief is rendered.
func TestBriefDoesNotChangeTheDelta(t *testing.T) {
	delta := utf8PlainFirst + utf8BadFile + utf8PlainLast
	x, _ := utf8Brief(t, delta, "")
	if x.diff != delta {
		t.Fatalf("x.diff changed by the brief:\nwant:\n%q\ngot:\n%q", delta, x.diff)
	}
}

// The PR context is the brief's last guard: an invalid byte and a NUL in it
// become U+FFFD, and the brief is valid UTF-8 without NUL.
func TestBriefContextBecomesValidUTF8(t *testing.T) {
	_, got := utf8Brief(t, utf8PlainFirst, "Note: a\xffb and c\x00d")
	if !utf8.ValidString(got) {
		t.Fatalf("brief is not valid UTF-8:\n%q", got)
	}
	if strings.Contains(got, "\x00") {
		t.Fatalf("brief holds a NUL byte")
	}
	if !strings.Contains(got, "Note: a\uFFFDb and c\uFFFDd") {
		t.Fatalf("U+FFFD not in place of the invalid byte and NUL:\n%s", got)
	}
}

// For an all-text delta and context the brief is the brief of the code before
// the change: the section from the PR context to the end is the same text.
func TestBriefOfTextOnlyDeltaIsUnchanged(t *testing.T) {
	delta := "diff --git a/a.go b/a.go\nindex 7777777..8888888 100644\n--- a/a.go\n+++ b/a.go\n@@ -1,2 +1,3 @@\n package a\n+// added\n func A() {}\n" +
		"diff --git a/docs/b.md b/docs/b.md\nnew file mode 100644\nindex 0000000..9999999\n--- /dev/null\n+++ b/docs/b.md\n@@ -0,0 +1 @@\n+hello\n"
	_, got := utf8Brief(t, delta, "Context line one.\nSecond line \u00e9 with text.\n")
	const want = `## PR context

Context line one.
Second line é with text.

## Delta to review (hunks changed since the last reviewed head)

~~~~~~~~diff
diff --git a/a.go b/a.go
index 7777777..8888888 100644
--- a/a.go
+++ b/a.go
@@ -1,2 +1,3 @@
 package a
+// added
 func A() {}
diff --git a/docs/b.md b/docs/b.md
new file mode 100644
index 0000000..9999999
--- /dev/null
+++ b/docs/b.md
@@ -0,0 +1 @@
+hello
~~~~~~~~
`
	if tail := got[strings.Index(got, "## PR context"):]; tail != want {
		t.Fatalf("brief tail changed:\nwant:\n%s\ngot:\n%s", want, tail)
	}
}
