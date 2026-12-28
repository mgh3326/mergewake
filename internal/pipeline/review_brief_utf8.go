package pipeline

import (
	"fmt"
	"strings"
	"unicode/utf8"
)

// leftOutNote is the line that stands in for a file block whose text is not
// UTF-8 or holds a NUL byte, after the block's elidedHeader. The digest that
// follows it is elidedDigest.
const leftOutNote = "# mergewake: content left out of this brief because it is not UTF-8 text; read the file in the checkout; sha256 "

// briefSafeDiff is the delta as the brief shows it. A file block whose text is
// not valid UTF-8 or holds a NUL byte is replaced as a whole by its header and
// a digest line; every other block is kept byte for byte, in the original
// order. git calls a file text when its first 8000 bytes hold no NUL, so a
// baked binary asset can pass as text with raw bytes further in. The delta is
// interdiff output, which starts at a file block, so splitDiff loses no text.
// d itself is not changed: patch ids and finding anchors read it.
func briefSafeDiff(d string) string {
	var b strings.Builder
	changed := false
	for _, f := range splitDiff(d) {
		block := diffBlock(f)
		if utf8.ValidString(block) && !strings.Contains(block, "\x00") {
			b.WriteString(block)
			continue
		}
		changed = true
		b.WriteString(elidedHeader(f))
		fmt.Fprintf(&b, "%s%x\n", leftOutNote, elidedDigest(f))
	}
	if !changed {
		return d
	}
	return b.String()
}

// briefText is the brief's last guard for every other source of text: each run
// of invalid UTF-8 bytes and each NUL byte becomes U+FFFD. A brief that is
// already valid UTF-8 without NUL is returned unchanged.
func briefText(s string) string {
	return strings.ReplaceAll(strings.ToValidUTF8(s, "\uFFFD"), "\x00", "\uFFFD")
}
