package pipeline

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/mergewake/internal/fsutil"
	"github.com/mgh3326/mergewake/internal/github"
	"github.com/mgh3326/mergewake/internal/integrations"
)

func baseDropGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
	b, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v: %v\n%s", args, err, b)
	}
	return strings.TrimSpace(string(b))
}

// renameFork is the fork-point content of the rename fixtures: the base's
// added line is appended after it, so a rename stays similar enough to be
// detected.
const renameFork = "kept one\nkept two\nkept three\nkept four\n"

// baseDropRepo rebuilds the incident shape: base adds one line after the
// fork, then the PR either drops it in an ours merge, keeps both sides in a
// normal merge, or never merges base.
func baseDropRepo(t *testing.T, mode string) (root, base, head string) {
	t.Helper()
	src := filepath.Join(t.TempDir(), "source")
	if err := os.MkdirAll(src, 0700); err != nil {
		t.Fatal(err)
	}
	baseDropGit(t, src, "init", "-b", "main")
	baseDropGit(t, src, "config", "user.email", "test@example.com")
	baseDropGit(t, src, "config", "user.name", "test")
	write := func(text string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(src, "tracked.txt"), []byte(text), 0600); err != nil {
			t.Fatal(err)
		}
	}
	baseText := "legacy line\n"
	if mode == "combine" {
		baseText = "target line\n"
	}
	if mode == "duplicate" {
		baseText = "return nil\n"
	}
	if mode == "drop_beside_feature_addition" {
		baseText = "legacy line\nmiddle\nend\n"
	}
	if strings.HasPrefix(mode, "rename_merge") {
		baseText = renameFork
	}
	if mode == "duplicate_other_occurrence" {
		baseText = "func A() {\nreturn nil\n}\nfunc B() {\nreturn errors.New(\"x\")\n}\n"
	}
	if strings.HasPrefix(mode, "blame_reattribute") {
		baseText = "start\nend\n"
	}
	if mode == "first_parent_rename_drop" {
		baseText = strings.Repeat("}\n", 10)
	}
	if mode == "two_commits_same_text" {
		baseText = "one\ntwo\n"
	}
	if mode == "base_moves_text" {
		baseText = "top\n}\nmiddle\n}\nbottom\n"
	}
	if mode == "rename_rewrite_drop" {
		var b strings.Builder
		for i := range 210 {
			if i%21 == 5 {
				b.WriteString("}\n")
			} else {
				fmt.Fprintf(&b, "line %d\n", i)
			}
		}
		baseText = b.String()
	}
	write(baseText)
	baseDropGit(t, src, "add", ".")
	baseDropGit(t, src, "commit", "-m", "fork point")
	fork := baseDropGit(t, src, "rev-parse", "HEAD")
	if mode == "combine" {
		write("base side\n")
	} else if mode == "duplicate" {
		write("return nil\nreturn nil\n")
	} else if mode == "duplicate_other_occurrence" {
		write("func A() {\nreturn nil\n}\nfunc B() {\nreturn nil\nreturn errors.New(\"x\")\n}\n")
	} else if mode == "drop_beside_feature_addition" {
		write("legacy line\nmiddle\nend\nbase addition\n")
	} else if strings.HasPrefix(mode, "rename_merge") {
		addition := "base addition\n"
		if mode == "rename_merge_split" {
			// Two copies of the same added text: the head may split them
			// across the two paths, one copy each.
			addition += addition
		}
		write(renameFork + addition)
	} else if mode == "doubleplus" {
		write("legacy line\n++counter;\n")
	} else if mode == "paths" {
		for _, name := range []string{"quoted \"name\".txt", "has space.txt", "tab\t", ":(literal)notes.txt"} {
			if err := os.WriteFile(filepath.Join(src, name), []byte("base path line\n"), 0600); err != nil {
				t.Fatal(err)
			}
		}
	} else if mode == "literal_path" {
		if err := os.WriteFile(filepath.Join(src, ":(literal)notes.txt"), []byte("base path line\n"), 0600); err != nil {
			t.Fatal(err)
		}
	} else if mode == "long_blame" {
		// 20000 short lines: the per-line blame header form exceeds the
		// runner bound while the once-per-commit form fits.
		if err := os.WriteFile(filepath.Join(src, "big.txt"), []byte(strings.Repeat("x\n", 20000)), 0600); err != nil {
			t.Fatal(err)
		}
	} else if mode == "large" {
		if err := os.WriteFile(filepath.Join(src, "large.txt"), []byte(strings.Repeat("z", (4<<20)+1024)+"\n"), 0600); err != nil {
			t.Fatal(err)
		}
	} else if strings.HasPrefix(mode, "blame_reattribute") {
		// The base adds a block whose closing braces and blank lines the
		// feature side also adds, so blame at the merge attributes some of
		// them to the feature side even though every base text survives.
		write("start\nx\n}\n\n}\nend\n")
	} else if mode == "two_copies" {
		// The base adds the same line twice in one commit; the merge drops both.
		write("legacy line\nbase addition\nbase addition\n")
	} else if mode == "first_parent_rename_drop" {
		// The base renames the file and adds two copies of a text the fork
		// already holds ten times, so the first parent keeps the file under its
		// old name while the merge follows the new one.
		baseDropGit(t, src, "mv", "tracked.txt", "renamed.txt")
		if err := os.WriteFile(filepath.Join(src, "renamed.txt"), []byte(strings.Repeat("}\n", 12)), 0600); err != nil {
			t.Fatal(err)
		}
	} else if mode == "two_commits_same_text" {
		write("one\ntwo\n}\n")
	} else if mode == "base_moves_text" {
		// One copy of the text is moved: the count does not grow.
		write("top\nmiddle\n}\nbottom\n}\n")
	} else if mode == "rename_rewrite_drop" {
		// The base renames the file unchanged; a second base commit below adds
		// one copy. The feature branch rewrites the file so far that the merge
		// cannot be paired with the first parent's copy.
		baseDropGit(t, src, "mv", "tracked.txt", "renamed.txt")
	} else {
		write("legacy line\nbase addition\n")
	}
	baseDropGit(t, src, "add", "-A")
	baseDropGit(t, src, "commit", "-m", "base adds line")
	base = baseDropGit(t, src, "rev-parse", "HEAD")
	switch mode {
	case "two_commits_same_text":
		// A second base commit adds another copy of the same text.
		write("one\ntwo\n}\n}\n")
		baseDropGit(t, src, "add", "tracked.txt")
		baseDropGit(t, src, "commit", "-m", "base adds the same text again")
		base = baseDropGit(t, src, "rev-parse", "HEAD")
	case "rename_rewrite_drop":
		// A second base commit adds one copy of the text.
		f, err := os.OpenFile(filepath.Join(src, "renamed.txt"), os.O_APPEND|os.O_WRONLY, 0600)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.WriteString("}\n"); err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		baseDropGit(t, src, "add", "renamed.txt")
		baseDropGit(t, src, "commit", "-m", "base adds one copy")
		base = baseDropGit(t, src, "rev-parse", "HEAD")
	}
	baseDropGit(t, src, "switch", "-c", "feature", fork)
	switch mode {
	case "drop":
		baseDropGit(t, src, "merge", "--no-ff", "-s", "ours", "main", "-m", "drop base addition")
	case "drop_beside_feature_addition":
		// The feature adds an unrelated line at the top of the same file, then
		// drops the base's addition at the end: one added line, one lost line.
		write("feature top\nlegacy line\nmiddle\nend\n")
		baseDropGit(t, src, "commit", "-am", "feature adds a line at the top")
		baseDropGit(t, src, "merge", "--no-ff", "-s", "ours", "main", "-m", "drop base addition")
	case "duplicate", "doubleplus", "paths", "literal_path", "long_blame", "large", "two_copies":
		baseDropGit(t, src, "merge", "--no-ff", "-s", "ours", "main", "-m", "drop base addition")
	case "duplicate_other_occurrence":
		write("func A() {\n}\nfunc B() {\nreturn errors.New(\"x\")\n}\n")
		baseDropGit(t, src, "commit", "-am", "remove pre-existing duplicate elsewhere")
		baseDropGit(t, src, "merge", "--no-ff", "main", "-m", "keep the base addition")
	case "both":
		if err := os.WriteFile(filepath.Join(src, "feature.txt"), []byte("feature work\n"), 0600); err != nil {
			t.Fatal(err)
		}
		baseDropGit(t, src, "add", "feature.txt")
		baseDropGit(t, src, "commit", "-m", "feature work")
		baseDropGit(t, src, "merge", "main", "-m", "keep both sides")
		parents := strings.Fields(baseDropGit(t, src, "rev-list", "--parents", "-n", "1", "HEAD"))
		if len(parents) != 3 {
			t.Fatalf("keep-both fixture did not create a merge commit: %v", parents)
		}
	case "edit_after_merge":
		if err := os.WriteFile(filepath.Join(src, "feature.txt"), []byte("feature work\n"), 0600); err != nil {
			t.Fatal(err)
		}
		baseDropGit(t, src, "add", "feature.txt")
		baseDropGit(t, src, "commit", "-m", "feature work")
		baseDropGit(t, src, "merge", "main", "-m", "clean base merge")
		write("legacy line\nauthor edit\n")
		baseDropGit(t, src, "commit", "-am", "edit merged line later")
	case "rename_after_merge":
		if err := os.WriteFile(filepath.Join(src, "feature.txt"), []byte("feature work\n"), 0600); err != nil {
			t.Fatal(err)
		}
		baseDropGit(t, src, "add", "feature.txt")
		baseDropGit(t, src, "commit", "-m", "feature work")
		baseDropGit(t, src, "merge", "main", "-m", "clean base merge")
		baseDropGit(t, src, "mv", "tracked.txt", "renamed.txt")
		baseDropGit(t, src, "commit", "-m", "rename merged file")
	case "combine":
		write("feature side\n")
		baseDropGit(t, src, "commit", "-am", "feature changes target")
		cmd := exec.Command("git", "-C", src, "merge", "main", "-m", "combine both sides")
		if out, err := cmd.CombinedOutput(); err == nil {
			t.Fatalf("expected merge conflict, got success: %s", out)
		}
		write("combined base and feature sides\n")
		baseDropGit(t, src, "add", "tracked.txt")
		baseDropGit(t, src, "commit", "-m", "resolve by combining both sides")
	case "edit_then_restore", "edit_kept":
		// An early merge resolves the base line by hand, then a later merge of
		// the same base commit either restores the base line or keeps the edit.
		write("legacy line\nfeature edit\n")
		baseDropGit(t, src, "commit", "-am", "feature edits the base line")
		cmd := exec.Command("git", "-C", src, "merge", "main", "-m", "early merge")
		if out, err := cmd.CombinedOutput(); err == nil {
			t.Fatalf("expected merge conflict, got success: %s", out)
		}
		write("legacy line\nauthor edit\n")
		baseDropGit(t, src, "add", "tracked.txt")
		baseDropGit(t, src, "commit", "-m", "resolve early merge by editing the base line")
		// git merge refuses to re-merge an ancestor, so the later merge of the
		// same base commit is written as a merge commit with that parent.
		laterText := "legacy line\nauthor edit\n"
		if mode == "edit_then_restore" {
			laterText = "legacy line\nbase addition\n"
		}
		write(laterText)
		baseDropGit(t, src, "add", "tracked.txt")
		tree := baseDropGit(t, src, "write-tree")
		later := baseDropGit(t, src, "commit-tree", tree, "-p", "HEAD", "-p", base, "-m", "later merge of base")
		baseDropGit(t, src, "reset", "--hard", later)
	case "rename_merge_into_dir_carried", "rename_merge_into_dir_drop":
		// The feature moves the file into a directory of the same name
		// (x -> x/y), so the base-side path is a directory at head. A merge
		// keeps the moved side and loses the base's added line. The head
		// either carries that line under x/y or does not carry it at all.
		baseDropGit(t, src, "mv", "tracked.txt", "moved.txt")
		if err := os.Mkdir(filepath.Join(src, "tracked.txt"), 0700); err != nil {
			t.Fatal(err)
		}
		baseDropGit(t, src, "mv", "moved.txt", "tracked.txt/y.txt")
		baseDropGit(t, src, "commit", "-m", "move file into a directory of the same name")
		baseDropGit(t, src, "merge", "--no-ff", "-s", "ours", "main", "-m", "drop base addition")
		if mode == "rename_merge_into_dir_carried" {
			if err := os.WriteFile(filepath.Join(src, "tracked.txt", "y.txt"), []byte(renameFork+"base addition\n"), 0600); err != nil {
				t.Fatal(err)
			}
			baseDropGit(t, src, "commit", "-am", "restore base line under the moved path")
		}
	case "rename_merge_drop", "rename_merge_carried", "rename_merge_later_carried", "rename_merge_restored_original", "rename_merge_split":
		// The feature renames the file and a merge keeps the renamed side, which
		// loses the base's added line. The head either carries that line under
		// the merged path, or carries it again after a later rename, or carries
		// it at the original path again, or does not carry it at all.
		baseDropGit(t, src, "mv", "tracked.txt", "renamed.txt")
		baseDropGit(t, src, "commit", "-m", "rename file")
		baseDropGit(t, src, "merge", "--no-ff", "-s", "ours", "main", "-m", "drop base addition")
		switch mode {
		case "rename_merge_carried":
			if err := os.WriteFile(filepath.Join(src, "renamed.txt"), []byte(renameFork+"base addition\n"), 0600); err != nil {
				t.Fatal(err)
			}
			baseDropGit(t, src, "commit", "-am", "restore base line under the new name")
		case "rename_merge_later_carried":
			baseDropGit(t, src, "mv", "renamed.txt", "final.txt")
			if err := os.WriteFile(filepath.Join(src, "final.txt"), []byte(renameFork+"base addition\n"), 0600); err != nil {
				t.Fatal(err)
			}
			baseDropGit(t, src, "add", "-A")
			baseDropGit(t, src, "commit", "-m", "rename again and restore base line")
		case "rename_merge_restored_original":
			// A regular commit brings the base's file back under its original
			// path, with the line, and keeps the renamed file.
			baseDropGit(t, src, "checkout", "main", "--", "tracked.txt")
			baseDropGit(t, src, "commit", "-m", "restore original path with base line")
		case "rename_merge_split":
			// Head holds one copy of the added text at each path: neither path
			// alone holds both copies the base side had.
			if err := os.WriteFile(filepath.Join(src, "tracked.txt"), []byte(renameFork+"base addition\n"), 0600); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(src, "renamed.txt"), []byte(renameFork+"base addition\n"), 0600); err != nil {
				t.Fatal(err)
			}
			baseDropGit(t, src, "add", "-A")
			baseDropGit(t, src, "commit", "-m", "split base line across both paths")
		}
	case "blame_reattribute_edit", "blame_reattribute_delete":
		// The feature side adds a block with the same closing braces and blank
		// lines, so the merge conflicts; keeping both blocks leaves every base
		// text in place, but blame at the merge credits some of them to the
		// feature commit. A regular commit after the merge then edits (or
		// deletes) one base line: the merge lost nothing, so neither is a drop
		// (hk 7904).
		write("start\ncase x\n}\n\n}\nend\n")
		baseDropGit(t, src, "commit", "-am", "feature adds a matching block")
		cmd := exec.Command("git", "-C", src, "merge", "main", "-m", "merge keeps both blocks")
		if out, err := cmd.CombinedOutput(); err == nil {
			t.Fatalf("expected merge conflict, got success: %s", out)
		}
		write("start\ncase x\n}\n\n}\nx\n}\n\n}\nend\n")
		baseDropGit(t, src, "add", "tracked.txt")
		baseDropGit(t, src, "commit", "-m", "resolve merge by keeping both blocks")
		if mode == "blame_reattribute_edit" {
			write("start\ncase x\n}\n\n}\nx edited\n}\n\n}\nend\n")
			baseDropGit(t, src, "commit", "-am", "edit one base line after the merge")
		} else {
			write("start\ncase x\n}\n\n}\n}\n\n}\nend\n")
			baseDropGit(t, src, "commit", "-am", "delete one base line after the merge")
		}
	case "first_parent_rename_drop":
		// The merge follows the base's rename (tracked.txt -> renamed.txt) and
		// keeps only the ten copies the first parent already had, dropping the
		// two the base commit added. The first parent still holds the file
		// under its old name; reading it by that path is what exposes the lost
		// copies (hk 7904).
		baseDropGit(t, src, "merge", "--no-ff", "--no-commit", "main")
		if err := os.WriteFile(filepath.Join(src, "renamed.txt"), []byte(strings.Repeat("}\n", 10)), 0600); err != nil {
			t.Fatal(err)
		}
		baseDropGit(t, src, "add", "-A")
		baseDropGit(t, src, "commit", "-m", "resolve by keeping the first parent's copies")
	case "two_commits_same_text":
		// Two base commits each add one copy of the same text; the resolution
		// keeps one copy, so one added copy is lost even though each commit's
		// own count of one is met (hk 7904).
		baseDropGit(t, src, "merge", "--no-ff", "--no-commit", "main")
		write("one\ntwo\n}\n")
		baseDropGit(t, src, "add", "tracked.txt")
		baseDropGit(t, src, "commit", "-m", "resolve by keeping one copy")
	case "base_moves_text":
		// The base moved one copy of the text and a clean merge kept every
		// base text. A regular commit after the merge removes one copy: the
		// base never grew the file's count, so this is not a drop (hk 7904).
		baseDropGit(t, src, "merge", "--no-ff", "main", "-m", "clean base merge")
		write("top\nmiddle\n}\nbottom\n")
		baseDropGit(t, src, "commit", "-am", "remove one brace after the merge")
	case "rename_rewrite_drop":
		// The feature rewrites the file so heavily that the merge cannot be
		// paired with the first parent's copy. The resolution follows the base
		// and keeps the ten copies that predate the base's added one, dropping
		// that one. Only the blame fallback exposes the loss (hk 7904).
		var b strings.Builder
		for i := range 210 {
			if i%21 == 5 {
				b.WriteString("}\n")
			} else {
				fmt.Fprintf(&b, "feature %d\n", i)
			}
		}
		if err := os.WriteFile(filepath.Join(src, "tracked.txt"), []byte(b.String()), 0600); err != nil {
			t.Fatal(err)
		}
		baseDropGit(t, src, "commit", "-am", "feature rewrites the file")
		// The rename conflicts with the rewrite; either way the resolution
		// below is written by hand.
		_ = exec.Command("git", "-C", src, "merge", "--no-ff", "--no-commit", "main").Run()
		if err := os.WriteFile(filepath.Join(src, "renamed.txt"), []byte(baseText), 0600); err != nil {
			t.Fatal(err)
		}
		// The resolution follows the base's rename and drops the old name.
		if err := os.Remove(filepath.Join(src, "tracked.txt")); err != nil && !os.IsNotExist(err) {
			t.Fatal(err)
		}
		baseDropGit(t, src, "add", "-A")
		baseDropGit(t, src, "commit", "-m", "resolve by keeping the first parent's copies")
	case "no_merge":
		write("branch edit\n")
		baseDropGit(t, src, "commit", "-am", "edit pre-fork line")
	default:
		t.Fatalf("unknown mode %q", mode)
	}
	head = baseDropGit(t, src, "rev-parse", "HEAD")
	baseDropGit(t, src, "update-ref", "refs/pull/7/head", head)
	root = filepath.Join(t.TempDir(), "checkout")
	if out, err := exec.Command("git", "clone", src, root).CombinedOutput(); err != nil {
		t.Fatalf("clone test repo: %v\n%s", err, out)
	}
	return root, base, head
}

func TestGateBaseChangeDropped(t *testing.T) {
	for _, tc := range []struct {
		mode string
		want string
	}{
		{mode: "drop", want: "base_change_dropped:1"},
		{mode: "both", want: ""},
		{mode: "edit_after_merge", want: ""},
		{mode: "rename_after_merge", want: ""},
		// An early merge edits the base's added line on purpose and a later
		// merge restores it: the head carries the line, so no drop (hk 7021).
		{mode: "edit_then_restore", want: ""},
		// The #630 shape: the base's added line is edited in a merge resolution
		// and kept edited. The head no longer carries the line verbatim, so it
		// counts as a drop. An intentional edit belongs in a regular commit.
		{mode: "edit_kept", want: "base_change_dropped:1"},
		// The merge drops the base addition, and the feature adds one unrelated
		// line to the same file: a silent drop, not an edit (hk 7021 review).
		{mode: "drop_beside_feature_addition", want: "base_change_dropped:1"},
		// The base's added line is replaced by a combined line in the merge
		// resolution. The head does not carry it verbatim, so it is a drop.
		{mode: "combine", want: "base_change_dropped:1"},
		// A merge renames the file and loses the base's added line. The head
		// carries that line verbatim under the new path, so it is not a drop
		// (hk 7032). Without the head lookup under the renamed path it is.
		{mode: "rename_merge_carried", want: ""},
		// The head carries the line again after a later rename: the head path
		// follows every rename up to head.
		{mode: "rename_merge_later_carried", want: ""},
		// A later commit restores the file under its original path with the
		// base's line and keeps the renamed file. The head carries the line
		// verbatim at the original path, so it is not a drop (hk 7036).
		{mode: "rename_merge_restored_original", want: ""},
		// The base has two copies of the added text and the head splits them,
		// one per path. Neither path alone holds both, so it is a drop.
		{mode: "rename_merge_split", want: "base_change_dropped:1"},
		// The rename is real and the head does not carry the line: a drop.
		{mode: "rename_merge_drop", want: "base_change_dropped:1"},
		// The file moves into a directory of its own name (x -> x/y), so the
		// base-side path is a directory at head. The head carries the line under
		// x/y, so it reaches a verdict with no drop (hk 7041).
		{mode: "rename_merge_into_dir_carried", want: ""},
		// The same move, and the head does not carry the line: a drop.
		{mode: "rename_merge_into_dir_drop", want: "base_change_dropped:1"},
		// The shiftgate #25 shape: the merge keeps every text the base commit
		// added, but blame reattributes some of them to the PR side. A regular
		// commit after the merge edits one base line: the merge lost nothing,
		// so it is not a drop (hk 7904).
		{mode: "blame_reattribute_edit", want: ""},
		// The same merge, and a regular commit after it deletes one base line.
		// The regular commit is not attributed to the merge (hk 7904).
		{mode: "blame_reattribute_delete", want: ""},
		// The merge follows the base's rename; the first parent holds the file
		// under its old name and has ten copies of the added text. The
		// resolution keeps those ten and drops the base's two: a drop (hk 7904).
		{mode: "first_parent_rename_drop", want: "base_change_dropped:1"},
		// Two base commits each add one copy of the same text and the merge
		// keeps one: the lost copy is reported (hk 7904).
		{mode: "two_commits_same_text", want: "base_change_dropped:1"},
		// The base moved one copy of a text it did not grow, and a later
		// regular commit removes one copy: not a drop (hk 7904).
		{mode: "base_moves_text", want: ""},
		// The base renamed and rewrote the file, so a rename cannot be paired
		// with the first parent; the merge dropped the one added copy while
		// the first parent's ten copies remain (hk 7904).
		{mode: "rename_rewrite_drop", want: "base_change_dropped:1"},
		{mode: "no_merge", want: ""},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			root, base, head := baseDropRepo(t, tc.mode)
			s, g, _, _, r := setup(t)
			r.Root = root
			runner := s.Runner.(*fakeRunner)
			s.Runner = &realGitRunner{fakeRunner: *runner}
			g.pull.Base = github.Ref{Ref: "main", SHA: base}
			g.pull.Head = github.Ref{Ref: "feature", SHA: head}
			g.pull.Head.Repo.FullName = r.Name
			g.pull.ChangedFiles = 1
			p, err := s.Policy(context.Background(), r, base)
			if err != nil {
				t.Fatal(err)
			}
			v, err := s.mergeGate(context.Background(), r, g.pull, p, base)
			if err != nil {
				t.Fatal(err)
			}
			got := ""
			for _, reason := range v.Reasons {
				if strings.HasPrefix(reason, "base_change_dropped:") {
					got = reason
				}
			}
			if got != tc.want {
				t.Fatalf("base-drop reason = %q, want %q; all reasons=%v", got, tc.want, v.Reasons)
			}
			// A verification error also yields no drop reason, so a verdict
			// must be checked directly: the change is decided, not unverified.
			for _, reason := range v.Reasons {
				if strings.HasPrefix(reason, "base_drop_unverified:") {
					t.Fatalf("base-drop check did not reach a verdict: reasons=%v", v.Reasons)
				}
			}
			if tc.mode == "drop" && (v.State != "blocked" || len(v.BaseChangesDropped) != 1 || v.BaseChangesDropped[0] == "") {
				t.Fatalf("dropped base change verdict = %+v", v)
			}
		})
	}
}

func TestGateBaseChangeDroppedUnknownFailsClosed(t *testing.T) {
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
	if err := s.NotifyPR(context.Background(), r, 7, Options{}); err != nil {
		t.Fatal(err)
	}
	if n.count != 0 {
		t.Fatalf("verification fault sent an author notice: %+v", n.events)
	}
	if rows := auditRows(t, s, r, "pr-notify"); len(rows) != 1 || !strings.Contains(fmt.Sprint(rows[0]["base_drop_error"]), "transient fetch failure") {
		t.Fatalf("base-drop error was not audited: %v", rows)
	}
	if reasons, waiting := splitInternalWaits([]string{"base_drop_unverified:fetch"}, ""); !waiting || len(reasons) != 0 {
		t.Fatalf("verification fault was not an internal wait: reasons=%v waiting=%v", reasons, waiting)
	}
}

func TestBaseDropDryRunDoesNotPersistVerificationAudit(t *testing.T) {
	root, base, head := baseDropRepo(t, "drop")
	s, g, _, r := notifySetup(t)
	r.Root = root
	s.Runner = shallowAuditRunner{realGitRunner: &realGitRunner{fakeRunner: *s.Runner.(*fakeRunner)}}
	g.head = base
	g.pull.Base = github.Ref{Ref: "main", SHA: base}
	g.pull.Head = github.Ref{Ref: "feature", SHA: head}
	g.pull.Head.Repo.FullName = r.Name
	auditFile := filepath.Join(s.state(r.Name), "decisions.jsonl")
	before, readErr := os.ReadFile(auditFile)
	if readErr != nil && !os.IsNotExist(readErr) {
		t.Fatal(readErr)
	}
	if err := s.NotifyPR(context.Background(), r, 7, Options{DryRun: true}); err != nil {
		t.Fatal(err)
	}
	after, readErr := os.ReadFile(auditFile)
	if readErr != nil && !os.IsNotExist(readErr) {
		t.Fatal(readErr)
	}
	if !bytes.Equal(before, after) {
		t.Fatalf("dry run changed audit state: before=%d bytes after=%d contents=%s", len(before), len(after), after)
	}
}

type shallowAuditRunner struct{ *realGitRunner }

func (r shallowAuditRunner) Run(ctx context.Context, command string, args []string, input, dir string) ([]byte, error) {
	if command == "git" && slices.Contains(args, "--is-shallow-repository") {
		return []byte("true\n"), nil
	}
	if command == "git" && slices.Contains(args, "merge-base") {
		return nil, errors.New("unavailable merge base")
	}
	return r.realGitRunner.Run(ctx, command, args, input, dir)
}

type baseDropCountingRunner struct {
	next  *realGitRunner
	calls int
}

func (r *baseDropCountingRunner) Run(ctx context.Context, command string, args []string, input, dir string) ([]byte, error) {
	if command == "git" {
		r.calls++
	}
	return r.next.Run(ctx, command, args, input, dir)
}

func TestGateBaseChangeDroppedCachesUnchangedVerdict(t *testing.T) {
	root, base, head := baseDropRepo(t, "drop")
	s, g, _, _, r := setup(t)
	r.Root = root
	runner := &baseDropCountingRunner{next: &realGitRunner{fakeRunner: *s.Runner.(*fakeRunner)}}
	s.Runner = runner
	g.pull.Base = github.Ref{Ref: "main", SHA: base}
	g.pull.Head = github.Ref{Ref: "feature", SHA: head}
	g.pull.Head.Repo.FullName = r.Name
	first, err := s.baseChangesDropped(context.Background(), r, g.pull)
	if err != nil || len(first) != 1 {
		t.Fatalf("first check = %v, %v", first, err)
	}
	calls := runner.calls
	second, err := s.baseChangesDropped(context.Background(), r, g.pull)
	if err != nil || len(second) != 1 || runner.calls != calls {
		t.Fatalf("cached check = %v, %v; git calls grew %d -> %d", second, err, calls, runner.calls)
	}
}

func TestBaseChangeDropNoticeNamesCommitsAndFix(t *testing.T) {
	commit := strings.Repeat("c", 40)
	v := gateVerdict{Reasons: []string{"base_change_dropped:1"}, BaseChangesDropped: []string{commit}}
	notice := baseChangeDropNotice(v)
	for _, want := range []string{commit, "origin/main", "ask the desk to rebuild the faulty merge", "make the intentional edit in a regular commit after the merge"} {
		if !strings.Contains(notice, want) {
			t.Fatalf("notice %q does not contain %q", notice, want)
		}
	}
	if !authorAction("base_change_dropped:1 | " + notice) {
		t.Fatal("base-change-drop reason is not routed as an author action")
	}
	many := make([]string, 12)
	for i := range many {
		many[i] = fmt.Sprintf("%040x", i+1)
	}
	notice = baseChangeDropNotice(gateVerdict{BaseChangesDropped: many})
	if !strings.Contains(notice, "and 7 more") || strings.Contains(notice, many[5]) {
		t.Fatalf("commit list was not capped: %q", notice)
	}
}

func TestBaseDropNoticeUsesConfiguredBranch(t *testing.T) {
	root, base, head := baseDropRepo(t, "drop")
	s, g, n, r := notifySetup(t)
	r.Root, r.Branch = root, "trunk"
	s.Runner = &localBaseDropRunner{&realGitRunner{fakeRunner: *s.Runner.(*fakeRunner)}}
	g.head = base
	g.pull.Base = github.Ref{Ref: r.Branch, SHA: base}
	g.pull.Head = github.Ref{Ref: "feature", SHA: head}
	g.pull.Head.Repo.FullName = r.Name
	if err := s.NotifyPR(context.Background(), r, 7, Options{}); err != nil {
		t.Fatal(err)
	}
	if n.count != 1 || !strings.Contains(n.events[0].Text, "origin/trunk") || !strings.Contains(n.events[0].Text, "ask the desk to rebuild the faulty merge") {
		t.Fatalf("configured branch notice=%+v", n.events)
	}
}

func TestBaseDropCacheIncludesBaseTip(t *testing.T) {
	root, base, head := baseDropRepo(t, "drop")
	mergeBase := baseDropGit(t, root, "merge-base", base, head)
	s, _, _, _, r := setup(t)
	r.Root = root
	s.Runner = &realGitRunner{fakeRunner: *s.Runner.(*fakeRunner)}
	// A merge-base/head aggregate can be stale for a different base tip that
	// shares the merge base. Seed the shape the old cross-pair cache reused.
	s.baseDrops = map[string]baseDropResult{baseDropCacheKey("merge", mergeBase, head): {commits: nil}}
	pr := github.Pull{Number: 7, Base: github.Ref{Ref: "main", SHA: base}, Head: github.Ref{Ref: "feature", SHA: head}}
	pr.Head.Repo.FullName = r.Name
	got, err := s.baseChangesDropped(context.Background(), r, pr)
	if err != nil || len(got) != 1 {
		t.Fatalf("base-tip verdict=%v err=%v", got, err)
	}
}

func TestBaseDropCountsDuplicateLines(t *testing.T) {
	root, base, head := baseDropRepo(t, "duplicate")
	got := baseDropCheck(t, root, base, head)
	if len(got) != 1 {
		t.Fatalf("dropped duplicate verdict=%v, want one commit", got)
	}
}

func TestBaseDropTracksDuplicateOccurrenceAcrossCleanMerge(t *testing.T) {
	root, base, head := baseDropRepo(t, "duplicate_other_occurrence")
	got := baseDropCheck(t, root, base, head)
	if len(got) != 0 {
		t.Fatalf("clean merge was treated as dropping base's occurrence: %v", got)
	}
}

func TestBaseDropHandlesQuotedSpaceAndTabPaths(t *testing.T) {
	root, base, head := baseDropRepo(t, "paths")
	got := baseDropCheck(t, root, base, head)
	if len(got) != 1 {
		t.Fatalf("dropped path verdict=%v, want one commit", got)
	}
}

func TestBaseDropHandlesLiteralMagicPath(t *testing.T) {
	root, base, head := baseDropRepo(t, "literal_path")
	got := baseDropCheck(t, root, base, head)
	if len(got) != 1 {
		t.Fatalf("dropped pathspec-magic filename verdict=%v", got)
	}
}

func TestBaseDropParsesAddedLineStartingWithPlus(t *testing.T) {
	root, base, head := baseDropRepo(t, "doubleplus")
	got := baseDropCheck(t, root, base, head)
	if len(got) != 1 {
		t.Fatalf("dropped ++ line verdict=%v, want one commit", got)
	}
}

func TestBaseDropFailsClosedForShallowCheckout(t *testing.T) {
	root, base, head := baseDropRepo(t, "drop")
	if err := os.WriteFile(filepath.Join(root, ".git", "shallow"), []byte(base+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := baseDropCheckErr(t, root, base, head); err == nil || !strings.Contains(err.Error(), "shallow") {
		t.Fatalf("shallow check err=%v", err)
	}
}

type localBaseDropRunner struct{ *realGitRunner }

func (r *localBaseDropRunner) Run(ctx context.Context, command string, args []string, input, dir string) ([]byte, error) {
	if command == "git" && slices.Contains(args, "fetch") {
		return nil, nil
	}
	return r.realGitRunner.Run(ctx, command, args, input, dir)
}

func TestBaseDropLargeDiffIsOperatorWait(t *testing.T) {
	root, base, head := baseDropRepo(t, "large")
	s, g, n, r := workerNotifySetup(t)
	r.Root, r.Lane = root, "repo-operator"
	s.Config.Daemon.PR.Notify.IdleAfter = "24h"
	s.Runner = &localBaseDropRunner{&realGitRunner{fakeRunner: *s.Runner.(*fakeRunner)}}
	g.head = base
	g.pull.Base = github.Ref{Ref: "main", SHA: base}
	g.pull.Head = github.Ref{Ref: "feature", SHA: head}
	g.pull.Head.Repo.FullName = r.Name
	now := time.Now().UTC()
	s.Now = func() time.Time { return now }
	if err := fsutil.WriteJSON(s.reviewWaitsFile(r.Name), map[string]reviewWait{"7 " + head: {First: now.Add(-2 * reviewStallAfter)}}); err != nil {
		t.Fatal(err)
	}
	if err := s.NotifyPR(context.Background(), r, 7, Options{}); err != nil {
		t.Fatal(err)
	}
	// blame_limit never clears on an unchanged head, so the operator lane hears
	// of it on the first pass, not after the review wait's clock.
	if n.count != 1 || n.events[0].Lane != s.ownerLane(r) || !strings.Contains(n.events[0].Text, "cause=blame_limit") {
		t.Fatalf("blame_limit hold was not told on its first pass: %+v", n.events)
	}
	now = now.Add(reviewStallAfter + time.Minute)
	g.findings = 1
	if err := s.NotifyPR(context.Background(), r, 7, Options{}); err != nil {
		t.Fatal(err)
	}
	if n.count != 2 {
		t.Fatalf("persistent verification fault and actionable finding notices=%+v", n.events)
	}
	operatorNoticed, otherVerdict := false, false
	for _, event := range n.events {
		if event.Lane == s.ownerLane(r) && strings.Contains(event.Text, "internal base-change verification failed") {
			operatorNoticed = true
		}
		if event.Lane != s.ownerLane(r) && strings.Contains(event.Text, "[mergewake] BLOCKED") {
			otherVerdict = true
		}
	}
	if !operatorNoticed || !otherVerdict {
		t.Fatalf("operator/verdict routing operator=%t verdict=%t events=%+v", operatorNoticed, otherVerdict, n.events)
	}
	if rows := auditRows(t, s, r, "pr-notify"); len(rows) < 2 || !strings.Contains(fmt.Sprint(rows[len(rows)-1]["base_drop_error"]), "runner output limit") {
		t.Fatalf("oversized diff reason was not audited: %v", rows)
	}
}

func TestBaseDropStallUsesOwnerLane(t *testing.T) {
	s, _, n, r := workerNotifySetup(t)
	r.Lane = "repo-operator"
	pr := github.Pull{Number: 7, Head: github.Ref{SHA: shaA}}
	since := s.now().Add(-reviewStallAfter - time.Minute)
	_, _, sent, err := s.baseDropStalled(context.Background(), r, pr, "fetch", "fetch unavailable", since)
	if err != nil || !sent {
		t.Fatalf("owner alert sent=%t err=%v", sent, err)
	}
	if len(n.events) != 1 || n.events[0].Lane != s.ownerLane(r) {
		t.Fatalf("internal verification alert used non-owner route: %+v", n.events)
	}
}

func TestBaseDropStallRunsAlongsideOtherHold(t *testing.T) {
	root, base, head := baseDropRepo(t, "drop")
	s, g, n, r := workerNotifySetup(t)
	r.Root, r.Lane = root, "repo-operator"
	s.Runner = gitErrRunner{Runner: &realGitRunner{fakeRunner: *s.Runner.(*fakeRunner)}, fails: func(args []string) bool {
		return slices.Contains(args, "fetch")
	}, err: errors.New("transient fetch failure")}
	g.head = base
	g.pull.Base = github.Ref{Ref: "main", SHA: base}
	g.pull.Head = github.Ref{Ref: "feature", SHA: head}
	g.pull.Head.Repo.FullName = r.Name
	g.findings = 1
	old := s.now().Add(-reviewStallAfter - time.Minute)
	waits := filepath.Join(s.state(r.Name), "pr-base-drop-wait.json")
	if err := fsutil.WriteJSON(waits, map[string]reviewWait{"7 " + head: {First: old}}); err != nil {
		t.Fatal(err)
	}
	if err := s.NotifyPR(context.Background(), r, 7, Options{}); err != nil {
		t.Fatal(err)
	}
	operator, ordinary := false, false
	for _, event := range n.events {
		if event.Lane == s.ownerLane(r) && strings.Contains(event.Text, "internal base-change verification failed") {
			operator = true
		}
		if event.Lane != s.ownerLane(r) && strings.Contains(event.Text, "[mergewake] BLOCKED") {
			ordinary = true
		}
	}
	if !operator || !ordinary {
		t.Fatalf("operator alert was not independent of the other hold: %+v", n.events)
	}
}

func TestBaseDropUnknownIsAuditedInternalWait(t *testing.T) {
	reasons, waiting := splitInternalWaits([]string{"base_drop_unverified:fetch"}, "")
	if !waiting || len(reasons) != 0 || authorAction("base_drop_unverified:fetch") {
		t.Fatalf("unknown wait reasons=%v waiting=%v", reasons, waiting)
	}
}

func TestBaseDropVerifiesFileWhoseLineBlameExceedsLimit(t *testing.T) {
	root, base, head := baseDropRepo(t, "long_blame")
	// The fixture straddles the runner bound: the per-line header form
	// overflows it, the once-per-commit form fits.
	lineForm, err := exec.Command("git", "-C", root, "blame", "--root", "--line-porcelain", base, "--", "big.txt").Output()
	if err != nil {
		t.Fatal(err)
	}
	commitForm, err := exec.Command("git", "-C", root, "blame", "--root", "--porcelain", base, "--", "big.txt").Output()
	if err != nil {
		t.Fatal(err)
	}
	if len(lineForm) < 4<<20 || len(commitForm) >= 4<<20 {
		t.Fatalf("fixture sizes line-porcelain=%d porcelain=%d do not straddle the limit", len(lineForm), len(commitForm))
	}
	got, err := baseDropCheckErr(t, root, base, head)
	if err != nil {
		t.Fatalf("large file did not verify: %v", err)
	}
	if !slices.Equal(got, []string{base}) {
		t.Fatalf("dropped commits = %v, want [%s]", got, base)
	}
}

func TestGateBaseDropVerificationErrorIsUnverifiedReason(t *testing.T) {
	root, base, head := baseDropRepo(t, "drop")
	s, g, _, _, r := setup(t)
	r.Root = root
	s.Runner = gitErrRunner{Runner: &realGitRunner{fakeRunner: *s.Runner.(*fakeRunner)}, fails: func(args []string) bool {
		return slices.Contains(args, "fetch")
	}, err: errors.New("transient fetch failure")}
	g.pull.Base = github.Ref{Ref: "main", SHA: base}
	g.pull.Head = github.Ref{Ref: "feature", SHA: head}
	g.pull.Head.Repo.FullName = r.Name
	g.pull.ChangedFiles = 1
	p, err := s.Policy(context.Background(), r, base)
	if err != nil {
		t.Fatal(err)
	}
	v, err := s.mergeGate(context.Background(), r, g.pull, p, base)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(v.Reasons, "base_drop_unverified:fetch") {
		t.Fatalf("verification error reasons = %v, want base_drop_unverified:fetch", v.Reasons)
	}
	for _, reason := range v.Reasons {
		if strings.HasPrefix(reason, "base_change_dropped:") {
			t.Fatalf("verification error reported as a dropped change: %v", v.Reasons)
		}
	}
}

// blameOverflowRunner answers every blame the way the daemon's runner does when
// the output exceeds its bound (hk 7023).
type blameOverflowRunner struct{ *realGitRunner }

func (r blameOverflowRunner) Run(ctx context.Context, command string, args []string, input, dir string) ([]byte, error) {
	if command == "git" && slices.Contains(args, "blame") {
		return nil, integrations.ErrOutputLimit
	}
	return r.realGitRunner.Run(ctx, command, args, input, dir)
}

func TestGateBaseDropBlameOverflowIsBlameLimit(t *testing.T) {
	root, base, head := baseDropRepo(t, "drop")
	s, g, _, _, r := setup(t)
	r.Root = root
	s.Runner = blameOverflowRunner{&realGitRunner{fakeRunner: *s.Runner.(*fakeRunner)}}
	g.pull.Base = github.Ref{Ref: "main", SHA: base}
	g.pull.Head = github.Ref{Ref: "feature", SHA: head}
	g.pull.Head.Repo.FullName = r.Name
	g.pull.ChangedFiles = 1
	p, err := s.Policy(context.Background(), r, base)
	if err != nil {
		t.Fatal(err)
	}
	v, err := s.mergeGate(context.Background(), r, g.pull, p, base)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(v.Reasons, "base_drop_unverified:blame_limit") {
		t.Fatalf("overflowing blame reasons = %v, want base_drop_unverified:blame_limit", v.Reasons)
	}
}

// baseMovedDropRepo is a drop fixture after the base moves on: the PR merged
// the base's added line away, then the base commits a change to that line. The
// PR head either catches up with the new base (rewrite, delete) or has not
// caught up yet (still_carries, partly_carries). The returned base is the new
// base tip.
func baseMovedDropRepo(t *testing.T, mode string) (root, base, head string) {
	t.Helper()
	dropMode := "drop"
	if mode == "partly_carries" {
		// The base side holds two copies of the line, so one copy can outlive the drop.
		dropMode = "two_copies"
	}
	root, _, head = baseDropRepo(t, dropMode)
	baseDropGit(t, root, "config", "user.email", "test@example.com")
	baseDropGit(t, root, "config", "user.name", "test")
	write := func(text string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(root, "tracked.txt"), []byte(text), 0600); err != nil {
			t.Fatal(err)
		}
	}
	baseDropGit(t, root, "switch", "main")
	switch mode {
	case "rewrite":
		write("legacy line\nbase rewritten\n")
	case "delete":
		write("legacy line\n")
	case "still_carries":
		write("legacy line\nbase addition\nbase other\n")
	case "partly_carries":
		write("legacy line\nbase addition\n")
	default:
		t.Fatalf("unknown mode %q", mode)
	}
	baseDropGit(t, root, "commit", "-am", "base moves on")
	base = baseDropGit(t, root, "rev-parse", "HEAD")
	baseDropGit(t, root, "switch", "feature")
	if mode == "rewrite" || mode == "delete" {
		merge := exec.Command("git", "-C", root, "merge", "--no-ff", "main", "-m", "catch up with base")
		if mode == "rewrite" {
			// The drop merge and the base both changed the same line, so the catch-up
			// conflicts. The PR resolves it to the base's new text, as a real author does.
			if out, err := merge.CombinedOutput(); err == nil {
				t.Fatalf("expected merge conflict, got success: %s", out)
			}
			write("legacy line\nbase rewritten\n")
			baseDropGit(t, root, "add", "tracked.txt")
			baseDropGit(t, root, "commit", "-m", "catch up with base")
		} else if out, err := merge.CombinedOutput(); err != nil {
			t.Fatalf("catch-up merge: %v\n%s", err, out)
		}
	}
	head = baseDropGit(t, root, "rev-parse", "HEAD")
	// The PR head is fetched from the source repository's pull ref, so the source
	// must hold the head this fixture returns.
	baseDropGit(t, root, "push", "origin", head+":refs/pull/7/head")
	return root, base, head
}

// baseMovedCheck runs the base-drop check for PR 7 with its head fetched from the
// pull ref, the same path the pipeline takes for a real PR.
func baseMovedCheck(t *testing.T, root, base, head string) []string {
	t.Helper()
	s, _, _, _, r := setup(t)
	r.Root = root
	s.Runner = &realGitRunner{fakeRunner: *s.Runner.(*fakeRunner)}
	pr := github.Pull{Number: 7, Base: github.Ref{Ref: "main", SHA: base}, Head: github.Ref{Ref: "feature", SHA: head}}
	pr.Head.Repo.FullName = r.Name
	got, err := s.baseChangesDropped(context.Background(), r, pr)
	if err != nil {
		t.Fatal(err)
	}
	return got
}

// A merge drops a base line, the base then rewrites that line, and the PR head
// carries the new base: the drop is the base's own change, not the PR's.
func TestBaseDropExcusesLineBaseRewrote(t *testing.T) {
	root, base, head := baseMovedDropRepo(t, "rewrite")
	if got := baseMovedCheck(t, root, base, head); len(got) != 0 {
		t.Fatalf("base rewrote the dropped line, but the check reports a drop: %v", got)
	}
}

// The base deleted the dropped line entirely, so it no longer carries it.
func TestBaseDropExcusesLineBaseDeleted(t *testing.T) {
	root, base, head := baseMovedDropRepo(t, "delete")
	if got := baseMovedCheck(t, root, base, head); len(got) != 0 {
		t.Fatalf("base deleted the dropped line, but the check reports a drop: %v", got)
	}
}

// The base still carries the dropped line, so the merge's loss is still a drop
// unless the head carries it. The head has not caught up with the base here.
func TestBaseDropKeepsLineBaseStillCarries(t *testing.T) {
	root, base, head := baseMovedDropRepo(t, "still_carries")
	if got := baseMovedCheck(t, root, base, head); len(got) != 1 {
		t.Fatalf("base still carries the dropped line, want one drop commit: %v", got)
	}
}

// The base side holds two copies of the line, the merge drops both, and the base
// later removes one copy. The base still holds a copy the head does not, so the
// drop stands even though the base no longer holds every copy it had.
func TestBaseDropKeepsWhenBaseStillCarriesOneCopy(t *testing.T) {
	root, base, head := baseMovedDropRepo(t, "partly_carries")
	if got := baseMovedCheck(t, root, base, head); len(got) != 1 {
		t.Fatalf("base still carries one copy the head lacks, want one drop commit: %v", got)
	}
}

// baseRenamedDropRepo is the rename form of the drop: the PR renames the file
// and a merge keeps the renamed side, losing the base's added line. The base
// then renames the file again and keeps the line under its new path, so the
// base still carries the line and the drop must stand.
func baseRenamedDropRepo(t *testing.T) (root, base, head string) {
	t.Helper()
	src := filepath.Join(t.TempDir(), "source")
	if err := os.MkdirAll(src, 0700); err != nil {
		t.Fatal(err)
	}
	baseDropGit(t, src, "init", "-b", "main")
	baseDropGit(t, src, "config", "user.email", "test@example.com")
	baseDropGit(t, src, "config", "user.name", "test")
	write := func(dir, name, text string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, name), []byte(text), 0600); err != nil {
			t.Fatal(err)
		}
	}
	write(src, "tracked.txt", renameFork)
	baseDropGit(t, src, "add", ".")
	baseDropGit(t, src, "commit", "-m", "fork point")
	fork := baseDropGit(t, src, "rev-parse", "HEAD")
	write(src, "tracked.txt", renameFork+"base addition\n")
	baseDropGit(t, src, "commit", "-am", "base adds line")
	baseDropGit(t, src, "switch", "-c", "feature", fork)
	baseDropGit(t, src, "mv", "tracked.txt", "renamed.txt")
	baseDropGit(t, src, "commit", "-m", "rename file")
	baseDropGit(t, src, "merge", "--no-ff", "-s", "ours", "main", "-m", "drop base addition")
	baseDropGit(t, src, "update-ref", "refs/pull/7/head", "HEAD")
	root = filepath.Join(t.TempDir(), "checkout")
	if out, err := exec.Command("git", "clone", src, root).CombinedOutput(); err != nil {
		t.Fatalf("clone test repo: %v\n%s", err, out)
	}
	baseDropGit(t, root, "config", "user.email", "test@example.com")
	baseDropGit(t, root, "config", "user.name", "test")
	baseDropGit(t, root, "switch", "main")
	baseDropGit(t, root, "mv", "tracked.txt", "final.txt")
	baseDropGit(t, root, "commit", "-m", "base renames the file and keeps the line")
	base = baseDropGit(t, root, "rev-parse", "HEAD")
	baseDropGit(t, root, "switch", "feature")
	head = baseDropGit(t, root, "rev-parse", "HEAD")
	return root, base, head
}

// The base renames the file after the drop merge and keeps the line under the
// new path. The check must follow that rename, or it would read the base's file
// as missing and excuse a drop the base still carries.
func TestBaseDropFollowsBaseRenameToKeptLine(t *testing.T) {
	root, base, head := baseRenamedDropRepo(t)
	if got := baseMovedCheck(t, root, base, head); len(got) != 1 {
		t.Fatalf("base renamed the file and still carries the dropped line, want one drop commit: %v", got)
	}
}

func baseDropCheck(t *testing.T, root, base, head string) []string {
	t.Helper()
	got, err := baseDropCheckErr(t, root, base, head)
	if err != nil {
		t.Fatal(err)
	}
	return got
}

func baseDropCheckErr(t *testing.T, root, base, head string) ([]string, error) {
	t.Helper()
	s, _, _, _, r := setup(t)
	r.Root = root
	s.Runner = &realGitRunner{fakeRunner: *s.Runner.(*fakeRunner)}
	pr := github.Pull{Base: github.Ref{Ref: "main", SHA: base}, Head: github.Ref{Ref: "feature", SHA: head}}
	pr.Head.Repo.FullName = r.Name
	return s.baseChangesDropped(context.Background(), r, pr)
}
