package pipeline

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/mgh3326/mergewake/internal/integrations"
)

// oversizedBody is a text file with more lines than the line limit.
var oversizedBody = strings.Repeat("generated line\n", baseDropLineLimit+1)

// unboundedRunner lifts the daemon runner's output bound, which blaming
// oversizedBody would pass before the line limit is reached.
func unboundedRunner(r *realGitRunner) integrations.Runner { return unboundedGitRunner{r} }

// merge merges main into feature. resolve edits the merge's result before it is
// committed.
func (r historyRepo) merge(resolve func()) {
	r.t.Helper()
	r.git("switch", "feature")
	r.git("merge", "--no-ff", "--no-commit", "main")
	if resolve != nil {
		resolve()
	}
	r.git("add", "-A")
	r.git("commit", "-m", "catch up with base")
}

// oversizedCatchUp is a base that adds a text file over the line limit and then
// one line to tracked.txt, under a PR that touches another file. resolve edits
// the catch-up merge's result.
func oversizedCatchUp(t *testing.T, resolve func(historyRepo)) (root, base, head, lineCommit string) {
	t.Helper()
	r := newHistoryRepo(t, map[string]string{"tracked.txt": "legacy line\n"})
	r.change("generated.txt", oversizedBody)
	lineCommit = r.change("tracked.txt", "legacy line\nbase addition\n")
	r.git("switch", "feature")
	r.change("feature.txt", "feature work\n")
	r.merge(func() {
		if resolve != nil {
			resolve(r)
		}
	})
	root, base, head = r.checkout()
	return root, base, head, lineCommit
}

// A file the merge holds as the base has it is not read and counts no lines,
// however many the base added to it (hk 10781).
func TestBaseDropKeptFileIsNotReadOrCounted(t *testing.T) {
	root, base, head, _ := oversizedCatchUp(t, nil)
	got, blamed, err := recordedBaseDrop(t, root, base, head, unboundedRunner)
	if err != nil {
		t.Fatalf("clean catch-up merge: %s: %v", baseDropUnverifiedReason(err), err)
	}
	if len(got) != 0 {
		t.Fatalf("clean catch-up merge: dropped = %v", got)
	}
	if slices.Contains(blamed, "generated.txt") {
		t.Fatalf("blamed %v, want no blame of the kept file", blamed)
	}
}

func TestBaseDropReportsLossBesideKeptLargeFile(t *testing.T) {
	root, base, head, lineCommit := oversizedCatchUp(t, func(r historyRepo) {
		r.git("checkout", "HEAD", "--", "tracked.txt")
	})
	got, blamed, err := recordedBaseDrop(t, root, base, head, unboundedRunner)
	if err != nil {
		t.Fatalf("merge lost one line: %s: %v", baseDropUnverifiedReason(err), err)
	}
	if !slices.Equal(got, []string{lineCommit}) {
		t.Fatalf("merge lost one line: dropped = %v, want [%s]", got, lineCommit)
	}
	if !slices.Contains(blamed, "tracked.txt") || slices.Contains(blamed, "generated.txt") {
		t.Fatalf("blamed %v, want the differing file only", blamed)
	}
}

// Only a path the merge holds exactly as the base has it is skipped.
func TestBaseDropKeptAndDifferingPaths(t *testing.T) {
	const fork = "one\ntwo\nthree\nfour\nfive\nsix\nseven\neight\n"
	const baseText = fork + "base line\n"
	const odd = `art dir/a "b" é` + "\t.txt"
	for _, tc := range []struct {
		name string
		// path is the file the base changes, and the one the case is about.
		path string
		// run writes the history after the fork point, given the base commit
		// that changed path.
		run func(r historyRepo)
		// drop is whether the base commit that changed path is reported.
		drop bool
		// read is whether path is blamed.
		read bool
	}{
		{
			name: "merge keeps the old copy of a file the PR never touched: drop",
			path: "tracked.txt",
			run: func(r historyRepo) {
				r.merge(func() { r.git("checkout", "HEAD", "--", "tracked.txt") })
			},
			drop: true, read: true,
		},
		{
			name: "merge deletes a file the base changed: drop",
			path: "tracked.txt",
			run: func(r historyRepo) {
				r.merge(func() { r.git("rm", "-qf", "tracked.txt") })
			},
			drop: true, read: true,
		},
		{
			name: "merge renames a file and loses a base line in it: drop",
			path: "tracked.txt",
			run: func(r historyRepo) {
				r.merge(func() {
					r.git("mv", "tracked.txt", "renamed.txt")
					r.write("renamed.txt", fork)
				})
			},
			drop: true, read: true,
		},
		{
			name: "both sides change a file and merge cleanly: no drop, file read",
			path: "tracked.txt",
			run: func(r historyRepo) {
				r.git("switch", "feature")
				r.change("tracked.txt", "feature line\n"+fork)
				r.merge(nil)
			},
			read: true,
		},
		{
			name: "PR side added the same text and the merge has the base's file: no drop",
			path: "tracked.txt",
			run: func(r historyRepo) {
				r.git("switch", "feature")
				// Its own message: the base commit's twin would be that commit.
				r.write("tracked.txt", baseText)
				r.commit("PR adds the same text")
				r.merge(nil)
			},
		},
		{
			// The head no longer carries the line, so only the merge's own
			// result can settle it.
			name: "PR side added the same text, merge has the base's file, a later commit edits it: no drop",
			path: "tracked.txt",
			run: func(r historyRepo) {
				r.git("switch", "feature")
				// Its own message: the base commit's twin would be that commit.
				r.write("tracked.txt", baseText)
				r.commit("PR adds the same text")
				r.merge(nil)
				r.change("tracked.txt", fork+"reworded line\n")
			},
		},
		{
			name: "merge keeps the base's content but not its mode change: no drop, file read",
			path: "tracked.txt",
			run: func(r historyRepo) {
				r.makeExecutable("tracked.txt")
				r.merge(func() {
					if err := os.Chmod(filepath.Join(r.dir, "tracked.txt"), 0600); err != nil {
						r.t.Fatal(err)
					}
				})
				if mode := r.git("ls-tree", "feature", "tracked.txt"); !strings.HasPrefix(mode, "100644 ") {
					r.t.Fatalf("merged entry = %q, want the old mode", mode)
				}
			},
			read: true,
		},
		{
			name: "path with space, quote, tab and non-ASCII equals the base's: not blamed",
			path: odd,
			run: func(r historyRepo) {
				r.git("switch", "feature")
				r.change("feature.txt", "feature work\n")
				r.merge(nil)
			},
		},
		{
			name: "path with space, quote, tab and non-ASCII loses the base line: drop",
			path: odd,
			run: func(r historyRepo) {
				r.merge(func() { r.git("checkout", "HEAD", "--", ":(literal)"+odd) })
			},
			drop: true, read: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newHistoryRepo(t, map[string]string{tc.path: fork})
			changed := r.change(tc.path, baseText)
			tc.run(r)
			root, base, head := r.checkout()
			got, blamed, err := recordedBaseDrop(t, root, base, head, nil)
			var want []string
			if tc.drop {
				want = []string{changed}
			}
			if err != nil || !slices.Equal(got, want) {
				t.Fatalf("dropped = %v, err = %v, want %v", got, err, want)
			}
			if read := slices.Contains(blamed, tc.path); read != tc.read {
				t.Fatalf("blamed %v, want %q read = %v", blamed, tc.path, tc.read)
			}
		})
	}
}

// A binary file the merge holds as the base has it is not judged: none of its
// tree entries is read.
func TestBaseDropKeptBinaryIsNotJudged(t *testing.T) {
	r := newHistoryRepo(t, map[string]string{"asset.bin": binaryBody(0)})
	r.change("asset.bin", binaryBody(1))
	r.git("switch", "feature")
	r.change("feature.txt", "feature work\n")
	r.merge(nil)
	root, base, head := r.checkout()
	entryRead := func(args []string) bool {
		return slices.Contains(args, "ls-tree") && args[len(args)-1] == ":(literal)asset.bin"
	}
	got, _, err := recordedBaseDrop(t, root, base, head, gitReadFailure(entryRead))
	if err != nil || len(got) != 0 {
		t.Fatalf("kept binary file: dropped = %v, err = %v", got, err)
	}
}

// A file that differs from the base's still counts its base lines.
func TestBaseDropDifferingFileKeepsTheLineLimit(t *testing.T) {
	r := newHistoryRepo(t, map[string]string{"generated.txt": "first line\n"})
	r.change("generated.txt", "first line\n"+oversizedBody)
	r.git("switch", "feature")
	r.change("generated.txt", "feature line\nfirst line\n")
	r.merge(nil)
	root, base, head := r.checkout()
	got, blamed, err := recordedBaseDrop(t, root, base, head, unboundedRunner)
	if err == nil || len(got) != 0 {
		t.Fatalf("dropped = %v, err = %v, want the line limit", got, err)
	}
	if reason := baseDropUnverifiedReason(err); reason != "base_drop_unverified:history_limit" {
		t.Fatalf("reason = %s (%v), want base_drop_unverified:history_limit", reason, err)
	}
	if !strings.Contains(err.Error(), fmt.Sprintf("%d added lines", baseDropLineLimit)) {
		t.Fatalf("err = %v, want the added-line limit", err)
	}
	if !slices.Contains(blamed, "generated.txt") {
		t.Fatalf("blamed %v, want the differing file read", blamed)
	}
}

// A failed tree diff is an error, never a kept file.
func TestBaseDropTreeDiffFailureIsUnverified(t *testing.T) {
	r := newHistoryRepo(t, map[string]string{"tracked.txt": "legacy line\n"})
	r.change("tracked.txt", "legacy line\nbase addition\n")
	r.mergeDropping()
	root, base, head := r.checkout()
	treeDiff := func(args []string) bool {
		return slices.Contains(args, "diff-tree") && slices.Contains(args, "--name-only")
	}
	got, _, err := recordedBaseDrop(t, root, base, head, gitReadFailure(treeDiff))
	if err == nil || len(got) != 0 {
		t.Fatalf("failed tree diff: dropped = %v, err = %v, want an error", got, err)
	}
	if reason := baseDropUnverifiedReason(err); reason != "base_drop_unverified:error" {
		t.Fatalf("reason = %s, want base_drop_unverified:error", reason)
	}
}
