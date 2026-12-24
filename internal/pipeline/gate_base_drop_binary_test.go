package pipeline

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/mgh3326/mergewake/internal/github"
	"github.com/mgh3326/mergewake/internal/integrations"
)

// binaryBody is a binary file's content. Versions share most of their bytes, so
// git pairs two of them across a rename.
func binaryBody(version int) string {
	return "\x00" + strings.Repeat("shared payload\n", 100) + fmt.Sprintf("version %d\n", version)
}

// unrelatedBody is a binary file's content too unlike binaryBody's for git to
// pair the two across a rename.
var unrelatedBody = "\x00" + strings.Repeat("entirely other bytes\n", 100)

// historyRepo is a source repository a base-drop test writes its history on. It
// starts on main at the fork point, with the branch feature at the same commit.
type historyRepo struct {
	t   *testing.T
	dir string
}

func newHistoryRepo(t *testing.T, files map[string]string) historyRepo {
	t.Helper()
	r := historyRepo{t: t, dir: filepath.Join(t.TempDir(), "source")}
	if err := os.MkdirAll(r.dir, 0700); err != nil {
		t.Fatal(err)
	}
	r.git("init", "-b", "main")
	r.git("config", "user.email", "test@example.com")
	r.git("config", "user.name", "test")
	for path, content := range files {
		r.write(path, content)
	}
	r.commit("fork point")
	r.git("branch", "feature")
	return r
}

func (r historyRepo) git(args ...string) string {
	r.t.Helper()
	return baseDropGit(r.t, r.dir, args...)
}

func (r historyRepo) write(path, content string) {
	r.t.Helper()
	full := filepath.Join(r.dir, path)
	if err := os.MkdirAll(filepath.Dir(full), 0700); err != nil {
		r.t.Fatal(err)
	}
	if err := os.WriteFile(full, []byte(content), 0600); err != nil {
		r.t.Fatal(err)
	}
}

func (r historyRepo) commit(message string) string {
	r.t.Helper()
	r.git("add", "-A")
	r.git("commit", "-m", message)
	return r.git("rev-parse", "HEAD")
}

// change writes one file on the current branch and commits it.
func (r historyRepo) change(path, content string) string {
	r.t.Helper()
	r.write(path, content)
	return r.commit("change " + path)
}

// makeExecutable sets path's mode on the current branch and commits it.
func (r historyRepo) makeExecutable(path string) string {
	r.t.Helper()
	if err := os.Chmod(filepath.Join(r.dir, path), 0700); err != nil {
		r.t.Fatal(err)
	}
	return r.commit("make " + path + " executable")
}

// mergeKeeping merges main into feature, taking what the base brought.
func (r historyRepo) mergeKeeping() {
	r.t.Helper()
	r.git("switch", "feature")
	r.git("merge", "--no-ff", "main", "-m", "catch up with base")
}

// mergeDropping merges main into feature and keeps feature's own tree.
func (r historyRepo) mergeDropping() {
	r.t.Helper()
	r.git("switch", "feature")
	r.git("merge", "--no-ff", "-s", "ours", "main", "-m", "drop the base changes")
}

// checkout publishes feature as PR 7 and clones the repository.
func (r historyRepo) checkout() (root, base, head string) {
	r.t.Helper()
	base = r.git("rev-parse", "main")
	head = r.git("rev-parse", "feature")
	r.git("update-ref", "refs/pull/7/head", head)
	root = filepath.Join(r.t.TempDir(), "checkout")
	if out, err := exec.Command("git", "clone", r.dir, root).CombinedOutput(); err != nil {
		r.t.Fatalf("clone test repo: %v\n%s", err, out)
	}
	return root, base, head
}

// blameRecorder runs git through next and records every blamed path.
type blameRecorder struct {
	next   integrations.Runner
	blamed []string
}

func (r *blameRecorder) Run(ctx context.Context, command string, args []string, input, dir string) ([]byte, error) {
	if command == "git" && slices.Contains(args, "blame") {
		r.blamed = append(r.blamed, args[len(args)-1])
	}
	return r.next.Run(ctx, command, args, input, dir)
}

// unboundedGitRunner runs git without the daemon runner's output bound.
type unboundedGitRunner struct{ *realGitRunner }

func (r unboundedGitRunner) Run(ctx context.Context, command string, args []string, input, dir string) ([]byte, error) {
	if command == "git" {
		return exec.CommandContext(ctx, "git", args...).CombinedOutput()
	}
	return r.realGitRunner.Run(ctx, command, args, input, dir)
}

// recordedBaseDrop runs the base-drop check for PR 7 and returns the paths it
// blamed. wrap, when not nil, stands between the check and git.
func recordedBaseDrop(t *testing.T, root, base, head string, wrap func(*realGitRunner) integrations.Runner) ([]string, []string, error) {
	t.Helper()
	s, _, _, _, r := setup(t)
	r.Root = root
	real := &realGitRunner{fakeRunner: *s.Runner.(*fakeRunner)}
	recorder := &blameRecorder{next: real}
	if wrap != nil {
		recorder.next = wrap(real)
	}
	s.Runner = recorder
	pr := github.Pull{Number: 7, Base: github.Ref{Ref: "main", SHA: base}, Head: github.Ref{Ref: "feature", SHA: head}}
	pr.Head.Repo.FullName = r.Name
	got, err := s.baseChangesDropped(context.Background(), r, pr)
	return got, recorder.blamed, err
}

// A catch-up merge that keeps a binary file with more newlines than the line
// limit is verified without reading it as lines (hk 10407).
func TestBaseDropBinaryLinesDoNotCount(t *testing.T) {
	for _, tc := range []struct {
		name  string
		files int
		lines int
		wrap  func(*realGitRunner) integrations.Runner
	}{
		// Blaming this file prints more than the daemon's runner accepts, so
		// only an unbounded runner shows that the line limit is not reached.
		{name: "one file over the line limit", files: 1, lines: baseDropLineLimit + 1,
			wrap: func(r *realGitRunner) integrations.Runner { return unboundedGitRunner{r} }},
		// Each blame fits the runner's bound; together the files pass the line limit.
		{name: "several files over the line limit together", files: 3, lines: 40000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newHistoryRepo(t, map[string]string{"tracked.txt": "legacy line\n"})
			for i := range tc.files {
				r.write(fmt.Sprintf("image%d.bin", i), "\x00"+strings.Repeat("\n", tc.lines))
			}
			r.commit("base adds images")
			r.git("switch", "feature")
			r.change("feature.txt", "feature work\n")
			r.mergeKeeping()
			root, base, head := r.checkout()
			got, blamed, err := recordedBaseDrop(t, root, base, head, tc.wrap)
			if err != nil || len(got) != 0 {
				t.Fatalf("kept binary files: dropped = %v, err = %v", got, err)
			}
			if len(blamed) != 0 {
				t.Fatalf("blamed %v, want no blame of a binary file", blamed)
			}
		})
	}
}

func TestBaseDropBinaryFiles(t *testing.T) {
	const odd = `:(top)art dir/img "é" 1.bin`
	// keptOldCopy changes path twice on the base, adds an unrelated binary in
	// a later commit, and merges the PR's old copy. The newest commit that
	// changed path is the one to name.
	keptOldCopy := func(path string) func(historyRepo) []string {
		return func(r historyRepo) []string {
			r.change(path, binaryBody(1))
			newest := r.change(path, binaryBody(2))
			r.change("later.bin", binaryBody(1))
			r.mergeDropping()
			// The head restores the unrelated file, so path is the only loss.
			r.git("checkout", "main", "--", "later.bin")
			r.commit("restore the later file")
			return []string{newest}
		}
	}
	// markedByAttribute loses a base line in a text file git was told to treat
	// as binary.
	markedByAttribute := func(r historyRepo) []string {
		added := r.change("data.dat", "one\ntwo\nbase line\n")
		r.mergeDropping()
		return []string{added}
	}
	// addedTwice changes asset.bin and adds a second file with the same bytes,
	// then merges the PR's old tree and restores only the second file.
	addedTwice := func(r historyRepo) string {
		r.write("asset.bin", binaryBody(1))
		r.write("copy.bin", binaryBody(1))
		added := r.commit("base changes the file and adds a copy")
		r.mergeDropping()
		r.git("checkout", "main", "--", "copy.bin")
		r.commit("restore the copy only")
		return added
	}
	const lines = "one\ntwo\nthree\nfour\nfive\n"
	for _, tc := range []struct {
		name  string
		files map[string]string
		// build writes the history and returns the commits a drop names.
		build func(historyRepo) []string
	}{
		{name: "merge keeps the PR's old copy: drop, naming the newest commit that changed it",
			build: keptOldCopy("asset.bin")},
		{name: "merge loses a binary the base added: drop", build: func(r historyRepo) []string {
			added := r.change("new.bin", binaryBody(1))
			r.mergeDropping()
			return []string{added}
		}},
		{name: "head restores it in a later commit: no drop", build: func(r historyRepo) []string {
			r.change("asset.bin", binaryBody(1))
			r.mergeDropping()
			r.git("checkout", "main", "--", "asset.bin")
			r.commit("restore the base's copy")
			return nil
		}},
		{name: "head carries it under a new name: no drop", build: func(r historyRepo) []string {
			r.change("asset.bin", binaryBody(1))
			r.mergeDropping()
			r.git("mv", "asset.bin", "moved.bin")
			r.change("moved.bin", binaryBody(1))
			return nil
		}},
		{name: "regular commit after the merge replaces it: no drop", build: func(r historyRepo) []string {
			r.change("asset.bin", binaryBody(1))
			r.mergeKeeping()
			r.change("asset.bin", binaryBody(3))
			return nil
		}},
		{name: "current base has since changed it: no drop", build: func(r historyRepo) []string {
			r.change("asset.bin", binaryBody(1))
			r.mergeDropping()
			r.git("switch", "main")
			r.change("asset.bin", binaryBody(2))
			return nil
		}},
		{name: "current base has since renamed it and still has it: drop", build: func(r historyRepo) []string {
			changed := r.change("asset.bin", binaryBody(1))
			r.mergeDropping()
			r.git("switch", "main")
			r.git("mv", "asset.bin", "final.bin")
			r.commit("base renames the file")
			return []string{changed}
		}},
		{name: "head carries an unrelated rewrite under a new name: no drop", build: func(r historyRepo) []string {
			r.change("asset.bin", unrelatedBody)
			r.mergeDropping()
			r.git("checkout", "main", "--", "asset.bin")
			r.git("mv", "asset.bin", "moved.bin")
			r.commit("restore the base's copy under a new name")
			return nil
		}},
		{name: "current base rewrote it wholly, then renamed it: drop", build: func(r historyRepo) []string {
			changed := r.change("asset.bin", unrelatedBody)
			r.mergeDropping()
			r.git("switch", "main")
			r.git("mv", "asset.bin", "final.bin")
			r.commit("base renames the file")
			return []string{changed}
		}},
		{name: "head has only an identical copy the base also had: drop", build: func(r historyRepo) []string {
			return []string{addedTwice(r)}
		}},
		{name: "current base has only an identical copy it already had: no drop", build: func(r historyRepo) []string {
			addedTwice(r)
			r.git("switch", "main")
			r.change("asset.bin", binaryBody(2))
			return nil
		}},
		{name: "merge combines both sides of a -diff text file: no drop",
			files: map[string]string{".gitattributes": "*.dat -diff\n", "data.dat": lines},
			build: func(r historyRepo) []string {
				r.change("data.dat", lines+"base line\n")
				r.git("switch", "feature")
				r.change("data.dat", "feature line\n"+lines)
				r.mergeKeeping()
				return nil
			}},
		{name: "base changes only the mode, the PR the content, merged cleanly: no drop", build: func(r historyRepo) []string {
			r.makeExecutable("asset.bin")
			r.git("switch", "feature")
			r.change("asset.bin", binaryBody(1))
			r.mergeKeeping()
			return nil
		}},
		{name: "base changes only the mode, the merge keeps the first parent's entry: drop", build: func(r historyRepo) []string {
			mode := r.makeExecutable("asset.bin")
			r.mergeDropping()
			return []string{mode}
		}},
		{name: "base renames and changes it, the merge keeps the PR's content under the new name: drop", build: func(r historyRepo) []string {
			r.git("mv", "asset.bin", "moved.bin")
			changed := r.change("moved.bin", binaryBody(2))
			r.git("switch", "feature")
			r.change("asset.bin", binaryBody(1))
			// The two content changes conflict; the resolution below is by hand.
			_ = exec.Command("git", "-C", r.dir, "merge", "--no-ff", "--no-commit", "main").Run()
			r.git("rm", "-q", "-f", "--ignore-unmatch", "asset.bin")
			r.change("moved.bin", binaryBody(1))
			return []string{changed}
		}},
		{name: "base deleted it: no drop", build: func(r historyRepo) []string {
			r.git("rm", "asset.bin")
			r.commit("base deletes the file")
			r.mergeDropping()
			return nil
		}},
		{name: "merge renames it and keeps its content: no drop", build: func(r historyRepo) []string {
			r.change("asset.bin", binaryBody(1))
			r.git("switch", "feature")
			r.git("mv", "asset.bin", "moved.bin")
			r.commit("feature renames the file")
			r.mergeKeeping()
			if got, want := r.git("rev-parse", "HEAD:moved.bin"), r.git("rev-parse", "main:asset.bin"); got != want {
				r.t.Fatalf("merge holds %s at the new name, want the base's %s", got, want)
			}
			// A later edit, so only the merge's own result can excuse it.
			r.change("moved.bin", binaryBody(3))
			return nil
		}},
		{name: "base changes it and changes it back: no drop", build: func(r historyRepo) []string {
			r.change("asset.bin", binaryBody(1))
			r.change("asset.bin", binaryBody(0))
			r.mergeDropping()
			return nil
		}},
		{name: "text file marked binary: whole-file rule",
			files: map[string]string{".gitattributes": "*.dat binary\n", "data.dat": "one\ntwo\n"},
			build: markedByAttribute},
		{name: "text file marked -diff: whole-file rule",
			files: map[string]string{".gitattributes": "*.dat -diff\n", "data.dat": "one\ntwo\n"},
			build: markedByAttribute},
		{name: "path with space, quote, non-ASCII and pathspec magic: same as a plain path",
			files: map[string]string{odd: binaryBody(0)},
			build: keptOldCopy(odd)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			files := tc.files
			if files == nil {
				files = map[string]string{"asset.bin": binaryBody(0)}
			}
			r := newHistoryRepo(t, files)
			want := tc.build(r)
			root, base, head := r.checkout()
			got, blamed, err := recordedBaseDrop(t, root, base, head, nil)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(got, want) {
				t.Fatalf("dropped commits = %v, want %v", got, want)
			}
			if len(blamed) != 0 {
				t.Fatalf("blamed %v, want no blame of a binary file", blamed)
			}
		})
	}
}

// One merge keeps the base's binary and loses its text line: the text rule
// still reports the line's commit.
func TestBaseDropReportsTextBesideKeptBinary(t *testing.T) {
	r := newHistoryRepo(t, map[string]string{"asset.bin": binaryBody(0), "tracked.txt": "legacy line\n"})
	r.change("asset.bin", binaryBody(1))
	text := r.change("tracked.txt", "legacy line\nbase addition\n")
	r.git("switch", "feature")
	r.git("merge", "--no-ff", "--no-commit", "main")
	r.git("checkout", "HEAD", "--", "tracked.txt")
	r.git("commit", "-m", "catch up, losing the text line")
	root, base, head := r.checkout()
	got, blamed, err := recordedBaseDrop(t, root, base, head, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got, []string{text}) {
		t.Fatalf("dropped commits = %v, want [%s]", got, text)
	}
	if !slices.Contains(blamed, "tracked.txt") || slices.Contains(blamed, "asset.bin") {
		t.Fatalf("blamed %v, want the text file only", blamed)
	}
}

// The checked-out tree does not decide which rule a path gets: the
// .gitattributes of the compared commits does.
func TestBaseDropReadsAttributesFromTheCommits(t *testing.T) {
	const fork = "one\ntwo\nthree\nfour\nfive\n"
	const baseLine = fork + "base line\n"
	// staleCheckout leaves root on the fork point, which has no .gitattributes.
	staleCheckout := func(r historyRepo, root string) {
		baseDropGit(t, root, "checkout", "--detach", r.git("merge-base", "main", "feature~1"))
	}
	t.Run("the checkout alone marks the file -diff: text rule", func(t *testing.T) {
		r := newHistoryRepo(t, map[string]string{"data.dat": fork})
		r.change("data.dat", baseLine)
		r.git("switch", "feature")
		r.change("data.dat", "feature line\n"+fork)
		r.mergeKeeping()
		root, base, head := r.checkout()
		if err := os.WriteFile(filepath.Join(root, ".gitattributes"), []byte("*.dat -diff\n"), 0600); err != nil {
			t.Fatal(err)
		}
		got, blamed, err := recordedBaseDrop(t, root, base, head, nil)
		if err != nil || len(got) != 0 {
			t.Fatalf("merge kept both sides: dropped = %v, err = %v", got, err)
		}
		if !slices.Contains(blamed, "data.dat") {
			t.Fatalf("blamed %v, want data.dat read as text", blamed)
		}
	})
	t.Run("the base marks the file binary, the checkout does not: whole-file rule", func(t *testing.T) {
		r := newHistoryRepo(t, map[string]string{"data.dat": fork})
		r.write(".gitattributes", "*.dat binary\n")
		added := r.change("data.dat", baseLine)
		r.mergeDropping()
		root, base, head := r.checkout()
		baseDropGit(t, root, "checkout", "--detach", r.git("rev-parse", "main~1"))
		got, blamed, err := recordedBaseDrop(t, root, base, head, nil)
		if err != nil || !slices.Equal(got, []string{added}) {
			t.Fatalf("dropped = %v, err = %v, want [%s]", got, err, added)
		}
		// .gitattributes is text and keeps the text rule.
		if slices.Contains(blamed, "data.dat") {
			t.Fatalf("blamed %v, want no blame of data.dat", blamed)
		}
	})
	t.Run("a commit's own diff reads that commit's attributes", func(t *testing.T) {
		r := newHistoryRepo(t, map[string]string{"data.dat": fork})
		r.write(".gitattributes", "*.dat binary\n")
		r.change("data.dat", baseLine)
		r.change("data.dat", fork)
		// The merged commit no longer has the attribute.
		r.git("rm", "-q", ".gitattributes")
		r.commit("drop the attribute")
		r.git("switch", "feature")
		r.change("feature.txt", "feature work\n")
		r.mergeKeeping()
		root, base, head := r.checkout()
		staleCheckout(r, root)
		got, blamed, err := recordedBaseDrop(t, root, base, head, nil)
		if err != nil || len(got) != 0 {
			t.Fatalf("dropped = %v, err = %v, want none", got, err)
		}
		if slices.Contains(blamed, "data.dat") {
			t.Fatalf("blamed %v, want data.dat skipped", blamed)
		}
	})
}

// A commit two catch-up merges both brought in counts once towards the commit
// limit. The base history is criss-crossed, so the newer merge brings in again
// the long branch an older one already did.
func TestBaseDropCountsASharedCommitOnce(t *testing.T) {
	const shared = 600
	src := filepath.Join(t.TempDir(), "source")
	if err := os.MkdirAll(src, 0700); err != nil {
		t.Fatal(err)
	}
	baseDropGit(t, src, "init", "-b", "main")
	var stream strings.Builder
	commit := func(ref string, at int, parents ...string) {
		fmt.Fprintf(&stream, "commit refs/heads/%s\ncommitter test <test@example.com> %d +0000\ndata 1\nc\n", ref, 1000000000+at)
		for i, parent := range parents {
			verb := "merge"
			if i == 0 {
				// A branch's own tip is already the first parent.
				if parent == ref {
					continue
				}
				verb = "from"
			}
			fmt.Fprintf(&stream, "%s refs/heads/%s\n", verb, parent)
		}
	}
	commit("root", 0)
	commit("long", 1, "root")
	for i := 2; i <= shared; i++ {
		commit("long", i)
	}
	// short is newer than long's tip, so it is the fork point git picks for the
	// last merge, which then brings long in again.
	commit("short", shared+100, "root")
	commit("main", shared+101, "long", "short")
	commit("feature", 1, "root")
	commit("feature", shared+102, "feature", "short")
	commit("feature", shared+103, "feature", "long")
	commit("feature", shared+104, "feature", "main")
	load := exec.Command("git", "-C", src, "fast-import", "--quiet")
	load.Stdin = strings.NewReader(stream.String())
	if out, err := load.CombinedOutput(); err != nil {
		t.Fatalf("fast-import: %v\n%s", err, out)
	}
	root, base, head := historyRepo{t: t, dir: src}.checkout()
	got, _, err := recordedBaseDrop(t, root, base, head, nil)
	if err != nil || len(got) != 0 {
		t.Fatalf("dropped = %v, err = %v", got, err)
	}
}

// The commit a drop names is the newest by ancestry, not by commit date.
func TestBaseDropBinaryNamesNewestByAncestry(t *testing.T) {
	r := newHistoryRepo(t, map[string]string{"asset.bin": binaryBody(0)})
	commitAt := func(date string, args ...string) string {
		t.Helper()
		r.git("add", "-A")
		cmd := exec.Command("git", append([]string{"-C", r.dir}, args...)...)
		cmd.Env = append(os.Environ(), "GIT_COMMITTER_DATE="+date)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
		return r.git("rev-parse", "HEAD")
	}
	r.write("asset.bin", binaryBody(1))
	older := commitAt("2027-01-01T03:00:00Z", "commit", "-m", "first change")
	r.git("switch", "-c", "side")
	commitAt("2027-01-01T04:00:00Z", "commit", "--allow-empty", "-m", "unrelated")
	r.git("switch", "main")
	r.write("asset.bin", binaryBody(2))
	// A skewed clock dates the child before its parent.
	newest := commitAt("2027-01-01T01:00:00Z", "commit", "-m", "second change")
	commitAt("2027-01-01T05:00:00Z", "merge", "--no-ff", "side", "-m", "merge side")
	r.mergeDropping()
	root, base, head := r.checkout()
	got, _, err := recordedBaseDrop(t, root, base, head, nil)
	if err != nil || !slices.Equal(got, []string{newest}) {
		t.Fatalf("dropped = %v, err = %v, want [%s] (its parent is %s)", got, err, newest, older)
	}
}

// gitReadFailure fails the reads fails picks.
func gitReadFailure(fails func(args []string) bool) func(*realGitRunner) integrations.Runner {
	return func(r *realGitRunner) integrations.Runner {
		return gitErrRunner{Runner: r, err: errors.New("unreadable object"), fails: fails}
	}
}

// treeEntryRead picks the read of asset.bin's tree entry at revision.
func treeEntryRead(revision string) func([]string) bool {
	return func(args []string) bool {
		return slices.Contains(args, "ls-tree") && slices.Contains(args, revision) && args[len(args)-1] == ":(literal)asset.bin"
	}
}

// A failed read behind the whole-file rule is an error, never a kept file.
func TestBaseDropBinaryReadFailureIsUnverified(t *testing.T) {
	r := newHistoryRepo(t, map[string]string{"asset.bin": binaryBody(0)})
	r.change("asset.bin", binaryBody(1))
	second := r.git("rev-parse", "main")
	first := r.git("rev-parse", "feature")
	r.mergeDropping()
	merge := r.git("rev-parse", "feature")
	r.change("feature.txt", "feature work\n")
	r.git("switch", "main")
	r.change("asset.bin", binaryBody(2))
	root, base, head := r.checkout()
	// copiesRead picks the read of the files revision adds to the second parent.
	copiesRead := func(revision string) func([]string) bool {
		return func(args []string) bool {
			return slices.Contains(args, "--raw") && args[len(args)-1] == revision
		}
	}
	for _, tc := range []struct {
		name  string
		fails func([]string) bool
	}{
		{"ancestry order", func(args []string) bool { return slices.Contains(args, "--topo-order") }},
		{"second parent entry", treeEntryRead(second)},
		{"merge entry", treeEntryRead(merge)},
		{"first parent renames", func(args []string) bool { return slices.Contains(args, "--find-renames=10%") }},
		{"first parent entry", treeEntryRead(first)},
		{"head entry", treeEntryRead(head)},
		{"head copies", copiesRead(head)},
		{"current base entry", treeEntryRead(base)},
		{"current base copies", copiesRead(base)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, _, err := recordedBaseDrop(t, root, base, head, gitReadFailure(tc.fails))
			if err == nil || len(got) != 0 {
				t.Fatalf("failed read: dropped = %v, err = %v, want an error", got, err)
			}
			if reason := baseDropUnverifiedReason(err); reason != "base_drop_unverified:error" {
				t.Fatalf("reason = %s, want base_drop_unverified:error", reason)
			}
		})
	}
	t.Run("gate", func(t *testing.T) {
		s, g, _, _, repo := setup(t)
		repo.Root = root
		s.Runner = gitReadFailure(treeEntryRead(second))(&realGitRunner{fakeRunner: *s.Runner.(*fakeRunner)})
		g.pull.Base = github.Ref{Ref: "main", SHA: base}
		g.pull.Head = github.Ref{Ref: "feature", SHA: head}
		g.pull.Head.Repo.FullName = repo.Name
		g.pull.ChangedFiles = 1
		p, err := s.Policy(context.Background(), repo, base)
		if err != nil {
			t.Fatal(err)
		}
		v, err := s.mergeGate(context.Background(), repo, g.pull, p, base)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Contains(v.Reasons, "base_drop_unverified:error") {
			t.Fatalf("reasons = %v, want base_drop_unverified:error", v.Reasons)
		}
	})
}
