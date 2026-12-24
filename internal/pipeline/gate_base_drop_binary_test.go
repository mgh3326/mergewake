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

// blobReadFailure fails the nth read of path's tree entry.
func blobReadFailure(path string, nth int) func(*realGitRunner) integrations.Runner {
	reads := 0
	return func(r *realGitRunner) integrations.Runner {
		return gitErrRunner{Runner: r, err: errors.New("unreadable object"), fails: func(args []string) bool {
			if !slices.Contains(args, "ls-tree") || args[len(args)-1] != ":(literal)"+path {
				return false
			}
			reads++
			return reads == nth
		}}
	}
}

// A failed read of a binary file's blob is an error, never a kept file: at the
// second parent, the merge, the head and the current base.
func TestBaseDropBinaryReadFailureIsUnverified(t *testing.T) {
	r := newHistoryRepo(t, map[string]string{"asset.bin": binaryBody(0)})
	r.change("asset.bin", binaryBody(1))
	r.mergeDropping()
	root, base, head := r.checkout()
	for nth, side := range []string{"second parent", "merge", "head", "current base"} {
		t.Run(side, func(t *testing.T) {
			got, _, err := recordedBaseDrop(t, root, base, head, blobReadFailure("asset.bin", nth+1))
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
		s.Runner = blobReadFailure("asset.bin", 1)(&realGitRunner{fakeRunner: *s.Runner.(*fakeRunner)})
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
