package archive

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/mgh3326/mergewake/internal/reap"
)

// recheckPlan plans a finished job holding a text file, another copied file and
// an oversized file. With resume it first archives the job with a failing delete, so the
// returned plan only finishes that archive.
func recheckPlan(t *testing.T, e env, resume bool) (*Archiver, *Plan, string) {
	t.Helper()
	dir := filepath.Join(e.jobs, "wk-recheck")
	write(t, filepath.Join(dir, "brief.md"), "# brief\n")
	write(t, filepath.Join(dir, "large.bin"), strings.Repeat("l", 150))
	write(t, filepath.Join(dir, "data.bin"), "data\n")
	write(t, filepath.Join(dir, "events", "00001-job.task_link.json"), `{"payload":{"task_id":2402}}`)
	finishJob(t, dir)
	a := archiver(e, "")
	a.DriveMaxFileBytes = 100
	h := reap.Host{Name: "h1", Jobs: e.jobs}
	p, err := a.Plan(context.Background(), h, "wk-recheck")
	if err != nil {
		t.Fatal(err)
	}
	if resume {
		e.run.failRm = true
		if _, err := a.Apply(context.Background(), p, time.Now()); err == nil {
			t.Fatal("expected the injected delete failure")
		}
		e.run.failRm = false
		e.run.rms = nil
		if p, err = a.Plan(context.Background(), h, "wk-recheck"); err != nil || !p.Resume {
			t.Fatalf("resume plan=%+v err=%v", p, err)
		}
	}
	return a, p, dir
}

// rewriteSameMetadata changes a file's content and keeps its size and mtime, so
// only a hash comparison can see the change.
func rewriteSameMetadata(t *testing.T, path, body string) {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if int64(len(body)) != info.Size() {
		t.Fatalf("replacement for %s has another size", path)
	}
	write(t, path, body)
	if err := os.Chtimes(path, info.ModTime(), info.ModTime()); err != nil {
		t.Fatal(err)
	}
}

func TestRemoveComparesSourceAgainAfterBeforeRemove(t *testing.T) {
	changes := []struct {
		name, file, want string
		change           func(t *testing.T, path, body string)
	}{
		{"text file", "brief.md", "# BRIEF\n", rewriteSameMetadata},
		{"copied file", "data.bin", "DATA\n", rewriteSameMetadata},
		{"added file", "late.md", "late\n", write},
		{"oversized file", "large.bin", strings.Repeat("m", 150), rewriteSameMetadata},
	}
	for _, mode := range []string{"fresh", "resume"} {
		for _, tc := range changes {
			t.Run(mode+"/"+tc.name, func(t *testing.T) {
				e := setup(t)
				a, p, dir := recheckPlan(t, e, mode == "resume")
				changed := filepath.Join(dir, tc.file)
				// Once, during the first call: a second write would also trip
				// the metadata reading and hide a content that is not compared.
				asked := 0
				a.BeforeRemove = func(context.Context) error {
					if asked++; asked == 1 {
						tc.change(t, changed, tc.want)
					}
					return nil
				}
				res, err := a.Apply(context.Background(), p, time.Now())
				var s *Skip
				if !errors.As(err, &s) || s.Reason != "job-changed" || res == nil || res.Deleted || res.Manifest == "" {
					t.Fatalf("res=%+v err=%v", res, err)
				}
				if got, err := os.ReadFile(changed); err != nil || string(got) != tc.want {
					t.Fatalf("changed file lost: %q %v", got, err)
				}
				if len(e.run.rms) != 0 {
					t.Fatalf("delete ran: %q", e.run.rms)
				}
			})
		}
		t.Run(mode+"/unchanged", func(t *testing.T) {
			e := setup(t)
			a, p, dir := recheckPlan(t, e, mode == "resume")
			asked := 0
			a.BeforeRemove = func(context.Context) error { asked++; return nil }
			res, err := a.Apply(context.Background(), p, time.Now())
			if err != nil || res == nil || !res.Deleted || asked != 2 {
				t.Fatalf("res=%+v err=%v asked=%d", res, err, asked)
			}
			if _, err := os.Stat(dir); !os.IsNotExist(err) {
				t.Fatalf("job dir remains: %v", err)
			}
		})
	}
}

// failSourceRead fails the source read that match selects once armed.
type failSourceRead struct {
	reap.Runner
	armed bool
	match func(script, input string) bool
	err   error
}

func (r *failSourceRead) Run(ctx context.Context, name string, args []string, input, dir string) ([]byte, error) {
	if r.armed && name == "sh" && len(args) > 1 && r.match(args[1], input) {
		return nil, r.err
	}
	return r.Runner.Run(ctx, name, args, input, dir)
}

// hashing selects the hash read that lists file.
func hashing(file string) func(string, string) bool {
	return func(script, input string) bool {
		return script == hashScript && slices.Contains(strings.Split(input, "\x00"), "./"+file)
	}
}

func TestRemoveKeepsSourceWhenSecondComparisonCannotRead(t *testing.T) {
	reading := func(want string) func(string, string) bool {
		return func(script, _ string) bool { return script == want }
	}
	for _, tc := range []struct {
		name string
		// The read fails from this BeforeRemove call on.
		after int
		match func(string, string) bool
	}{
		{"oversized hashes", 1, hashing("large.bin")},
		{"copied file hashes", 1, hashing("brief.md")},
		{"listing", 1, reading(listScript)},
		{"last listing", 2, reading(listScript)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := setup(t)
			a, p, dir := recheckPlan(t, e, false)
			failed := errors.New("injected read failure")
			runner := &failSourceRead{Runner: e.run, match: tc.match, err: failed}
			a.Runner = runner
			asked := 0
			a.BeforeRemove = func(context.Context) error {
				asked++
				runner.armed = asked >= tc.after
				return nil
			}
			res, err := a.Apply(context.Background(), p, time.Now())
			if !errors.Is(err, failed) || res == nil || res.Deleted {
				t.Fatalf("res=%+v err=%v", res, err)
			}
			if _, err := os.Stat(dir); err != nil {
				t.Fatalf("job dir lost: %v", err)
			}
		})
	}
}

// afterSourceRead runs hook once, right after the first read that match selects
// once armed.
type afterSourceRead struct {
	reap.Runner
	armed bool
	match func(script, input string) bool
	hook  func()
}

func (r *afterSourceRead) Run(ctx context.Context, name string, args []string, input, dir string) ([]byte, error) {
	out, err := r.Runner.Run(ctx, name, args, input, dir)
	if err == nil && r.armed && name == "sh" && len(args) > 1 && r.match(args[1], input) {
		r.armed = false
		r.hook()
	}
	return out, err
}

// A pane that opens while the content is compared writes nothing, so only a
// second liveness answer can keep the job.
func TestRemoveAsksBeforeRemoveAgainAfterComparing(t *testing.T) {
	for _, mode := range []string{"fresh", "resume"} {
		t.Run(mode, func(t *testing.T) {
			e := setup(t)
			a, p, dir := recheckPlan(t, e, mode == "resume")
			open := false
			runner := &afterSourceRead{Runner: e.run, match: hashing("data.bin"), hook: func() { open = true }}
			a.Runner = runner
			a.BeforeRemove = func(context.Context) error {
				if open {
					return &Skip{"pane-live"}
				}
				runner.armed = true
				return nil
			}
			res, err := a.Apply(context.Background(), p, time.Now())
			var s *Skip
			if !errors.As(err, &s) || s.Reason != "pane-live" || res == nil || res.Deleted || res.Manifest == "" {
				t.Fatalf("res=%+v err=%v", res, err)
			}
			if _, err := os.Stat(dir); err != nil {
				t.Fatalf("job dir lost: %v", err)
			}
		})
	}
}

// A write after a file was hashed is seen by the last listing when it changes
// the size or mtime.
func TestRemoveKeepsSourceWrittenAfterItsComparison(t *testing.T) {
	for _, when := range []string{"after the hashes", "during the second BeforeRemove"} {
		t.Run(when, func(t *testing.T) {
			e := setup(t)
			a, p, dir := recheckPlan(t, e, false)
			data := filepath.Join(dir, "data.bin")
			change := func() { write(t, data, "data\nmore\n") }
			// The hashes of the copied files are the last read of the comparison.
			runner := &afterSourceRead{Runner: e.run, match: hashing("data.bin"), hook: change}
			a.Runner = runner
			asked := 0
			a.BeforeRemove = func(context.Context) error {
				asked++
				switch {
				case asked == 1 && when == "after the hashes":
					runner.armed = true
				case asked == 2 && when == "during the second BeforeRemove":
					change()
				}
				return nil
			}
			res, err := a.Apply(context.Background(), p, time.Now())
			var s *Skip
			if !errors.As(err, &s) || s.Reason != "job-changed" || res == nil || res.Deleted {
				t.Fatalf("res=%+v err=%v", res, err)
			}
			if got, err := os.ReadFile(data); err != nil || string(got) != "data\nmore\n" {
				t.Fatalf("changed file lost: %q %v", got, err)
			}
		})
	}
}

// A checkout is outside the comparison, so a write in one does not keep the job.
// Its name holds find pattern characters.
func TestRemoveIgnoresCheckoutWritesBeforeDelete(t *testing.T) {
	e := setup(t)
	dir := filepath.Join(e.jobs, "wk-recheck-checkout")
	tracked := filepath.Join(dir, "wt [1]*?", "tracked.txt")
	write(t, filepath.Join(dir, "wt [1]*?", ".git", "HEAD"), "ref: refs/heads/main\n")
	write(t, tracked, "tracked\n")
	write(t, filepath.Join(dir, "brief.md"), "# brief\n")
	write(t, filepath.Join(dir, "events", "00001-job.task_link.json"), `{"payload":{"task_id":2402}}`)
	finishJob(t, dir)
	a := archiver(e, "")
	p, err := a.Plan(context.Background(), reap.Host{Name: "h1", Jobs: e.jobs}, "wk-recheck-checkout")
	if err != nil || len(p.checkouts) != 1 {
		t.Fatalf("plan=%+v err=%v", p, err)
	}
	asked := 0
	a.BeforeRemove = func(context.Context) error {
		asked++
		write(t, tracked, fmt.Sprintf("edited during call %d\n", asked))
		write(t, filepath.Join(filepath.Dir(tracked), fmt.Sprintf("built-%d.txt", asked)), "new in the checkout\n")
		return nil
	}
	res, err := a.Apply(context.Background(), p, time.Now())
	if err != nil || res == nil || !res.Deleted || asked != 2 {
		t.Fatalf("res=%+v err=%v asked=%d", res, err, asked)
	}
}

// addAfterListing writes a file right after the first listing it runs.
type addAfterListing struct {
	reap.Runner
	path  string
	added bool
}

func (r *addAfterListing) Run(ctx context.Context, name string, args []string, input, dir string) ([]byte, error) {
	out, err := r.Runner.Run(ctx, name, args, input, dir)
	if err == nil && !r.added && name == "sh" && len(args) > 1 && args[1] == listScript {
		r.added = true
		err = os.WriteFile(r.path, []byte("late\n"), 0o644)
	}
	return out, err
}

func TestRemoveComparesSourceAgainWithoutBeforeRemove(t *testing.T) {
	e := setup(t)
	a, p, dir := recheckPlan(t, e, false)
	late := filepath.Join(dir, "late.md")
	a.Runner = &addAfterListing{Runner: e.run, path: late}
	res, err := a.Apply(context.Background(), p, time.Now())
	var s *Skip
	if !errors.As(err, &s) || s.Reason != "job-changed" || res == nil || res.Deleted {
		t.Fatalf("res=%+v err=%v", res, err)
	}
	if _, err := os.Stat(late); err != nil {
		t.Fatalf("late file lost: %v", err)
	}
}

// Only what lies inside a checkout is left out of the comparison: the checkout
// itself must still be the same directory at the delete.
func TestRemoveKeepsSourceWithReplacedCheckout(t *testing.T) {
	asFile := func(t *testing.T, checkout string) string {
		write(t, checkout, "output\n")
		return checkout
	}
	asDir := func(t *testing.T, checkout string) string {
		write(t, filepath.Join(checkout, "output.txt"), "output\n")
		return filepath.Join(checkout, "output.txt")
	}
	for _, tc := range []struct {
		name    string
		during  int // the BeforeRemove call that replaces the checkout
		replace func(*testing.T, string) string
	}{
		{"file during the first BeforeRemove", 1, asFile},
		{"directory during the first BeforeRemove", 1, asDir},
		{"file during the second BeforeRemove", 2, asFile},
		{"directory during the second BeforeRemove", 2, asDir},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := setup(t)
			dir := filepath.Join(e.jobs, "wk-recheck-replaced")
			checkout := filepath.Join(dir, "wt")
			write(t, filepath.Join(checkout, ".git", "HEAD"), "ref: refs/heads/main\n")
			write(t, filepath.Join(dir, "brief.md"), "# brief\n")
			write(t, filepath.Join(dir, "events", "00001-job.task_link.json"), `{"payload":{"task_id":2402}}`)
			finishJob(t, dir)
			a := archiver(e, "")
			p, err := a.Plan(context.Background(), reap.Host{Name: "h1", Jobs: e.jobs}, "wk-recheck-replaced")
			if err != nil || len(p.checkouts) != 1 {
				t.Fatalf("plan=%+v err=%v", p, err)
			}
			asked, output := 0, ""
			a.BeforeRemove = func(context.Context) error {
				if asked++; asked == tc.during {
					// Moved away, not removed: the old inode stays taken.
					if err := os.Rename(checkout, filepath.Join(e.jobs, "moved-checkout")); err != nil {
						t.Fatal(err)
					}
					output = tc.replace(t, checkout)
				}
				return nil
			}
			res, err := a.Apply(context.Background(), p, time.Now())
			var s *Skip
			if !errors.As(err, &s) || s.Reason != "job-changed" || res == nil || res.Deleted {
				t.Fatalf("res=%+v err=%v", res, err)
			}
			if got, err := os.ReadFile(output); err != nil || string(got) != "output\n" {
				t.Fatalf("new output lost: %q %v", got, err)
			}
		})
	}
}

// refusePipeHash fails a hash read that would open a named pipe, which in a
// real run blocks until someone writes to it.
type refusePipeHash struct {
	reap.Runner
	pipe string
}

func (r refusePipeHash) Run(ctx context.Context, name string, args []string, input, dir string) ([]byte, error) {
	if name == "sh" && len(args) > 1 && hashing(filepath.Base(r.pipe))(args[1], input) {
		if info, err := os.Lstat(r.pipe); err == nil && info.Mode()&os.ModeNamedPipe != 0 {
			return nil, errors.New("hash read would block on a named pipe")
		}
	}
	return r.Runner.Run(ctx, name, args, input, dir)
}

func TestRemoveDoesNotOpenFileReplacedByPipe(t *testing.T) {
	e := setup(t)
	a, p, dir := recheckPlan(t, e, false)
	pipe := filepath.Join(dir, "data.bin")
	a.Runner = refusePipeHash{Runner: e.run, pipe: pipe}
	a.BeforeRemove = func(context.Context) error {
		if err := os.Remove(pipe); err != nil {
			t.Fatal(err)
		}
		if err := syscall.Mkfifo(pipe, 0o644); err != nil {
			t.Fatal(err)
		}
		return nil
	}
	res, err := a.Apply(context.Background(), p, time.Now())
	var s *Skip
	if !errors.As(err, &s) || s.Reason != "job-changed" || res == nil || res.Deleted {
		t.Fatalf("res=%+v err=%v", res, err)
	}
}

// A stat that fails on a checkout that is there fails the probe, also through
// xargs: a partial reading must not look like an identity.
func TestCheckoutRootsScriptFailsOnPartialReading(t *testing.T) {
	realStat, err := exec.LookPath("stat")
	if err != nil {
		t.Skip("stat not available")
	}
	bin := t.TempDir()
	if err := os.WriteFile(filepath.Join(bin, "stat"), []byte(statShim), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("ARCHIVE_TEST_REAL_STAT", realStat)
	t.Setenv("ARCHIVE_TEST_VANISH", "")
	dir := t.TempDir()
	write(t, filepath.Join(dir, "wt", ".git", "HEAD"), "ref: refs/heads/main\n")
	probe := func() ([]byte, error) {
		cmd := exec.Command("sh", "-c", checkoutRootsScript, "sh", dir)
		cmd.Stdin = strings.NewReader(listInput([]string{"wt"}))
		return cmd.Output()
	}
	t.Setenv("ARCHIVE_TEST_FAIL", "")
	if out, err := probe(); err != nil || strings.Count(string(out), "\n") != 2 {
		t.Fatalf("probe = %q, %v", out, err)
	}
	t.Setenv("ARCHIVE_TEST_FAIL", "./wt/.git")
	if out, err := probe(); err == nil {
		t.Fatalf("partial reading gave an identity: %q", out)
	}
}

// checkoutJob plans a finished job holding one checkout at wt.
func checkoutJob(t *testing.T, e env) (*Archiver, *Plan, string) {
	t.Helper()
	dir := filepath.Join(e.jobs, "wk-recheck-marker")
	wt := filepath.Join(dir, "wt")
	write(t, filepath.Join(wt, ".git", "HEAD"), "ref: refs/heads/main\n")
	write(t, filepath.Join(dir, "brief.md"), "# brief\n")
	write(t, filepath.Join(dir, "events", "00001-job.task_link.json"), `{"payload":{"task_id":2402}}`)
	finishJob(t, dir)
	a := archiver(e, "")
	p, err := a.Plan(context.Background(), reap.Host{Name: "h1", Jobs: e.jobs}, "wk-recheck-marker")
	if err != nil || len(p.checkouts) != 1 {
		t.Fatalf("plan=%+v err=%v", p, err)
	}
	return a, p, wt
}

// The directory stays the same, so only its .git says that it is no longer the
// checkout that was left out of the archive.
func TestRemoveKeepsSourceWhenCheckoutMarkerChanges(t *testing.T) {
	for name, change := range map[string]func(t *testing.T, marker string){
		"gone": func(t *testing.T, marker string) {
			if err := os.RemoveAll(marker); err != nil {
				t.Fatal(err)
			}
		},
		"replaced": func(t *testing.T, marker string) {
			// Moved away, not removed: the old inode stays taken.
			if err := os.Rename(marker, filepath.Join(t.TempDir(), "old-git")); err != nil {
				t.Fatal(err)
			}
			write(t, filepath.Join(marker, "HEAD"), "ref: refs/heads/main\n")
		},
		"a file in its place": func(t *testing.T, marker string) {
			if err := os.RemoveAll(marker); err != nil {
				t.Fatal(err)
			}
			write(t, marker, "gitdir: elsewhere\n")
		},
	} {
		for _, during := range []int{1, 2} {
			t.Run(fmt.Sprintf("%s during call %d", name, during), func(t *testing.T) {
				e := setup(t)
				a, p, wt := checkoutJob(t, e)
				output := filepath.Join(wt, "output.txt")
				asked := 0
				a.BeforeRemove = func(context.Context) error {
					if asked++; asked == during {
						change(t, filepath.Join(wt, ".git"))
						write(t, output, "output\n")
					}
					return nil
				}
				res, err := a.Apply(context.Background(), p, time.Now())
				var s *Skip
				if !errors.As(err, &s) || s.Reason != "job-changed" || res == nil || res.Deleted {
					t.Fatalf("res=%+v err=%v", res, err)
				}
				if got, err := os.ReadFile(output); err != nil || string(got) != "output\n" {
					t.Fatalf("new output lost: %q %v", got, err)
				}
			})
		}
	}
}

// A checkout probe that cannot read, in the comparison or in the last check,
// keeps the job.
func TestRemoveKeepsSourceWhenCheckoutProbeCannotRead(t *testing.T) {
	for name, after := range map[string]int{"in the comparison": 1, "in the last check": 2} {
		t.Run(name, func(t *testing.T) {
			e := setup(t)
			a, p, wt := checkoutJob(t, e)
			failed := errors.New("injected read failure")
			runner := &failSourceRead{Runner: e.run, match: func(script, _ string) bool { return script == checkoutRootsScript }, err: failed}
			a.Runner = runner
			asked := 0
			a.BeforeRemove = func(context.Context) error {
				asked++
				runner.armed = asked >= after
				return nil
			}
			res, err := a.Apply(context.Background(), p, time.Now())
			if !errors.Is(err, failed) || res == nil || res.Deleted {
				t.Fatalf("res=%+v err=%v", res, err)
			}
			if _, err := os.Stat(wt); err != nil {
				t.Fatalf("job dir lost: %v", err)
			}
		})
	}
}

// The checkout paths of one job can be longer together than one argument of a
// command may be (128 KiB on Linux), which is what a remote command line is.
func TestCheckoutPathsLongerThanOneArgument(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("the one-argument limit is Linux's; macOS cannot create paths this long")
	}
	e := setup(t)
	dir := filepath.Join(e.jobs, "wk-long-checkouts")
	deep := dir
	for range 14 {
		deep = filepath.Join(deep, strings.Repeat("d", 250))
	}
	total := 0
	for i := range 40 {
		wt := filepath.Join(deep, fmt.Sprintf("wt%02d", i))
		write(t, filepath.Join(wt, ".git", "HEAD"), "ref: refs/heads/main\n")
		total += len(wt) - len(dir)
	}
	if total <= 128<<10 {
		t.Fatalf("checkout paths are only %d bytes", total)
	}
	write(t, filepath.Join(dir, "brief.md"), "# brief\n")
	write(t, filepath.Join(dir, "events", "00001-job.task_link.json"), `{"payload":{"task_id":2402}}`)
	finishJob(t, dir)
	a := archiver(e, "")
	p, err := a.Plan(context.Background(), reap.Host{Name: "h1", SSH: "far", Jobs: e.jobs}, "wk-long-checkouts")
	if err != nil || len(p.checkouts) != 40 {
		t.Fatalf("plan err=%v", err)
	}
	res, err := a.Apply(context.Background(), p, time.Now())
	if err != nil || res == nil || !res.Deleted {
		t.Fatalf("apply err=%v", err)
	}
}
