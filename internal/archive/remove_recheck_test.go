package archive

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/mergewake/internal/reap"
)

// recheckPlan plans a finished job holding one text file and one oversized
// file. With resume it first archives the job with a failing delete, so the
// returned plan only finishes that archive.
func recheckPlan(t *testing.T, e env, resume bool) (*Archiver, *Plan, string) {
	t.Helper()
	dir := filepath.Join(e.jobs, "wk-recheck")
	write(t, filepath.Join(dir, "brief.md"), "# brief\n")
	write(t, filepath.Join(dir, "large.bin"), strings.Repeat("l", 150))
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
		{"added file", "late.md", "late\n", write},
		{"oversized file", "large.bin", strings.Repeat("m", 150), rewriteSameMetadata},
	}
	for _, mode := range []string{"fresh", "resume"} {
		for _, tc := range changes {
			t.Run(mode+"/"+tc.name, func(t *testing.T) {
				e := setup(t)
				a, p, dir := recheckPlan(t, e, mode == "resume")
				changed := filepath.Join(dir, tc.file)
				a.BeforeRemove = func(context.Context) error {
					tc.change(t, changed, tc.want)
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
			if err != nil || res == nil || !res.Deleted || asked != 1 {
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

func TestRemoveKeepsSourceWhenSecondComparisonCannotRead(t *testing.T) {
	hashing := func(file string) func(string, string) bool {
		return func(script, input string) bool {
			return script == hashScript && slices.Contains(strings.Split(input, "\x00"), "./"+file)
		}
	}
	for name, match := range map[string]func(string, string) bool{
		"oversized hashes": hashing("large.bin"),
		"text hashes":      hashing("brief.md"),
		"listing":          func(script, _ string) bool { return script == listScript },
	} {
		t.Run(name, func(t *testing.T) {
			e := setup(t)
			a, p, dir := recheckPlan(t, e, false)
			failed := errors.New("injected read failure")
			runner := &failSourceRead{Runner: e.run, match: match, err: failed}
			a.Runner = runner
			a.BeforeRemove = func(context.Context) error { runner.armed = true; return nil }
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
