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

func TestRemoveKeepsSourceWhenSecondComparisonCannotRead(t *testing.T) {
	hashing := func(file string) func(string, string) bool {
		return func(script, input string) bool {
			return script == hashScript && slices.Contains(strings.Split(input, "\x00"), "./"+file)
		}
	}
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
		{"metadata before the comparison", 1, reading(stateScript)},
		{"metadata before the delete", 2, reading(stateScript)},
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

// afterSourceRead runs hook once, right after the first run of script that
// follows arming.
type afterSourceRead struct {
	reap.Runner
	armed  bool
	script string
	hook   func()
}

func (r *afterSourceRead) Run(ctx context.Context, name string, args []string, input, dir string) ([]byte, error) {
	out, err := r.Runner.Run(ctx, name, args, input, dir)
	if err == nil && r.armed && name == "sh" && len(args) > 1 && args[1] == r.script {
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
			runner := &afterSourceRead{Runner: e.run, script: hashScript, hook: func() { open = true }}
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

// A write after a file was compared keeps size and mtime here, so only the
// metadata reading directly before the delete can see it.
func TestRemoveKeepsSourceWrittenAfterItsComparison(t *testing.T) {
	for _, when := range []string{"during the comparison", "during the second BeforeRemove"} {
		t.Run(when, func(t *testing.T) {
			e := setup(t)
			a, p, dir := recheckPlan(t, e, false)
			data := filepath.Join(dir, "data.bin")
			change := func() { rewriteSameMetadata(t, data, "DATA\n") }
			// The listing is the last read of the comparison.
			runner := &afterSourceRead{Runner: e.run, script: listScript, hook: change}
			a.Runner = runner
			asked := 0
			a.BeforeRemove = func(context.Context) error {
				asked++
				switch {
				case asked == 1 && when == "during the comparison":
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
			if got, err := os.ReadFile(data); err != nil || string(got) != "DATA\n" {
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
		if asked++; asked == 2 {
			write(t, tracked, "edited while the job was compared\n")
		}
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
