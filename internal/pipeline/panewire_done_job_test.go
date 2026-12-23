package pipeline

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

// between returns the text of s that follows the first open and precedes the
// next close after it; the test fails when either marker is missing.
func between(t *testing.T, s, open, end string) string {
	t.Helper()
	i := strings.Index(s, open)
	if i < 0 {
		t.Fatalf("no %q in:\n%s", open, s)
	}
	rest := s[i+len(open):]
	j := strings.Index(rest, end)
	if j < 0 {
		t.Fatalf("no %q after %q in:\n%s", end, open, s)
	}
	return rest[:j]
}

// runReviewerShell runs a reviewer's shell lines through sh -c with a stub
// panewire first on PATH. It returns the stub's argv, one entry per argument,
// and what the script printed. env replaces the inherited environment except
// PATH and HOME.
func runReviewerShell(t *testing.T, script string, env ...string) ([]string, string) {
	t.Helper()
	bin := t.TempDir()
	rec := filepath.Join(t.TempDir(), "argv")
	stub := "#!/bin/sh\nfor a in \"$@\"; do printf '%s\\n' \"$a\"; done > " + shellQuote(rec) + "\n"
	if err := os.WriteFile(filepath.Join(bin, "panewire"), []byte(stub), 0o700); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("sh", "-c", script)
	cmd.Env = append([]string{"PATH=" + bin + string(os.PathListSeparator) + os.Getenv("PATH"), "HOME=" + t.TempDir()}, env...)
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("sh -c failed: %v\n%s", err, script)
	}
	b, err := os.ReadFile(rec)
	if err != nil {
		t.Fatalf("stub panewire was not run: %v\n%s", err, script)
	}
	return strings.Split(strings.TrimRight(string(b), "\n"), "\n"), string(out)
}

// briefJobLine is the job-directory line of a generated brief, as the reviewer
// runs it first.
func briefJobLine(t *testing.T, brief string) string {
	return between(t, brief, "## Job directory\n\n    ", "\n")
}

// briefDoneLine is the done command of a generated brief.
func briefDoneLine(t *testing.T, brief string) string {
	return between(t, brief, "Then run `", "` in the\n")
}

// doneArgv is what the stub panewire must receive for job id, with the two
// files under dir.
func doneArgv(id, dir string) []string {
	return []string{"done", id, "--result", dir + "/findings.json", "--report", dir + "/report.md"}
}

// TestBriefDoneCommandRunsPaneJob runs the done command a generated brief
// tells the reviewer to run. A pane that carries ARBITER_JOB reports under its
// own job; a pane without it, or with it empty, reports under the label.
func TestBriefDoneCommandRunsPaneJob(t *testing.T) {
	jobDir := t.TempDir()
	for _, tt := range []struct {
		name string
		env  []string
		want string
	}{
		{"pane job", []string{"ARBITER_JOB=label-q1"}, "label-q1"},
		{"variable unset", nil, "label"},
		{"variable empty", []string{"ARBITER_JOB="}, "label"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			brief := briefExecutor("25m").brief(context.Background(), &passPlan{pass: 1, lens: "default"}, "label", jobDir, "openai")
			argv, out := runReviewerShell(t, briefJobLine(t, brief)+"\n"+briefDoneLine(t, brief), tt.env...)
			if out != jobDir+"\n" {
				t.Fatalf("job-directory line printed %q, want %q", out, jobDir)
			}
			if want := doneArgv(tt.want, jobDir); !reflect.DeepEqual(argv, want) {
				t.Fatalf("stub argv = %q, want %q", argv, want)
			}
		})
	}
}

// TestBriefJobDirFallsBackToInboxRoot checks that when the daemon's job
// directory is absent on the host, the brief's files are under the inbox root.
func TestBriefJobDirFallsBackToInboxRoot(t *testing.T) {
	root := t.TempDir()
	jobDir := filepath.Join(t.TempDir(), "absent")
	brief := briefExecutor("25m").brief(context.Background(), &passPlan{pass: 1, lens: "default"}, "label", jobDir, "openai")
	argv, out := runReviewerShell(t, briefJobLine(t, brief)+"\n"+briefDoneLine(t, brief), "ARBITER_INBOX_ROOT="+root, "ARBITER_JOB=label-q1")
	inbox := filepath.Join(root, "label")
	if out != inbox+"\n" {
		t.Fatalf("job-directory line printed %q, want %q", out, inbox)
	}
	if want := doneArgv("label-q1", inbox); !reflect.DeepEqual(argv, want) {
		t.Fatalf("stub argv = %q, want %q", argv, want)
	}
}

// TestNudgeNamesTheBriefsJobAndFiles runs the nudge's own job line and done
// command and checks that they resolve to the same job and files as the brief
// does, for a host with the daemon's directory and a host without it.
func TestNudgeNamesTheBriefsJobAndFiles(t *testing.T) {
	for _, present := range []bool{true, false} {
		for _, env := range [][]string{{"ARBITER_JOB=label-q1"}, nil} {
			root := t.TempDir()
			jobDir := filepath.Join(t.TempDir(), "jobs", "label")
			if present {
				if err := os.MkdirAll(jobDir, 0o700); err != nil {
					t.Fatal(err)
				}
			}
			inEnv := append([]string{"ARBITER_INBOX_ROOT=" + root}, env...)

			text := idleNudgeText("example/project", 7, 1, "label", jobDir)
			if strings.ContainsAny(text, "\r\n") {
				t.Fatalf("nudge is not one line: %q", text)
			}
			nudgeJob := between(t, text, "set the job directory with `", "`, then")
			nudgeDone := between(t, text, "Then run `", "` in the foreground")
			gotNudge, _ := runReviewerShell(t, nudgeJob+"\n"+nudgeDone, inEnv...)

			brief := briefExecutor("25m").brief(context.Background(), &passPlan{pass: 1, lens: "default"}, "label", jobDir, "openai")
			gotBrief, _ := runReviewerShell(t, briefJobLine(t, brief)+"\n"+briefDoneLine(t, brief), inEnv...)
			if !reflect.DeepEqual(gotNudge, gotBrief) {
				t.Fatalf("present=%v env=%v: nudge ran %q, brief ran %q", present, env, gotNudge, gotBrief)
			}

			dir, id := filepath.Join(root, "label"), "label"
			if present {
				dir = jobDir
			}
			if len(env) > 0 {
				id = "label-q1"
			}
			if want := doneArgv(id, dir); !reflect.DeepEqual(gotNudge, want) {
				t.Fatalf("present=%v env=%v: stub argv = %q, want %q", present, env, gotNudge, want)
			}
		}
	}
}
