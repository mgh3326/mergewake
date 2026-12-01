package deployhealth

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestHealthHook(t *testing.T) {
	tests := []struct {
		name    string
		pid     string
		age     string
		exe     string
		argv    string
		journal string
		want    int
	}{
		{name: "wrapper pending at 5 seconds", pid: "123", age: "5", exe: "/opt/mergewake-wrapper", argv: "wrapper", want: 0},
		{name: "wrapper after 15 seconds", pid: "123", age: "20", exe: "/home/test/.local/bin/mergewake", argv: "wrapper", want: 1},
		{name: "executable path mismatch", pid: "123", age: "20", exe: "/opt/other-mergewake", argv: "mergewake daemon", want: 1},
		{name: "deleted executable", pid: "123", age: "20", exe: "/home/test/.local/bin/mergewake (deleted)", argv: "mergewake daemon", want: 1},
		{name: "allowed error", pid: "123", age: "20", exe: "/home/test/.local/bin/mergewake", argv: "mergewake daemon", journal: `{"level":"ERROR","msg":"repository reap failed"}` + "\n", want: 0},
		{name: "other error", pid: "123", age: "20", exe: "/home/test/.local/bin/mergewake", argv: "mergewake daemon", journal: `{"level":"ERROR","msg":"database unavailable"}` + "\n", want: 1},
		{name: "no sync at 130 seconds", pid: "123", age: "130", exe: "/home/test/.local/bin/mergewake", argv: "mergewake daemon", want: 1},
		{name: "sync without errors", pid: "123", age: "130", exe: "/home/test/.local/bin/mergewake", argv: "mergewake daemon", journal: `{"msg":"hk change sync run","errors":0}` + "\n", want: 0},
		{name: "sync with errors", pid: "123", age: "130", exe: "/home/test/.local/bin/mergewake", argv: "mergewake daemon", journal: `{"msg":"hk change sync run","errors":2}` + "\n", want: 1},
		{name: "missing pid", pid: "123", age: "130", want: 1},
		{name: "bad usage", pid: "not-a-pid", want: 2},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tmp := t.TempDir()
			procRoot := filepath.Join(tmp, "proc")
			pidDir := filepath.Join(procRoot, "123")
			if tt.name != "missing pid" && tt.name != "bad usage" {
				if err := os.MkdirAll(pidDir, 0o755); err != nil {
					t.Fatal(err)
				}
				if tt.exe != "" {
					if err := os.Symlink(tt.exe, filepath.Join(pidDir, "exe")); err != nil {
						t.Fatal(err)
					}
				}
				if err := os.WriteFile(filepath.Join(pidDir, "cmdline"), []byte(strings.ReplaceAll(tt.argv, " ", "\x00")), 0o600); err != nil {
					t.Fatal(err)
				}
			}

			binDir := filepath.Join(tmp, "bin")
			if err := os.Mkdir(binDir, 0o755); err != nil {
				t.Fatal(err)
			}
			ps := "#!/bin/sh\nprintf '%s\\n' \"$MERGEWAKE_HEALTH_TEST_AGE\"\n"
			if err := os.WriteFile(filepath.Join(binDir, "ps"), []byte(ps), 0o755); err != nil {
				t.Fatal(err)
			}
			journalPath := filepath.Join(tmp, "journal")
			if err := os.WriteFile(journalPath, []byte(tt.journal), 0o600); err != nil {
				t.Fatal(err)
			}
			journal := filepath.Join(binDir, "journal")
			journalScript := "#!/bin/sh\ncat \"$MERGEWAKE_HEALTH_TEST_JOURNAL\"\n"
			if err := os.WriteFile(journal, []byte(journalScript), 0o755); err != nil {
				t.Fatal(err)
			}

			cmd := exec.Command("sh", "../../scripts/mergewake-health.sh", tt.pid)
			cmd.Env = append(os.Environ(),
				"PATH="+binDir+":"+os.Getenv("PATH"),
				"HOME=/home/test",
				"MERGEWAKE_HEALTH_PROC_ROOT="+procRoot,
				"MERGEWAKE_HEALTH_JOURNAL_COMMAND="+journal,
				"MERGEWAKE_HEALTH_TEST_AGE="+tt.age,
				"MERGEWAKE_HEALTH_TEST_JOURNAL="+journalPath,
			)
			output, err := cmd.CombinedOutput()
			got := 0
			if err != nil {
				if exit, ok := err.(*exec.ExitError); ok {
					got = exit.ExitCode()
				} else {
					t.Fatalf("run hook: %v", err)
				}
			}
			if got != tt.want {
				t.Fatalf("exit = %d, want %d; output: %s", got, tt.want, output)
			}
		})
	}
}
