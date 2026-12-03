package deployhealth

import (
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// cacheUnavailableRow is the plain-text line the daemon prints when its object cache store is down.
const cacheUnavailableRow = "mergewake: GitHub object cache unavailable; reading from GitHub: connection refused\n"

const degradedLine = "degraded: GitHub object cache unavailable (reads go to GitHub)"

func TestHealthHook(t *testing.T) {
	tests := []struct {
		name         string
		pid          string
		age          string
		exe          string
		argv         string
		journal      string
		staleJournal string
		journalExit  int
		syncDeadline string
		want         int
		checkOutput  bool
		wantOutput   string
	}{
		{name: "wrapper pending at 5 seconds", pid: "123", age: "5", exe: "/opt/mergewake-wrapper", argv: "wrapper", want: 0},
		{name: "wrapper after 15 seconds", pid: "123", age: "20", exe: "/home/test/.local/bin/mergewake", argv: "wrapper", want: 1},
		{name: "executable path mismatch", pid: "123", age: "20", exe: "/opt/other-mergewake", argv: "mergewake daemon", want: 1},
		{name: "deleted executable", pid: "123", age: "20", exe: "/home/test/.local/bin/mergewake (deleted)", argv: "mergewake daemon", want: 1},
		{name: "allowed error", pid: "123", age: "20", exe: "/home/test/.local/bin/mergewake", argv: "mergewake daemon", journal: `{"level":"ERROR","msg":"repository reap failed"}` + "\n", want: 0},
		{name: "allowed legacy sweep error with sync at 175 seconds", pid: "123", age: "175", exe: "/home/test/.local/bin/mergewake", argv: "mergewake daemon", journal: `{"level":"ERROR","msg":"legacy sweep"}` + "\n" + `{"msg":"hk change sync run","errors":0}` + "\n", want: 0},
		{name: "other error", pid: "123", age: "20", exe: "/home/test/.local/bin/mergewake", argv: "mergewake daemon", journal: `{"level":"ERROR","msg":"database unavailable"}` + "\n", want: 1},
		{name: "journal command failure", pid: "123", age: "20", exe: "/home/test/.local/bin/mergewake", argv: "mergewake daemon", journal: `{"msg":"hk change sync run","errors":0}` + "\n", journalExit: 1, want: 1},
		{name: "daemon in later argument is not command", pid: "123", age: "20", exe: "/home/test/.local/bin/mergewake", argv: "mergewake watch --config daemon", want: 1},
		{name: "stale journal rows ignored", pid: "123", age: "20", exe: "/home/test/.local/bin/mergewake", argv: "mergewake daemon", staleJournal: `{"level":"ERROR","msg":"database unavailable"}` + "\n", want: 0},
		{name: "no sync at 165 seconds", pid: "123", age: "165", exe: "/home/test/.local/bin/mergewake", argv: "mergewake daemon", want: 0},
		{name: "no sync at 175 seconds", pid: "123", age: "175", exe: "/home/test/.local/bin/mergewake", argv: "mergewake daemon", want: 1},
		{name: "sync without errors at 175 seconds", pid: "123", age: "175", exe: "/home/test/.local/bin/mergewake", argv: "mergewake daemon", journal: `{"msg":"hk change sync run","errors":0}` + "\n", want: 0},
		{name: "sync with errors at 175 seconds", pid: "123", age: "175", exe: "/home/test/.local/bin/mergewake", argv: "mergewake daemon", journal: `{"msg":"hk change sync run","errors":2}` + "\n", want: 1},
		{name: "sync deadline override", pid: "123", age: "65", exe: "/home/test/.local/bin/mergewake", argv: "mergewake daemon", syncDeadline: "60", want: 1},
		{name: "cache unavailable is degraded", pid: "123", age: "175", exe: "/home/test/.local/bin/mergewake", argv: "mergewake daemon", journal: cacheUnavailableRow + `{"msg":"hk change sync run","errors":0}` + "\n", want: 0, checkOutput: true, wantOutput: degradedLine + "\n"},
		{name: "healthy without cache line prints nothing", pid: "123", age: "175", exe: "/home/test/.local/bin/mergewake", argv: "mergewake daemon", journal: `{"msg":"hk change sync run","errors":0}` + "\n", want: 0, checkOutput: true},
		{name: "cache unavailable with other error stays unhealthy", pid: "123", age: "175", exe: "/home/test/.local/bin/mergewake", argv: "mergewake daemon", journal: cacheUnavailableRow + `{"level":"ERROR","msg":"database unavailable"}` + "\n" + `{"msg":"hk change sync run","errors":0}` + "\n", want: 1, checkOutput: true, wantOutput: "unhealthy: error row \"database unavailable\"\n"},
		{name: "cache unavailable without sync stays unhealthy", pid: "123", age: "175", exe: "/home/test/.local/bin/mergewake", argv: "mergewake daemon", journal: cacheUnavailableRow, want: 1, checkOutput: true, wantOutput: "unhealthy: no successful hk change sync run\n"},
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
			staleJournalPath := filepath.Join(tmp, "stale-journal")
			if err := os.WriteFile(staleJournalPath, []byte(tt.staleJournal), 0o600); err != nil {
				t.Fatal(err)
			}
			journal := filepath.Join(binDir, "journal")
			journalScript := "#!/bin/sh\ncase \" $* \" in *\"_SYSTEMD_INVOCATION_ID=test-invocation-id\"*) cat \"$MERGEWAKE_HEALTH_TEST_JOURNAL\" ;; *) cat \"$MERGEWAKE_HEALTH_TEST_STALE_JOURNAL\" ;; esac\nexit \"$MERGEWAKE_HEALTH_TEST_JOURNAL_EXIT\"\n"
			if err := os.WriteFile(journal, []byte(journalScript), 0o755); err != nil {
				t.Fatal(err)
			}
			systemctl := filepath.Join(binDir, "systemctl")
			if err := os.WriteFile(systemctl, []byte("#!/bin/sh\nprintf '%s\\n' test-invocation-id\n"), 0o755); err != nil {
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
				"MERGEWAKE_HEALTH_TEST_STALE_JOURNAL="+staleJournalPath,
				"MERGEWAKE_HEALTH_TEST_JOURNAL_EXIT="+strconv.Itoa(tt.journalExit),
				"MERGEWAKE_HEALTH_SYNC_DEADLINE="+tt.syncDeadline,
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
			if tt.checkOutput && string(output) != tt.wantOutput {
				t.Fatalf("output = %q, want %q", output, tt.wantOutput)
			}
		})
	}
}

func TestReadyMode(t *testing.T) {
	tests := []struct {
		name string
		mode string
		argv string
		want int
	}{
		{name: "ready at once", mode: "ready", argv: "mergewake\x00daemon\x00", want: 0},
		{name: "active state first", mode: "active-first", argv: "mergewake\x00daemon\x00", want: 0},
		{name: "wrapper lasts past deadline", mode: "wrapper", argv: "mergewake\x00wrapper\x00", want: 1},
		{name: "never active", mode: "never", want: 1},
		{name: "active on third poll", mode: "third", argv: "mergewake\x00daemon\x00", want: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tmp := t.TempDir()
			procRoot := filepath.Join(tmp, "proc")
			pidDir := filepath.Join(procRoot, "456")
			if tt.argv != "" {
				if err := os.MkdirAll(pidDir, 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(pidDir, "cmdline"), []byte(tt.argv), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			tickPath := filepath.Join(tmp, "tick")
			if err := os.WriteFile(tickPath, []byte("0\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			binDir := filepath.Join(tmp, "bin")
			if err := os.Mkdir(binDir, 0o755); err != nil {
				t.Fatal(err)
			}
			clockScript := "#!/bin/sh\ncat \"$MERGEWAKE_HEALTH_TEST_TICK\"\n"
			if err := os.WriteFile(filepath.Join(binDir, "clock"), []byte(clockScript), 0o755); err != nil {
				t.Fatal(err)
			}
			sleepScript := "#!/bin/sh\nn=$(cat \"$MERGEWAKE_HEALTH_TEST_TICK\")\nprintf '%s\\n' \"$((n + 1))\" > \"$MERGEWAKE_HEALTH_TEST_TICK\"\n"
			if err := os.WriteFile(filepath.Join(binDir, "sleep"), []byte(sleepScript), 0o755); err != nil {
				t.Fatal(err)
			}
			systemctlScript := "#!/bin/sh\ncase $MERGEWAKE_HEALTH_TEST_MODE in\nready|wrapper) printf 'MainPID=456\\nActiveState=active\\n' ;;\nactive-first) printf 'ActiveState=active\\nMainPID=456\\n' ;;\nnever) printf 'MainPID=0\\nActiveState=activating\\n' ;;\nthird) n=$(cat \"$MERGEWAKE_HEALTH_TEST_TICK\"); if [ \"$n\" -ge 2 ]; then printf 'MainPID=456\\nActiveState=active\\n'; else printf 'MainPID=0\\nActiveState=activating\\n'; fi ;;\nesac\n"
			if err := os.WriteFile(filepath.Join(binDir, "systemctl"), []byte(systemctlScript), 0o755); err != nil {
				t.Fatal(err)
			}

			cmd := exec.Command("sh", "../../scripts/mergewake-health.sh", "--ready", "mergewake.service")
			cmd.Env = append(os.Environ(),
				"PATH="+binDir+":"+os.Getenv("PATH"),
				"MERGEWAKE_HEALTH_PROC_ROOT="+procRoot,
				"MERGEWAKE_HEALTH_SYSTEMCTL="+filepath.Join(binDir, "systemctl"),
				"MERGEWAKE_HEALTH_CLOCK="+filepath.Join(binDir, "clock"),
				"MERGEWAKE_HEALTH_SLEEP="+filepath.Join(binDir, "sleep"),
				"MERGEWAKE_HEALTH_TEST_TICK="+tickPath,
				"MERGEWAKE_HEALTH_TEST_MODE="+tt.mode,
			)
			output, err := cmd.CombinedOutput()
			got := 0
			if err != nil {
				if exit, ok := err.(*exec.ExitError); ok {
					got = exit.ExitCode()
				} else {
					t.Fatalf("run ready hook: %v", err)
				}
			}
			if got != tt.want {
				t.Fatalf("exit = %d, want %d; output: %s", got, tt.want, output)
			}
		})
	}

	cmd := exec.Command("sh", "../../scripts/mergewake-health.sh")
	output, err := cmd.CombinedOutput()
	if exit, ok := err.(*exec.ExitError); !ok || exit.ExitCode() != 2 {
		t.Fatalf("bad usage exit = %v; output: %s", err, output)
	}
}
