package config

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestStrictConfig(t *testing.T) {
	for _, tt := range []struct {
		name, extra string
		fail        bool
	}{
		{"defaults", "", false}, {"unknown key", "typo: true\n", true}, {"bad repo", "repos:\n  - name: ../escape\n", true}, {"empty interval", "poll_interval: 0s\n", true}, {"second doc", "---\nversion: 1\n", true}, {"bad adapter", "notifier:\n  type: unknown\n", true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			p := filepath.Join(t.TempDir(), "config.yaml")
			if e := os.WriteFile(p, []byte("version: 1\nhost: host-a\n"+tt.extra), 0600); e != nil {
				t.Fatal(e)
			}
			c, e := Load(p)
			if (e != nil) != tt.fail {
				t.Fatalf("%+v %v", c, e)
			}
		})
	}
}

func TestOrphanWorktreeConfigDefaultsAndValidation(t *testing.T) {
	for _, tc := range []struct {
		name, reap string
		wantErr    string
		wantAge    string
		wantCap    int
	}{
		{name: "defaults", wantAge: "14d", wantCap: OrphanWorktreePerHostDefault},
		{name: "configured", reap: "enabled: true\norphan_worktrees:\n  enabled: true\n  act: true\n  min_age: 21d\n  per_host: 7\n", wantAge: "21d", wantCap: 7},
		{name: "act requires enabled", reap: "orphan_worktrees:\n  act: true\n", wantErr: "requires reap.orphan_worktrees.enabled"},
		{name: "bad age", reap: "orphan_worktrees:\n  min_age: 0s\n", wantErr: "orphan_worktrees.min_age"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := filepath.Join(t.TempDir(), "config.yaml")
			body := "version: 1\nhost: host-a\n"
			if tc.reap != "" {
				body += "reap:\n  " + strings.ReplaceAll(tc.reap, "\n", "\n  ")
			}
			if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
				t.Fatal(err)
			}
			c, err := Load(p)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("Load error = %v, want %q", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if c.Reap.OrphanWorktrees.MinAge != tc.wantAge || c.Reap.OrphanWorktrees.PerHostOrDefault() != tc.wantCap || c.Reap.OrphanWorktrees.Act != (tc.name == "configured") {
				t.Fatalf("orphan_worktrees = %+v", c.Reap.OrphanWorktrees)
			}
		})
	}
}

func TestOrphanWorktreeActDetachedValidation(t *testing.T) {
	const on = "enabled: true\norphan_worktrees:\n  enabled: true\n  act_detached: true\n"
	for _, tc := range []struct {
		name, reap, wantErr string
		want                bool
	}{
		{name: "default", reap: "enabled: true\norphan_worktrees:\n  enabled: true\n  act: true\n"},
		{name: "on", reap: on, want: true},
		{name: "needs the stage", reap: "enabled: true\norphan_worktrees:\n  act_detached: true\n", wantErr: "act_detached requires reap.orphan_worktrees.enabled"},
		{name: "needs reap", reap: "orphan_worktrees:\n  enabled: true\n  act_detached: true\n", wantErr: "act_detached requires reap.enabled"},
		{name: "one day", reap: on + "  min_age: 1d\n", want: true},
		{name: "under one day", reap: on + "  min_age: 23h59m\n", wantErr: "1d to 365d"},
		{name: "a year", reap: on + "  min_age: 365d\n", want: true},
		{name: "over a year", reap: on + "  min_age: 366d\n", wantErr: "1d to 365d"},
		{name: "short age with it off", reap: "orphan_worktrees:\n  min_age: 1h\n"},
		{name: "long age with it off", reap: "orphan_worktrees:\n  min_age: 400d\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := filepath.Join(t.TempDir(), "config.yaml")
			body := "version: 1\nhost: host-a\nreap:\n  " + strings.ReplaceAll(tc.reap, "\n", "\n  ")
			if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
				t.Fatal(err)
			}
			c, err := Load(p)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("Load error = %v, want %q", err, tc.wantErr)
				}
				return
			}
			if err != nil || c.Reap.OrphanWorktrees.ActDetached != tc.want {
				t.Fatalf("Load = %+v, %v", c.Reap.OrphanWorktrees, err)
			}
		})
	}
}

func TestNotifierPanewireLaneValidation(t *testing.T) {
	tests := []struct {
		name, notifier, wantError string
		wantFallback              string
	}{
		{name: "invalid lane", notifier: "type: stdout\nlane: desk/a\n", wantError: "notifier.lane"},
		{name: "invalid fallback", notifier: "type: stdout\nlane: desk-a\nfallback_lane: desk/b\n", wantError: "notifier.fallback_lane"},
		{name: "invalid lane for noop", notifier: "type: noop\nlane: desk/a\n", wantError: "notifier.lane"},
		{name: "short valid lanes", notifier: "type: panewire\nlane: desk:1\nfallback_lane: a.b-c\n", wantFallback: "a.b-c"},
		{name: "underscore lane", notifier: "type: stdout\nlane: desk_a\n", wantFallback: "desk_a"},
		{name: "128 character lane", notifier: "type: stdout\nlane: " + strings.Repeat("a", 128) + "\n", wantFallback: strings.Repeat("a", 128)},
		{name: "129 character lane", notifier: "type: stdout\nlane: " + strings.Repeat("a", 129) + "\n", wantError: "notifier.lane"},
		{name: "stdout without lanes", notifier: "type: stdout\n", wantFallback: ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := filepath.Join(t.TempDir(), "config.yaml")
			contents := "version: 1\nhost: host-a\nnotifier:\n  " + strings.ReplaceAll(tt.notifier, "\n", "\n  ")
			if err := os.WriteFile(p, []byte(contents), 0600); err != nil {
				t.Fatal(err)
			}
			c, err := Load(p)
			if tt.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantError) {
					t.Fatalf("Load error = %v, want error naming %s", err, tt.wantError)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if c.Notifier.FallbackLane != tt.wantFallback {
				t.Fatalf("fallback_lane = %q, want %q", c.Notifier.FallbackLane, tt.wantFallback)
			}
		})
	}
}

func TestReleaseWakeConfigValidation(t *testing.T) {
	for _, tc := range []struct {
		name, wake, wantErr string
	}{
		{name: "empty required statuses", wake: "require_status: []\n", wantErr: "require_status must be non-empty"},
		{name: "blank required status", wake: "require_status: ['  ']\n", wantErr: "require_status must be non-empty"},
		{name: "invalid lane", wake: "require_status: [deploy-ok]\nlane: bad/lane\n", wantErr: "release_wake.lane"},
		{name: "valid config", wake: "require_status: [deploy-ok]\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			name := filepath.Join(t.TempDir(), "config.yaml")
			contents := "version: 1\nhost: host-a\nnotifier:\n  type: panewire\n  lane: design\nrepos:\n  - name: example/project\n    release_wake:\n"
			contents += "      " + strings.ReplaceAll(tc.wake, "\n", "\n      ")
			if err := os.WriteFile(name, []byte(contents), 0o600); err != nil {
				t.Fatal(err)
			}
			_, err := Load(name)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("Load error = %v, want %q", err, tc.wantErr)
				}
			} else if err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestReleaseWakeRequiresLaneNotifier(t *testing.T) {
	p := filepath.Join(t.TempDir(), "config.yaml")
	contents := "version: 1\nhost: host-a\nrepos:\n  - name: example/project\n    release_wake:\n      require_status: [deploy-ok]\n"
	if err := os.WriteFile(p, []byte(contents), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(p); err == nil || !strings.Contains(err.Error(), "release_wake requires notifier.type panewire") {
		t.Fatalf("Load error = %v, want lane notifier requirement", err)
	}
}

func TestConfigToolLaneValidation(t *testing.T) {
	for _, tt := range []struct {
		name, toolLane, wantError, want string
	}{
		{"unset", "", "", ""},
		{"valid", "tool_lane: mergewake-design\n", "", "mergewake-design"},
		{"invalid", "tool_lane: desk/a\n", "notifier.tool_lane", ""},
		{"too long", "tool_lane: " + strings.Repeat("a", 129) + "\n", "notifier.tool_lane", ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			p := filepath.Join(t.TempDir(), "config.yaml")
			contents := "version: 1\nhost: host-a\nnotifier:\n  type: stdout\n  lane: operator-desk\n  " + strings.ReplaceAll(tt.toolLane, "\n", "\n  ")
			if err := os.WriteFile(p, []byte(contents), 0600); err != nil {
				t.Fatal(err)
			}
			c, err := Load(p)
			if tt.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantError) {
					t.Fatalf("Load error = %v, want error naming %s", err, tt.wantError)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if c.Notifier.ToolLane != tt.want {
				t.Fatalf("tool_lane = %q, want %q", c.Notifier.ToolLane, tt.want)
			}
		})
	}
}

func TestValidGradeScale(t *testing.T) {
	for _, grade := range []string{"C", "B", "A", "A+", "S", "S+", "SS"} {
		if !ValidGrade(grade) {
			t.Errorf("ValidGrade(%q) = false", grade)
		}
	}
	for _, grade := range []string{"SSS", "S++", "D"} {
		if ValidGrade(grade) {
			t.Errorf("ValidGrade(%q) = true", grade)
		}
	}
}

func TestConflictOwnerAfterConfig(t *testing.T) {
	for _, tc := range []struct {
		name, value string
		want        time.Duration
		bad         bool
	}{
		{name: "default", want: DefaultConflictOwnerAfter},
		{name: "override", value: "45m", want: 45 * time.Minute},
		{name: "invalid", value: "later", bad: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := filepath.Join(t.TempDir(), "config.yaml")
			contents := "version: 1\nhost: host-a\n"
			if tc.value != "" {
				contents += "daemon:\n  pr:\n    notify:\n      conflict_owner_after: " + tc.value + "\n"
			}
			if err := os.WriteFile(p, []byte(contents), 0600); err != nil {
				t.Fatal(err)
			}
			c, err := Load(p)
			if (err != nil) != tc.bad {
				t.Fatalf("Load error = %v, bad = %v", err, tc.bad)
			}
			if err == nil && c.Daemon.PR.Notify.ConflictOwnerWindow() != tc.want {
				t.Fatalf("window = %v, want %v", c.Daemon.PR.Notify.ConflictOwnerWindow(), tc.want)
			}
		})
	}
}

func TestLoadReviewDefaultGradeSS(t *testing.T) {
	p := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(p, []byte("version: 1\nhost: host-a\nreview:\n  default_grade: SS\n"), 0600); err != nil {
		t.Fatal(err)
	}
	c, err := Load(p)
	if err != nil {
		t.Fatal(err)
	}
	if c.Review.DefaultGrade != "SS" {
		t.Fatalf("review.default_grade = %q", c.Review.DefaultGrade)
	}
}

func TestLoadReviewFirstRoundGrade(t *testing.T) {
	load := func(review string) (Config, error) {
		p := filepath.Join(t.TempDir(), "config.yaml")
		if err := os.WriteFile(p, []byte("version: 1\nhost: host-a\nreview:\n"+review), 0600); err != nil {
			t.Fatal(err)
		}
		return Load(p)
	}
	t.Run("default", func(t *testing.T) {
		c, err := load("  default_grade: B\n")
		if err != nil {
			t.Fatal(err)
		}
		if got := c.Review.FirstRoundGrade; len(got) != 2 || got["B"] != "A" || got["C"] != "A" {
			t.Fatalf("review.first_round_grade = %v", got)
		}
	})
	t.Run("configured", func(t *testing.T) {
		c, err := load("  first_round_grade: {C: A}\n")
		if err != nil {
			t.Fatal(err)
		}
		if got := c.Review.FirstRoundGrade; len(got) != 1 || got["C"] != "A" {
			t.Fatalf("review.first_round_grade = %v", got)
		}
	})
	t.Run("empty map turns it off", func(t *testing.T) {
		c, err := load("  first_round_grade: {}\n")
		if err != nil {
			t.Fatal(err)
		}
		if len(c.Review.FirstRoundGrade) != 0 {
			t.Fatalf("review.first_round_grade = %v", c.Review.FirstRoundGrade)
		}
	})
	for _, bad := range []string{"  first_round_grade: {B: Z}\n", "  first_round_grade: {Q: A}\n"} {
		if _, err := load(bad); err == nil || !strings.Contains(err.Error(), "review.first_round_grade") {
			t.Fatalf("%q: err = %v", bad, err)
		}
	}
	// Several bad entries always report the same one.
	for range 30 {
		if _, err := load("  first_round_grade: {S: Z, Q: A, B: Y}\n"); err == nil || !strings.Contains(err.Error(), `entry "B"`) {
			t.Fatalf("err = %v, want entry B", err)
		}
	}
}

func TestReviewerArgs(t *testing.T) {
	for _, args := range [][]string{{"--continue"}, {"--tools", "read"}, {"--model", "x", "--resume", "old"}, {"--model"}} {
		if ValidateReviewArgs(args) == nil {
			t.Fatal(args)
		}
	}
	if e := ValidateReviewArgs([]string{"--model", "example-model", "--provider", "anthropic"}); e != nil {
		t.Fatal(e)
	}
}
func TestReapConfig(t *testing.T) {
	for _, tt := range []struct {
		name, extra string
		fail        bool
	}{
		{"defaults", "", false},
		{"enabled", "reap:\n  enabled: true\n", false},
		{"act", "reap:\n  enabled: true\n  act: true\n", false},
		{"act no enable", "reap:\n  act: true\n", true},
		{"bad after", "reap:\n  worktree_after: -1h\n", true},
		{"worker unbound days", "reap:\n  worker_unbound_after: 3d\n", false},
		{"worker unbound off", "reap:\n  worker_unbound_after: off\n", false},
		{"worker unbound zero", "reap:\n  worker_unbound_after: '0'\n", false},
		{"worker unbound bad", "reap:\n  worker_unbound_after: soon\n", true},
		{"worker unbound negative", "reap:\n  worker_unbound_after: -1h\n", true},
		{"bad scan", "reap:\n  scan_after: 0s\n", true},
		{"bad repo budget", "reap:\n  repo_budget: soon\n", true},
		{"legacy every default", "reap:\n  enabled: true\n", false},
		{"legacy every", "reap:\n  legacy_every: 48h\n", false},
		{"legacy every off", "reap:\n  legacy_every: off\n", false},
		{"legacy every zero", "reap:\n  legacy_every: '0'\n", false},
		{"legacy every bad", "reap:\n  legacy_every: soon\n", true},
		{"legacy every negative", "reap:\n  legacy_every: -24h\n", true},
		{"regenerable", "reap:\n  regenerable: ['.venv', 'vendor/**']\n", false},
		{"regenerable dir form", "reap:\n  regenerable: ['.venv/', 'Library/']\n", false},
		{"regenerable class refused", "reap:\n  regenerable: ['[*]']\n", true},
		{"regenerable class dir refused", "reap:\n  regenerable: ['[a-z]/']\n", true},
		{"regenerable star refused", "reap:\n  regenerable: ['*']\n", true},
		{"regenerable starstar refused", "reap:\n  regenerable: ['**']\n", true},
		{"regenerable slash refused", "reap:\n  regenerable: ['/']\n", true},
		{"regenerable repo scoped", "repos:\n  - {name: example/project, reap: {regenerable: ['.local/']}}\n", false},
		{"regenerable repo bad", "repos:\n  - {name: example/project, reap: {regenerable: ['[*]']}}\n", true},
		{"retired protect ignored", "reap:\n  protect: ['..']\n", false},
		{"bad regenerable", "reap:\n  regenerable: ['..']\n", true},
		{"local host", "hosts:\n  - {name: desk}\n", false},
		{"ssh host", "hosts:\n  - {name: node, ssh: ops@node.example}\n", false},
		{"local ssh", "hosts:\n  - {name: node, ssh: local}\n", false},
		{"dup host", "hosts:\n  - {name: node}\n  - {name: node}\n", true},
		{"bad host name", "hosts:\n  - {name: 'bad name'}\n", true},
		{"ssh option", "hosts:\n  - {name: node, ssh: '-oProxy=x'}\n", true},
		{"ssh space", "hosts:\n  - {name: node, ssh: 'ops@node -p 22'}\n", true},
		{"local jobs", "hosts:\n  - {name: desk, jobs: '~/jobs'}\n", false},
		{"local jobs rel", "hosts:\n  - {name: desk, jobs: 'jobs'}\n", true},
		{"ssh jobs abs", "hosts:\n  - {name: node, ssh: ops@node.example, jobs: /home/ops/jobs}\n", false},
		{"ssh jobs home", "hosts:\n  - {name: node, ssh: ops@node.example, jobs: '~/jobs'}\n", true},
		{"ssh jobs rel", "hosts:\n  - {name: node, ssh: ops@node.example, jobs: 'jobs'}\n", true},
		{"local work root", "hosts:\n  - {name: desk, work_root: '~/work'}\n", false},
		{"work root rel", "hosts:\n  - {name: desk, work_root: 'work'}\n", true},
		{"reviewer drain", "reap:\n  reviewer_drain: {per_host: 5, host_order: [node-a]}\n", false},
		{"reviewer drain negative", "reap:\n  reviewer_drain: {per_host: -1}\n", true},
		{"hub transport", "reap:\n  hub: {url: 'https://hub.example.invalid', token_file: /etc/op.env}\nhosts:\n  - {name: node, machine: node-a}\n", false},
		{"explicit ssh with hub", "reap:\n  transport: ssh\n  hub: {url: 'https://hub.example.invalid', token_file: /etc/op.env}\n", false},
		{"bad transport", "reap:\n  transport: telnet\n", true},
		{"panewire no url", "reap:\n  transport: panewire\n", true},
		{"panewire no token", "reap:\n  hub: {url: 'https://hub.example.invalid'}\n", true},
		{"hub plain http", "reap:\n  hub: {url: 'http://hub.example.invalid', token_file: /etc/op.env}\n", true},
		{"hub loopback http", "reap:\n  hub: {url: 'http://127.0.0.1:8080', token_file: /etc/op.env}\n", false},
		{"hub url path", "reap:\n  hub: {url: 'https://hub.example.invalid/v1', token_file: /etc/op.env}\n", true},
		{"hub url userinfo", "reap:\n  hub: {url: 'https://u:p@hub.example.invalid', token_file: /etc/op.env}\n", true},
		{"hub token rel", "reap:\n  hub: {url: 'https://hub.example.invalid', token_file: op.env}\n", true},
		{"machine needs panewire", "hosts:\n  - {name: node, machine: node-a}\n", true},
		{"bad machine", "reap:\n  hub: {url: 'https://hub.example.invalid', token_file: /etc/op.env}\nhosts:\n  - {name: node, machine: 'Node A'}\n", true},
		{"archive off", "reap:\n  archive: {drive_dir: rel}\n", false},
		{"archive local", "reap:\n  archive: {enabled: true, drive_dir: '~/Drive/jobs', min_age: 14d}\n", false},
		{"archive ssh", "reap:\n  archive: {enabled: true, archive_host: ops@mac.example, drive_dir: /Users/ops/Drive/jobs, text_max_bytes: 4096}\n", false},
		{"archive drive cap", "reap:\n  archive: {drive_max_file_bytes: 104857600}\n", false},
		{"archive job cap", "reap:\n  archive: {max_jobs_per_run: 2}\n", false},
		{"archive negative job cap", "reap:\n  archive: {max_jobs_per_run: -1}\n", true},
		{"archive max run", "reap:\n  archive: {max_run: 25m}\n", false},
		{"archive negative max run", "reap:\n  archive: {max_run: -1s}\n", true},
		{"archive invalid exclude", "reap:\n  archive: {exclude: ['[']}\n", true},
		{"archive empty exclude", "reap:\n  archive: {exclude: []}\n", false},
		{"archive hold", "reap:\n  archive: {hold_files: ['*.glb'], hold_lane: design}\n", false},
		{"archive missing lane", "reap:\n  archive: {hold_checkouts: true}\n", true},
		{"archive missing file lane", "reap:\n  archive: {hold_files: ['*.patch']}\n", true},
		{"archive invalid file", "reap:\n  archive: {hold_files: ['['], hold_lane: design}\n", true},
		{"archive invalid exception", "reap:\n  archive: {hold_files_except: ['[']}\n", true},
		{"archive omit media", "reap:\n  archive: {omit_media: true, media_keep: ['wk-keep-*']}\n", false},
		{"archive invalid media keep", "reap:\n  archive: {media_keep: ['[']}\n", true},
		{"archive cache paths", "reap:\n  archive: {cache_paths: [vendor/cache/]}\n", false},
		{"archive empty cache paths", "reap:\n  archive: {cache_paths: []}\n", false},
		{"archive invalid cache path", "reap:\n  archive: {cache_paths: ['../cache/']}\n", true},
		{"archive cache path needs directory slash", "reap:\n  archive: {cache_paths: [cache]}\n", true},
		{"archive cache path empty segment", "reap:\n  archive: {cache_paths: ['foo//cache/']}\n", true},
		{"archive negative drive cap", "reap:\n  archive: {drive_max_file_bytes: -1}\n", true},
		{"archive no dir", "reap:\n  archive: {enabled: true}\n", true},
		{"archive ssh home", "reap:\n  archive: {enabled: true, archive_host: ops@mac.example, drive_dir: '~/Drive'}\n", true},
		{"archive root", "reap:\n  archive: {enabled: true, drive_dir: /}\n", true},
		{"archive ssh option", "reap:\n  archive: {enabled: true, archive_host: '-oProxy=x', drive_dir: /d}\n", true},
		{"archive bad age", "reap:\n  archive: {min_age: 0d}\n", true},
		{"archive text cap", "reap:\n  archive: {text_max_bytes: 4194304}\n", true},
		{"archive unknown key", "reap:\n  archive: {drive: /d}\n", true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			p := filepath.Join(t.TempDir(), "config.yaml")
			if e := os.WriteFile(p, []byte("version: 1\nhost: host-a\n"+tt.extra), 0600); e != nil {
				t.Fatal(e)
			}
			c, e := Load(p)
			if (e != nil) != tt.fail {
				t.Fatalf("%+v %v", c, e)
			}
			if e == nil {
				if c.Reap.Archive.DriveMaxFileBytes < 0 {
					t.Fatalf("negative drive_max_file_bytes = %d", c.Reap.Archive.DriveMaxFileBytes)
				}
				if tt.name == "archive drive cap" && c.Reap.Archive.DriveMaxFileBytes != 104857600 {
					t.Fatalf("drive_max_file_bytes = %d", c.Reap.Archive.DriveMaxFileBytes)
				}
				if tt.name == "archive job cap" && c.Reap.Archive.MaxJobsPerRun != 2 {
					t.Fatalf("max_jobs_per_run = %d", c.Reap.Archive.MaxJobsPerRun)
				}
				if tt.name == "archive local" && len(c.Reap.Archive.Exclude) != 3 {
					t.Fatalf("default exclude = %v", c.Reap.Archive.Exclude)
				}
				if tt.name == "archive empty exclude" && len(c.Reap.Archive.Exclude) != 0 {
					t.Fatalf("empty exclude = %v", c.Reap.Archive.Exclude)
				}
				if tt.name == "archive cache paths" && (len(c.Reap.Archive.CachePaths) != 1 || c.Reap.Archive.CachePaths[0] != "vendor/cache/") {
					t.Fatalf("cache_paths = %v", c.Reap.Archive.CachePaths)
				}
				if tt.name == "archive empty cache paths" && (c.Reap.Archive.CachePaths == nil || len(c.Reap.Archive.CachePaths) != 0) {
					// A non-nil empty list is what turns the rebuildable-tree rules off.
					t.Fatalf("empty cache_paths = %#v", c.Reap.Archive.CachePaths)
				}
				if tt.name == "defaults" && (!slices.Contains(c.Reap.Archive.CachePaths, "pgdata/") || !slices.Contains(c.Reap.Archive.CachePaths, "venv/")) {
					t.Fatalf("default cache_paths = %v", c.Reap.Archive.CachePaths)
				}
				if tt.name == "defaults" && c.Reap.Archive.DriveMaxFileBytes != 0 {
					t.Fatalf("default drive_max_file_bytes = %d", c.Reap.Archive.DriveMaxFileBytes)
				}
				if c.Reap.WorktreeAfter != "0" {
					t.Fatal(c.Reap.WorktreeAfter)
				}
				unbound := "72h"
				switch tt.name {
				case "worker unbound days":
					unbound = "3d"
				case "worker unbound off":
					unbound = "off"
				case "worker unbound zero":
					unbound = "0"
				}
				if c.Reap.WorkerUnboundAfter != unbound {
					t.Fatalf("worker_unbound_after = %q, want %q", c.Reap.WorkerUnboundAfter, unbound)
				}
				if len(c.Reap.Disposable) != 1 || c.Reap.Disposable[0] != "report.draft.md" {
					t.Fatalf("disposable = %v", c.Reap.Disposable)
				}
				if c.Reap.ScanAfter != "720h" {
					t.Fatal(c.Reap.ScanAfter)
				}
				if c.Reap.LegacyEvery == "" {
					t.Fatal("missing default legacy_every")
				}
				if tt.name == "defaults" && c.Reap.LegacyEvery != LegacyEveryDefault {
					t.Fatalf("legacy_every = %q, want %q", c.Reap.LegacyEvery, LegacyEveryDefault)
				}
				if len(c.Reap.Regenerable) == 0 {
					t.Fatal("missing default regenerable list")
				}
				if tt.name == "defaults" && slices.Contains(c.Reap.Regenerable, ".local") {
					t.Fatalf("default regenerable list must not scope .local fleet-wide: %v", c.Reap.Regenerable)
				}
				if tt.name == "defaults" {
					for _, want := range []string{".venv/", "node_modules/", "__pycache__/", ".pytest_cache/", "Library/", "Temp/"} {
						if !slices.Contains(c.Reap.Regenerable, want) {
							t.Fatalf("default regenerable list missing directory form %q: %v", want, c.Reap.Regenerable)
						}
					}
					for _, keep := range []string{"bin", "Logs", "obj", "build", "dist", "target", "UserSettings"} {
						if !slices.Contains(c.Reap.Regenerable, keep) || slices.Contains(c.Reap.Regenerable, keep+"/") {
							t.Fatalf("default %q must stay name-only: %v", keep, c.Reap.Regenerable)
						}
					}
				}
				if tt.name == "regenerable repo scoped" {
					if len(c.Repos) != 1 || len(c.Repos[0].Reap.Regenerable) != 1 || c.Repos[0].Reap.Regenerable[0] != ".local/" {
						t.Fatalf("per-repo regenerable list not kept: %+v", c.Repos)
					}
					if got := c.ReapRegenerable(c.Repos[0]); len(got) != len(c.Reap.Regenerable)+1 || got[len(got)-1] != ".local/" {
						t.Fatalf("effective list not global plus repo: %v", got)
					}
				}
				if tt.name == "regenerable" && c.Reap.Regenerable[1] != "vendor/**" {
					t.Fatal("configured regenerable list did not replace defaults")
				}
				want := ReapTransportSSH
				if tt.name == "hub transport" || tt.name == "hub loopback http" {
					want = ReapTransportPanewire
				}
				if c.Reap.Transport != want {
					t.Fatalf("transport %q, want %q", c.Reap.Transport, want)
				}
				a := c.Reap.Archive
				if a.TextMaxBytes == 0 || a.MinAge == "" {
					t.Fatalf("archive defaults missing: %+v", a)
				}
				if tt.name == "archive local" && !filepath.IsAbs(c.Reap.Archive.DriveDir) {
					t.Fatal("local drive_dir did not expand")
				}
			}
		})
	}
}

// The scheduled sweep's interval accepts a duration plus the two ways to turn
// it off; zero seconds and negative spans stay errors, as for every other reap
// duration.
func TestLegacyInterval(t *testing.T) {
	for _, tt := range []struct {
		in    string
		want  time.Duration
		fails bool
	}{
		{"", 24 * time.Hour, false},
		{"48h", 48 * time.Hour, false},
		{"off", 0, false},
		{"OFF", 0, false},
		{"0", 0, false},
		{"0s", 0, true},
		{"-24h", 0, true},
		{"soon", 0, true},
	} {
		got, e := (Reap{LegacyEvery: tt.in}).LegacyInterval()
		if (e != nil) != tt.fails {
			t.Fatalf("%q: %v, want failure=%t", tt.in, e, tt.fails)
		}
		if e == nil && got != tt.want {
			t.Fatalf("%q: %s, want %s", tt.in, got, tt.want)
		}
	}
}

// The hub operator credential is refused when the config loads, so it cannot
// come back to the daemon host through a config edit. A token file that does
// not exist yet is left to the per-pass read.
func TestReapHubRefusesOperatorCredential(t *testing.T) {
	dir := t.TempDir()
	for _, tt := range []struct {
		name, token, want string
	}{
		{"service", "HUB_MACHINE_ID=svc-mergewake\nHUB_TOKEN=tok\n", ""},
		{"operator", "HUB_MACHINE_ID=operator\nHUB_TOKEN=tok\n", "hub operator credential"},
		{"no machine id", "HUB_TOKEN=tok\n", "no HUB_MACHINE_ID"},
		{"missing", "", ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			token := filepath.Join(dir, strings.ReplaceAll(tt.name, " ", "-")+".env")
			if tt.token != "" {
				if e := os.WriteFile(token, []byte(tt.token), 0o600); e != nil {
					t.Fatal(e)
				}
			}
			p := filepath.Join(t.TempDir(), "config.yaml")
			body := "version: 1\nhost: host-a\nreap:\n  hub: {url: 'https://hub.example.invalid', token_file: '" + token + "'}\n"
			if e := os.WriteFile(p, []byte(body), 0o600); e != nil {
				t.Fatal(e)
			}
			_, e := Load(p)
			if tt.want == "" && e != nil || tt.want != "" && (e == nil || !strings.Contains(e.Error(), "reap.hub.token_file") || !strings.Contains(e.Error(), tt.want)) {
				t.Fatalf("err=%v, want %q", e, tt.want)
			}
		})
	}
}

func TestRepoAndHome(t *testing.T) {
	for _, r := range []string{"../x", "a/..", "a/b/c", "a/b?query"} {
		if ValidRepo(r) {
			t.Fatal(r)
		}
	}
	if !ValidRepo("example/project") {
		t.Fatal("valid repo rejected")
	}
	h, _ := os.UserHomeDir()
	if Expand("~") != h || !strings.HasPrefix(Expand("~/state"), h) {
		t.Fatal("home expansion")
	}
}

func TestExampleConfig(t *testing.T) {
	c, e := Load("../../examples/host.yaml")
	if e != nil {
		t.Fatal(e)
	}
	if c.Host != "host-a" || len(c.Repos) != 1 {
		t.Fatal(c)
	}
}

func TestDaemonLoopValidation(t *testing.T) {
	for _, tc := range []struct {
		extra string
		fail  bool
	}{
		{"daemon:\n  pr: {enabled: true, interval: 0s}\n", true},
		{"daemon:\n  pr: {enabled: true, notify: {enabled: false}}\n", false},
		{"daemon:\n  watch: {enabled: true, notify: {enabled: false}}\n", true},
	} {
		path := filepath.Join(t.TempDir(), "config.yaml")
		os.WriteFile(path, []byte("version: 1\nhost: host-a\n"+tc.extra), 0600)
		_, err := Load(path)
		if (err != nil) != tc.fail {
			t.Fatalf("config %s err=%v", tc.extra, err)
		}
	}
}

// The deploy path's keys are gone. The strict loader refuses them, and the
// error names the key, so an old config fails loudly instead of being ignored.
func TestRemovedDeployKeysRefused(t *testing.T) {
	for _, tc := range []struct {
		name, extra, key string
	}{
		{"daemon.rollout", "daemon:\n  rollout: {enabled: false}\n", "rollout"},
		{"daemon.release", "daemon:\n  release: {enabled: false}\n", "release"},
		{"repository install", "repos:\n  - name: example/project\n    install:\n      - kind: command\n        target: tools/example\n        command: {command: installer, args: ['{sha}']}\n        verify: {command: verify}\n", "install"},
	} {
		path := filepath.Join(t.TempDir(), "config.yaml")
		if e := os.WriteFile(path, []byte("version: 1\nhost: host-a\n"+tc.extra), 0600); e != nil {
			t.Fatal(e)
		}
		_, err := Load(path)
		if err == nil || !strings.Contains(err.Error(), tc.key) {
			t.Fatalf("%s: err=%v, want a refusal naming %q", tc.name, err, tc.key)
		}
	}
}

func TestPRNotifyDefaults(t *testing.T) {
	var n PRNotify
	if !n.On() {
		t.Fatal("absent notify defaults to enabled")
	}
	off := false
	n.Enabled = &off
	if n.On() {
		t.Fatal("notify.enabled: false ignored")
	}
}

func TestCanonicalFamily(t *testing.T) {
	for in, want := range map[string]string{
		"claude": "anthropic", "sonnet": "anthropic", "opus": "anthropic", "fable": "anthropic", "haiku": "anthropic", "kiro": "anthropic",
		"codex": "openai", "sol": "openai", "gpt": "openai",
		"devin": "cognition", "swe": "cognition",
		"grok":   "xai",
		"gemini": "google", "agy": "google",
		"kimi":       "moonshot",
		" Claude ":   "anthropic",
		"ANTHROPIC":  "anthropic",
		"openai":     "openai",
		"deepseek":   "deepseek",
		"some-other": "some-other",
	} {
		if got := CanonicalFamily(in); got != want {
			t.Errorf("CanonicalFamily(%q) = %q, want %q", in, got, want)
		}
	}
}
func TestFamilyAliasNormalisation(t *testing.T) {
	yaml := `version: 1
host: host-a
review:
  profiles:
    sonnet: {family: sonnet, command: pi, args: [--model, m1]}
    gpt: {family: codex, command: pi, args: [--model, m2]}
  pairings:
    claude: [gpt]
`
	p := filepath.Join(t.TempDir(), "config.yaml")
	if e := os.WriteFile(p, []byte(yaml), 0600); e != nil {
		t.Fatal(e)
	}
	c, e := Load(p)
	if e != nil {
		t.Fatal(e)
	}
	if c.Review.Profiles["sonnet"].Family != "anthropic" || c.Review.Profiles["gpt"].Family != "openai" {
		t.Fatalf("profiles %+v", c.Review.Profiles)
	}
	if len(c.Review.Pairings["anthropic"]) != 1 || c.Review.Pairings["anthropic"][0] != "gpt" {
		t.Fatalf("pairings %+v", c.Review.Pairings)
	}

	yaml = `version: 1
host: host-a
review:
  profiles:
    gpt: {family: openai, command: pi, args: [--model, m2]}
  pairings:
    claude: [gpt]
    anthropic: [gpt]
`
	p = filepath.Join(t.TempDir(), "config.yaml")
	if e := os.WriteFile(p, []byte(yaml), 0600); e != nil {
		t.Fatal(e)
	}
	if _, e = Load(p); e == nil {
		t.Fatal("colliding canonical pairings accepted")
	}
}

// A pairing may name a profile of the same family as its key (decision 462: a
// same-family review pass counts in full), but it must still name a configured
// profile.
func TestPairingsAcceptSameFamilyRejectUnknownProfile(t *testing.T) {
	load := func(pairings string) error {
		yaml := "version: 1\nhost: host-a\nreview:\n  profiles:\n" +
			"    sonnet: {family: sonnet, command: pi, args: [--model, m1]}\n" +
			"    gpt: {family: codex, command: pi, args: [--model, m2]}\n" +
			"  pairings:\n" + pairings
		p := filepath.Join(t.TempDir(), "config.yaml")
		if e := os.WriteFile(p, []byte(yaml), 0600); e != nil {
			t.Fatal(e)
		}
		_, e := Load(p)
		return e
	}
	if e := load("    claude: [sonnet]\n"); e != nil {
		t.Fatalf("same-family pairing refused: %v", e)
	}
	if e := load("    claude: [ghost]\n"); e == nil {
		t.Fatal("pairing naming an unconfigured profile accepted")
	}
}

// fallback_lane defaults to the operator lane; default_family must name a
// configured profile family and normalises like every other family key.
func TestFallbackLaneAndDefaultFamily(t *testing.T) {
	base := "version: 1\nhost: host-a\nnotifier:\n  type: panewire\n  lane: operator-desk\n"
	load := func(extra string) (Config, error) {
		p := filepath.Join(t.TempDir(), "config.yaml")
		if e := os.WriteFile(p, []byte(base+extra), 0600); e != nil {
			t.Fatal(e)
		}
		return Load(p)
	}
	c, e := load("")
	if e != nil || c.Notifier.FallbackLane != "operator-desk" {
		t.Fatalf("%+v %v", c.Notifier, e)
	}
	p := filepath.Join(t.TempDir(), "config.yaml")
	if e := os.WriteFile(p, []byte("version: 1\nhost: host-a\nnotifier:\n  type: panewire\n  lane: operator-desk\n  fallback_lane: desk-2\n"), 0600); e != nil {
		t.Fatal(e)
	}
	c, e = Load(p)
	if e != nil || c.Notifier.FallbackLane != "desk-2" {
		t.Fatalf("%+v %v", c.Notifier, e)
	}

	review := "review:\n  default_family: %s\n  profiles:\n    rev:\n      family: anthropic\n      command: pi\n      args: [--model, m]\n"
	c, e = load(fmt.Sprintf(review, "claude"))
	if e != nil || c.Review.DefaultFamily != "anthropic" {
		t.Fatalf("%q %v", c.Review.DefaultFamily, e)
	}
	if _, e = load(fmt.Sprintf(review, "openai")); e == nil {
		t.Fatal("default_family outside the configured profiles accepted")
	}
}

func TestReviewExecutor(t *testing.T) {
	load := func(extra string) (Config, error) {
		p := filepath.Join(t.TempDir(), "config.yaml")
		if e := os.WriteFile(p, []byte("version: 1\nhost: host-a\nstate_dir: /state\n"+extra), 0600); e != nil {
			t.Fatal(e)
		}
		return Load(p)
	}
	c, e := load("")
	rt := c.Review.Panewire
	if e != nil || c.Review.Executor != "panewire" || rt.Command != "panewire" || rt.Workspace != "" || rt.Host != "auto" || rt.Checkouts != "/state/review-checkouts" || !filepath.IsAbs(rt.Jobs) {
		t.Fatalf("%+v %v", c.Review, e)
	}
	if _, e := load("review:\n  executor: headless\n"); e == nil || e.Error() != "review.executor must be panewire" {
		t.Fatalf("headless error: %v", e)
	}
	c, e = load("review:\n  executor: panewire\n  panewire: {owner: review-desk, host: host-b, checkouts: /work/reviews}\n")
	if e != nil || c.Review.Executor != "panewire" || c.Review.Panewire.Owner != "review-desk" || c.Review.Panewire.Host != "host-b" || c.Review.Panewire.Checkouts != "/work/reviews" {
		t.Fatalf("%+v %v", c.Review, e)
	}
	if rt := c.Review.Panewire; rt.Lane != "review-desk" || rt.Command != "panewire" || rt.ExcludeHosts != nil {
		t.Fatalf("lane defaults to owner: %+v", rt)
	}
	c, e = load("review:\n  panewire: {owner: review-desk, lane: findings-desk, exclude_hosts: [host-a, host-b]}\n")
	if rt := c.Review.Panewire; e != nil || rt.Lane != "findings-desk" || !slices.Equal(rt.ExcludeHosts, []string{"host-a", "host-b"}) {
		t.Fatalf("%+v %v", rt, e)
	}
	if c, e = load("review:\n  panewire: {stale_after: 40m}\n"); e != nil || c.Review.Panewire.StaleAfter != "40m" {
		t.Fatalf("stale_after: %+v %v", c.Review.Panewire, e)
	}
	if c, e = load("review:\n  panewire: {stuck_after: 7h}\n"); e != nil || c.Review.Panewire.StuckAfter != "7h" {
		t.Fatalf("stuck_after: %+v %v", c.Review.Panewire, e)
	}
	c, e = load("review:\n  executor: panewire\n  panewire:\n    command: /usr/local/bin/panewire\n    workspace: reviews\n    owner: review-desk\n    host: auto\n")
	if e != nil || c.Review.Panewire.Command != "/usr/local/bin/panewire" {
		t.Fatalf("documented launcher migration: %+v %v", c.Review, e)
	}
	for _, retired := range []string{"review:\n  executor: runtug\n", "review:\n  runtug: {command: runtug, panewire: panewire}\n", "review:\n  executor: panewire\n  panewire: {panewire: panewire}\n"} {
		if _, e := load(retired); e == nil {
			t.Fatalf("retired launcher settings accepted: %s", retired)
		}
	}
	for _, bad := range []string{"review:\n  executor: pane\n", "review:\n  panewire: {bogus: x}\n", "review:\n  panewire: {lane: 'a b'}\n", "review:\n  panewire: {exclude_hosts: ['a,b']}\n", "review:\n  panewire: {host: host-a, exclude_hosts: [host-a]}\n", "review:\n  panewire: {stale_after: 20mins}\n", "review:\n  panewire: {stale_after: 0s}\n", "review:\n  panewire: {stuck_after: 0s}\n"} {
		if _, e = load(bad); e == nil {
			t.Fatalf("accepted %q", bad)
		}
	}
}

func TestOutcomesCommandDefault(t *testing.T) {
	load := func(extra string) (Config, error) {
		p := filepath.Join(t.TempDir(), "config.yaml")
		if e := os.WriteFile(p, []byte("version: 1\nhost: host-a\nstate_dir: /state\n"+extra), 0600); e != nil {
			t.Fatal(e)
		}
		return Load(p)
	}
	cases := []struct {
		name, extra, want string
	}{
		{"no review or outcomes keys", "", "panewire"},
		{"review.panewire.command", "review:\n  panewire: {command: /opt/pw}\n", "/opt/pw"},
		{"explicit outcomes.command", "outcomes:\n  command: /x/explicit\n", "/x/explicit"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c, e := load(tc.extra)
			if e != nil || c.Outcomes.Command != tc.want {
				t.Fatalf("outcomes.command %q, want %q: %v", c.Outcomes.Command, tc.want, e)
			}
		})
	}
}

func TestAge(t *testing.T) {
	for in, want := range map[string]time.Duration{"14d": 14 * 24 * time.Hour, "36h": 36 * time.Hour, "1d": 24 * time.Hour} {
		if got, e := Age(in); e != nil || got != want {
			t.Errorf("Age(%q) = %v, %v", in, got, e)
		}
	}
	for _, in := range []string{"", "0d", "-1d", "d", "1.5d", "0s", "10000000000d", "106752d"} {
		if _, e := Age(in); e == nil {
			t.Errorf("Age(%q) accepted", in)
		}
	}
}

func TestWebhookConfig(t *testing.T) {
	load := func(extra string) (Config, error) {
		p := filepath.Join(t.TempDir(), "config.yaml")
		if e := os.WriteFile(p, []byte("version: 1\nhost: host-a\n"+extra), 0600); e != nil {
			t.Fatal(e)
		}
		return Load(p)
	}
	// Disabled by default: a webhook block only validates when enabled.
	c, e := load("daemon:\n  webhook: {enabled: false, listen: '0.0.0.0:9'}\n")
	if e != nil || c.Daemon.Webhook.Enabled {
		t.Fatalf("disabled webhook: %+v %v", c.Daemon.Webhook, e)
	}
	t.Setenv("MW_TEST_WH_SECRET", "x")
	c, e = load("daemon:\n  webhook: {enabled: true, listen: '127.0.0.1:9000', secret_env: MW_TEST_WH_SECRET}\n")
	if e != nil || c.Daemon.Webhook.Path != "/github" {
		t.Fatalf("loopback webhook: %+v %v", c.Daemon.Webhook, e)
	}
	for _, listen := range []string{"localhost:9000", "127.0.0.2:9000", "[::1]:9000"} {
		if c, e = load("daemon:\n  webhook: {enabled: true, listen: '" + listen + "', secret_env: MW_TEST_WH_SECRET}\n"); e != nil {
			t.Fatalf("listen %s: %v", listen, e)
		}
	}
	if c.Daemon.Webhook.Listen != "[::1]:9000" {
		t.Fatalf("loopback literal rewritten: %s", c.Daemon.Webhook.Listen)
	}
	c, e = load("daemon:\n  webhook: {enabled: true, listen: 'localhost:9000', secret_env: MW_TEST_WH_SECRET}\n")
	// localhost normalises to a literal bind; resolution can never reroute it.
	if e != nil || c.Daemon.Webhook.Listen != "127.0.0.1:9000" {
		t.Fatalf("localhost normalisation: %+v %v", c.Daemon.Webhook, e)
	}
	for _, listen := range []string{"0.0.0.0:9000", ":9000", "10.0.0.1:9000", "example.invalid:9000", "127.0.0.1", "127.0.0.1:notaport", "127.0.0.1:0"} {
		if _, e = load("daemon:\n  webhook: {enabled: true, listen: '" + listen + "', secret_env: MW_TEST_WH_SECRET}\n"); e == nil {
			t.Fatalf("accepted listen %s", listen)
		}
	}
	// The refusal names the key, never the listen value or the env var name.
	_, e = load("daemon:\n  webhook: {enabled: true, listen: '203.0.113.9:9000', secret_env: MW_TEST_WH_SECRET}\n")
	if e == nil || !strings.Contains(e.Error(), "daemon.webhook.listen") || strings.Contains(e.Error(), "203.0.113.9") {
		t.Fatalf("listen error: %v", e)
	}
	_, e = load("daemon:\n  webhook: {enabled: true, listen: '127.0.0.1:9000'}\n")
	if e == nil || !strings.Contains(e.Error(), "daemon.webhook") {
		t.Fatalf("missing secret_env: %v", e)
	}
	// An unset secret is the daemon's startup error, not every command's.
	if _, e = load("daemon:\n  webhook: {enabled: true, listen: '127.0.0.1:9000', secret_env: MW_TEST_UNSET_MARKER}\n"); e != nil {
		t.Fatalf("unset secret must not fail Load: %v", e)
	}
	if _, e = load("daemon:\n  webhook: {enabled: true, listen: '127.0.0.1:9000', path: '../escape', secret_env: MW_TEST_WH_SECRET}\n"); e == nil {
		t.Fatal("accepted non-absolute path")
	}
}

func TestFindingsAckConfig(t *testing.T) {
	for _, tc := range []struct {
		extra       string
		fail        bool
		ack         time.Duration
		findingsOff bool
	}{
		{"", false, DefaultFindingsAckAfter, false},
		{"daemon:\n  pr: {enabled: true, findings: {ack_after: 5m}}\n", false, 5 * time.Minute, false},
		{"daemon:\n  pr: {enabled: true, findings: {enabled: false}}\n", false, DefaultFindingsAckAfter, true},
		{"daemon:\n  pr: {enabled: true, findings: {ack_after: never}}\n", true, 0, false},
	} {
		path := filepath.Join(t.TempDir(), "config.yaml")
		os.WriteFile(path, []byte("version: 1\nhost: host-a\n"+tc.extra), 0600)
		c, err := Load(path)
		if (err != nil) != tc.fail {
			t.Fatalf("config %q err=%v", tc.extra, err)
		}
		if err != nil {
			continue
		}
		if c.Daemon.PR.Findings.AckWindow() != tc.ack || c.Daemon.PR.Findings.On() == tc.findingsOff {
			t.Fatalf("config %q: ack %v on=%v", tc.extra, c.Daemon.PR.Findings.AckWindow(), c.Daemon.PR.Findings.On())
		}
	}
}

func TestAuthorFixWaitConfig(t *testing.T) {
	for _, tc := range []struct {
		value   string
		want    time.Duration
		invalid bool
	}{
		{"", DefaultAuthorFixWait, false},
		{"45m", 45 * time.Minute, false},
		{"0", 0, false},
		{"never", 0, true},
	} {
		path := filepath.Join(t.TempDir(), "config.yaml")
		body := "version: 1\nhost: host-a\n"
		if tc.value != "" {
			body += "daemon:\n  pr:\n    author_fix_wait: " + tc.value + "\n"
		}
		if err := os.WriteFile(path, []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
		c, err := Load(path)
		if (err != nil) != tc.invalid {
			t.Fatalf("value %q: %v", tc.value, err)
		}
		if err == nil && c.Daemon.PR.AuthorFixWindow() != tc.want {
			t.Fatalf("value %q: got %v, want %v", tc.value, c.Daemon.PR.AuthorFixWindow(), tc.want)
		}
	}
}

func TestFindingsEscalationConfig(t *testing.T) {
	for _, tc := range []struct {
		settings string
		window   time.Duration
		rounds   int
		invalid  bool
	}{
		{"", 2 * time.Hour, 3, false},
		{"escalate_after: 5m, escalate_rounds: 0", 5 * time.Minute, 0, false},
		{"escalate_after: 0s", 0, 0, true},
		{"escalate_rounds: -1", 0, 0, true},
	} {
		path := filepath.Join(t.TempDir(), "config.yaml")
		if err := os.WriteFile(path, []byte("version: 1\nhost: host-a\ndaemon:\n  pr:\n    findings: {"+tc.settings+"}\n"), 0600); err != nil {
			t.Fatal(err)
		}
		c, err := Load(path)
		if (err != nil) != tc.invalid {
			t.Fatalf("%q: %v", tc.settings, err)
		}
		if err == nil && (c.Daemon.PR.Findings.EscalationWindow() != tc.window || c.Daemon.PR.Findings.EscalationRounds() != tc.rounds) {
			t.Fatalf("%q: got %v, %d", tc.settings, c.Daemon.PR.Findings.EscalationWindow(), c.Daemon.PR.Findings.EscalationRounds())
		}
	}
}

func writeDiscordEnv(t *testing.T, mode os.FileMode, body string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "discord.env")
	if e := os.WriteFile(p, []byte(body), mode); e != nil {
		t.Fatal(e)
	}
	if e := os.Chmod(p, mode); e != nil {
		t.Fatal(e)
	}
	return p
}

func loadDiscord(t *testing.T, section string) (Config, error) {
	t.Helper()
	p := filepath.Join(t.TempDir(), "config.yaml")
	if e := os.WriteFile(p, []byte("version: 1\nhost: host-a\n"+section), 0600); e != nil {
		t.Fatal(e)
	}
	return Load(p)
}

func TestDiscordConfig(t *testing.T) {
	const hook = "https://chat.example/api/webhooks/1/secret-token"
	env := writeDiscordEnv(t, 0600, "# channels\nHOOK_PR="+hook+"\nHOOK_CI=\"https://chat.example/api/webhooks/2/x\"\n")
	c, e := loadDiscord(t, fmt.Sprintf("discord:\n  enabled: true\n  webhooks_file: %s\n  kinds: {pr: HOOK_PR, ci: HOOK_CI}\n  opt_out: [example/auto]\n  max_failures: 2\n", env))
	if e != nil {
		t.Fatal(e)
	}
	if !c.Discord.OptedOut("example/auto") || c.Discord.OptedOut("example/other") || c.Discord.Limit() != 2 {
		t.Fatalf("%+v", c.Discord)
	}
	urls, e := c.Discord.Webhooks()
	if e != nil || urls["pr"] != hook || urls["ci"] != "https://chat.example/api/webhooks/2/x" || len(urls) != 2 {
		t.Fatalf("%v %v", urls, e)
	}
	if (Discord{}).Limit() != DefaultDiscordMaxFailures {
		t.Fatal("default limit")
	}
	// The section is optional and off when absent.
	if c, e = loadDiscord(t, ""); e != nil || c.Discord.Enabled {
		t.Fatalf("%+v %v", c.Discord, e)
	}
	// A file not there yet is left to the sender.
	missing := filepath.Join(t.TempDir(), "absent.env")
	if _, e = loadDiscord(t, fmt.Sprintf("discord: {enabled: true, webhooks_file: %s, kinds: {pr: HOOK_PR}}\n", missing)); e != nil {
		t.Fatal(e)
	}
}

// A URL inline in the YAML is refused by name, wherever it is put and with the
// feed off too, and no error repeats it.
func TestDiscordRefusesInlineURL(t *testing.T) {
	const secret = "secret-token"
	const hook = "https://chat.example/api/webhooks/1/" + secret
	env := writeDiscordEnv(t, 0600, "HOOK_PR="+hook+"\n")
	for name, section := range map[string]string{
		"kind":          "discord: {enabled: true, webhooks_file: " + env + ", kinds: {pr: " + hook + "}}\n",
		"kind, off":     "discord: {kinds: {pr: " + hook + "}}\n",
		"no scheme":     "discord: {kinds: {pr: chat.example/api/webhooks/1/" + secret + "}}\n",
		"webhooks_file": "discord: {enabled: true, webhooks_file: " + hook + ", kinds: {pr: HOOK_PR}}\n",
		"opt_out":       "discord: {opt_out: [\"" + hook + "\"]}\n",
	} {
		t.Run(name, func(t *testing.T) {
			_, e := loadDiscord(t, section)
			if !errors.Is(e, ErrDiscordInlineURL) {
				t.Fatalf("%v", e)
			}
			if strings.Contains(e.Error(), secret) {
				t.Fatalf("error repeats the URL: %v", e)
			}
		})
	}
	// An invented key is refused by the strict decoder without repeating it.
	_, e := loadDiscord(t, "discord: {url: "+hook+"}\n")
	if e == nil || strings.Contains(e.Error(), secret) {
		t.Fatalf("%v", e)
	}
}

func TestDiscordConfigRefusals(t *testing.T) {
	const secret = "secret-token"
	good := writeDiscordEnv(t, 0600, "HOOK_PR=https://chat.example/h/"+secret+"\n")
	for name, tt := range map[string]struct {
		section, want string
	}{
		"unknown kind":     {"discord: {kinds: {chat: HOOK_PR}}\n", "pr, ci or revert"},
		"deploy kind":      {"discord: {kinds: {deploy: HOOK_PR}}\n", "pr, ci or revert"},
		"bad key name":     {"discord: {kinds: {pr: 'not a key'}}\n", "must name a key"},
		"bad opt_out":      {"discord: {opt_out: [nope]}\n", "owner/name"},
		"negative failure": {"discord: {max_failures: -1}\n", "must not be negative"},
		"no file":          {"discord: {enabled: true, kinds: {pr: HOOK_PR}}\n", "absolute path"},
		"relative file":    {"discord: {enabled: true, webhooks_file: discord.env, kinds: {pr: HOOK_PR}}\n", "absolute path"},
		"no kinds":         {"discord: {enabled: true, webhooks_file: " + good + "}\n", "discord.kinds"},
		"key not in file":  {"discord: {enabled: true, webhooks_file: " + good + ", kinds: {ci: HOOK_CI}}\n", "HOOK_CI is not in"},
		"group readable":   {"discord: {enabled: true, webhooks_file: " + writeDiscordEnv(t, 0640, "HOOK_PR=https://chat.example/h/"+secret+"\n") + ", kinds: {pr: HOOK_PR}}\n", "mode 0600"},
		"plain http":       {"discord: {enabled: true, webhooks_file: " + writeDiscordEnv(t, 0600, "HOOK_PR=http://chat.example/h/"+secret+"\n") + ", kinds: {pr: HOOK_PR}}\n", "not an https URL"},
		"not a url":        {"discord: {enabled: true, webhooks_file: " + writeDiscordEnv(t, 0600, "HOOK_PR="+secret+"\n") + ", kinds: {pr: HOOK_PR}}\n", "not an https URL"},
	} {
		t.Run(name, func(t *testing.T) {
			_, e := loadDiscord(t, tt.section)
			if e == nil || !strings.Contains(e.Error(), tt.want) || strings.Contains(e.Error(), secret) {
				t.Fatalf("%v", e)
			}
		})
	}
	// Loopback http is a local relay or a test server.
	loop := writeDiscordEnv(t, 0600, "HOOK_PR=http://127.0.0.1:9/h\n")
	if _, e := loadDiscord(t, "discord: {enabled: true, webhooks_file: "+loop+", kinds: {pr: HOOK_PR}}\n"); e != nil {
		t.Fatal(e)
	}
}

func TestReviewRetryConfig(t *testing.T) {
	for _, tc := range []struct {
		yaml             string
		invalid          bool
		initial, maximum time.Duration
		failures         int
	}{
		{"", false, time.Minute, 30 * time.Minute, 3},
		{"initial: 2m, maximum: 8m, failures: 4", false, 2 * time.Minute, 8 * time.Minute, 4},
		{"initial: 0s", true, 0, 0, 0},
		{"initial: 2h, maximum: 1h", true, 0, 0, 0},
		{"failures: -1", true, 0, 0, 0},
	} {
		p := filepath.Join(t.TempDir(), "config.yaml")
		if err := os.WriteFile(p, []byte("version: 1\nhost: host-a\ndaemon:\n  pr:\n    review_retry: {"+tc.yaml+"}\n"), 0600); err != nil {
			t.Fatal(err)
		}
		c, err := Load(p)
		if (err != nil) != tc.invalid {
			t.Fatalf("%q: %v", tc.yaml, err)
		}
		if err == nil {
			a, b, k := c.Daemon.PR.ReviewRetry.Settings()
			if a != tc.initial || b != tc.maximum || k != tc.failures {
				t.Fatalf("%q: %v %v %d", tc.yaml, a, b, k)
			}
		}
	}
}

func TestReviewParallelConfig(t *testing.T) {
	for _, tc := range []struct {
		name, yaml, err string
		want            int
	}{
		{"unset is unlimited", "", "", 0},
		{"zero is unlimited", "review_parallel: 0", "", 0},
		{"one", "review_parallel: 1", "", 1},
		{"above the old maximum of 32", "review_parallel: 1000", "", 1000},
		{"largest int", "review_parallel: 9223372036854775807", "", 9223372036854775807},
		{"negative", "review_parallel: -1", "daemon.pr.review_parallel must not be negative", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := filepath.Join(t.TempDir(), "config.yaml")
			if err := os.WriteFile(p, []byte("version: 1\nhost: host-a\ndaemon:\n  pr: {"+tc.yaml+"}\n"), 0600); err != nil {
				t.Fatal(err)
			}
			c, err := Load(p)
			if tc.err != "" {
				if err == nil || err.Error() != tc.err {
					t.Fatalf("%q: %v", tc.yaml, err)
				}
				return
			}
			if err != nil || c.Daemon.PR.Parallel() != tc.want {
				t.Fatalf("%q: %v %d", tc.yaml, err, c.Daemon.PR.Parallel())
			}
		})
	}
}

func TestReviewRecoveryDurationsRejectNonPositive(t *testing.T) {
	for _, setting := range []struct{ field, section, key string }{
		{"daemon.pr.review_retry.initial", "review_retry", "initial"},
		{"daemon.pr.review_retry.maximum", "review_retry", "maximum"},
		{"daemon.pr.findings.escalate_after", "findings", "escalate_after"},
	} {
		for _, value := range []string{"0s", "-1s"} {
			t.Run(setting.field+"/"+value, func(t *testing.T) {
				path := filepath.Join(t.TempDir(), "config.yaml")
				body := "version: 1\nhost: host-a\ndaemon:\n  pr:\n    " + setting.section + ": {" + setting.key + ": " + value + "}\n"
				if err := os.WriteFile(path, []byte(body), 0600); err != nil {
					t.Fatal(err)
				}
				_, err := Load(path)
				want := setting.field + ": invalid positive duration \"" + value + "\""
				if err == nil || err.Error() != want {
					t.Fatalf("Load(%s=%s): got %v, want %q", setting.field, value, err, want)
				}
			})
		}
	}
}

// hk_task_events is on unless a repo sets it false.
func TestHKTaskEventsDefault(t *testing.T) {
	for text, want := range map[string]bool{"": true, "hk_task_events: true\n": true, "hk_task_events: false\n": false} {
		var r Repo
		if e := Decode(strings.NewReader("name: example/project\n"+text), &r); e != nil {
			t.Fatal(e)
		}
		if r.TaskEventsOn() != want {
			t.Fatalf("%q: on=%v", text, r.TaskEventsOn())
		}
	}
}

// The git mirror section is removed: a config that still sets daemon.mirror is
// refused at load, and the error names the key.
func TestMirrorConfigRefused(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	body := "version: 1\nhost: host-a\ndaemon:\n  mirror:\n    enabled: false\n"
	if err := os.WriteFile(path, []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
	_, err := Load(path)
	if err == nil || !strings.Contains(err.Error(), "mirror") {
		t.Fatalf("daemon.mirror was not refused with an error naming the key: %v", err)
	}
}

func TestLoadWatchConfirmWindow(t *testing.T) {
	load := func(line string) (Config, error) {
		p := filepath.Join(t.TempDir(), "config.yaml")
		if err := os.WriteFile(p, []byte("version: 1\nhost: host-a\n"+line), 0600); err != nil {
			t.Fatal(err)
		}
		return Load(p)
	}
	t.Run("zero disables the window and loads", func(t *testing.T) {
		c, err := load("watch_confirm_window: 0\n")
		if err != nil {
			t.Fatalf("watch_confirm_window: 0 refused: %v", err)
		}
		if c.WatchConfirmWindow != "0" {
			t.Fatalf("window = %q", c.WatchConfirmWindow)
		}
	})
	t.Run("unset defaults to 30m", func(t *testing.T) {
		c, err := load("")
		if err != nil {
			t.Fatal(err)
		}
		if c.WatchConfirmWindow != "30m" {
			t.Fatalf("default window = %q", c.WatchConfirmWindow)
		}
	})
	t.Run("negative is refused", func(t *testing.T) {
		if _, err := load("watch_confirm_window: -1s\n"); err == nil {
			t.Fatal("negative window loaded")
		}
	})
}

// store.alert_lane decodes, and is the only key the store section takes.
func TestStoreAlertLaneDecodes(t *testing.T) {
	var c Config
	if e := Decode(strings.NewReader("store:\n  alert_lane: example-lane\n"), &c); e != nil {
		t.Fatal(e)
	}
	if c.Store.AlertLane != "example-lane" {
		t.Fatalf("alert_lane = %q", c.Store.AlertLane)
	}
	if e := Decode(strings.NewReader("store:\n  lane: example-lane\n"), &Config{}); e == nil {
		t.Fatal("an unknown store key must be refused")
	}
}
