package config

import (
	"os"
	"path/filepath"
	"testing"
)

// pack_dir holds half-made files, so it is required with pack and may not be,
// hold or sit inside the synced folder.
func TestArchivePackKeys(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	const local = "enabled: true, drive_dir: /d/drive, "
	const remote = "enabled: true, archive_host: ops@mac.example, drive_dir: /Users/ops/drive, "
	for _, tt := range []struct {
		name, keys string
		pack       bool
		dir        string // the loaded pack_dir
		fail       bool
	}{
		{name: "no keys", keys: local},
		{name: "pack", keys: local + "pack: true, pack_dir: /d/work", pack: true, dir: "/d/work"},
		{name: "sibling with a shared prefix", keys: local + "pack: true, pack_dir: /d/drive-work", pack: true, dir: "/d/drive-work"},
		{name: "pack_dir without pack", keys: local + "pack_dir: /d/work", dir: "/d/work"},
		{name: "home", keys: "enabled: true, drive_dir: '~/Drive', pack: true, pack_dir: '~/work'", pack: true, dir: filepath.Join(home, "work")},
		{name: "remote host", keys: remote + "pack: true, pack_dir: /Users/ops/work", pack: true, dir: "/Users/ops/work"},
		{name: "without pack_dir", keys: local + "pack: true", fail: true},
		{name: "without pack_dir, archive off", keys: "pack: true", fail: true},
		{name: "relative", keys: local + "pack: true, pack_dir: work", fail: true},
		{name: "relative without pack", keys: local + "pack_dir: work", fail: true},
		{name: "equal", keys: local + "pack: true, pack_dir: /d/drive", fail: true},
		{name: "equal once cleaned", keys: local + "pack: true, pack_dir: /d/x/../drive/", fail: true},
		{name: "inside", keys: local + "pack: true, pack_dir: /d/drive/work", fail: true},
		{name: "around", keys: local + "pack: true, pack_dir: /d", fail: true},
		{name: "root", keys: local + "pack: true, pack_dir: /", fail: true},
		{name: "around after expansion", keys: "enabled: true, drive_dir: '~/Drive/jobs', pack: true, pack_dir: '~/Drive'", fail: true},
		{name: "remote home", keys: remote + "pack: true, pack_dir: '~/work'", fail: true},
		{name: "remote inside", keys: remote + "pack: true, pack_dir: /Users/ops/drive/work", fail: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			p := filepath.Join(t.TempDir(), "config.yaml")
			if err := os.WriteFile(p, []byte("version: 1\nhost: host-a\nreap:\n  archive: {"+tt.keys+"}\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			c, err := Load(p)
			if (err != nil) != tt.fail {
				t.Fatalf("err = %v, want failure %v", err, tt.fail)
			}
			if err != nil {
				return
			}
			if got := c.Reap.Archive; got.Pack != tt.pack || got.PackDir != tt.dir {
				t.Fatalf("pack = %v, pack_dir = %q", got.Pack, got.PackDir)
			}
		})
	}
}
