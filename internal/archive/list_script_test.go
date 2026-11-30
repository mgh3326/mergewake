package archive

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

// statShim stands in for stat on PATH. Its first call deletes
// ARCHIVE_TEST_VANISH, a file find has listed but not yet stat'ed; a call
// naming ARCHIVE_TEST_FAIL exits 1; every other call runs the real stat.
const statShim = `#!/bin/sh
if [ -n "$ARCHIVE_TEST_VANISH" ] && [ -e "$ARCHIVE_TEST_VANISH" ]; then rm -f "$ARCHIVE_TEST_VANISH"; fi
for a; do if [ -n "$ARCHIVE_TEST_FAIL" ] && [ "$a" = "$ARCHIVE_TEST_FAIL" ]; then exit 1; fi; done
exec "$ARCHIVE_TEST_REAL_STAT" "$@"
`

func runListScript(t *testing.T, dir string) ([]File, error) {
	t.Helper()
	b, err := exec.Command("sh", "-c", listScript, "sh", dir).Output()
	if err != nil {
		return nil, err
	}
	return parseFiles(dir, b)
}

func TestListScriptSkipsFileRemovedBeforeStat(t *testing.T) {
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
	t.Setenv("ARCHIVE_TEST_FAIL", "")
	t.Setenv("ARCHIVE_TEST_VANISH", "")

	t.Run("removed-before-stat", func(t *testing.T) {
		dir := t.TempDir()
		write(t, filepath.Join(dir, "keep.txt"), "keep\n")
		write(t, filepath.Join(dir, "gone.txt"), "gone\n")
		t.Setenv("ARCHIVE_TEST_VANISH", "./gone.txt")
		files, err := runListScript(t, dir)
		if err != nil {
			t.Fatalf("listing failed for a file removed mid-listing: %v", err)
		}
		if len(files) != 1 || files[0].Path != "keep.txt" {
			t.Fatalf("files=%+v, want only keep.txt", files)
		}
	})

	t.Run("stat-fails-on-existing-file", func(t *testing.T) {
		dir := t.TempDir()
		write(t, filepath.Join(dir, "keep.txt"), "keep\n")
		write(t, filepath.Join(dir, "bad.txt"), "bad\n")
		t.Setenv("ARCHIVE_TEST_FAIL", "./bad.txt")
		if files, err := runListScript(t, dir); err == nil {
			t.Fatalf("listing succeeded on a partial listing: files=%+v", files)
		}
	})
}
