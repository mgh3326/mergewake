package archive

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/mergewake/internal/reap"
)

// With pack off, the Drive directory and the manifest are the bytes they were
// before the packed form: both expected texts below are this test's output on
// 7a687e2d, which the test compiles against unchanged.
func TestPackOffKeepsDriveAndManifestBytes(t *testing.T) {
	e := setup(t)
	dir := job(t, e.jobs, "wk-plain")
	a := archiver(e, "")
	p, err := a.Plan(context.Background(), reap.Host{Name: "h1", Jobs: e.jobs}, "wk-plain")
	if err != nil {
		t.Fatal(err)
	}
	res, err := a.Apply(context.Background(), p, time.Date(2026, 12, 31, 9, 0, 0, 0, time.UTC))
	if err != nil || !res.Deleted {
		t.Fatalf("res=%+v err=%v", res, err)
	}

	var tree strings.Builder
	err = filepath.WalkDir(e.drive, func(p string, d fs.DirEntry, err error) error {
		if err != nil || p == e.drive {
			return err
		}
		rel, err := filepath.Rel(e.drive, p)
		if err != nil {
			return err
		}
		switch {
		case d.IsDir():
			tree.WriteString(filepath.ToSlash(rel) + "/\n")
		case d.Name() == "manifest.json":
			// Its bytes are compared below.
			tree.WriteString(filepath.ToSlash(rel) + "\n")
		default:
			b, err := os.ReadFile(p)
			if err != nil {
				return err
			}
			sum := sha256.Sum256(b)
			tree.WriteString(filepath.ToSlash(rel) + " " + hex.EncodeToString(sum[:]) + "\n")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := tree.String(); got != plainTree {
		t.Errorf("drive directory:\n%s", got)
	}

	b, err := os.ReadFile(filepath.Join(res.Dest, "manifest.json"))
	if err != nil {
		t.Fatal(err)
	}
	// The source path and the directory's inode and birth time differ by run.
	got := strings.ReplaceAll(string(b), dir, "@job@")
	got = regexp.MustCompile(`(?m)^  "source_instance": "\d+:\d+",\n`).ReplaceAllString(got, "")
	if got != plainManifest {
		t.Errorf("manifest.json:\n%s", got)
	}
}

const plainTree = `.locks/
tasks/
tasks/2402/
tasks/2402/wk-plain/
tasks/2402/wk-plain/brief.md e97f4b00c2adea6196e192f025116d6b6bcb213175cd65c656d236d1a3163db8
tasks/2402/wk-plain/build/
tasks/2402/wk-plain/build/game.bin a2e659dacb4691e887ac0139f8893d04764ee197d70fb73d3190d56113d18e3e
tasks/2402/wk-plain/events/
tasks/2402/wk-plain/events/00001-job.claim.json 1f20fe2a5c8ae5cc5957750a635339d3a53d06c7555d408819043fd4721a8b1b
tasks/2402/wk-plain/events/00004-job.task_link.json 5a452cd4eab5a86d5c3d4deb601892208ffe2a359fee8f9e3e72ce3ecc53f29b
tasks/2402/wk-plain/events/00005-job.completed.json 44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a
tasks/2402/wk-plain/manifest.json
tasks/2402/wk-plain/notes with space.md 96faa18568f8de6d2be0927265d4f317324564b41ca02188ba5430234a87860d
tasks/2402/wk-plain/report.md d2f56516fd6c35644826ae6f1876a47870b7fa19acedac3e52fb6f2a94aa2624
`

const plainManifest = `{
  "version": 2,
  "job": "wk-plain",
  "host": "h1",
  "task": "2402",
  "source": "@job@",
  "archived_at": "2026-12-31T09:00:00Z",
  "files": [
    {
      "path": "brief.md",
      "size": 8,
      "sha256": "e97f4b00c2adea6196e192f025116d6b6bcb213175cd65c656d236d1a3163db8"
    },
    {
      "path": "build/game.bin",
      "size": 4096,
      "sha256": "a2e659dacb4691e887ac0139f8893d04764ee197d70fb73d3190d56113d18e3e"
    },
    {
      "path": "events/00001-job.claim.json",
      "size": 26,
      "sha256": "1f20fe2a5c8ae5cc5957750a635339d3a53d06c7555d408819043fd4721a8b1b"
    },
    {
      "path": "events/00004-job.task_link.json",
      "size": 53,
      "sha256": "5a452cd4eab5a86d5c3d4deb601892208ffe2a359fee8f9e3e72ce3ecc53f29b"
    },
    {
      "path": "events/00005-job.completed.json",
      "size": 2,
      "sha256": "44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a"
    },
    {
      "path": "notes with space.md",
      "size": 7,
      "sha256": "96faa18568f8de6d2be0927265d4f317324564b41ca02188ba5430234a87860d"
    },
    {
      "path": "report.md",
      "size": 9,
      "sha256": "d2f56516fd6c35644826ae6f1876a47870b7fa19acedac3e52fb6f2a94aa2624"
    }
  ],
  "total_bytes": 4201,
  "excluded": [
    ".env.local",
    "API_KEY.json",
    "certs/server.pem",
    "gh_token.txt",
    "keys/notes.md"
  ],
  "excluded_entries": [
    {
      "path": ".env.local",
      "reason": "credential-path"
    },
    {
      "path": "API_KEY.json",
      "reason": "credential-path"
    },
    {
      "path": "certs/server.pem",
      "reason": "credential-path"
    },
    {
      "path": "gh_token.txt",
      "reason": "credential-path"
    },
    {
      "path": "keys/notes.md",
      "reason": "credential-path"
    },
    {
      "path": "link.md",
      "reason": "non-regular"
    }
  ],
  "skipped": [
    "link.md"
  ],
  "appledouble": []
}
`

// damagesCopy changes one Drive file as soon as the copy has written it.
type damagesCopy struct {
	reap.Runner
	path string
}

func (r damagesCopy) Run(ctx context.Context, name string, args []string, input, dir string) ([]byte, error) {
	out, err := r.Runner.Run(ctx, name, args, input, dir)
	if err != nil {
		return out, err
	}
	if _, err := os.Stat(r.path); err != nil {
		return out, nil
	}
	return out, os.WriteFile(r.path, []byte("other bytes"), 0o644)
}

// A plain Drive copy that does not hash to the source keeps the folder and
// writes no manifest.
func TestPlainCopyThatDiffersKeepsTheFolder(t *testing.T) {
	e := setup(t)
	dir := job(t, e.jobs, "wk-plain")
	a := archiver(e, "")
	p, err := a.Plan(context.Background(), reap.Host{Name: "h1", Jobs: e.jobs}, "wk-plain")
	if err != nil {
		t.Fatal(err)
	}
	a.Runner = damagesCopy{Runner: a.Runner, path: filepath.Join(p.Dest, "build", "game.bin")}
	res, err := a.Apply(context.Background(), p, time.Now())
	if err == nil || res != nil || !strings.Contains(err.Error(), "verify build/game.bin: sha256 mismatch on drive copy") {
		t.Fatalf("Apply = %+v, %v", res, err)
	}
	if _, err := os.Stat(filepath.Join(dir, "build", "game.bin")); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(p.Dest, "manifest.json")); !os.IsNotExist(err) {
		t.Fatalf("manifest written: %v", err)
	}
}
