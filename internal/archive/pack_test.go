package archive

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/mergewake/internal/hktest"
	"github.com/mgh3326/mergewake/internal/reap"
)

// packArchiver is archiver with pack on and a pack_dir beside the jobs tree.
func packArchiver(e env, ssh string) *Archiver {
	a := archiver(e, ssh)
	a.Pack, a.PackDir = true, filepath.Join(filepath.Dir(e.jobs), "pack")
	return a
}

// packedJob adds to job the shapes a packed archive has to keep.
func packedJob(t *testing.T, jobs, name string) string {
	t.Helper()
	dir := job(t, jobs, name)
	write(t, filepath.Join(dir, "a", "b", "c", "deep.log"), "deep\n")
	write(t, filepath.Join(dir, "-leading-dash.txt"), "dash\n")
	write(t, filepath.Join(dir, "sub dir", "-also dash.md"), "# spaced and dashed\n")
	write(t, filepath.Join(dir, "empty.log"), "")
	write(t, filepath.Join(dir, "data", "result.json"), `{"ok":true}`)
	return dir
}

func planIn(t *testing.T, a *Archiver, jobs, name string) *Plan {
	t.Helper()
	p, err := a.Plan(context.Background(), reap.Host{Name: "h1", Jobs: jobs}, name)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

// filesBelow maps every non-directory entry below dir to the sha256 of its
// bytes; a dir that is not there has none.
func filesBelow(t *testing.T, dir string) map[string]string {
	t.Helper()
	out := map[string]string{}
	err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if errors.Is(err, fs.ErrNotExist) && p == dir {
			return nil
		}
		if err != nil || d.IsDir() {
			return err
		}
		rel, err := filepath.Rel(dir, p)
		if err != nil {
			return err
		}
		out[filepath.ToSlash(rel)] = fileSHA(t, p)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func fileSHA(t *testing.T, p string) string {
	t.Helper()
	b, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// entries names what is directly in dir; a dir that is not there is empty.
func entries(t *testing.T, dir string) []string {
	t.Helper()
	list, err := os.ReadDir(dir)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		t.Fatal(err)
	}
	var out []string
	for _, x := range list {
		out = append(out, x.Name())
	}
	return out
}

// packedOnly fails unless dest holds exactly the packed file and the manifest.
func packedOnly(t *testing.T, dest string) {
	t.Helper()
	if got := entries(t, dest); !slices.Equal(got, []string{"job.tar.gz", "manifest.json"}) {
		t.Fatalf("destination holds %q", got)
	}
}

// noWork fails if a work directory is left in pack_dir.
func noWork(t *testing.T, a *Archiver) {
	t.Helper()
	if got := entries(t, a.PackDir); len(got) != 0 {
		t.Fatalf("pack_dir holds %q", got)
	}
}

func driveManifestOf(t *testing.T, dest string) manifest {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(dest, "manifest.json"))
	if err != nil {
		t.Fatal(err)
	}
	var m manifest
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatal(err)
	}
	return m
}

func wantSkip(t *testing.T, err error, reason string) {
	t.Helper()
	var s *Skip
	if !errors.As(err, &s) || s.Reason != reason {
		t.Fatalf("err = %v, want skip %s", err, reason)
	}
}

// afterRunner runs after once, when the first command match accepts has
// succeeded.
type afterRunner struct {
	reap.Runner
	match func(name string, args []string) bool
	after func(args []string) error
	ran   bool
}

func (r *afterRunner) Run(ctx context.Context, name string, args []string, input, dir string) ([]byte, error) {
	out, err := r.Runner.Run(ctx, name, args, input, dir)
	if err == nil && !r.ran && r.match(name, args) {
		r.ran = true
		if err := r.after(args); err != nil {
			return nil, err
		}
	}
	return out, err
}

// makesPack matches the command that makes job.tar.gz; its last argument is the
// file.
func makesPack(name string, args []string) bool {
	return name == "env" && slices.Contains(args, "-czf")
}

// copiesPack matches the copy of job.tar.gz to the Drive; args[5] is the
// .partial file it writes.
func copiesPack(name string, args []string) bool {
	return name == "sh" && len(args) > 1 && strings.Contains(args[1], `cp "$1" "$3"`)
}

// scripted answers the commands match accepts itself.
type scripted struct {
	reap.Runner
	match  func(name string, args []string) bool
	answer func(ctx context.Context) ([]byte, error)
}

func (r scripted) Run(ctx context.Context, name string, args []string, input, dir string) ([]byte, error) {
	if r.match(name, args) {
		return r.answer(ctx)
	}
	return r.Runner.Run(ctx, name, args, input, dir)
}

// restoreCommands is the shell block docs/config.md gives for a restore.
func restoreCommands(t *testing.T) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("..", "..", "docs", "config.md"))
	if err != nil {
		t.Fatal(err)
	}
	_, after, found := strings.Cut(string(b), "##### 묶음 복원")
	_, block, opened := strings.Cut(after, "```sh\n")
	block, _, closed := strings.Cut(block, "```")
	if !found || !opened || !closed {
		t.Fatal("docs/config.md has no restore block")
	}
	return block
}

// restore runs the documented commands on dest, with check as the checksum
// command, and returns the directory they filled.
func restore(t *testing.T, dest, check string) string {
	t.Helper()
	to := filepath.Join(t.TempDir(), "restored")
	var lines []string
	for _, line := range strings.Split(restoreCommands(t), "\n") {
		switch {
		case strings.HasPrefix(line, "job="):
			line = "job='" + dest + "'"
		case strings.HasPrefix(line, "new="):
			line = "new='" + to + "'"
		}
		lines = append(lines, strings.Replace(line, "sha256sum -c -", check, 1))
	}
	script := strings.Join(lines, "\n")
	if out, err := exec.Command("bash", "-euo", "pipefail", "-c", script).CombinedOutput(); err != nil {
		t.Fatalf("restore with %s: %v: %s\n%s", check, err, out, script)
	}
	return to
}

func TestArchivePackWritesTwoFilesThatRestoreEveryFile(t *testing.T) {
	for name, ssh := range map[string]string{"local": "", "ssh": "archive-mac"} {
		t.Run(name, func(t *testing.T) {
			e := setup(t)
			dir := packedJob(t, e.jobs, "wk-pack")
			source := filesBelow(t, dir)
			a := packArchiver(e, ssh)
			h := reap.Host{Name: "h1", Jobs: e.jobs}
			if ssh != "" {
				h.SSH = "node-b"
			}
			p, err := a.Plan(context.Background(), h, "wk-pack")
			if err != nil {
				t.Fatal(err)
			}
			line, err := json.Marshal(p)
			if err != nil || !p.Pack || !strings.Contains(string(line), `"pack":true`) {
				t.Fatalf("plan line %s: %v", line, err)
			}
			for _, name := range []string{"-leading-dash.txt", "a/b/c/deep.log", "empty.log", "notes with space.md", "sub dir/-also dash.md", "data/result.json"} {
				if !slices.Contains(p.Move, name) {
					t.Fatalf("%s is not planned: %q", name, p.Move)
				}
			}
			if !slices.Contains(p.Text, "data/result.json") || !slices.Contains(p.Text, "brief.md") {
				t.Fatalf("inspected = %q", p.Text)
			}
			res, err := a.Apply(context.Background(), p, time.Now())
			if err != nil {
				t.Fatal(err)
			}
			if _, err := os.Stat(dir); !res.Deleted || !os.IsNotExist(err) {
				t.Fatalf("source folder left: deleted=%v %v", res.Deleted, err)
			}
			packedOnly(t, res.Dest)
			noWork(t, a)
			checkPackRecord(t, e, p, res, source)
			for _, check := range []string{"sha256sum -c -", "shasum -a 256 -c -"} {
				if _, err := exec.LookPath(strings.Fields(check)[0]); err != nil {
					t.Logf("%s not available", check)
					continue
				}
				got := filesBelow(t, restore(t, res.Dest, check))
				if len(got) != len(p.Move) {
					t.Fatalf("restored %d files, planned %q", len(got), p.Move)
				}
				for _, name := range p.Move {
					if got[name] != source[name] {
						t.Fatalf("%s restored as %q, source %q", name, got[name], source[name])
					}
				}
			}
		})
	}
}

// checkPackRecord checks what the manifest, the result and hk say about a
// packed job.
func checkPackRecord(t *testing.T, e env, p *Plan, res *Result, source map[string]string) {
	t.Helper()
	packed := filepath.Join(res.Dest, "job.tar.gz")
	info, err := os.Stat(packed)
	if err != nil {
		t.Fatal(err)
	}
	sum := fileSHA(t, packed)
	m := driveManifestOf(t, res.Dest)
	if m.Version != 3 || m.Pack == nil || *m.Pack != (packFile{Name: "job.tar.gz", Bytes: info.Size(), SHA256: sum}) {
		t.Fatalf("manifest version %d pack %+v, file %d %s", m.Version, m.Pack, info.Size(), sum)
	}
	if res.PackBytes != info.Size() || res.PackSHA256 != sum || res.Files != len(p.Move) || res.Bytes != p.Bytes {
		t.Fatalf("result %+v", res)
	}
	var names []string
	for _, f := range m.Files {
		names = append(names, f.Path)
		if f.SHA256 != source[f.Path] {
			t.Fatalf("%s: manifest sha256 %s, source %s", f.Path, f.SHA256, source[f.Path])
		}
	}
	if !slices.Equal(names, p.Move) {
		t.Fatalf("manifest files %q, planned %q", names, p.Move)
	}
	line := "pack: job.tar.gz " + strconv.FormatInt(info.Size(), 10) + " bytes sha256 " + sum + "\n"
	if note := e.comment(2402); !strings.Contains(note, line) {
		t.Fatalf("task comment lacks %q:\n%s", line, note)
	}
	if doc := e.hk.Documents()["archive/2402/"+p.Job]; !strings.Contains(doc.Body, line) {
		t.Fatalf("hk note lacks %q:\n%s", line, doc.Body)
	}
}

// publishedPacked leaves a job archived and recorded whose delete failed.
func publishedPacked(t *testing.T, e env, a *Archiver, name string) (dir string, p *Plan) {
	t.Helper()
	dir = job(t, e.jobs, name)
	p = planIn(t, a, e.jobs, name)
	e.run.failRm = true
	res, err := a.Apply(context.Background(), p, time.Now())
	if err == nil || res == nil || res.Manifest == "" || res.Deleted {
		t.Fatalf("published, undeleted archive: res=%+v err=%v", res, err)
	}
	e.run.failRm = false
	return dir, p
}

func TestArchivePackResumeNeedsTheRecordedFile(t *testing.T) {
	rewrite := func(change func(b []byte) []byte) func(t *testing.T, packed string) {
		return func(t *testing.T, packed string) {
			b, err := os.ReadFile(packed)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(packed, change(b), 0o644); err != nil {
				t.Fatal(err)
			}
		}
	}
	for name, tc := range map[string]struct {
		damage func(t *testing.T, packed string)
		keyOff bool
		kept   bool
	}{
		"intact":          {},
		"intact, key off": {keyOff: true},
		"missing": {kept: true, damage: func(t *testing.T, packed string) {
			if err := os.Remove(packed); err != nil {
				t.Fatal(err)
			}
		}},
		"missing, key off": {kept: true, keyOff: true, damage: func(t *testing.T, packed string) {
			if err := os.Remove(packed); err != nil {
				t.Fatal(err)
			}
		}},
		"a symlink to the same bytes": {kept: true, damage: func(t *testing.T, packed string) {
			if err := linkInPlace(packed, filepath.Join(t.TempDir(), "elsewhere")); err != nil {
				t.Fatal(err)
			}
		}},
		"shorter": {kept: true, damage: rewrite(func(b []byte) []byte { return b[:len(b)-1] })},
		"changed": {kept: true, damage: rewrite(func(b []byte) []byte { b[len(b)/2] ^= 1; return b })},
	} {
		t.Run(name, func(t *testing.T) {
			e := setup(t)
			a := packArchiver(e, "")
			dir, first := publishedPacked(t, e, a, "wk-resume")
			if tc.damage != nil {
				tc.damage(t, filepath.Join(first.Dest, "job.tar.gz"))
			}
			a.Pack = !tc.keyOff
			p := planIn(t, a, e.jobs, "wk-resume")
			// With the key off the plan line says nothing new; the manifest
			// still decides what the resume reads.
			if !p.Resume || p.Pack == tc.keyOff {
				t.Fatalf("resume %v pack %v", p.Resume, p.Pack)
			}
			res, err := a.Apply(context.Background(), p, time.Now())
			if !tc.kept {
				if err != nil || !res.Deleted || res.PackSHA256 == "" {
					t.Fatalf("res=%+v err=%v", res, err)
				}
				packedOnly(t, p.Dest)
				return
			}
			wantSkip(t, err, "drive-dir-exists")
			if res == nil || res.Deleted {
				t.Fatalf("res=%+v", res)
			}
			if _, err := os.Stat(filepath.Join(dir, "report.md")); err != nil {
				t.Fatal("source folder deleted without its packed file")
			}
		})
	}
}

func TestArchivePackResumeReadIsBounded(t *testing.T) {
	e := setup(t)
	a := packArchiver(e, "")
	dir, _ := publishedPacked(t, e, a, "wk-slow")
	p := planIn(t, a, e.jobs, "wk-slow")
	a.DriveReadTimeout = 20 * time.Millisecond
	a.Runner = scripted{
		Runner: e.run,
		match: func(name string, args []string) bool {
			return name == "sh" && len(args) > 3 && args[1] == fileSumScript && strings.HasSuffix(args[3], "/job.tar.gz")
		},
		answer: func(ctx context.Context) ([]byte, error) { <-ctx.Done(); return nil, ctx.Err() },
	}
	res, err := a.Apply(context.Background(), p, time.Now())
	wantSkip(t, err, "drive-read-timeout")
	if res != nil {
		t.Fatalf("res=%+v: a result would record the skip as a conflict", res)
	}
	if _, err := os.Stat(filepath.Join(dir, "report.md")); err != nil {
		t.Fatal("source folder deleted")
	}
}

// The first case of the table that applies decides the form. Case 2 with a
// packed manifest and case 1 with one are also in the resume test above.
func TestArchivePackWhichJobs(t *testing.T) {
	plain := func(t *testing.T, a *Archiver, p *Plan, res *Result) {
		t.Helper()
		if p.Pack || res.PackSHA256 != "" || res.PackBytes != 0 {
			t.Fatalf("plan pack %v, result %+v", p.Pack, res)
		}
		if m := driveManifestOf(t, p.Dest); m.Version != 2 || m.Pack != nil {
			t.Fatalf("manifest version %d pack %+v", m.Version, m.Pack)
		}
		if got := entries(t, p.Dest); slices.Contains(got, "job.tar.gz") {
			t.Fatalf("destination holds %q", got)
		}
		if len(p.Move) > 0 {
			if _, err := os.Stat(filepath.Join(p.Dest, "report.md")); err != nil {
				t.Fatal(err)
			}
		}
		noWork(t, a)
	}
	packed := func(t *testing.T, a *Archiver, p *Plan, res *Result) {
		t.Helper()
		if !p.Pack || res.PackSHA256 == "" {
			t.Fatalf("plan pack %v, result %+v", p.Pack, res)
		}
		packedOnly(t, p.Dest)
		noWork(t, a)
	}
	apply := func(t *testing.T, a *Archiver, e env, name string, check func(*testing.T, *Archiver, *Plan, *Result)) {
		t.Helper()
		p := planIn(t, a, e.jobs, name)
		res, err := a.Apply(context.Background(), p, time.Now())
		if err != nil || !res.Deleted {
			t.Fatalf("res=%+v err=%v", res, err)
		}
		check(t, a, p, res)
	}

	t.Run("1 pack off", func(t *testing.T) {
		e := setup(t)
		job(t, e.jobs, "wk-off")
		a := packArchiver(e, "")
		a.Pack = false
		apply(t, a, e, "wk-off", plain)
		if _, err := os.Stat(a.PackDir); !os.IsNotExist(err) {
			t.Fatalf("pack_dir used with pack off: %v", err)
		}
	})
	t.Run("2 finished plain manifest with the key on", func(t *testing.T) {
		e := setup(t)
		a := packArchiver(e, "")
		a.Pack = false
		publishedPacked(t, e, a, "wk-was-plain")
		a.Pack = true
		p := planIn(t, a, e.jobs, "wk-was-plain")
		if !p.Resume {
			t.Fatalf("plan %+v", p)
		}
		res, err := a.Apply(context.Background(), p, time.Now())
		if err != nil || !res.Deleted {
			t.Fatalf("res=%+v err=%v", res, err)
		}
		plain(t, a, p, res)
	})
	t.Run("2 finished packed manifest before a media_keep name", func(t *testing.T) {
		e := setup(t)
		a := packArchiver(e, "")
		publishedPacked(t, e, a, "wk-was-packed")
		a.MediaKeep = []string{"wk-was-*"}
		apply(t, a, e, "wk-was-packed", packed)
	})
	t.Run("3 nothing to copy", func(t *testing.T) {
		e := setup(t)
		dir := filepath.Join(e.jobs, "wk-nothing")
		write(t, filepath.Join(dir, "events", "00004-token-job.task_link.json"), `{"payload":{"task_id":9}}`)
		finishJob(t, dir)
		a := packArchiver(e, "")
		a.DriveMaxFileBytes = 1
		apply(t, a, e, "wk-nothing", plain)
		if got := entries(t, filepath.Join(e.drive, "tasks", "9", "wk-nothing")); !slices.Equal(got, []string{"manifest.json"}) {
			t.Fatalf("destination holds %q", got)
		}
	})
	// A plain copy of such a job can leave a loose file of that name in the
	// destination, where a pack would overwrite or remove it.
	for _, name := range []string{packName, packPartialName, "Job.tar.gz", "JOB.TAR.GZ.PARTIAL"} {
		t.Run("4 a root file named "+name, func(t *testing.T) {
			e := setup(t)
			write(t, filepath.Join(job(t, e.jobs, "wk-named"), name), "the job's own\n")
			a := packArchiver(e, "")
			p := planIn(t, a, e.jobs, "wk-named")
			res, err := a.Apply(context.Background(), p, time.Now())
			if err != nil || !res.Deleted || p.Pack || res.PackSHA256 != "" {
				t.Fatalf("plan pack %v, res=%+v err=%v", p.Pack, res, err)
			}
			if b, err := os.ReadFile(filepath.Join(p.Dest, name)); err != nil || string(b) != "the job's own\n" {
				t.Fatalf("%s on the Drive = %q, %v", name, b, err)
			}
			if m := driveManifestOf(t, p.Dest); m.Version != 2 || m.Pack != nil {
				t.Fatalf("manifest version %d pack %+v", m.Version, m.Pack)
			}
			noWork(t, a)
		})
	}
	t.Run("4 nested name", func(t *testing.T) {
		e := setup(t)
		write(t, filepath.Join(job(t, e.jobs, "wk-sub"), "sub", "Job.tar.gz"), "nested")
		apply(t, packArchiver(e, ""), e, "wk-sub", packed)
	})
	t.Run("5 media_keep", func(t *testing.T) {
		e := setup(t)
		job(t, e.jobs, "wk-look")
		a := packArchiver(e, "")
		a.MediaKeep = []string{"wk-lo*"}
		apply(t, a, e, "wk-look", plain)
	})
	t.Run("5 KEEP-WHOLE", func(t *testing.T) {
		e := setup(t)
		write(t, filepath.Join(job(t, e.jobs, "wk-whole"), "KEEP-WHOLE"), "")
		apply(t, packArchiver(e, ""), e, "wk-whole", plain)
	})
	t.Run("6 job.tar.gz below the root", func(t *testing.T) {
		e := setup(t)
		write(t, filepath.Join(job(t, e.jobs, "wk-inner"), "sub", "job.tar.gz"), "inner\n")
		apply(t, packArchiver(e, ""), e, "wk-inner", packed)
	})
	t.Run("6 KEEP-WHOLE below the root", func(t *testing.T) {
		e := setup(t)
		write(t, filepath.Join(job(t, e.jobs, "wk-deep"), "sub", "KEEP-WHOLE"), "")
		apply(t, packArchiver(e, ""), e, "wk-deep", packed)
	})
	t.Run("6 no events", func(t *testing.T) {
		e := setup(t)
		write(t, filepath.Join(e.jobs, "wk-bare", "report.md"), "# report\n")
		apply(t, packArchiver(e, ""), e, "wk-bare", packed)
	})
}

// tarEntry is one member of a packed file a test rewrites.
type tarEntry struct {
	hdr  tar.Header
	body []byte
}

// repack rewrites the packed file with what change returns for its members.
func repack(file string, change func([]tarEntry) []tarEntry) error {
	b, err := os.ReadFile(file)
	if err != nil {
		return err
	}
	zr, err := gzip.NewReader(bytes.NewReader(b))
	if err != nil {
		return err
	}
	var list []tarEntry
	for tr := tar.NewReader(zr); ; {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		body, err := io.ReadAll(tr)
		if err != nil {
			return err
		}
		list = append(list, tarEntry{*hdr, body})
	}
	var out bytes.Buffer
	zw := gzip.NewWriter(&out)
	tw := tar.NewWriter(zw)
	for _, x := range change(list) {
		hdr := &tar.Header{Name: x.hdr.Name, Typeflag: x.hdr.Typeflag, Linkname: x.hdr.Linkname, Mode: 0o644, Size: int64(len(x.body))}
		if err := tw.WriteHeader(hdr); err != nil {
			return err
		}
		if _, err := tw.Write(x.body); err != nil {
			return err
		}
	}
	if err := errors.Join(tw.Close(), zw.Close()); err != nil {
		return err
	}
	return os.WriteFile(file, out.Bytes(), 0o644)
}

// member applies change to the member holding the job file rel.
func member(rel string, change func(*tarEntry)) func([]tarEntry) []tarEntry {
	return func(list []tarEntry) []tarEntry {
		for i := range list {
			if strings.TrimPrefix(list[i].hdr.Name, "./") == rel {
				change(&list[i])
			}
		}
		return list
	}
}

// A packed file that does not unpack to exactly the source never reaches the
// Drive and never lets the source go.
func TestArchivePackReadBackRejectsAWrongFile(t *testing.T) {
	for name, tc := range map[string]struct {
		damage func(file string) error
		want   string // in the error
	}{
		"damaged": {func(file string) error {
			info, err := os.Stat(file)
			if err != nil {
				return err
			}
			return os.Truncate(file, info.Size()/2)
		}, "unpack job.tar.gz"},
		"lacks one": {func(file string) error {
			return repack(file, func(list []tarEntry) []tarEntry {
				return slices.DeleteFunc(list, func(x tarEntry) bool { return strings.HasSuffix(x.hdr.Name, "report.md") })
			})
		}, "report.md is missing"},
		"one extra": {func(file string) error {
			return repack(file, func(list []tarEntry) []tarEntry {
				return append(list, tarEntry{tar.Header{Name: "./extra.txt", Typeflag: tar.TypeReg}, []byte("x")})
			})
		}, "extra.txt was not planned"},
		"one changed": {func(file string) error {
			return repack(file, member("build/game.bin", func(x *tarEntry) { x.body[0] = 'y' }))
		}, "build/game.bin: sha256 mismatch"},
		"one a link": {func(file string) error {
			return repack(file, member("report.md", func(x *tarEntry) {
				x.hdr.Typeflag, x.hdr.Linkname, x.body = tar.TypeSymlink, "brief.md", nil
			}))
		}, "report.md is not a regular file"},
	} {
		t.Run(name, func(t *testing.T) {
			e := setup(t)
			dir := job(t, e.jobs, "wk-bad")
			source := filesBelow(t, dir)
			a := packArchiver(e, "")
			p := planIn(t, a, e.jobs, "wk-bad")
			hook := &afterRunner{Runner: e.run, match: makesPack, after: func(args []string) error { return tc.damage(args[len(args)-1]) }}
			a.Runner = hook
			res, err := a.Apply(context.Background(), p, time.Now())
			if !hook.ran || err == nil || res != nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("hook %v res=%+v err=%v, want %q", hook.ran, res, err, tc.want)
			}
			if result, _ := Reason(err); result != "error" {
				t.Fatalf("recorded as %s", result)
			}
			if got := entries(t, p.Dest); len(got) != 0 {
				t.Fatalf("destination holds %q", got)
			}
			if got := filesBelow(t, dir); len(got) != len(source) {
				t.Fatalf("source folder changed: %v", got)
			}
			noWork(t, a)
		})
	}
}

func TestArchivePackDriveCopyMustMatch(t *testing.T) {
	e := setup(t)
	dir := job(t, e.jobs, "wk-drive")
	a := packArchiver(e, "")
	p := planIn(t, a, e.jobs, "wk-drive")
	hook := &afterRunner{Runner: e.run, match: copiesPack, after: func(args []string) error {
		f, err := os.OpenFile(args[5], os.O_APPEND|os.O_WRONLY, 0)
		if err != nil {
			return err
		}
		_, err = f.WriteString("x")
		return errors.Join(err, f.Close())
	}}
	a.Runner = hook
	res, err := a.Apply(context.Background(), p, time.Now())
	if !hook.ran || err == nil || res != nil || !strings.Contains(err.Error(), "sha256 mismatch on drive copy") {
		t.Fatalf("hook %v res=%+v err=%v", hook.ran, res, err)
	}
	if got := entries(t, p.Dest); len(got) != 0 {
		t.Fatalf("destination holds %q", got)
	}
	if _, err := os.Stat(filepath.Join(dir, "report.md")); err != nil {
		t.Fatal("source folder deleted")
	}
	noWork(t, a)
}

func TestArchivePackRetriesAfterFailedRecord(t *testing.T) {
	e := setup(t)
	dir := job(t, e.jobs, "wk-hk")
	a := packArchiver(e, "")
	e.hk.Fail("PUT /v1/documents/{key}", 503, "document_unavailable")
	p := planIn(t, a, e.jobs, "wk-hk")
	res, err := a.Apply(context.Background(), p, time.Now())
	if err == nil || res != nil || !strings.Contains(err.Error(), "hk archive document") {
		t.Fatalf("res=%+v err=%v", res, err)
	}
	if got := entries(t, p.Dest); !slices.Equal(got, []string{"job.tar.gz"}) {
		t.Fatalf("destination after the failure holds %q", got)
	}
	if _, err := os.Stat(filepath.Join(dir, "report.md")); err != nil {
		t.Fatal("source folder deleted")
	}
	noWork(t, a)

	e.hk = hktest.New(t) // hk answers again
	e.hk.SetTask(2402, `{"id":2402,"state":"merged","refs":{}}`)
	p = planIn(t, a, e.jobs, "wk-hk")
	res, err = a.Apply(context.Background(), p, time.Now())
	if err != nil || !res.Deleted {
		t.Fatalf("res=%+v err=%v", res, err)
	}
	packedOnly(t, p.Dest)
}

// An earlier plain copy that failed left loose files and no manifest: the pack
// is written beside them and nothing there is deleted.
func TestArchivePackBesideLooseFiles(t *testing.T) {
	e := setup(t)
	job(t, e.jobs, "wk-loose")
	a := packArchiver(e, "")
	p := planIn(t, a, e.jobs, "wk-loose")
	write(t, filepath.Join(p.Dest, "brief.md"), "half a copy\n")
	write(t, filepath.Join(p.Dest, "stray.bin"), "stray\n")
	res, err := a.Apply(context.Background(), p, time.Now())
	if err != nil || !res.Deleted {
		t.Fatalf("res=%+v err=%v", res, err)
	}
	if got := entries(t, p.Dest); !slices.Equal(got, []string{"brief.md", "job.tar.gz", "manifest.json", "stray.bin"}) {
		t.Fatalf("destination holds %q", got)
	}
}

// mv would put the packed file inside a directory of its name and report
// success, so a destination with one is refused.
func TestArchivePackRefusesADirectoryInItsPlace(t *testing.T) {
	e := setup(t)
	dir := job(t, e.jobs, "wk-dir")
	a := packArchiver(e, "")
	p := planIn(t, a, e.jobs, "wk-dir")
	write(t, filepath.Join(p.Dest, "job.tar.gz", "kept.txt"), "kept\n")
	res, err := a.Apply(context.Background(), p, time.Now())
	if err == nil || res != nil || !strings.Contains(err.Error(), "is a directory") {
		t.Fatalf("res=%+v err=%v", res, err)
	}
	if got := filesBelow(t, p.Dest); len(got) != 1 || got["job.tar.gz/kept.txt"] == "" {
		t.Fatalf("destination holds %v", got)
	}
	if _, err := os.Stat(filepath.Join(dir, "report.md")); err != nil {
		t.Fatal("source folder deleted")
	}
}

func TestArchivePackKeepsAChangedSource(t *testing.T) {
	for name, changed := range map[string]string{"inspected text": "report.md", "other file": "build/game.bin"} {
		t.Run(name, func(t *testing.T) {
			e := setup(t)
			dir := job(t, e.jobs, "wk-changed")
			a := packArchiver(e, "")
			p := planIn(t, a, e.jobs, "wk-changed")
			write(t, filepath.Join(dir, changed), "written after the plan\n")
			res, err := a.Apply(context.Background(), p, time.Now())
			wantSkip(t, err, "job-changed")
			if res != nil && res.Deleted {
				t.Fatalf("res=%+v", res)
			}
			if _, err := os.Stat(filepath.Join(dir, changed)); err != nil {
				t.Fatal("changed folder deleted")
			}
			noWork(t, a)
		})
	}
}

func TestArchivePackNeedsFreeSpace(t *testing.T) {
	e := setup(t)
	dir := job(t, e.jobs, "wk-full")
	a := packArchiver(e, "")
	p := planIn(t, a, e.jobs, "wk-full")
	var copies int
	a.Runner = &afterRunner{
		Runner: scripted{
			Runner: e.run,
			match:  func(name string, _ []string) bool { return name == "df" },
			answer: func(context.Context) ([]byte, error) {
				return []byte("Filesystem 1024-blocks Used Available Capacity Mounted on\n/dev/x 2000000 1000000 1000000 50% /\n"), nil
			},
		},
		match: func(name string, _ []string) bool { return name == "bash" || name == "env" },
		after: func([]string) error { copies++; return nil },
	}
	res, err := a.Apply(context.Background(), p, time.Now())
	wantSkip(t, err, "pack-no-space")
	if res != nil || copies != 0 {
		t.Fatalf("res=%+v copies=%d", res, copies)
	}
	if got := entries(t, p.Dest); len(got) != 0 {
		t.Fatalf("destination holds %q", got)
	}
	if _, err := os.Stat(filepath.Join(dir, "report.md")); err != nil {
		t.Fatal("source folder deleted")
	}
	noWork(t, a)
}

// The bound is three times the job's bytes plus 1 GiB, in df's KiB blocks.
func TestPackSpaceBound(t *testing.T) {
	const size = 1000
	need := int64((3*size + 1<<30 + 1023) / 1024)
	line := func(free int64) string {
		return "Filesystem 1024-blocks Used Available Capacity Mounted on\n" +
			"map auto home 99999999 1 " + strconv.FormatInt(free, 10) + " 1% /Volumes/a disk\n"
	}
	for name, tc := range map[string]struct {
		out  string
		skip bool
		bad  bool
	}{
		"enough":      {out: line(need)},
		"one short":   {out: line(need - 1), skip: true},
		"none":        {out: line(0), skip: true},
		"no capacity": {out: "h\n/dev/x 9999999 1 9999999 - /\n"},
		"unreadable":  {out: "df: nothing\n", bad: true},
	} {
		a := &Archiver{Runner: stubRunner(tc.out), PackDir: "/x"}
		err := a.packSpace(context.Background(), size)
		var s *Skip
		if errors.As(err, &s) != tc.skip || (err != nil) != (tc.skip || tc.bad) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestArchivePackRemovesOnlyItsOwnLeftovers(t *testing.T) {
	e := setup(t)
	job(t, e.jobs, "wk-left")
	a := packArchiver(e, "")
	p := planIn(t, a, e.jobs, "wk-left")
	sum := sha256.Sum256([]byte(p.Dest))
	mine := "pack-" + hex.EncodeToString(sum[:])[:16]
	write(t, filepath.Join(a.PackDir, mine+".dead01", "in", "half.bin"), "half\n")
	write(t, filepath.Join(a.PackDir, "pack-0000000000000000.other1", "in", "half.bin"), "half\n")
	var work []string
	a.Runner = &afterRunner{Runner: e.run, match: makesPack, after: func([]string) error {
		work = entries(t, a.PackDir)
		return nil
	}}
	if res, err := a.Apply(context.Background(), p, time.Now()); err != nil || !res.Deleted {
		t.Fatalf("res=%+v err=%v", res, err)
	}
	if len(work) != 2 || work[0] != "pack-0000000000000000.other1" || !strings.HasPrefix(work[1], mine+".") || work[1] == mine+".dead01" {
		t.Fatalf("work directories during the run = %q", work)
	}
	if got := entries(t, a.PackDir); !slices.Equal(got, []string{"pack-0000000000000000.other1"}) {
		t.Fatalf("pack_dir holds %q", got)
	}
}

func TestArchivePackRemovesWorkAfterCancel(t *testing.T) {
	e := setup(t)
	dir := job(t, e.jobs, "wk-cancel")
	a := packArchiver(e, "")
	p := planIn(t, a, e.jobs, "wk-cancel")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	hook := &afterRunner{Runner: e.run, match: makesPack, after: func([]string) error { cancel(); return nil }}
	a.Runner = hook
	res, err := a.Apply(ctx, p, time.Now())
	if !hook.ran || err == nil || res != nil {
		t.Fatalf("hook %v res=%+v err=%v", hook.ran, res, err)
	}
	if _, err := os.Stat(filepath.Join(dir, "report.md")); err != nil {
		t.Fatal("source folder deleted")
	}
	noWork(t, a)
}

// A work directory that cannot be removed is logged; the job is still archived.
func TestArchivePackFailedCleanupKeepsTheResult(t *testing.T) {
	e := setup(t)
	job(t, e.jobs, "wk-stuck")
	a := packArchiver(e, "")
	p := planIn(t, a, e.jobs, "wk-stuck")
	a.Runner = scripted{
		Runner: e.run,
		match: func(name string, args []string) bool {
			return name == "sh" && len(args) > 1 && args[1] == `[ ! -d "$1" ] || rm -rf "$1"`
		},
		answer: func(context.Context) ([]byte, error) { return nil, errors.New("device busy") },
	}
	res, err := a.Apply(context.Background(), p, time.Now())
	if err != nil || !res.Deleted || res.PackSHA256 == "" {
		t.Fatalf("res=%+v err=%v", res, err)
	}
	if got := entries(t, a.PackDir); len(got) != 1 {
		t.Fatalf("pack_dir holds %q", got)
	}
}

func TestArchivePackResumeLeftovers(t *testing.T) {
	for _, mode := range []string{"normal", "off", "missing", "refused", "retry", "busy", "unreadable"} {
		t.Run(mode, func(t *testing.T) {
			e := setup(t)
			a := packArchiver(e, "")
			dir, first := publishedPacked(t, e, a, "wk-left")
			a.Pack = mode != "off"
			sum := sha256.Sum256([]byte(first.Dest))
			prefix := "pack-" + hex.EncodeToString(sum[:])[:16] + "."
			if mode == "missing" {
				if err := os.Remove(a.PackDir); err != nil {
					t.Fatal(err)
				}
			} else {
				for _, name := range []string{prefix + "a", prefix + "b", "pack-0000000000000000.other"} {
					write(t, filepath.Join(a.PackDir, name, "copy"), "keep")
				}
				if err := os.Symlink(filepath.Join(a.PackDir, "pack-0000000000000000.other"), filepath.Join(a.PackDir, prefix+"link")); err != nil {
					t.Fatal(err)
				}
			}
			if mode == "refused" {
				write(t, filepath.Join(first.Dest, packName), "changed")
			}
			apply := func() (*Result, error) {
				return a.Apply(context.Background(), planIn(t, a, e.jobs, "wk-left"), time.Now())
			}
			switch mode {
			case "retry", "refused", "busy", "unreadable":
				var release func()
				switch mode {
				case "retry":
					a.Runner = scripted{Runner: e.run, match: func(name string, args []string) bool {
						return name == "sh" && len(args) > 1 && args[1] == packWorkScript
					}, answer: func(context.Context) ([]byte, error) { return nil, errors.New("device busy") }}
				case "busy":
					var err error
					release, err = a.claim(context.Background(), first.Dest)
					if err != nil {
						t.Fatal(err)
					}
				case "unreadable":
					if err := os.Chmod(a.PackDir, 0o300); err != nil {
						t.Fatal(err)
					}
					defer os.Chmod(a.PackDir, 0o700)
					if _, err := os.ReadDir(a.PackDir); !os.IsPermission(err) {
						t.Skip("requires a user subject to directory permissions")
					}
				}
				res, err := apply()
				switch mode {
				case "busy":
					release()
					wantSkip(t, err, "archive-lock-busy")
				case "unreadable":
					if err := os.Chmod(a.PackDir, 0o700); err != nil {
						t.Fatal(err)
					}
				case "refused":
					wantSkip(t, err, "drive-dir-exists")
				}
				if err == nil || (res != nil && res.Deleted) || len(entries(t, a.PackDir)) != 4 {
					t.Fatalf("res=%+v err=%v work=%v", res, err, entries(t, a.PackDir))
				}
				if _, err := os.Stat(dir); err != nil {
					t.Fatal(err)
				}
				if mode == "refused" {
					return
				}
				a.Runner = e.run
			}
			if res, err := apply(); err != nil || !res.Deleted {
				t.Fatalf("res=%+v err=%v", res, err)
			}
			if _, err := os.Stat(dir); !os.IsNotExist(err) {
				t.Fatalf("source remains: %v", err)
			}
			if mode == "missing" {
				if _, err := os.Stat(a.PackDir); !os.IsNotExist(err) {
					t.Fatalf("pack_dir created: %v", err)
				}
			} else if got := entries(t, a.PackDir); !slices.Equal(got, []string{"pack-0000000000000000.other", prefix + "link"}) {
				t.Fatalf("pack_dir holds %q", got)
			}
		})
	}
}

func TestArchivePackPhysicalPaths(t *testing.T) {
	for _, mode := range []string{"inside", "missing child", "contains", "outside", "case"} {
		t.Run(mode, func(t *testing.T) {
			e := setup(t)
			a := packArchiver(e, "")
			dir := job(t, e.jobs, "wk-path")
			root := t.TempDir()
			target := filepath.Join(e.drive, "inside")
			switch mode {
			case "contains":
				target = root
				a.DriveDir = filepath.Join(root, "drive")
			case "outside":
				target = root
			case "case":
				target = e.drive
			}
			write(t, filepath.Join(target, "keep"), "keep")
			if mode == "case" {
				a.PackDir = filepath.Join(filepath.Dir(e.drive), "DRIVE")
				if _, err := os.Stat(a.PackDir); os.IsNotExist(err) {
					t.Skip("case-sensitive filesystem")
				}
			} else if err := os.Symlink(target, a.PackDir); err != nil {
				t.Fatal(err)
			}
			if mode == "missing child" {
				a.PackDir = filepath.Join(a.PackDir, "missing", "work")
			}
			p := planIn(t, a, e.jobs, "wk-path")
			before, drive := entries(t, target), entries(t, a.DriveDir)
			res, err := a.Apply(context.Background(), p, time.Now())
			if mode == "outside" {
				if err != nil || !res.Deleted || res.PackSHA256 == "" {
					t.Fatalf("res=%+v err=%v", res, err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), "pack_dir") || !strings.Contains(err.Error(), "drive_dir") {
				t.Fatalf("expected overlap error, got %+v %v", res, err)
			}
			if _, err := os.Stat(dir); err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(before, entries(t, target)) || !slices.Equal(drive, entries(t, a.DriveDir)) {
				t.Fatalf("changed listings: %v %v", entries(t, target), entries(t, a.DriveDir))
			}
		})
	}
}

// The shell walks through a symlink before .., while path.Join cleans ..
// before accessing the filesystem. The check must use the same root as Apply.
func TestArchivePackChecksTheJoinedDriveRoot(t *testing.T) {
	e := setup(t)
	a := packArchiver(e, "")
	dir := job(t, e.jobs, "wk-clean")
	other := t.TempDir()
	link := filepath.Join(filepath.Dir(e.drive), "link")
	if err := os.Mkdir(filepath.Join(other, "child"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(other, "child"), link); err != nil {
		t.Fatal(err)
	}
	a.DriveDir = link + "/../" + filepath.Base(e.drive)
	write(t, filepath.Join(other, filepath.Base(e.drive), "keep"), "other")
	write(t, filepath.Join(e.drive, "keep"), "drive")
	if err := os.Symlink(e.drive, a.PackDir); err != nil {
		t.Fatal(err)
	}
	p := planIn(t, a, e.jobs, "wk-clean")
	sum := sha256.Sum256([]byte(p.Dest))
	leaf := "pack-" + hex.EncodeToString(sum[:])[:16] + ".saved"
	sentinel := filepath.Join(e.drive, leaf, "keep")
	write(t, sentinel, "saved")
	before := entries(t, e.drive)
	res, err := a.Apply(context.Background(), p, time.Now())
	if b, readErr := os.ReadFile(sentinel); readErr != nil || string(b) != "saved" {
		t.Fatalf("sentinel = %q, %v", b, readErr)
	}
	if err == nil || !strings.Contains(err.Error(), "pack_dir") || !strings.Contains(err.Error(), "drive_dir") {
		t.Fatalf("expected overlap error, got %+v %v", res, err)
	}
	if got := entries(t, e.drive); !slices.Equal(got, before) {
		t.Fatalf("Drive changed from %v to %v", before, got)
	}
	if _, err := os.Stat(dir); err != nil {
		t.Fatal(err)
	}
}

func TestArchivePackResumeChecksPathsBeforeClaim(t *testing.T) {
	e := setup(t)
	a := packArchiver(e, "")
	dir, first := publishedPacked(t, e, a, "wk-claim")
	if err := os.Remove(filepath.Join(e.drive, ".locks")); err != nil {
		t.Fatal(err)
	}
	a.Pack = false
	a.PackDir = filepath.Join(t.TempDir(), "alias")
	if err := os.Symlink(first.Dest, a.PackDir); err != nil {
		t.Fatal(err)
	}
	p := planIn(t, a, e.jobs, "wk-claim")
	if !p.Resume || p.Pack {
		t.Fatalf("resume=%v pack=%v", p.Resume, p.Pack)
	}
	before := entries(t, e.drive)
	res, err := a.Apply(context.Background(), p, time.Now())
	if err == nil || !strings.Contains(err.Error(), "pack_dir") || !strings.Contains(err.Error(), "drive_dir") {
		t.Fatalf("expected overlap error, got %+v %v", res, err)
	}
	if got := entries(t, e.drive); !slices.Equal(got, before) {
		t.Fatalf("Drive changed from %v to %v", before, got)
	}
	if _, err := os.Stat(dir); err != nil {
		t.Fatal(err)
	}
}

func sourceKeptWithoutManifest(t *testing.T, dir, dest string) {
	t.Helper()
	if _, err := os.Stat(filepath.Join(dir, "report.md")); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dest, "manifest.json")); !os.IsNotExist(err) {
		t.Fatalf("manifest written: %v", err)
	}
}

// Let the real rename run against a directory created after the initial check.
func TestArchivePackRefusesADirectoryMadeBeforeTheRename(t *testing.T) {
	for _, mode := range []string{"empty", "different", "identical", "hardlink"} {
		t.Run(mode, func(t *testing.T) {
			e := setup(t)
			dir := packedJob(t, e.jobs, "wk-pack")
			a := packArchiver(e, "")
			p := planIn(t, a, e.jobs, "wk-pack")
			final := filepath.Join(p.Dest, packName)
			partial := filepath.Join(p.Dest, packPartialName)
			nested := filepath.Join(final, packPartialName)
			var before map[string]string
			var original os.FileInfo
			hook := &afterRunner{Runner: e.run, match: copiesPack, after: func([]string) error {
				if err := os.Mkdir(final, 0o755); err != nil {
					return err
				}
				switch mode {
				case "different":
					write(t, nested, "other")
				case "identical":
					b, err := os.ReadFile(partial)
					if err != nil {
						return err
					}
					write(t, nested, string(b))
				case "hardlink":
					if err := os.Link(partial, nested); err != nil {
						return err
					}
				}
				if mode != "empty" {
					write(t, filepath.Join(final, "keep"), "keep")
					var err error
					original, err = os.Stat(nested)
					if err != nil {
						return err
					}
				}
				before = filesBelow(t, final)
				return nil
			}}
			a.Runner = hook
			res, err := a.Apply(context.Background(), p, time.Now())
			if !hook.ran || err == nil || res != nil {
				t.Fatalf("hook=%v Apply=%+v, %v", hook.ran, res, err)
			}
			sourceKeptWithoutManifest(t, dir, p.Dest)
			if got := entries(t, p.Dest); !slices.Equal(got, []string{packName}) {
				t.Fatalf("destination holds %v", got)
			}
			if got := filesBelow(t, final); !maps.Equal(got, before) || len(entries(t, final)) != len(before) {
				t.Fatalf("directory holds %v, want %v", got, before)
			}
			if original != nil {
				if info, err := os.Stat(nested); err != nil || !os.SameFile(original, info) {
					t.Fatalf("nested file replaced: %v", err)
				}
			}
		})
	}
}

func renamesPack(name string, args []string) bool {
	return name == "perl" || (name == "sh" && len(args) > 1 && strings.Contains(args[1], "rename($ARGV"))
}

func TestArchivePackPreservesReplacementAfterRename(t *testing.T) {
	for _, lost := range []bool{false, true} {
		t.Run("lost_response_"+strconv.FormatBool(lost), func(t *testing.T) {
			e := setup(t)
			dir := packedJob(t, e.jobs, "wk-new")
			a := packArchiver(e, "")
			p := planIn(t, a, e.jobs, "wk-new")
			partial := filepath.Join(p.Dest, packPartialName)
			hook := &afterRunner{Runner: e.run, match: renamesPack, after: func([]string) error {
				write(t, partial, "other writer")
				if lost {
					return io.ErrUnexpectedEOF
				}
				write(t, filepath.Join(p.Dest, packName), "changed")
				return nil
			}}
			a.Runner = hook
			res, err := a.Apply(context.Background(), p, time.Now())
			want := "not the made file"
			if lost {
				want = io.ErrUnexpectedEOF.Error()
			}
			if !hook.ran || err == nil || res != nil || !strings.Contains(err.Error(), want) {
				t.Fatalf("hook=%v Apply=%+v, %v", hook.ran, res, err)
			}
			sourceKeptWithoutManifest(t, dir, p.Dest)
			if got, err := os.ReadFile(partial); err != nil || string(got) != "other writer" {
				t.Fatalf("replacement = %q, %v", got, err)
			}
		})
	}
}

func TestArchivePackMissingPerl(t *testing.T) {
	e := setup(t)
	dir := packedJob(t, e.jobs, "wk-no-perl")
	a := packArchiver(e, "")
	p := planIn(t, a, e.jobs, "wk-no-perl")
	bin := t.TempDir()
	if err := os.Symlink("/bin/rm", filepath.Join(bin, "rm")); err != nil {
		t.Fatal(err)
	}
	a.Runner = withoutPerl{Runner: e.run, bin: bin}
	res, err := a.Apply(context.Background(), p, time.Now())
	if err == nil || res != nil || !strings.Contains(err.Error(), "perl") {
		t.Fatalf("Apply=%+v, %v", res, err)
	}
	sourceKeptWithoutManifest(t, dir, p.Dest)
	if got := entries(t, p.Dest); len(got) != 0 {
		t.Fatalf("destination holds %q", got)
	}
}

// Give the rename script a search path with just the cleanup command.
type withoutPerl struct {
	reap.Runner
	bin string
}

func (r withoutPerl) Run(ctx context.Context, name string, args []string, input, dir string) ([]byte, error) {
	if renamesPack(name, args) {
		args[1] = "PATH=$3\n" + args[1]
		args = append(args, r.bin)
	}
	return r.Runner.Run(ctx, name, args, input, dir)
}

// linkInPlace moves the file at name to elsewhere and leaves a symlink to it.
func linkInPlace(name, elsewhere string) error {
	if err := os.Rename(name, elsewhere); err != nil {
		return err
	}
	return os.Symlink(elsewhere, name)
}

// A symlink that takes the name after the rename points at the right bytes but
// is not the file on the Drive: the source folder stays and no manifest is
// written.
func TestArchivePackRefusesASymlinkAfterTheRename(t *testing.T) {
	e := setup(t)
	dir := packedJob(t, e.jobs, "wk-pack")
	a := packArchiver(e, "")
	p := planIn(t, a, e.jobs, "wk-pack")
	hook := &afterRunner{Runner: a.Runner, match: renamesPack, after: func([]string) error {
		return linkInPlace(filepath.Join(p.Dest, packName), filepath.Join(t.TempDir(), "elsewhere"))
	}}
	a.Runner = hook
	res, err := a.Apply(context.Background(), p, time.Now())
	if !hook.ran || err == nil || res != nil || !strings.Contains(err.Error(), "not the made file") {
		t.Fatalf("Apply = %+v, %v", res, err)
	}
	sourceKeptWithoutManifest(t, dir, p.Dest)
}
