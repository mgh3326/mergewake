package archive

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/mgh3326/mergewake/internal/fleetevent"
	"github.com/mgh3326/mergewake/internal/reap"
)

// A packed job is two files on the Drive: packName and its manifest. The copy
// of the job, the packed file and its read-back are made in a work directory
// under pack_dir on the archive host, so nothing half-made is synced.

// packName is the packed file of a job, and packPartialName the name it has on
// the Drive until it is verified.
const (
	packName        = "job.tar.gz"
	packPartialName = packName + ".partial"
)

// packHeadroom is what pack_dir must have free beyond three times the job's
// bytes: the copy, the packed file and the read-back take up to one each.
const packHeadroom = 1 << 30

// packCleanupTimeout bounds the removal of a work directory, which also runs
// after the job's own context has ended.
const packCleanupTimeout = 5 * time.Minute

// packFile is the manifest's record of a packed job's file.
type packFile struct {
	Name   string `json:"name"`
	Bytes  int64  `json:"bytes"`
	SHA256 string `json:"sha256"`
}

// packLine is the line a packed job adds to the hk note and the task comment.
func packLine(f *packFile) string {
	return fmt.Sprintf("pack: %s %d bytes sha256 %s\n", f.Name, f.Bytes, f.SHA256)
}

// packs reports whether a job is written packed. The first case that applies
// decides: the key is off; a finished manifest records its form; there is no
// file to copy; a root file of the job has a name the packed form writes, so a
// plain copy may leave that file in the destination and no pack must meet it;
// the job was marked, by name or by KEEP-WHOLE, to be looked at.
func (a *Archiver) packs(p *Plan, marked bool, prior *manifest) bool {
	switch {
	case !a.Pack:
		return false
	case prior != nil:
		return prior.Pack != nil
	case slices.ContainsFunc(p.Move, func(name string) bool {
		return strings.EqualFold(name, packName) || strings.EqualFold(name, packPartialName)
	}):
		return false
	}
	return len(p.Move) > 0 && !marked && !ExcludedName(a.MediaKeep, p.Job)
}

const (
	packCheck  = "check"
	packCreate = "create"
	packResume = "resume"
)

// Check both directions before the claim can create drive_dir, then again
// under the claim. Only an existing directory can contain the other path.
// Args: $1 pack_dir, $2 destination id, $3 drive_dir, $4 mode.
const packWorkScript = `check() (
  [ -d "$2" ] || exit 0
  base=$1
  while [ ! -d "$base" ]; do
    [ ! -e "$base" ] && [ ! -L "$base" ] || exit 1
    case "$base" in */..) exit 1;; esac
    base=${base%/*}
    [ -n "$base" ] || base=/
  done
  cd -P "$base" || exit 1
  while :; do
    if [ . -ef "$2" ]; then
      echo "pack_dir and drive_dir overlap" >&2
      exit 1
    fi
    [ . -ef / ] && exit 0
    cd -P .. || exit 1
  done
)
[ "$4" = resume ] && [ ! -e "$1" ] && [ ! -L "$1" ] && exit 0
check "$1" "$3" && check "$3" "$1" || exit 1
[ "$4" = check ] && exit 0
[ -d "$3" ] || exit 1
[ "$4" = resume ] || mkdir -p "$1" || exit 1
# A shell glob silently treats an unreadable directory as empty. find
# reports both enumeration and batched removal failures. Do not follow links.
(cd -P "$1" && find . ! -name . -prune -type d -name "pack-$2.*" -exec rm -rf {} +) || exit 1
[ "$4" = resume ] || mktemp -d "$1/pack-$2.XXXXXX"`

// packWork checks paths in every mode. Only the two modes under the
// destination claim remove leftovers, and only create makes a directory.
func (a *Archiver) packWork(ctx context.Context, dest, mode string) (string, error) {
	if !path.IsAbs(a.DriveDir) {
		return "", fmt.Errorf("pack work directory: drive_dir %q is not an absolute path", a.DriveDir)
	}
	if !path.IsAbs(a.PackDir) {
		return "", fmt.Errorf("pack work directory: pack_dir %q is not an absolute path", a.PackDir)
	}
	sum := sha256.Sum256([]byte(dest))
	id := hex.EncodeToString(sum[:])[:16]
	b, err := a.on(ctx, a.SSH, "", "sh", "-c", packWorkScript, "sh", a.PackDir, id, a.DriveDir, mode)
	if err != nil {
		return "", fmt.Errorf("pack work directory (pack_dir %q, drive_dir %q): %w", a.PackDir, a.DriveDir, err)
	}
	if mode != packCreate {
		return "", nil
	}
	work := strings.TrimRight(string(b), "\n")
	// The directory is removed with rm -rf, so take only the name asked for.
	if !path.IsAbs(work) || !strings.HasPrefix(path.Base(work), "pack-"+id+".") {
		return "", errors.New("pack work directory: unexpected output")
	}
	return work, nil
}

// removePackWork removes a work directory, also after ctx has ended. A failure
// is logged and leaves the job's result as it is.
func (a *Archiver) removePackWork(ctx context.Context, work string) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), packCleanupTimeout)
	defer cancel()
	if _, err := a.on(ctx, a.SSH, "", "sh", "-c", `[ ! -d "$1" ] || rm -rf "$1"`, "sh", work); err != nil {
		slog.Warn("archive pack work directory not removed", "dir", work, "error", err)
	}
}

// dfAvailable matches the block, used and available columns of a df -P line.
var dfAvailable = regexp.MustCompile(`\s\d+\s+\d+\s+(-?\d+)\s+(?:\d+%|-)\s`)

// packSpace refuses a job of size bytes when pack_dir's file system has less
// free than three times that plus packHeadroom.
func (a *Archiver) packSpace(ctx context.Context, size int64) error {
	b, err := a.on(ctx, a.SSH, "", "df", "-Pk", a.PackDir)
	if err != nil {
		return fmt.Errorf("free space of pack_dir: %w", err)
	}
	lines := strings.Split(strings.TrimRight(string(b), "\n"), "\n")
	m := dfAvailable.FindStringSubmatch(lines[len(lines)-1])
	if m == nil {
		return errors.New("free space of pack_dir: unexpected df output")
	}
	free, err := strconv.ParseInt(m[1], 10, 64)
	if err != nil {
		return fmt.Errorf("free space of pack_dir: %w", err)
	}
	// df -k counts 1024-byte blocks.
	if free < (3*size+packHeadroom+1023)/1024 {
		return &Skip{"pack-no-space"}
	}
	return nil
}

// pack copies the planned files into work, packs them, reads the packed file
// back and puts it on the Drive. A nil error means <dest>/job.tar.gz unpacks to
// exactly the planned names with the sha256 in want.
func (a *Archiver) pack(ctx context.Context, p *Plan, work string, want map[string]string) (*packFile, error) {
	if err := a.packSpace(ctx, p.Bytes); err != nil {
		return nil, err
	}
	in, file := path.Join(work, "in"), path.Join(work, packName)
	if err := a.copy(ctx, p, in, "pack work directory"); err != nil {
		return nil, err
	}
	// The planned names, and only they: no directory, no ._ entry and no
	// extended attributes, which macOS tar would add as headers of its own.
	if _, err := a.on(ctx, a.SSH, listInput(p.Move), "env", "COPYFILE_DISABLE=1", "tar", "-C", in, "--no-xattrs", "--null", "-T", "-", "-czf", file); err != nil {
		return nil, fmt.Errorf("make %s: %w", packName, err)
	}
	if err := a.readBack(ctx, file, path.Join(work, "out"), p.Move, want); err != nil {
		return nil, err
	}
	return a.sendPack(ctx, file, p.Dest)
}

// readBack unpacks file into out and checks that it holds exactly names, all
// of them regular files with the sha256 in want.
func (a *Archiver) readBack(ctx context.Context, file, out string, names []string, want map[string]string) error {
	if _, err := a.on(ctx, a.SSH, "", "sh", "-c", `mkdir "$1" && tar -C "$1" -xzf "$2"`, "sh", out, file); err != nil {
		return fmt.Errorf("unpack %s: %w", packName, err)
	}
	entries, err := a.list(ctx, reap.Host{SSH: a.SSH}, out)
	if err != nil {
		return fmt.Errorf("verify %s: %w", packName, err)
	}
	unpacked := make(map[string]byte, len(entries))
	for _, f := range entries {
		unpacked[f.Path] = f.kind
	}
	for _, name := range names {
		kind, ok := unpacked[name]
		if !ok {
			return fmt.Errorf("verify %s: %s is missing", packName, fleetevent.Redact(name))
		}
		if kind != 'f' {
			return fmt.Errorf("verify %s: %s is not a regular file", packName, fleetevent.Redact(name))
		}
		delete(unpacked, name)
	}
	if extra := slices.Sorted(maps.Keys(unpacked)); len(extra) > 0 {
		return fmt.Errorf("verify %s: %s was not planned", packName, fleetevent.Redact(extra[0]))
	}
	sums, err := a.hashes(ctx, a.SSH, out, names)
	if err != nil {
		return fmt.Errorf("verify %s: %w", packName, err)
	}
	for _, name := range names {
		if want[name] == "" || sums[name] != want[name] {
			return fmt.Errorf("verify %s: %s: sha256 mismatch", packName, fleetevent.Redact(name))
		}
	}
	return nil
}

// sendPack puts file on the Drive as <dest>/job.tar.gz. It arrives as
// job.tar.gz.partial and takes its name only once it hashes to file.
func (a *Archiver) sendPack(ctx context.Context, file, dest string) (*packFile, error) {
	made, err := a.fileSum(ctx, file)
	if err != nil {
		return nil, err
	}
	if made == nil {
		return nil, fmt.Errorf("make %s: no file", packName)
	}
	final := path.Join(dest, packName)
	partial := path.Join(dest, packPartialName)
	// mv would move the file into a directory of that name, so refuse one.
	_, err = a.on(ctx, a.SSH, "", "sh", "-c", `if [ -d "$4" ]; then echo "$4 is a directory" >&2; exit 1; fi
mkdir -p "$2" && rm -f "$3" && cp "$1" "$3"`, "sh", file, dest, partial, final)
	if err == nil {
		var copied *packFile
		copied, err = a.fileSum(ctx, partial)
		if err == nil && (copied == nil || copied.SHA256 != made.SHA256) {
			err = errors.New("sha256 mismatch on drive copy")
		}
	}
	// A byte-for-byte copy in a directory is not necessarily our file.
	// A same-directory rename preserves the staged file's device and inode.
	var identity string
	if err == nil {
		var out []byte
		out, err = a.on(ctx, a.SSH, "", "sh", "-c", packIdentityScript+`fileID "$1"`, "sh", partial)
		if err == nil {
			identity = strings.TrimSpace(string(out))
			if identity == "" {
				err = errors.New("missing drive partial identity")
			}
		}
	}
	if err == nil {
		_, err = a.on(ctx, a.SSH, "", "mv", "-f", partial, final)
	}
	if err == nil {
		// mv succeeds into a directory that appeared since the check above.
		var landed *packFile
		landed, err = a.fileSum(ctx, final)
		if err == nil && (landed == nil || *landed != *made) {
			err = fmt.Errorf("%s is not the made file after the rename", final)
		}
	}
	if err != nil {
		// Check the staged name before unlinking it. A failed move can
		// leave another hard link to the same inode inside the directory.
		if identity != "" {
			a.removeNestedPartial(ctx, partial, final, made, identity)
		}
		a.removePartial(ctx, partial)
		return nil, fmt.Errorf("copy %s to drive: %w", packName, err)
	}
	return made, nil
}

// removePartial takes a failed copy out of the synced folder, also after ctx
// has ended. One that stays is overwritten by the next attempt.
func (a *Archiver) removePartial(ctx context.Context, partial string) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), packCleanupTimeout)
	defer cancel()
	if _, err := a.on(ctx, a.SSH, "", "rm", "-f", partial); err != nil {
		slog.Warn("archive partial pack not removed", "file", partial, "error", err)
	}
}

const packIdentityScript = `fileID() {
  stat -c '%d:%i' "$1" 2>/dev/null || stat -f '%d:%i' "$1"
}
`

// mv may have moved the partial into a directory. Never follow a link
// in its place or remove another file that happens to have this name.
func (a *Archiver) removeNestedPartial(ctx context.Context, partial, final string, made *packFile, identity string) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), packCleanupTimeout)
	defer cancel()
	nested := path.Join(final, packPartialName)
	const cleanup = packIdentityScript + `[ ! -e "$6" ] && [ ! -L "$6" ] || exit 0
[ -d "$2" ] && [ ! -L "$2" ] || exit 0
` + regularFileHash + `[ "$n" -eq "$3" ] && [ "${s%% *}" = "$4" ] || exit 0
id=$(fileID "$1") || exit 1
[ "$id" = "$5" ] || exit 0
rm -f "$1"`
	if _, err := a.on(ctx, a.SSH, "", "sh", "-c", cleanup, "sh", nested, final, strconv.FormatInt(made.Bytes, 10), made.SHA256, identity, partial); err != nil {
		slog.Warn("archive partial pack not removed", "file", nested, "error", err)
	}
}

// fileSumScript prints the size and sha256 of one regular file, or "none". A
// symlink is none: -f follows it, and what it points to is not the file on the
// Drive. The file is read from stdin, so its path never appears in the hash
// output.
const fileSumScript = regularFileHash + `echo "$n ${s%% *}"`

const regularFileHash = `[ -f "$1" ] && [ ! -L "$1" ] || { echo none; exit 0; }
n=$(wc -c < "$1") || exit 1
s=$(sha256sum < "$1" 2>/dev/null || shasum -a 256 < "$1" 2>/dev/null) || exit 1
`

// fileSum reads the size and sha256 of the regular file at p on the archive
// host; it is nil when there is none.
func (a *Archiver) fileSum(ctx context.Context, p string) (*packFile, error) {
	b, err := a.on(ctx, a.SSH, "", "sh", "-c", fileSumScript, "sh", p)
	if err != nil {
		return nil, fmt.Errorf("sha256 %s: %w", p, err)
	}
	f := strings.Fields(string(b))
	if len(f) == 1 && f[0] == "none" {
		return nil, nil
	}
	if len(f) != 2 || len(f[1]) != 64 {
		return nil, fmt.Errorf("sha256 %s: malformed record", p)
	}
	size, err := strconv.ParseInt(f[0], 10, 64)
	if err != nil {
		return nil, fmt.Errorf("sha256 %s: malformed record", p)
	}
	return &packFile{Name: path.Base(p), Bytes: size, SHA256: f[1]}, nil
}

// packOnDrive reports whether dest still holds the file a manifest records,
// read under the planner's Drive read bound.
func (a *Archiver) packOnDrive(ctx context.Context, dest string, want *packFile) (bool, error) {
	var got *packFile
	err := a.driveRead(ctx, func(rctx context.Context) error {
		var err error
		got, err = a.fileSum(rctx, path.Join(dest, packName))
		return err
	})
	if err != nil {
		return false, err
	}
	return got != nil && *got == *want, nil
}
