package archive

import (
	"context"
	"maps"
	"path"
	"slices"
	"strings"
)

// Reasons of the rebuildable-tree exclusions. A detected directory is left out
// with its reason and file count; an empty lock file is only counted.
const (
	reasonPythonVenv   = "python-venv"
	reasonPostgresData = "postgres-data"
)

// rebuildable holds the rules of one plan that leave out rebuildable trees.
// dirs maps each detected directory to its reason; lockRule says whether empty
// lock files are left out.
type rebuildable struct {
	dirs     map[string]string
	lockRule bool
}

// rebuildableRules returns the rules for a plan. An explicit empty cache_paths
// (a non-nil empty slice) turns both rules off, as it turns off the cache
// paths. A finished manifest decides a resume: the directories it names are
// left out only while still detected, and the empty lock rule is on only when
// it records a count.
func (a *Archiver) rebuildableRules(files []File, checkouts map[string]bool, prior *manifest) rebuildable {
	if a.CachePaths != nil && len(a.CachePaths) == 0 {
		return rebuildable{dirs: map[string]string{}}
	}
	if prior == nil {
		return rebuildable{dirs: detectDirs(files, checkouts), lockRule: true}
	}
	// A recorded directory is left out only while its marker is still there
	// with the same reason. One that is gone or changed is not left out, so its
	// files are planned as copies, and matches refuses the resume.
	now := detectDirs(files, checkouts)
	r := rebuildable{dirs: map[string]string{}, lockRule: prior.EmptyLockFiles > 0}
	for _, x := range prior.ExcludedEntries {
		if (x.Reason == reasonPythonVenv || x.Reason == reasonPostgresData) && now[x.Path] == x.Reason {
			r.dirs[x.Path] = x.Reason
		}
	}
	return r
}

// detectDirs finds the directories that hold a rebuildable tree, from the
// listing alone: a regular pyvenv.cfg (python-venv), or a regular PG_VERSION
// with a listed entry below global/ (postgres-data), which is the reason when
// both markers sit in one directory. The job root is never such a directory,
// and a marker inside a nested checkout does not count.
func detectDirs(files []File, checkouts map[string]bool) map[string]string {
	dirs := map[string]string{}
	var pgDirs []string
	for _, f := range files {
		dir := path.Dir(f.Path)
		if dir == "." || f.kind != 'f' || inCheckout(f.Path, checkouts) {
			continue
		}
		switch path.Base(f.Path) {
		case "pyvenv.cfg":
			dirs[dir] = reasonPythonVenv
		case "PG_VERSION":
			pgDirs = append(pgDirs, dir)
		}
	}
	for _, dir := range pgDirs {
		if _, ok := dirs[dir]; !ok && hasEntryBelow(files, dir+"/global/") {
			dirs[dir] = reasonPostgresData
		}
	}
	return dirs
}

// hasEntryBelow reports whether the listing has an entry whose path starts with prefix.
func hasEntryBelow(files []File, prefix string) bool {
	for _, f := range files {
		if strings.HasPrefix(f.Path, prefix) {
			return true
		}
	}
	return false
}

// emptyLockFile reports whether f is a zero-byte lock or count file of a tool:
// a regular file whose base name starts with "." and ends in ".lock" or ".count".
func emptyLockFile(f File) bool {
	base := path.Base(f.Path)
	return f.kind == 'f' && f.Size == 0 && strings.HasPrefix(base, ".") &&
		(strings.HasSuffix(base, ".lock") || strings.HasSuffix(base, ".count"))
}

// root names the directory a file is left out under, with its reason. Of a
// cache root and a detected directory that both hold the file, the shorter one
// wins and a tie goes to the cache root. ok is false when neither holds it.
func (r rebuildable) root(a *Archiver, file string) (root, reason string, ok bool) {
	cache, inCache := cacheRoot(file, a.CachePaths)
	parts := strings.Split(file, "/")
	for i := 1; i < len(parts); i++ {
		dir := strings.Join(parts[:i], "/")
		if detected, found := r.dirs[dir]; found {
			if inCache && strings.Count(cache, "/")+1 <= i {
				return cache, "cache", true
			}
			return dir, detected, true
		}
	}
	if inCache {
		return cache, "cache", true
	}
	return "", "", false
}

// covers reports whether a cache path or a detected directory leaves the file out.
func (r rebuildable) covers(a *Archiver, file string) bool {
	_, _, ok := r.root(a, file)
	return ok
}

// exclusions returns one entry per root that leaves out at least one regular
// file, sorted by path, with the file count. Files in a nested checkout are
// left to its git-tracked entry.
func (r rebuildable) exclusions(a *Archiver, files []File, checkouts map[string]bool) []Exclusion {
	counts := map[string]int{}
	reasons := map[string]string{}
	for _, f := range files {
		if inCheckout(f.Path, checkouts) || f.kind != 'f' {
			continue
		}
		if root, reason, ok := r.root(a, f.Path); ok {
			counts[root]++
			reasons[root] = reason
		}
	}
	out := make([]Exclusion, 0, len(counts))
	for _, root := range slices.Sorted(maps.Keys(counts)) {
		out = append(out, Exclusion{Path: root, Reason: reasons[root], Files: counts[root]})
	}
	return out
}

// detectedEntries returns the rebuildable-directory entries of a list, in order.
func detectedEntries(list []Exclusion) []Exclusion {
	var out []Exclusion
	for _, x := range list {
		if x.Reason == reasonPythonVenv || x.Reason == reasonPostgresData {
			out = append(out, x)
		}
	}
	return out
}

// sameExclusions compares two lists by path, reason and file count.
func sameExclusions(a, b []Exclusion) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Path != b[i].Path || a[i].Reason != b[i].Reason || a[i].Files != b[i].Files {
			return false
		}
	}
	return true
}

// keptCopies lists the files the manifest copied that the current cache paths
// now leave out, while they are still regular files in the job folder. A
// resume keeps them out of the comparison of the planned copies, so their
// content is checked against the manifest's sha256 on its own.
func (a *Archiver) keptCopies(p *Plan, m *manifest) []string {
	regular := map[string]bool{}
	for _, f := range p.entries {
		if f.kind == 'f' {
			regular[f.Path] = true
		}
	}
	var out []string
	for _, f := range m.Files {
		if regular[f.Path] && isCachePath(f.Path, a.CachePaths) {
			out = append(out, f.Path)
		}
	}
	return out
}

// keptUnchanged reports whether the kept copies still hash to what the manifest
// archived. A changed one keeps the folder: its Drive copy is not the source.
func (a *Archiver) keptUnchanged(ctx context.Context, p *Plan, m *manifest) (bool, error) {
	kept := a.keptCopies(p, m)
	if len(kept) == 0 {
		return true, nil
	}
	current, err := a.hashes(ctx, p.host.SSH, p.Dir, kept)
	if err != nil {
		return false, err
	}
	archived := map[string]string{}
	for _, f := range m.Files {
		archived[f.Path] = f.SHA256
	}
	for _, name := range kept {
		if current[name] != archived[name] {
			return false, nil
		}
	}
	return true, nil
}
