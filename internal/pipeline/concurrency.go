package pipeline

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"syscall"

	"github.com/mgh3326/mergewake/internal/fsutil"
)

// The daemon reviews different PRs of one repository at once (see
// daemon.pr.review_parallel), and its roles share one Service. These locks
// guard what those goroutines share beyond the GitHub client, which guards its
// own caches.

// printMu keeps each Print one whole line on Out, whatever writer Out is.
var printMu sync.Mutex

// appendMu keeps each JSONL record (decisions, reap and archive logs) one
// whole line.
var appendMu sync.Mutex

func appendLine(name string, line []byte) error {
	appendMu.Lock()
	defer appendMu.Unlock()
	return fsutil.AppendLine(name, line)
}

// pathLocks holds one mutex per state file or checkout that is read, changed
// and written back, so two goroutines never lose each other's update.
var pathLocks sync.Map // string → *sync.Mutex

// lockPath locks name in this process and returns the unlock.
func lockPath(name string) func() {
	v, _ := pathLocks.LoadOrStore(name, &sync.Mutex{})
	m := v.(*sync.Mutex)
	m.Lock()
	return m.Unlock
}

// lockFile takes an exclusive flock on path, creating its directory and file.
// Unlike lockPath it holds across processes: the daemon and a `mergewake land`
// run from a shell exclude each other on it. It blocks until the lock is free
// and returns the unlock.
func lockFile(path string) (func(), error) {
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	for {
		err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX)
		if err == nil {
			return func() { syscall.Flock(int(f.Fd()), syscall.LOCK_UN); f.Close() }, nil
		}
		if !errors.Is(err, syscall.EINTR) {
			f.Close()
			return nil, err
		}
	}
}

// tryLockFile is lockFile without the wait: free is false when another holder
// has the lock, and the caller goes on without it. It creates the directory
// and file, and unlock removes the file before it releases the lock, so the
// directory holds only the files of locks currently held.
//
// A process that opened the file before its removal may lock the unlinked
// inode after the holder releases it. That lock is void: the path names another
// file (or none), so the acquirer closes it and locks the path's current file.
func tryLockFile(path string) (unlock func(), free bool, err error) {
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return nil, false, err
	}
	for {
		f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0600)
		if err != nil {
			return nil, false, err
		}
		for {
			err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
			if !errors.Is(err, syscall.EINTR) {
				break
			}
		}
		if errors.Is(err, syscall.EWOULDBLOCK) {
			f.Close()
			return nil, false, nil
		}
		if err != nil {
			f.Close()
			return nil, false, err
		}
		current, err := pathIsFile(f, path)
		if err != nil {
			f.Close()
			return nil, false, err
		}
		if !current {
			f.Close()
			continue
		}
		return func() {
			os.Remove(path)
			syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
			f.Close()
		}, true, nil
	}
}

// pathIsFile reports whether path still names the file f is open on.
func pathIsFile(f *os.File, path string) (bool, error) {
	fi, err := f.Stat()
	if err != nil {
		return false, err
	}
	pi, err := os.Stat(path)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return os.SameFile(fi, pi), nil
}

// gitIn runs git in the repo checkout at root. Concurrent reviews share that
// checkout: a fetch updates the same remote-tracking refs and a worktree add
// or remove edits the same worktree list, and git fails a second writer on
// its ref and index locks. Those commands, and an update-ref that deletes a
// remote-tracking ref, take root's lock; reads do not.
func (s *Service) gitIn(ctx context.Context, root string, args ...string) ([]byte, error) {
	if len(args) > 0 && (args[0] == "fetch" || args[0] == "worktree" || args[0] == "update-ref") {
		defer lockPath("git:" + root)()
	}
	return s.Runner.Run(ctx, "git", append([]string{"-C", root}, args...), "", "")
}
