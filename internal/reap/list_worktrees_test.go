package reap

import (
	"context"
	"errors"
	"testing"
)

// secondPageFails answers one page of one row, then fails; cut ends the
// caller's context first, as a budget does.
type secondPageFails struct {
	cut context.CancelFunc
	err error
}

func (l secondPageFails) WorktreeList(_ context.Context, _, cursor string) (WorktreePage, error) {
	if cursor == "" {
		return WorktreePage{Worktrees: []ListedWorktree{{Path: "/w/one"}}, NextCursor: "1"}, nil
	}
	if l.cut != nil {
		l.cut()
	}
	return WorktreePage{}, l.err
}

// A listing cut mid-way is an error with no rows for ListWorktrees, and the
// read pages with the same error for ListWorktreesPartial.
func TestListWorktreesCutMidListing(t *testing.T) {
	read := func(list func(context.Context, WorktreeLister, string) ([]ListedWorktree, error)) ([]ListedWorktree, error) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		return list(ctx, secondPageFails{cut: cancel, err: context.Canceled}, "/repo/.git")
	}
	if rows, err := read(ListWorktrees); !errors.Is(err, context.Canceled) || rows != nil {
		t.Fatalf("ListWorktrees: rows %v, err %v, want none and the cut", rows, err)
	}
	if rows, err := read(ListWorktreesPartial); !errors.Is(err, context.Canceled) || len(rows) != 1 || rows[0].Path != "/w/one" {
		t.Fatalf("ListWorktreesPartial: rows %v, err %v, want the first page and the cut", rows, err)
	}
}

// A failure that is not the context's end returns no rows from either.
func TestListWorktreesPartialFailureReturnsNoRows(t *testing.T) {
	down := errors.New("node down")
	rows, err := ListWorktreesPartial(context.Background(), secondPageFails{err: down}, "/repo/.git")
	if !errors.Is(err, down) || rows != nil {
		t.Fatalf("rows %v, err %v, want none and the failure", rows, err)
	}
}
