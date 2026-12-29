package config

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// repos[].reap.expendable_changes is off by default, takes at most 32 globs and
// refuses an entry the node could not bound to a worktree's own files.
func TestRepoExpendableChanges(t *testing.T) {
	list := func(n int) string {
		globs := make([]string, n)
		for i := range globs {
			globs[i] = fmt.Sprintf("'dir%d/'", i)
		}
		return "[" + strings.Join(globs, ", ") + "]"
	}
	valid := []string{"*.meta", "ProjectSettings/", "Assets/*/Generated.asset"}
	for _, tc := range []struct {
		name, reap string
		want       []string
		count      int
		fail       bool
	}{
		{name: "default", reap: ""},
		{name: "empty list", reap: "reap: {expendable_changes: []}"},
		{name: "valid list", reap: "reap: {expendable_changes: ['*.meta', 'ProjectSettings/', 'Assets/*/Generated.asset']}", want: valid, count: 3},
		{name: "32 entries", reap: "reap: {expendable_changes: " + list(32) + "}", count: 32},
		{name: "33 entries", reap: "reap: {expendable_changes: " + list(33) + "}", fail: true},
		{name: "empty entry", reap: "reap: {expendable_changes: ['']}", fail: true},
		{name: "absolute", reap: "reap: {expendable_changes: ['/ProjectSettings/']}", fail: true},
		{name: "parent segment", reap: "reap: {expendable_changes: ['Assets/../x']}", fail: true},
		{name: "two dots in a name", reap: "reap: {expendable_changes: ['a..b']}", fail: true},
		{name: "star", reap: "reap: {expendable_changes: ['*']}", fail: true},
		{name: "starstar", reap: "reap: {expendable_changes: ['**']}", fail: true},
		{name: "slash", reap: "reap: {expendable_changes: ['/']}", fail: true},
		{name: "any directory", reap: "reap: {expendable_changes: ['*/']}", fail: true},
		{name: "class only", reap: "reap: {expendable_changes: ['[a-z]']}", fail: true},
		{name: "bad entry after a good one", reap: "reap: {expendable_changes: ['*.meta', '*']}", fail: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := filepath.Join(t.TempDir(), "config.yaml")
			body := "version: 1\nhost: host-a\nrepos:\n  - name: example/project\n    " + tc.reap + "\n"
			if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
				t.Fatal(err)
			}
			c, err := Load(p)
			if tc.fail {
				if err == nil || !strings.Contains(err.Error(), "repos[example/project].reap.expendable_changes") {
					t.Fatalf("err = %v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			got := c.Repos[0].Reap.ExpendableChanges
			if len(got) != tc.count || (tc.want != nil && !slices.Equal(got, tc.want)) {
				t.Fatalf("expendable_changes = %q", got)
			}
		})
	}
}
