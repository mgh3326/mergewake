package policy

import (
	"testing"

	"gopkg.in/yaml.v3"
)

// merge.fresh_paths parses from the policy file, validates its globs, and
// matches a change by its path or by the path a rename came from.
func TestFreshPathsPolicy(t *testing.T) {
	var p Policy
	if err := yaml.Unmarshal([]byte("version: 1\nrequired_checks: [CI]\nmerge:\n  fresh_paths: [\"alembic/versions/**\"]\n"), &p); err != nil {
		t.Fatal(err)
	}
	if err := p.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	for _, tt := range []struct {
		name  string
		files []File
		glob  string
		ok    bool
	}{
		{"added version", []File{{Path: "alembic/versions/0002_add.py", Kind: "added"}}, "alembic/versions/**", true},
		{"rename out of the directory", []File{{Path: "db/0002.py", Previous: "alembic/versions/0002.py", Kind: "renamed"}}, "alembic/versions/**", true},
		{"unrelated docs", []File{{Path: "docs/notes.md", Kind: "modified"}}, "", false},
		{"no files", nil, "", false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			glob, ok := p.FreshPathGlob(tt.files)
			if glob != tt.glob || ok != tt.ok {
				t.Fatalf("FreshPathGlob = %q, %v; want %q, %v", glob, ok, tt.glob, tt.ok)
			}
		})
	}
}

// With the key unset nothing matches, so the policy changes no merge.
func TestFreshPathsUnsetMatchesNothing(t *testing.T) {
	p := Policy{RequiredChecks: []string{"CI"}, Version: 1}
	if err := p.Validate(); err != nil {
		t.Fatal(err)
	}
	if glob, ok := p.FreshPathGlob([]File{{Path: "alembic/versions/0002.py", Kind: "added"}}); ok {
		t.Fatalf("matched %q with no fresh_paths", glob)
	}
}

// An explicit empty list and a malformed glob are refused, not treated as unset.
func TestFreshPathsInvalidIsRefused(t *testing.T) {
	for _, paths := range [][]string{{}, {"["}, {""}} {
		p := Policy{RequiredChecks: []string{"CI"}, Version: 1, Merge: MergeRules{FreshPaths: paths}}
		if p.Validate() == nil {
			t.Fatalf("accepted fresh_paths %q", paths)
		}
	}
}
