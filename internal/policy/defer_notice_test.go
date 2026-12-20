package policy

import (
	"testing"

	"gopkg.in/yaml.v3"
)

// defer_notice parses from the policy file and matches thread paths through
// MatchAny; an absent key or empty paths turns the feature off, and a bad
// glob is refused the same way a blocking glob is.
func TestDeferNoticePolicy(t *testing.T) {
	validate := func(t *testing.T, text string) (Policy, error) {
		t.Helper()
		var p Policy
		if err := yaml.Unmarshal([]byte("version: 1\nrequired_checks: [CI]\n"+text), &p); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		return p, p.Validate()
	}
	t.Run("absent is off", func(t *testing.T) {
		p, err := validate(t, "")
		if err != nil {
			t.Fatalf("Validate: %v", err)
		}
		for _, path := range []string{"app/services/order/broker.py", "money/ledger.go"} {
			ok, err := p.DeferNoticePath(path)
			if err != nil || ok {
				t.Fatalf("DeferNoticePath(%q) = %v, %v; want false, nil", path, ok, err)
			}
		}
	})
	t.Run("empty paths is off", func(t *testing.T) {
		p, err := validate(t, "defer_notice:\n  paths: []\n")
		if err != nil {
			t.Fatalf("Validate: %v", err)
		}
		if ok, err := p.DeferNoticePath("money/ledger.go"); err != nil || ok {
			t.Fatalf("DeferNoticePath with empty paths = %v, %v; want false, nil", ok, err)
		}
	})
	t.Run("paths match", func(t *testing.T) {
		p, err := validate(t, "defer_notice:\n  paths: [\"app/services/order/**\", \"money/*.go\"]\n")
		if err != nil {
			t.Fatalf("Validate: %v", err)
		}
		for _, tt := range []struct {
			path string
			ok   bool
		}{
			{"app/services/order/broker.py", true},
			{"app/services/order/nested/queue.py", true},
			{"money/ledger.go", true},
			{"money/nested/ledger.go", false},
			{"auth/entry.go", false},
		} {
			ok, err := p.DeferNoticePath(tt.path)
			if err != nil {
				t.Fatalf("DeferNoticePath(%q): %v", tt.path, err)
			}
			if ok != tt.ok {
				t.Fatalf("DeferNoticePath(%q) = %v; want %v", tt.path, ok, tt.ok)
			}
		}
	})
	t.Run("bad glob refused like blocking", func(t *testing.T) {
		_, deferErr := validate(t, "defer_notice:\n  paths: [\"/abs/**\"]\n")
		_, blockingErr := validate(t, "blocking:\n  - paths: [\"/abs/**\"]\n    reason: irreversible effects\n")
		if deferErr == nil || blockingErr == nil {
			t.Fatalf("defer err=%v, blocking err=%v; want both refused", deferErr, blockingErr)
		}
		if deferErr.Error() != blockingErr.Error() {
			t.Fatalf("defer err=%q, blocking err=%q; want the same refusal", deferErr, blockingErr)
		}
	})
}
