package config

import (
	"strings"
	"testing"
)

func TestRoundRuleReholdEvery(t *testing.T) {
	for _, tt := range []struct {
		name, yaml string
		want       int
	}{
		{"D1_Unset", "hold: 7", 3},
		{"D1_Zero", "rehold_every: 0", 3},
		{"D2_Positive", "rehold_every: 5", 5},
		{"D3_Negative", "rehold_every: -2", -2},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var cfg RoundRuleConfig
			if err := Decode(strings.NewReader(tt.yaml), &cfg); err != nil {
				t.Fatal(err)
			}
			if got := (Review{RoundRule: cfg}).RoundRuleReholdEvery(); got != tt.want {
				t.Fatalf("re-hold interval = %d, want %d", got, tt.want)
			}
		})
	}
}
