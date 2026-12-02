package pipeline

import (
	"testing"
	"time"
)

// A week runs Monday 00:00 UTC to the next Monday, so Sunday 23:59 UTC is
// still the week that started the Monday before.
func TestRoundRuleStatsWeekStartsMondayUTC(t *testing.T) {
	for _, tc := range []struct{ at, want string }{
		{"2026-11-23T00:00:00Z", "2026-11-23"},
		{"2026-11-29T23:59:59Z", "2026-11-23"},
		{"2026-11-30T00:00:00Z", "2026-11-30"},
		{"2026-11-30T01:00:00+02:00", "2026-11-23"},
	} {
		at, err := time.Parse(time.RFC3339, tc.at)
		if err != nil {
			t.Fatal(err)
		}
		if got := weekStartUTC(at); got != tc.want {
			t.Errorf("weekStartUTC(%s) = %s, want %s", tc.at, got, tc.want)
		}
	}
}

func TestRoundRuleStatsClosedSkipCountsAsEnded(t *testing.T) {
	row := RoundRuleStatsRow{RefusedByCode: map[string]int{}}
	countRoundRuleStat(&row, roundRuleStatsLine{Command: "ladder-skipped-closed"})
	if row.Calls != 1 || row.Ended != 1 || row.Other != 0 {
		t.Fatalf("closed skip stats = %+v, want one ended call", row)
	}
}
