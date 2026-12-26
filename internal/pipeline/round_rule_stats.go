package pipeline

import (
	"bufio"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/mgh3326/mergewake/internal/config"
)

// RoundRuleStatsRow is one ISO week (UTC, Monday start) of one repo's round
// ladder calls. Week is the Monday as YYYY-MM-DD.
type RoundRuleStatsRow struct {
	Repo          string         `json:"repo"`
	Week          string         `json:"week"`
	Calls         int            `json:"calls"`
	Landed        int            `json:"landed"`
	Pending       int            `json:"pending"`
	Refused       int            `json:"refused"`
	RefusedByCode map[string]int `json:"refused_by_code"`
	Ended         int            `json:"ended"`
	Errors        int            `json:"errors"`
	Prs           int            `json:"prs"`
	Other         int            `json:"other"`
}

// RoundRuleStatsResult holds the rows and the number of malformed lines that
// were skipped while reading the decisions files.
type RoundRuleStatsResult struct {
	Rows    []RoundRuleStatsRow
	Skipped int
}

type roundRuleStatsLine struct {
	Time    time.Time `json:"time"`
	Command string    `json:"command"`
	Value   struct {
		PR   int    `json:"pr"`
		Code string `json:"code"`
	} `json:"value"`
}

type roundRuleStatsBucket struct {
	row RoundRuleStatsRow
	prs map[int]bool
}

// RoundRuleStats counts the round-ladder audit rows in each repo's
// decisions.jsonl under stateDir, per ISO week. Rows before since or at/after
// until are left out; a nil bound leaves that side open, while a set bound
// applies even at the zero instant. It only reads: a malformed line is
// counted in Skipped and not audited elsewhere.
func RoundRuleStats(stateDir string, repos []config.Repo, since, until *time.Time) (RoundRuleStatsResult, error) {
	res := RoundRuleStatsResult{Rows: []RoundRuleStatsRow{}}
	buckets := map[[2]string]*roundRuleStatsBucket{}
	for _, repo := range repos {
		path := filepath.Join(stateDir, repo.Name, "decisions.jsonl")
		if e := scanRoundRuleStats(path, repo.Name, since, until, buckets, &res.Skipped); e != nil {
			return res, e
		}
	}
	for _, b := range buckets {
		b.row.Prs = len(b.prs)
		res.Rows = append(res.Rows, b.row)
	}
	sort.Slice(res.Rows, func(i, j int) bool {
		if res.Rows[i].Repo != res.Rows[j].Repo {
			return res.Rows[i].Repo < res.Rows[j].Repo
		}
		return res.Rows[i].Week < res.Rows[j].Week
	})
	return res, nil
}

func scanRoundRuleStats(path, repo string, since, until *time.Time, buckets map[[2]string]*roundRuleStatsBucket, skipped *int) error {
	f, e := os.Open(path)
	if errors.Is(e, fs.ErrNotExist) {
		return nil
	}
	if e != nil {
		return e
	}
	defer f.Close()
	br := bufio.NewReader(f)
	for {
		raw, e := br.ReadBytes('\n')
		if errors.Is(e, io.EOF) {
			// A last line without its newline is still being written.
			return nil
		}
		if e != nil {
			return e
		}
		var ev roundRuleStatsLine
		if json.Unmarshal(raw[:len(raw)-1], &ev) != nil || ev.Time.IsZero() {
			*skipped++
			continue
		}
		if since != nil && ev.Time.Before(*since) {
			continue
		}
		if until != nil && !ev.Time.Before(*until) {
			continue
		}
		if !isRoundRuleCall(ev.Command) {
			continue
		}
		week := weekStartUTC(ev.Time)
		key := [2]string{repo, week}
		b := buckets[key]
		if b == nil {
			b = &roundRuleStatsBucket{row: RoundRuleStatsRow{Repo: repo, Week: week, RefusedByCode: map[string]int{}}, prs: map[int]bool{}}
			buckets[key] = b
		}
		countRoundRuleStat(&b.row, ev)
		b.prs[ev.Value.PR] = true
	}
}

// isRoundRuleCall reports whether an audit command is a ladder call: any
// ladder-* row except the notify failures, plus escalate-author-error.
func isRoundRuleCall(cmd string) bool {
	if cmd == "escalate-author-error" {
		return true
	}
	switch cmd {
	case "ladder-hold", "ladder-hold-expired", "ladder-hold-extended", "ladder-no-job":
		return false
	}
	if strings.HasPrefix(cmd, "ladder-owner-") {
		return false
	}
	return strings.HasPrefix(cmd, "ladder-") && !strings.HasSuffix(cmd, "-notify-failed")
}

// countRoundRuleStat adds one ladder call to the row's counters. A command
// that is not a known ladder outcome, such as one a later release adds, still
// counts as a call and as other.
func countRoundRuleStat(r *RoundRuleStatsRow, ev roundRuleStatsLine) {
	r.Calls++
	switch ev.Command {
	case auditEscalateAuthorError:
		r.Errors++
	case auditLadderEscalated:
		r.Landed++
	case auditLadderPending:
		r.Pending++
	case auditLadderIntact, auditLadderPaneBusyRetry, auditLadderTransientRetry:
		r.Refused++
		code := ev.Value.Code
		if code == "" {
			code = "unknown"
		}
		r.RefusedByCode[code]++
	case auditLadderEndedNoSuccessor, auditLadderSkippedClosed:
		r.Ended++
	default:
		r.Other++
	}
}

// weekStartUTC is the Monday of t's ISO week in UTC, as YYYY-MM-DD.
func weekStartUTC(t time.Time) string {
	u := t.UTC()
	day := time.Date(u.Year(), u.Month(), u.Day(), 0, 0, 0, 0, time.UTC)
	back := (int(day.Weekday()) + 6) % 7
	return day.AddDate(0, 0, -back).Format("2006-01-02")
}
