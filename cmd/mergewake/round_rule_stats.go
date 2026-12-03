package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"sort"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/mgh3326/mergewake/internal/config"
	"github.com/mgh3326/mergewake/internal/pipeline"
)

const roundRuleStatsUsage = "usage: mergewake round-rule-stats [--repo owner/name] [--since YYYY-MM-DD|RFC3339] [--until YYYY-MM-DD|RFC3339] [--json]"

// runRoundRuleStats prints the round-ladder calls per ISO week from the local
// decisions files. It reads only; it never calls GitHub or a pane.
func runRoundRuleStats(ctx context.Context, args []string, out, stderr io.Writer) error {
	fs := flag.NewFlagSet("round-rule-stats", flag.ContinueOnError)
	fs.SetOutput(stderr)
	cfg := fs.String("config", "~/.config/mergewake/config.yaml", "host YAML config")
	repo := fs.String("repo", "", "configured owner/name (default: every configured repo)")
	since := fs.String("since", "", "count rows at or after this UTC date or RFC 3339 instant")
	until := fs.String("until", "", "count rows strictly before this UTC date or RFC 3339 instant")
	asJSON := fs.Bool("json", false, "print a JSON array of week rows")
	if e := fs.Parse(args); e != nil {
		if errors.Is(e, flag.ErrHelp) {
			return nil
		}
		return e
	}
	if fs.NArg() != 0 {
		return errors.New("unexpected positional arguments; " + roundRuleStatsUsage)
	}
	from, e := parseRoundRuleStatsTime("--since", *since)
	if e != nil {
		return fmt.Errorf("%v; %s", e, roundRuleStatsUsage)
	}
	to, e := parseRoundRuleStatsTime("--until", *until)
	if e != nil {
		return fmt.Errorf("%v; %s", e, roundRuleStatsUsage)
	}
	// A flag that was given is a bound even when it parses to the zero time.
	var fromBound, toBound *time.Time
	if *since != "" {
		fromBound = &from
	}
	if *until != "" {
		toBound = &to
	}
	if fromBound != nil && toBound != nil && !toBound.After(*fromBound) {
		return errors.New("--until must be after --since; " + roundRuleStatsUsage)
	}
	c, e := config.Load(config.Expand(*cfg))
	if e != nil {
		return e
	}
	repos := c.Repos
	if *repo != "" {
		r, e := c.Repo(*repo)
		if e != nil {
			return e
		}
		repos = []config.Repo{r}
	}
	res, e := pipeline.RoundRuleStats(c.StateDir, repos, fromBound, toBound)
	if e != nil {
		return e
	}
	return printRoundRuleStats(res, *asJSON, out, stderr)
}

func parseRoundRuleStatsTime(flagName, value string) (time.Time, error) {
	if value == "" {
		return time.Time{}, nil
	}
	if t, e := time.Parse("2006-01-02", value); e == nil {
		return t, nil
	}
	if t, e := time.Parse(time.RFC3339, value); e == nil {
		return t, nil
	}
	return time.Time{}, fmt.Errorf("%s must be a YYYY-MM-DD date or RFC 3339 instant", flagName)
}

func printRoundRuleStats(res pipeline.RoundRuleStatsResult, asJSON bool, out, stderr io.Writer) error {
	if asJSON {
		if e := json.NewEncoder(out).Encode(res.Rows); e != nil {
			return e
		}
		if res.Skipped > 0 {
			_, e := fmt.Fprintf(stderr, "skipped %d malformed line(s)\n", res.Skipped)
			return e
		}
		return nil
	}
	tw := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "WEEK\tREPO\tCALLS\tLANDED\tPENDING\tREFUSED\tENDED\tERRORS\tPRS\tOTHER\tREFUSED BY CODE")
	for _, r := range res.Rows {
		fmt.Fprintf(tw, "%s\t%s\t%d\t%d\t%d\t%d\t%d\t%d\t%d\t%d\t%s\n",
			r.Week, r.Repo, r.Calls, r.Landed, r.Pending, r.Refused, r.Ended, r.Errors, r.Prs, r.Other, codeSummary(r.RefusedByCode))
	}
	if e := tw.Flush(); e != nil {
		return e
	}
	_, e := fmt.Fprintf(out, "skipped: %d malformed line(s)\n", res.Skipped)
	return e
}

func codeSummary(m map[string]int) string {
	if len(m) == 0 {
		return "-"
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, fmt.Sprintf("%s=%d", k, m[k]))
	}
	return strings.Join(parts, " ")
}
