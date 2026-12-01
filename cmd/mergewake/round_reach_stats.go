package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"text/tabwriter"

	"github.com/mgh3326/mergewake/internal/config"
	"github.com/mgh3326/mergewake/internal/github"
	"github.com/mgh3326/mergewake/internal/integrations"
	"github.com/mgh3326/mergewake/internal/pipeline"
)

const roundReachStatsUsage = "usage: mergewake round-reach-stats [--repo owner/name] [--since YYYY-MM-DD|RFC3339] [--until YYYY-MM-DD|RFC3339] [--json]"

func runRoundReachStats(ctx context.Context, args []string, out, stderr io.Writer) error {
	return runRoundReachStatsWithClientFactory(ctx, args, out, stderr, func(token string) *github.Client {
		gh := github.New(token)
		configureGitHubClient(gh)
		return gh
	})
}

func runRoundReachStatsWithClientFactory(ctx context.Context, args []string, out, stderr io.Writer, clientFactory func(string) *github.Client) error {
	fs := flag.NewFlagSet("round-reach-stats", flag.ContinueOnError)
	fs.SetOutput(stderr)
	cfgPath := fs.String("config", "~/.config/mergewake/config.yaml", "host YAML config")
	repoName := fs.String("repo", "", "configured owner/name (default: every configured repo)")
	since := fs.String("since", "", "count PRs created at or after this UTC date or RFC 3339 instant")
	until := fs.String("until", "", "count PRs created strictly before this UTC date or RFC 3339 instant")
	asJSON := fs.Bool("json", false, "print a JSON array of weekly round-reach rows")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 0 {
		return errors.New("unexpected positional arguments; " + roundReachStatsUsage)
	}
	from, err := parseRoundRuleStatsTime("--since", *since)
	if err != nil {
		return fmt.Errorf("%v; %s", err, roundReachStatsUsage)
	}
	to, err := parseRoundRuleStatsTime("--until", *until)
	if err != nil {
		return fmt.Errorf("%v; %s", err, roundReachStatsUsage)
	}
	if !from.IsZero() && !to.IsZero() && !to.After(from) {
		return errors.New("--until must be after --since; " + roundReachStatsUsage)
	}
	c, err := config.Load(config.Expand(*cfgPath))
	if err != nil {
		return err
	}
	repos := c.Repos
	if *repoName != "" {
		r, err := c.Repo(*repoName)
		if err != nil {
			return err
		}
		repos = []config.Repo{r}
	}
	token, err := resolveToken(ctx, integrations.Exec{}, c.TokenEnv)
	if err != nil {
		return err
	}
	gh := clientFactory(token)
	gh.Stderr = stderr
	rows, err := pipeline.RoundReachStats(ctx, c.StateDir, repos, from, to, gh)
	if err != nil {
		return err
	}
	return printRoundReachStats(rows, *asJSON, out)
}

func printRoundReachStats(rows []pipeline.RoundReachStatsRow, asJSON bool, out io.Writer) error {
	if asJSON {
		return json.NewEncoder(out).Encode(rows)
	}
	if len(rows) == 0 {
		_, err := fmt.Fprintln(out, "No reviewed PRs in range.")
		return err
	}
	weeks := make([]string, 0)
	for _, row := range rows {
		if len(weeks) == 0 || weeks[len(weeks)-1] != row.Week {
			weeks = append(weeks, row.Week)
		}
	}
	labels := map[string]string{"lines": "By added lines", "author_grade": "By author seat and grade", "reviewer": "By first-round reviewer seat"}
	tableOrder := []string{"lines", "author_grade", "reviewer"}
	for wi, week := range weeks {
		if wi > 0 {
			if _, err := fmt.Fprintln(out); err != nil {
				return err
			}
		}
		if _, err := fmt.Fprintf(out, "Week of %s\n", week); err != nil {
			return err
		}
		for _, table := range tableOrder {
			group := make([]pipeline.RoundReachStatsRow, 0)
			for _, row := range rows {
				if row.Week == week && row.Table == table {
					group = append(group, row)
				}
			}
			if len(group) == 0 {
				continue
			}
			if _, err := fmt.Fprintf(out, "%s\n", labels[table]); err != nil {
				return err
			}
			tw := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
			fmt.Fprintln(tw, "KEY\tPRS\tR3+\tR5+\tR7")
			for _, row := range group {
				fmt.Fprintf(tw, "%s\t%d\t%d (%.1f%%)\t%d (%.1f%%)\t%d (%.1f%%)\n", row.Key, row.PRs,
					row.R3, share(row.R3, row.PRs), row.R5, share(row.R5, row.PRs), row.R7, share(row.R7, row.PRs))
			}
			if err := tw.Flush(); err != nil {
				return err
			}
		}
	}
	return nil
}

func share(count, total int) float64 {
	if total == 0 {
		return 0
	}
	return float64(count) * 100 / float64(total)
}
