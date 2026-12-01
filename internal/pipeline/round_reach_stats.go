package pipeline

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"time"

	"github.com/mgh3326/mergewake/internal/config"
	"github.com/mgh3326/mergewake/internal/github"
)

// RoundReachStatsRow is one weekly grouping in one of the round-reach tables.
type RoundReachStatsRow struct {
	Week  string `json:"week"`
	Table string `json:"table"`
	Key   string `json:"key"`
	PRs   int    `json:"prs"`
	R3    int    `json:"r3"`
	R5    int    `json:"r5"`
	R7    int    `json:"r7"`
}

type roundReachReview struct {
	PR         int    `json:"pr"`
	Round      int    `json:"round"`
	Pass       int    `json:"pass"`
	Seat       string `json:"seat"`
	PRGrade    string `json:"pr_grade"`
	Head       string `json:"head"`
	FirstRound *bool  `json:"first_round"`
}

type roundReachDecision struct {
	Time    time.Time        `json:"time"`
	Command string           `json:"command"`
	Value   roundReachReview `json:"value"`
}

type roundReachPR struct {
	repo       string
	number     int
	maxRound   int
	firstSeat  string
	prGrade    string
	earliest   time.Time
	seatHeads  []roundReachSeatHead
	seatByHead map[string]int
}

type roundReachSeatHead struct {
	firstRound string
	pass2      string
}

type roundReachPullReader interface {
	Pull(context.Context, string, int) (github.Pull, error)
}

type roundReachMetadataReader interface {
	PullMetadata(context.Context, string, int) (github.Pull, error)
}

// RoundReachStats counts reviewed PRs once by their creation week, fetching
// each PR's additions, creation time and trailers through the budget-aware
// GitHub client. It does not modify audit data or any other local state.
func RoundReachStats(ctx context.Context, stateDir string, repos []config.Repo, since, until time.Time, gh roundReachPullReader) ([]RoundReachStatsRow, error) {
	prs := map[string]*roundReachPR{}
	for _, repo := range repos {
		if err := scanRoundReachDecisions(filepath.Join(stateDir, repo.Name, "decisions.jsonl"), repo.Name, prs); err != nil {
			return nil, err
		}
	}
	for _, pr := range prs {
		if pr.firstSeat != "" || len(pr.seatHeads) == 0 {
			continue
		}
		first := pr.seatHeads[0]
		pr.firstSeat = first.firstRound
		if pr.firstSeat == "" {
			pr.firstSeat = first.pass2
		}
	}
	counts := map[[3]string]*RoundReachStatsRow{}
	for _, pr := range prs {
		if !since.IsZero() && !pr.earliest.IsZero() && pr.earliest.Before(since) {
			continue
		}
		var pull github.Pull
		var err error
		if metadata, ok := gh.(roundReachMetadataReader); ok {
			pull, err = metadata.PullMetadata(ctx, pr.repo, pr.number)
		} else {
			pull, err = gh.Pull(ctx, pr.repo, pr.number)
		}
		if err != nil {
			return nil, fmt.Errorf("read %s#%d: %w", pr.repo, pr.number, err)
		}
		created, err := time.Parse(time.RFC3339, pull.CreatedAt)
		if err != nil {
			return nil, fmt.Errorf("%s#%d has invalid created_at %q: %w", pr.repo, pr.number, pull.CreatedAt, err)
		}
		if (!since.IsZero() && created.Before(since)) || (!until.IsZero() && !created.Before(until)) {
			continue
		}
		author, grade := roundReachTrailers(pull.Body)
		if author == "" {
			author = "unknown"
		}
		if grade == "" {
			grade = pr.prGrade
		}
		if grade == "" {
			grade = "unknown"
		}
		week := weekStartUTC(created)
		keys := [][2]string{{"lines", roundReachBand(pull.Additions)}, {"author_grade", author + " / " + grade}, {"reviewer", pr.firstSeat}}
		if pr.firstSeat == "" {
			keys[2][1] = "unknown"
		}
		for _, pair := range keys {
			key := [3]string{week, pair[0], pair[1]}
			row := counts[key]
			if row == nil {
				row = &RoundReachStatsRow{Week: week, Table: pair[0], Key: pair[1]}
				counts[key] = row
			}
			row.PRs++
			if pr.maxRound >= 3 {
				row.R3++
			}
			if pr.maxRound >= 5 {
				row.R5++
			}
			if pr.maxRound >= 7 {
				row.R7++
			}
		}
	}
	rows := make([]RoundReachStatsRow, 0, len(counts))
	for _, row := range counts {
		rows = append(rows, *row)
	}
	tableOrder := map[string]int{"lines": 0, "author_grade": 1, "reviewer": 2}
	bandOrder := map[string]int{"<100": 0, "100-399": 1, "400-999": 2, "1000-1999": 3, "2000+": 4}
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].Week != rows[j].Week {
			return rows[i].Week < rows[j].Week
		}
		if tableOrder[rows[i].Table] != tableOrder[rows[j].Table] {
			return tableOrder[rows[i].Table] < tableOrder[rows[j].Table]
		}
		if rows[i].Table == "lines" && bandOrder[rows[i].Key] != bandOrder[rows[j].Key] {
			return bandOrder[rows[i].Key] < bandOrder[rows[j].Key]
		}
		return rows[i].Key < rows[j].Key
	})
	return rows, nil
}

func scanRoundReachDecisions(path, repo string, prs map[string]*roundReachPR) error {
	f, err := os.Open(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer f.Close()
	s := bufio.NewScanner(f)
	// Audit lines can include reviewer metadata and may exceed Scanner's default.
	s.Buffer(make([]byte, 64*1024), 4*1024*1024)
	for s.Scan() {
		var ev roundReachDecision
		if json.Unmarshal(s.Bytes(), &ev) != nil || ev.Command != "review" || ev.Value.PR <= 0 {
			continue
		}
		key := fmt.Sprintf("%s\x00%d", repo, ev.Value.PR)
		pr := prs[key]
		if pr == nil {
			pr = &roundReachPR{repo: repo, number: ev.Value.PR}
			prs[key] = pr
		}
		if ev.Value.Round > pr.maxRound {
			pr.maxRound = ev.Value.Round
		}
		if !ev.Time.IsZero() && (pr.earliest.IsZero() || ev.Time.Before(pr.earliest)) {
			pr.earliest = ev.Time
		}
		if ev.Value.Seat != "" {
			firstRound := ev.Value.FirstRound != nil && *ev.Value.FirstRound
			if ev.Value.FirstRound == nil {
				firstRound = ev.Value.Round == 1 && ev.Value.Pass == 1
			}
			if ev.Value.Head == "" {
				if firstRound && pr.firstSeat == "" {
					pr.firstSeat = ev.Value.Seat
				}
			} else {
				idx, ok := pr.seatByHead[ev.Value.Head]
				if !ok {
					if pr.seatByHead == nil {
						pr.seatByHead = map[string]int{}
					}
					idx = len(pr.seatHeads)
					pr.seatByHead[ev.Value.Head] = idx
					pr.seatHeads = append(pr.seatHeads, roundReachSeatHead{})
				}
				head := &pr.seatHeads[idx]
				if firstRound {
					head.firstRound = ev.Value.Seat
				}
				if ev.Value.Pass == 2 && head.pass2 == "" {
					head.pass2 = ev.Value.Seat
				}
			}
		}
		if ev.Value.PRGrade != "" {
			pr.prGrade = ev.Value.PRGrade
		}
	}
	if err := s.Err(); err != nil {
		return err
	}
	return nil
}

func roundReachBand(additions int) string {
	switch {
	case additions < 100:
		return "<100"
	case additions < 400:
		return "100-399"
	case additions < 1000:
		return "400-999"
	case additions < 2000:
		return "1000-1999"
	default:
		return "2000+"
	}
}

func roundReachTrailers(body string) (author, grade string) {
	return trailer(body, "Mergewake-Author-Profile"), trailer(body, "Mergewake-Grade")
}
