package pipeline

import (
	"bytes"
	"cmp"
	"context"
	"fmt"
	"maps"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/mgh3326/mergewake/internal/config"
	"github.com/mgh3326/mergewake/internal/fsutil"
	"github.com/mgh3326/mergewake/internal/integrations"
)

// The kept-worktree report reads the seen file (worker_seen.go) once a day: one
// hk document per repository lists every worker checkout still kept, and the
// repository's lane hears once of each that has stayed past keptOverdueAfter.
// It judges no worktree and calls no host.

const (
	// keptOverdueAfter is how long after first_seen a kept checkout is
	// announced.
	keptOverdueAfter = 48 * time.Hour
	// keptStaleAfter is how old last_seen may be for an announcement: an entry
	// of a host no pass has listed since may be gone.
	keptStaleAfter = 24 * time.Hour
)

// The report's hk write and event run outside the pass budget, so together they
// get the smaller of keptReportMax and a quarter of what the pass has left: a
// hanging hk leaves the later stages their time. Under keptReportMin the report
// waits for the next pass. Tests shorten both.
var (
	keptReportMax = 30 * time.Second
	keptReportMin = 5 * time.Second
)

// keptReportLimit is that deadline for a report starting on ctx; false means
// the pass has too little left to report.
func keptReportLimit(ctx context.Context) (time.Duration, bool) {
	b, _ := ctx.Value(reapBudgetKey{}).(reapBudget)
	if b.deadline.IsZero() {
		return keptReportMax, true
	}
	limit := min(time.Until(b.deadline)/4, keptReportMax)
	return limit, limit >= keptReportMin
}

// keptWorktrees is the file kept-worktrees.json.
type keptWorktrees struct {
	// Day is the UTC date of the last day reported.
	Day string `json:"day"`
	// Listed is the number of entries of that day's record.
	Listed int `json:"listed"`
	// Notified holds the first_seen of each announced entry, by keptKey, so a
	// path that went and came back counts as new.
	Notified map[string]time.Time `json:"notified"`
}

func keptKey(host, path string) string { return host + "\n" + path }

// decideKeptWorktrees is one new day's decision over the record: the document
// to write (nil for none), the keys newly overdue and the state that follows.
func decideKeptWorktrees(repo string, seen workerSeen, prev keptWorktrees, now time.Time) (body []byte, newly []string, next keptWorktrees) {
	now = now.UTC()
	next = keptWorktrees{Day: now.Format(time.DateOnly), Notified: map[string]time.Time{}}
	for host, h := range seen.Hosts {
		for path, e := range h.Entries {
			next.Listed++
			key := keptKey(host, path)
			if at, ok := prev.Notified[key]; ok && at.Equal(e.FirstSeen) {
				next.Notified[key] = at
				continue
			}
			// An open PR's checkout is meant to be there. It is not marked
			// either, so it is announced if it stays after the PR closes.
			// The reason alone covers a file written before open_pr.
			if e.OpenPR || e.Reason == "open-pr" || now.Sub(e.FirstSeen) < keptOverdueAfter || now.Sub(e.LastSeen) > keptStaleAfter {
				continue
			}
			next.Notified[key] = e.FirstSeen
			newly = append(newly, key)
		}
	}
	// With nothing kept, the empty document is written once, over a last one
	// that listed something.
	if next.Listed == 0 && prev.Listed == 0 {
		return nil, nil, next
	}
	slices.Sort(newly)
	return keptWorktreesDocument(repo, seen, next.Listed, now), newly, next
}

// keptReason is the reason an entry counts under in the document's count table:
// the reason's text before its first ':', and open-pr for an open PR's entry
// whatever its reason names.
func keptReason(e workerSeenEntry) string {
	if e.OpenPR || e.Reason == "open-pr" {
		return "open-pr"
	}
	reason, _, _ := strings.Cut(e.Reason, ":")
	return reason
}

// keptWorktreesDocument is the Markdown list of the record's entries, per host,
// oldest first, with each host's count by reason above its rows. It is
// operator-facing, so Korean.
func keptWorktreesDocument(repo string, seen workerSeen, listed int, now time.Time) []byte {
	stamp := func(t time.Time) string {
		if t.IsZero() {
			return "-"
		}
		return t.UTC().Format(time.RFC3339)
	}
	// A pipe or a line break in a path or branch would break the table.
	cell := strings.NewReplacer("|", `\|`, "\r", " ", "\n", " ").Replace
	var b bytes.Buffer
	fmt.Fprintf(&b, "# 보관 중인 워커 워크트리: %s\n\n- 작성 시각: %s\n- 항목 수: %d\n\n", repo, stamp(now), listed)
	b.WriteString("처음 확인(`first_seen`)은 체크아웃을 만든 때가 아니라 기록이 시작된 뒤부터 셉니다.\n")
	if listed == 0 {
		b.WriteString("\n보관 중인 워크트리가 없습니다.\n")
	}
	for _, host := range slices.Sorted(maps.Keys(seen.Hosts)) {
		h := seen.Hosts[host]
		fmt.Fprintf(&b, "\n## 호스트 %s\n\n- 마지막 전체 목록 확인(`listed_at`): %s\n", host, stamp(h.ListedAt))
		if len(h.Entries) == 0 {
			continue
		}
		counts := map[string]int{}
		for _, e := range h.Entries {
			counts[keptReason(e)]++
		}
		reasons := slices.SortedFunc(maps.Keys(counts), func(a, c string) int {
			return cmp.Or(cmp.Compare(counts[c], counts[a]), cmp.Compare(a, c))
		})
		b.WriteString("\n| 사유 | 개수 |\n|---|---|\n")
		for _, r := range reasons {
			fmt.Fprintf(&b, "| %s | %d |\n", cell(r), counts[r])
		}
		paths := slices.SortedFunc(maps.Keys(h.Entries), func(a, c string) int {
			return cmp.Or(h.Entries[a].FirstSeen.Compare(h.Entries[c].FirstSeen), cmp.Compare(a, c))
		})
		heading, rule := "", ""
		for _, e := range h.Entries {
			if e.TakenOverBy != "" {
				heading, rule = " taken_over_by |", "---|"
				break
			}
		}
		b.WriteString("\n| 경로 | 브랜치 | PR | 사유 | 처음 확인 | 마지막 확인 | 경과 일수 |" + heading + "\n|---|---|---|---|---|---|---|" + rule + "\n")
		for _, path := range paths {
			e := h.Entries[path]
			pr := "-"
			if e.PR != 0 {
				pr = "#" + strconv.Itoa(e.PR)
			}
			extra := ""
			if heading != "" {
				extra = " " + cell(e.TakenOverBy) + " |"
			}
			fmt.Fprintf(&b, "| %s | %s | %s | %s | %s | %s | %d |%s\n", cell(path), cell(e.Branch), pr, cell(e.Reason),
				stamp(e.FirstSeen), stamp(e.LastSeen), int(now.Sub(e.FirstSeen)/(24*time.Hour)), extra)
		}
	}
	return b.Bytes()
}

// reportKeptWorktrees writes the day's document and then tells the owner lane
// of the checkouts newly overdue. The state moves only once both are done, so a
// failed pass is tried again with the same document key and event id. Both calls
// share one deadline (keptReportLimit).
func (s *Service) reportKeptWorktrees(ctx context.Context, r config.Repo) (errs []error) {
	path := filepath.Join(s.state(r.Name), "kept-worktrees.json")
	defer lockPath(path)()
	fail := func(what string, e error) []error {
		return append(errs, fmt.Errorf("kept worktrees: %s: %w", what, e))
	}
	// Measured here, as the report starts, before its own file reads.
	limit, enough := keptReportLimit(ctx)
	now := s.now().UTC()
	var prev keptWorktrees
	// ReadJSON reports true once the bytes are read, so an error beside it is a
	// decode error.
	read, e := fsutil.ReadJSON(path, &prev)
	if e != nil {
		errs = fail("state file", e)
		if !read {
			return errs
		}
		// A failed decode can leave a part behind: start from nothing.
		prev = keptWorktrees{}
	}
	if prev.Day == now.Format(time.DateOnly) {
		return errs
	}
	var seen workerSeen
	found, e := fsutil.ReadJSON(s.workerSeenPath(r.Name), &seen)
	if e != nil {
		return fail("seen file", e)
	}
	if !found || !enough {
		return errs
	}
	body, newly, next := decideKeptWorktrees(r.Name, seen, prev, now)
	if body != nil {
		slug := strings.ReplaceAll(r.Name, "/", "-")
		key := "mergewake/kept-worktrees/" + slug
		// As reportContext, it outlives a cancelled pass.
		reportCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), limit)
		defer cancel()
		if e := s.Sink.Record(reportCtx, key, body); e != nil {
			return fail("document "+key, e)
		}
		if len(newly) > 0 {
			if e := s.Notifier.Notify(reportCtx, integrations.Event{
				ID: fmt.Sprintf("mergewake-kept-worktrees-%s-%s", slug, next.Day),
				Text: fmt.Sprintf("[mergewake] %s 보관 워크트리: 새로 2일 경과 %d건, 전체 %d건 | hk:doc/%s",
					r.Name, len(newly), next.Listed, key),
				Lane: s.ownerLane(r),
				Type: "info",
			}); e != nil {
				return fail("event", e)
			}
		}
	}
	if e := fsutil.WriteJSON(path, next); e != nil {
		return fail("state file", e)
	}
	return errs
}
