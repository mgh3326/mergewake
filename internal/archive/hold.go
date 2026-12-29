package archive

import (
	"context"
	"encoding/json"
	"path"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/mgh3326/mergewake/internal/config"
	"github.com/mgh3326/mergewake/internal/reap"
)

// Hold is a retryable skip. Paths contains at most 20 matches.
type Hold struct {
	Notified bool      `json:"notified,omitempty"`
	Lane     string    `json:"lane"`
	Kinds    string    `json:"kinds"`
	Paths    []string  `json:"paths"`
	Total    int       `json:"total"`
	Started  time.Time `json:"started,omitempty"`
}

func (h *Hold) Error() string { return "held:" + h.Kinds }
func (h *Hold) Unwrap() error { return &Skip{h.Error()} }

// A nil planned list is the initial check. A marked folder defers file
// holds until the planner supplies its (possibly empty) list of copied files and omitted metadata.
func (a *Archiver) hold(ctx context.Context, h reap.Host, job, dir string, files []File, checkouts map[string]bool, planned []string) *Hold {
	checkFiles := len(a.HoldFiles) > 0 && !ExcludedName(a.HoldFilesExcept, job)
	if !checkFiles && (!a.HoldCheckouts || len(checkouts) == 0) {
		return nil
	}
	var claim string
	var oldest, claimed int64
	for _, f := range files {
		if f.kind != 'f' {
			continue
		}
		if planned == nil && f.Path == keepWholeMarker {
			checkFiles = false
		}
		if path.Dir(f.Path) != "events" || !strings.HasSuffix(f.Path, ".json") {
			continue
		}
		if oldest == 0 || f.Mtime < oldest {
			oldest = f.Mtime
		}
		if strings.HasSuffix(f.Path, "-job.claim.json") && f.Path > claim {
			claim, claimed = f.Path, f.Mtime
		}
	}
	rules := a.rebuildableRules(files, checkouts, nil)
	hold := &Hold{Lane: a.HoldLane}
	if a.HoldCheckouts && planned == nil {
		for root := range checkouts {
			if !rules.covers(a, root+"/.git") {
				hold.Paths = append(hold.Paths, root)
			}
		}
		sort.Strings(hold.Paths)
	}
	checkoutCount := len(hold.Paths)
	if checkFiles {
		for _, f := range files {
			if f.kind != 'f' || rules.covers(a, f.Path) {
				continue
			}
			// The planner supplies sorted paths.
			if _, selected := slices.BinarySearch(planned, f.Path); selected {
				continue
			}
			for _, pattern := range a.HoldFiles {
				if match, _ := path.Match(strings.ToLower(pattern), strings.ToLower(path.Base(f.Path))); match {
					if f.Path == "abandoned-worktree.patch" && f.Size >= 1 && f.Size <= 4096 && a.headerOnlyPatch(ctx, h, dir, f) {
						break
					}
					hold.Paths = append(hold.Paths, f.Path)
					break
				}
			}
		}
	}
	if len(hold.Paths) == 0 {
		return nil
	}
	if checkoutCount == 0 {
		hold.Kinds = "file"
	} else if len(hold.Paths) > checkoutCount {
		hold.Kinds = "checkout,file"
	} else {
		hold.Kinds = "checkout"
	}
	hold.Total = len(hold.Paths)
	if hold.Total > 20 {
		hold.Paths = hold.Paths[:20]
	}
	if claim != "" {
		oldest = claimed
		var event struct {
			Payload struct {
				OwnerLane string `json:"owner_lane"`
			} `json:"payload"`
		}
		b, err := a.on(ctx, h.SSH, "", "cat", path.Join(dir, claim))
		if err == nil && json.Unmarshal(b, &event) == nil && config.PanewireLane(event.Payload.OwnerLane) {
			hold.Lane = event.Payload.OwnerLane
		}
	}
	if oldest != 0 {
		hold.Started = time.Unix(oldest, 0).UTC()
	}
	return hold
}

// A clean sweep still writes a patch. Only trust a complete read of the
// listed file, and keep leading whitespace significant for status lines.
func (a *Archiver) headerOnlyPatch(ctx context.Context, h reap.Host, dir string, f File) bool {
	body, err := a.on(ctx, h.SSH, "", "cat", path.Join(dir, f.Path))
	if err != nil || int64(len(body)) != f.Size {
		return false
	}
	for line := range strings.Lines(string(body)) {
		if !strings.HasPrefix(line, "#") && strings.TrimSpace(line) != "" {
			return false
		}
	}
	return true
}
