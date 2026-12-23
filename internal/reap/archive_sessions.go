package reap

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
)

// ArchiveUsage contains the names and working directories that protect job
// folders. The archive scan has no pane IDs and cannot drive pane operations.
type ArchiveUsage struct {
	Names []string
	Cwds  []string
}

// ArchiveUsage reads all running sessions on this host. A partial snapshot
// cannot prove that a job folder is unused.
func (e Exec) ArchiveUsage(ctx context.Context) (ArchiveUsage, error) {
	var usage ArchiveUsage
	b, err := e.Run(ctx, "herdr", "session", "list", "--json")
	if err != nil {
		return usage, fmt.Errorf("herdr session list: %w", err)
	}
	var list struct {
		Sessions []struct {
			Name    string `json:"name"`
			Running *bool  `json:"running"`
		} `json:"sessions"`
	}
	if err := json.Unmarshal(b, &list); err != nil {
		return usage, fmt.Errorf("herdr session list: %w", err)
	}
	if list.Sessions == nil {
		return usage, errors.New("herdr session list: missing sessions")
	}
	running := false
	for _, session := range list.Sessions {
		if session.Running == nil {
			return ArchiveUsage{}, errors.New("herdr session list: missing running flag")
		}
		if !*session.Running {
			continue
		}
		if session.Name == "" {
			return ArchiveUsage{}, errors.New("herdr session list: missing running session name")
		}
		running = true
		for _, listing := range []struct{ kind, array string }{
			{"agent", "agents"}, {"pane", "panes"}, {"tab", "tabs"},
		} {
			rows, err := archiveSessionRows(ctx, e, session.Name, listing.kind, listing.array)
			if err != nil {
				return ArchiveUsage{}, err
			}
			for _, row := range rows {
				if listing.kind == "agent" && row.Name != "" {
					usage.Names = append(usage.Names, row.Name)
				}
				if listing.kind == "tab" && row.Label != "" {
					usage.Names = append(usage.Names, row.Label)
				}
				if listing.kind != "tab" {
					for _, cwd := range []string{row.Cwd, row.ForegroundCwd} {
						if cwd != "" {
							usage.Cwds = append(usage.Cwds, cwd)
						}
					}
				}
			}
		}
	}
	if !running {
		return ArchiveUsage{}, errors.New("herdr session list: no running session")
	}
	return usage, nil
}

type archiveSessionRow struct {
	Name          string `json:"name"`
	Cwd           string `json:"cwd"`
	Label         string `json:"label"`
	ForegroundCwd string `json:"foreground_cwd"`
}

func archiveSessionRows(ctx context.Context, e Exec, session, kind, array string) ([]archiveSessionRow, error) {
	b, err := e.Run(ctx, "herdr", "--session", session, kind, "list")
	if err != nil {
		return nil, fmt.Errorf("herdr session %q %s list: %w", session, kind, err)
	}
	var list struct {
		Result map[string]json.RawMessage `json:"result"`
	}
	if err := json.Unmarshal(b, &list); err != nil {
		return nil, fmt.Errorf("herdr session %q %s list: %w", session, kind, err)
	}
	var rows []archiveSessionRow
	if raw := list.Result[array]; raw != nil {
		if err := json.Unmarshal(raw, &rows); err != nil {
			return nil, fmt.Errorf("herdr session %q %s list: %w", session, kind, err)
		}
	}
	if rows == nil {
		return nil, fmt.Errorf("herdr session %q %s list: missing %s", session, kind, array)
	}
	return rows, nil
}
