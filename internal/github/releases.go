package github

import (
	"context"
	"net/url"
	"time"
)

// Release is the repository's latest GitHub release.
type Release struct {
	TagName     string    `json:"tag_name"`
	Draft       bool      `json:"draft"`
	Prerelease  bool      `json:"prerelease"`
	PublishedAt time.Time `json:"published_at"`
	HTMLURL     string    `json:"html_url"`
}

// CommitStatus is one context in the combined status for a commit.
type CommitStatus struct {
	Context   string    `json:"context"`
	State     string    `json:"state"`
	UpdatedAt time.Time `json:"updated_at"`
}

// LatestRelease reads GitHub's latest-flagged release through the normal
// response cache, ETag validation and request budget path.
func (c *Client) LatestRelease(ctx context.Context, repo string) (Release, error) {
	var release Release
	err := c.json(ctx, "GET", base(repo)+"/releases/latest", nil, &release)
	return release, err
}

// CommitStatuses reads the combined status endpoint for a tag or commit ref.
func (c *Client) CommitStatuses(ctx context.Context, repo, ref string) ([]CommitStatus, error) {
	var result struct {
		Statuses []CommitStatus `json:"statuses"`
	}
	err := c.json(ctx, "GET", base(repo)+"/commits/"+url.PathEscape(ref)+"/status", nil, &result)
	return result.Statuses, err
}
