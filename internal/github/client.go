// Package github implements the GitHub API behind the pipeline's interfaces.
package github

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/mgh3326/mergewake/internal/changestate"
	"github.com/mgh3326/mergewake/internal/github/webhookstate"
	"github.com/mgh3326/mergewake/internal/policy"
)

// maxFileSize bounds one repository file the client reads whole.
const maxFileSize = 32 << 20

// safePath reports whether p is a clean relative repository path.
func safePath(p string) bool {
	return p != "" && p != "." && !path.IsAbs(p) && path.Clean(p) == p && p != ".." && !strings.HasPrefix(p, "../") && !strings.ContainsAny(p, "\\\x00\r\n")
}

type Client struct {
	Changes                   changestate.Writer
	ChangeLogin               string
	changeHeads               sync.Map
	mergedStateSkipped        atomic.Uint64
	changeJobsMu              sync.Mutex
	changeJobs                map[string]chan struct{}
	BaseURL, UploadURL, Token string
	HTTP                      *http.Client
	// Stderr receives throttle-wait log lines; nil means os.Stderr.
	Stderr io.Writer
	// Now supplies the client's current time; nil means time.Now. Rate-limit
	// waits remain real, context-aware sleeps in production.
	Now func() time.Time
	// ContentPostInterval spaces content-creating POST requests per credential.
	// It is zero on New clients used by tests and HTTP fakes; production wires
	// the operator config default.
	ContentPostInterval time.Duration
	// SecondaryLimitInitial and SecondaryLimitMaximum configure secondary-limit
	// backoff. Zero values use the GitHub defaults.
	SecondaryLimitInitial time.Duration
	SecondaryLimitMaximum time.Duration
	// waitUntil is replaceable in tests; production waits remain context-aware timers.
	waitUntil func(context.Context, time.Time) error
	// Polling honours X-Poll-Interval waits between requests sharing a key.
	// Polling loops (daemon, watch, agent) set it; one-shot commands leave it
	// false so a recorded interval never stalls a single run. Retry-After,
	// 403/429 backoff and rate-limit pacing apply either way.
	Polling bool
	// Objects, when set, caches sha-addressed objects (commits, trees, blobs,
	// files read through a commit) across passes and processes. Nil means every
	// read goes to GitHub.
	Objects ObjectCache
	// DiffObserver, when set, is told each PR diff the API returned, on its own
	// goroutine after the caller has its answer. It never changes or delays the
	// result; it is the shadow path.
	DiffObserver func(ctx context.Context, repo string, n int, diff string)
	// HKTimeout bounds one hk review read; zero means the default.
	HKTimeout time.Duration
	hk        HKReviewSource
	hkPrimary bool
	hkCounts  hkReviewCounters
	// Webhook, when set, holds what verified deliveries carried. Every Pull,
	// head-check and review-history read compares it with the API (shadow) and
	// seeds it from the API; with ServeWebhookState on it answers instead.
	Webhook           *webhookstate.Store
	serveWebhookState bool
	app               *appAuth
	poll              pollingState
	evidence          evidenceCache
	writes            writeEpochs
	mergeCommits      mergeCommits
}

func (c *Client) now() time.Time {
	if c.Now != nil {
		return c.Now()
	}
	return time.Now()
}

// ServeWebhookState is the phase switch of docs/webhook-state.md. Off (phase 1),
// stored webhook state is only compared with what the API says. On (phase 2),
// a Pull, head-check or review-history read that is not fresh is answered from
// the stored state when it holds a recent value, and goes to the API when it
// does not. Reads under FreshEvidence always go to the API.
const ServeWebhookState = false

func New(token string) *Client {
	return &Client{BaseURL: "https://api.github.com", UploadURL: "https://uploads.github.com", Token: token, HTTP: &http.Client{Timeout: 45 * time.Second}, serveWebhookState: ServeWebhookState}
}

type APIError struct {
	Code         int
	Method, Path string
	// Message is GitHub's own error text from the response body, bounded and
	// redacted (see apiMessage). Empty when the body had none.
	Message string
	// BudgetExhausted marks a 403 that GitHub sent with the primary budget
	// spent (X-RateLimit-Remaining 0) and without Retry-After or a
	// secondary-limit body. It is a wait for the budget's reset, not a refusal
	// of the request.
	BudgetExhausted bool
}

// RateLimitedError marks a request GitHub asked the client to delay.
type RateLimitedError struct {
	API       *APIError
	Until     time.Time
	Secondary bool
}

func (e *RateLimitedError) Error() string {
	if e.API != nil {
		return e.API.Error()
	}
	if e.Secondary {
		return "GitHub secondary rate limit"
	}
	return "GitHub rate limit wait"
}

func (e *RateLimitedError) Unwrap() error { return e.API }

func (e *APIError) Error() string {
	s := fmt.Sprintf("GitHub %s %s: HTTP %d", e.Method, e.Path, e.Code)
	if e.Message != "" {
		s += ": " + e.Message
	}
	return s
}
func NotFound(e error) bool { var a *APIError; return errors.As(e, &a) && a.Code == 404 }

// errAppDenied marks a read the App's installation token was refused (401 or
// 403). The repository now falls back to the user token, and request retries.
var errAppDenied = errors.New("GitHub App request refused")

// ErrAmbiguousCheck marks a check run and a commit status of the same name
// whose decisive verdicts disagree. A re-run that posts a status beside the
// original run is the usual source; callers holding recorded evidence resolve
// that themselves instead of reading the commit as green.
var ErrAmbiguousCheck = errors.New("ambiguous check and status")

func (c *Client) request(ctx context.Context, method, route, accept string, data []byte) ([]byte, error) {
	b, e := c.send(ctx, method, route, accept, data, c.credentialFor(ctx, method, route, data))
	if errors.Is(e, errAppDenied) {
		return c.send(ctx, method, route, accept, data, userCredential(c.Token))
	}
	return b, e
}

// graphql sends a GraphQL document about repo. The document decides the
// credential: a query reads with repo's installation token, a mutation with
// the user token.
func (c *Client) graphql(ctx context.Context, repo, query string, variables map[string]any, out any) error {
	return c.json(context.WithValue(ctx, graphqlRepoKey{}, repo), "POST", "/graphql", map[string]any{"query": query, "variables": variables}, out)
}

func (c *Client) send(ctx context.Context, method, route, accept string, data []byte, cred credential) ([]byte, error) {
	endpoint := c.BaseURL + route
	if strings.HasPrefix(route, "UPLOAD ") {
		endpoint = c.UploadURL + strings.TrimPrefix(route, "UPLOAD ")
	}
	// The credential kind is part of the key: a body or poll window recorded
	// under one credential is never replayed for, or revalidated by, the other.
	key := method + " " + endpoint + " " + accept + " " + cred.kind
	fresh := isFresh(ctx)
	if method != "GET" && route != "/graphql" {
		// Whatever the outcome, the write may have changed what any pass memoized.
		defer c.writes.bump(memoRepo(route))
		// Its delivery may not have arrived yet, so nothing stored answers a read.
		defer c.distrustWebhookState(memoRepo(route))
	}
	if method == "GET" && !fresh {
		if hit, e := c.pollShortcut(key); e != nil {
			return nil, e
		} else if hit.Replay && hit.Code == http.StatusNotFound {
			return nil, &APIError{Code: http.StatusNotFound, Method: method, Path: strings.Split(route, "?")[0]}
		} else if hit.ETag != "" || hit.Replay {
			return append([]byte(nil), hit.Body...), nil
		}
	}
	// A mutation that clears this repository while the request is in flight
	// makes its response older than the cache: it is never stored.
	mark := c.poll.markRead(normalizeMemoRepo(memoRepo(strings.Split(route, "?")[0])))
	release, cached, e := c.beginRequest(ctx, key, fresh, cred.id, contentCreation(method, route))
	if e != nil {
		return nil, e
	}
	defer release()
	req, e := http.NewRequestWithContext(ctx, method, endpoint, bytes.NewReader(data))
	if e != nil {
		return nil, e
	}
	req.Header.Set("Accept", accept)
	if method == "GET" && cached.ETag != "" && ctx.Value(uncachedRequestKey{}) == nil {
		req.Header.Set("If-None-Match", cached.ETag)
	}
	req.Header.Set("X-GitHub-Api-Version", "2026-03-10")
	req.Header.Set("User-Agent", "mergewake")
	if cred.token != "" {
		req.Header.Set("Authorization", "Bearer "+cred.token)
	}
	if data != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	requestStarted := time.Now()
	resp, e := c.HTTP.Do(req)
	requestTime := time.Since(requestStarted)
	if e != nil {
		recordRequest(ctx, method, route, 0, cred.kind, requestTime)
		if cause := context.Cause(ctx); cause != nil {
			e = cause
		}
		return nil, fmt.Errorf("GitHub %s request failed: %w", method, e)
	}
	defer resp.Body.Close()
	recordRequest(ctx, method, route, resp.StatusCode, cred.kind, requestTime)
	var errorBody []byte
	if resp.StatusCode == http.StatusForbidden || resp.StatusCode == http.StatusTooManyRequests {
		errorBody, _ = io.ReadAll(io.LimitReader(resp.Body, apiBodyLimit))
	}
	message := apiMessage(errorBody)
	secondary := strings.Contains(strings.ToLower(string(errorBody)), "secondary rate limit") || strings.Contains(strings.ToLower(message), "secondary rate limit")
	if (resp.StatusCode == http.StatusForbidden || resp.StatusCode == http.StatusTooManyRequests) && (secondary || resp.Header.Get("Retry-After") != "") {
		c.observeHeaders(cred.id, resp.Header, resp.StatusCode, key, false, mark)
		until := c.observeRateLimit(cred.id, resp.Header, resp.StatusCode, secondary)
		if cred.kind == credApp && (resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden) {
			c.app.refuse(c, cred, resp.StatusCode)
			return nil, errAppDenied
		}
		return nil, &RateLimitedError{
			API:   &APIError{Code: resp.StatusCode, Method: method, Path: strings.Split(route, "?")[0], Message: message},
			Until: until, Secondary: secondary,
		}
	}
	if cred.kind == credApp && (resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden) {
		// A refusal for a missing permission says nothing about the budget; one
		// from an exhausted budget or a secondary limit does, and is recorded.
		if resp.Header.Get("Retry-After") != "" || resp.Header.Get("X-RateLimit-Remaining") == "0" {
			c.observeHeaders(cred.id, resp.Header, resp.StatusCode, key, false, mark)
		}
		c.app.refuse(c, cred, resp.StatusCode)
		return nil, errAppDenied
	}
	c.observeHeaders(cred.id, resp.Header, resp.StatusCode, key, method == "GET" && pollingEndpoint(route), mark)
	if resp.StatusCode == http.StatusNotModified && method == "GET" {
		if cached.ETag == "" {
			return nil, errUncached304
		}
		probeOf(ctx).note(cmp.Or(resp.Header.Get("ETag"), cached.ETag))
		return append([]byte(nil), cached.Body...), nil
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		if method == "GET" && resp.StatusCode == http.StatusNotFound && c.Polling {
			c.cacheNotFound(key, mark)
		}
		if len(errorBody) > 0 {
			resp.Body = io.NopCloser(bytes.NewReader(errorBody))
		}
		exhausted := resp.StatusCode == http.StatusForbidden && resp.Header.Get("X-RateLimit-Remaining") == "0"
		return nil, &APIError{Code: resp.StatusCode, Method: method, Path: strings.Split(route, "?")[0], Message: readAPIMessage(resp.Body), BudgetExhausted: exhausted}
	}
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		c.poll.init()
		c.poll.mu.Lock()
		delete(c.poll.secondaryRetries, cred.id)
		c.poll.mu.Unlock()
	}
	mutation := method != "GET" && route != "/graphql"
	if mutation {
		parts := strings.Split(strings.TrimPrefix(route, "/"), "/")
		if len(parts) >= 3 && parts[0] == "repos" {
			c.InvalidateEvidence(parts[1] + "/" + parts[2])
		}
		c.cacheResponse(key, "", nil, true, mark)
	}
	b, e := io.ReadAll(io.LimitReader(resp.Body, maxFileSize*2+1))
	if len(b) > maxFileSize*2 {
		return nil, errors.New("GitHub response too large")
	}
	if e == nil && !mutation {
		c.cacheResponse(key, resp.Header.Get("ETag"), b, false, mark)
		if method == "GET" {
			probeOf(ctx).note(resp.Header.Get("ETag"))
		}
	}
	return b, e
}
func (c *Client) json(ctx context.Context, method, route string, in, out any) error {
	var b []byte
	var e error
	if in != nil {
		b, e = json.Marshal(in)
		if e != nil {
			return e
		}
	}
	b, e = c.request(ctx, method, route, "application/vnd.github+json", b)
	if e != nil {
		return e
	}
	if out != nil {
		return json.Unmarshal(b, out)
	}
	return nil
}
func base(repo string) string { return "/repos/" + repo }
func list[T any](ctx context.Context, c *Client, route string) ([]T, error) {
	var all []T
	sep := "?"
	if strings.Contains(route, "?") {
		sep = "&"
	}
	for page := 1; page <= 100; page++ {
		var batch []T
		if e := c.json(ctx, "GET", route+sep+"per_page=100&page="+strconv.Itoa(page), nil, &batch); e != nil {
			return nil, e
		}
		all = append(all, batch...)
		if len(batch) < 100 {
			return all, nil
		}
	}
	return nil, errors.New("GitHub pagination limit reached; refusing partial data")
}

type Ref struct {
	SHA  string `json:"sha"`
	Ref  string `json:"ref"`
	Repo struct {
		FullName string `json:"full_name"`
	} `json:"repo"`
}
type PullLabel struct {
	Name string `json:"name"`
}
type Pull struct {
	Labels         []PullLabel `json:"labels"`
	CreatedAt      string      `json:"created_at"`
	UpdatedAt      string      `json:"updated_at"`
	ClosedAt       *string     `json:"closed_at"`
	HTMLURL        string      `json:"html_url"`
	MergedAt       *string     `json:"merged_at"`
	Number         int         `json:"number"`
	State          string      `json:"state"`
	Draft          bool        `json:"draft"`
	Merged         bool        `json:"merged"`
	Title          string      `json:"title"`
	Body           string      `json:"body"`
	Head           Ref         `json:"head"`
	Base           Ref         `json:"base"`
	User           PullUser    `json:"user"`
	MergeCommitSHA string      `json:"merge_commit_sha"`
	ChangedFiles   int         `json:"changed_files"`
	Additions      int         `json:"additions"`
	Deletions      int         `json:"deletions"`
	Mergeable      *bool       `json:"mergeable"`
	MergeableState string      `json:"mergeable_state"`
}

func (c *Client) Pull(ctx context.Context, repo string, n int) (Pull, error) {
	return memoized(ctx, c, memoKey{client: c, repo: repo, kind: "pull", id: strconv.Itoa(n)}, func() (Pull, error) {
		p, e := c.readPull(ctx, repo, n)
		if e != nil {
			return p, e
		}
		c.writePull(ctx, repo, p, time.Now().UTC(), changeSource(ctx), "")
		return p, nil
	})
}

// PullMetadata reads pull-request fields without resolving its merge commit.
// Reports that only need metadata should not pay for Pull's extra GraphQL read.
func (c *Client) PullMetadata(ctx context.Context, repo string, n int) (Pull, error) {
	return memoized(ctx, c, memoKey{client: c, repo: repo, kind: "pull-metadata", id: strconv.Itoa(n)}, func() (Pull, error) {
		if p, ok := c.storedPull(ctx, repo, n); ok {
			return p, nil
		}
		var p Pull
		if e := c.json(ctx, "GET", fmt.Sprintf("%s/pulls/%d", base(repo), n), nil, &p); e != nil {
			return p, e
		}
		return p, nil
	})
}

// PullReviewActivity returns the submission timestamps of every review on a PR.
func (c *Client) PullReviewActivity(ctx context.Context, repo string, n int) ([]time.Time, error) {
	reviews, err := list[Review](ctx, c, fmt.Sprintf("%s/pulls/%d/reviews", base(repo), n))
	if err != nil {
		return nil, err
	}
	out := make([]time.Time, 0, len(reviews))
	for _, review := range reviews {
		if review.SubmittedAt != nil {
			out = append(out, *review.SubmittedAt)
		}
	}
	return out, nil
}

// ReadPull reads a pull without recording the observation, for a caller that
// writes the change state itself: Pull records every pull it reads, and a row
// that is still open needs no write. It shares Pull's caches but keeps its own
// memo key, so neither read can stand in for the other's write.
func (c *Client) ReadPull(ctx context.Context, repo string, n int) (Pull, error) {
	return memoized(ctx, c, memoKey{client: c, repo: repo, kind: "pull-read", id: strconv.Itoa(n)}, func() (Pull, error) {
		return c.readPull(ctx, repo, n)
	})
}

// readPull is Pull's read: the stored delivery while it can answer, else the
// API's pull with a merged one's merge commit resolved.
func (c *Client) readPull(ctx context.Context, repo string, n int) (Pull, error) {
	if p, ok := c.storedPull(ctx, repo, n); ok {
		return c.mergeCommitOf(ctx, repo, p), nil
	}
	var p Pull
	if e := c.json(ctx, "GET", fmt.Sprintf("%s/pulls/%d", base(repo), n), nil, &p); e != nil {
		return p, e
	}
	// REST carries no merge_commit_sha under this client's API version, so
	// a merged pull's merge commit comes from GraphQL.
	p = c.mergeCommitOf(ctx, repo, p)
	c.shadowPull(repo, n, p)
	c.changeHeads.Store(repo+"\x00"+strconv.Itoa(n), p.Head.SHA)
	return p, nil
}
func (c *Client) Files(ctx context.Context, repo string, n int) ([]policy.File, error) {
	return list[policy.File](ctx, c, fmt.Sprintf("%s/pulls/%d/files", base(repo), n))
}
func (c *Client) Diff(ctx context.Context, repo string, n int) (string, error) {
	b, e := c.request(ctx, "GET", fmt.Sprintf("%s/pulls/%d", base(repo), n), "application/vnd.github.diff", nil)
	text := string(b)
	if e == nil && text != "" && c.DiffObserver != nil {
		// The observer runs after this call returns: its work never delays the
		// answer the caller reads, and its context carries the caller's values
		// (the request memo) but not its cancellation.
		go c.DiffObserver(context.WithoutCancel(ctx), repo, n, text)
	}
	return text, e
}

// UnknownOutcomeError is a merge whose result never came back cleanly: GitHub
// answered 5xx, or no answer arrived at all (a timeout, a lost connection, a
// body that did not read). The merge may still have landed, so callers must
// settle it before merging the same PR again.
type UnknownOutcomeError struct{ Err error }

func (e *UnknownOutcomeError) Error() string {
	return "merge outcome unknown: " + e.Err.Error()
}
func (e *UnknownOutcomeError) Unwrap() error { return e.Err }

// IsUnknownOutcome reports whether err is an unknown merge outcome. A 4xx is a
// refusal GitHub made without merging, so it is never unknown.
func IsUnknownOutcome(err error) bool {
	var u *UnknownOutcomeError
	return errors.As(err, &u)
}

func (c *Client) Merge(ctx context.Context, repo string, n int, sha string) error {
	var result struct {
		Merged bool `json:"merged"`
	}
	e := c.json(ctx, "PUT", fmt.Sprintf("%s/pulls/%d/merge", base(repo), n), map[string]any{"sha": sha, "merge_method": "squash"}, &result)
	if e != nil {
		var api *APIError
		if errors.As(e, &api) && api.Code < http.StatusInternalServerError {
			return e
		}
		return &UnknownOutcomeError{Err: e}
	}
	if !result.Merged {
		return errors.New("GitHub did not merge PR")
	}
	return nil
}
func (c *Client) UpdateBranch(ctx context.Context, repo string, n int, head string) error {
	return c.json(ctx, "PUT", fmt.Sprintf("%s/pulls/%d/update-branch", base(repo), n), map[string]string{"expected_head_sha": head}, nil)
}
func (c *Client) Head(ctx context.Context, repo, branch string) (string, error) {
	return memoized(ctx, c, memoKey{client: c, repo: repo, kind: "head", id: branch}, func() (string, error) {
		var r struct {
			Object Ref `json:"object"`
		}
		e := c.json(ctx, "GET", base(repo)+"/git/ref/heads/"+url.PathEscape(branch), nil, &r)
		return r.Object.SHA, e
	})
}
func (c *Client) CreateRef(ctx context.Context, repo, branch, sha string) error {
	return c.json(ctx, "POST", base(repo)+"/git/refs", map[string]string{"ref": "refs/heads/" + branch, "sha": sha}, nil)
}

// DispatchWorkflow starts a workflow_dispatch run of the named workflow file
// on branch ref, passing inputs.
func (c *Client) DispatchWorkflow(ctx context.Context, repo, workflow, ref string, inputs map[string]string) error {
	return c.json(ctx, "POST", base(repo)+"/actions/workflows/"+url.PathEscape(workflow)+"/dispatches", map[string]any{"ref": ref, "inputs": inputs}, nil)
}

// DispatchWorkflowRun dispatches like DispatchWorkflow and returns the id of
// the run GitHub started, so a later read can tell that run's results from any
// other run's. Under this client's API version the dispatch always answers 200
// with the run details; return_run_details is gone. The id is zero only when
// the answer carries no run.
func (c *Client) DispatchWorkflowRun(ctx context.Context, repo, workflow, ref string, inputs map[string]string) (int64, error) {
	route := base(repo) + "/actions/workflows/" + url.PathEscape(workflow) + "/dispatches"
	b, e := c.request(ctx, "POST", route, "application/vnd.github+json", mustJSON(map[string]any{"ref": ref, "inputs": inputs}))
	if e != nil {
		return 0, e
	}
	var out struct {
		RunID int64 `json:"workflow_run_id"`
	}
	if len(bytes.TrimSpace(b)) > 0 {
		_ = json.Unmarshal(b, &out)
	}
	return out.RunID, nil
}

func mustJSON(v any) []byte {
	b, _ := json.Marshal(v)
	return b
}

// DispatchRefused reports whether GitHub declined a workflow dispatch for a
// reason a retry cannot fix: missing scope (403), unknown workflow (404), or
// a workflow without a matching workflow_dispatch trigger (422).
func DispatchRefused(e error) bool {
	var a *APIError
	return errors.As(e, &a) && (a.Code == 403 || a.Code == 404 || a.Code == 422)
}

type CI string

const (
	Green   CI = "green"
	Red     CI = "red"
	Pending CI = "pending"
	// Cancelled is a completed run GitHub cancelled: it holds no verdict on the
	// head, and the gate waits for a rerun. Skipped covers skipped and neutral
	// runs, which are not evidence and hold nothing.
	Cancelled CI = "cancelled"
	Skipped   CI = "skipped"
	// Absent is a required name with no check run and no status on the head at
	// all: nothing has been queued, started or reported under it, unlike
	// Pending, where a run exists but has not finished.
	Absent CI = "absent"
)

type checkRun struct {
	ID         int64  `json:"id"`
	Name       string `json:"name"`
	Status     string `json:"status"`
	Conclusion string `json:"conclusion"`
	// CompletedAt is when the run finished; the zero time means GitHub did not say.
	CompletedAt time.Time `json:"completed_at"`
	StartedAt   time.Time `json:"started_at"`
	DetailsURL  string    `json:"details_url"`
	CheckSuite  struct {
		ID int64 `json:"id"`
	} `json:"check_suite"`
	App struct {
		Slug string `json:"slug"`
	} `json:"app"`
}
type status struct {
	ID        int64     `json:"id"`
	Context   string    `json:"context"`
	State     string    `json:"state"`
	TargetURL string    `json:"target_url"`
	UpdatedAt time.Time `json:"updated_at"`
}

// CheckSuite is the status GitHub reports for one check suite on a commit.
type CheckSuite struct {
	ID         int64     `json:"id"`
	App        string    `json:"-"`
	Status     string    `json:"status"`
	Conclusion string    `json:"conclusion"`
	CreatedAt  time.Time `json:"created_at"`
	UpdatedAt  time.Time `json:"updated_at"`
}

// HeadCheckSuites returns every check suite for sha in GitHub's response order.
// Successful results are memoized for the current pass only.
func (c *Client) HeadCheckSuites(ctx context.Context, repo, sha string) ([]CheckSuite, error) {
	suites, err := memoized(ctx, c, memoKey{repo: repo, kind: "check-suites", id: sha}, func() ([]CheckSuite, error) {
		var all []CheckSuite
		for page := 1; page <= 100; page++ {
			var response struct {
				CheckSuites []struct {
					ID  int64 `json:"id"`
					App struct {
						Slug string `json:"slug"`
					} `json:"app"`
					Status     string    `json:"status"`
					Conclusion string    `json:"conclusion"`
					CreatedAt  time.Time `json:"created_at"`
					UpdatedAt  time.Time `json:"updated_at"`
				} `json:"check_suites"`
			}
			route := fmt.Sprintf("%s/commits/%s/check-suites?per_page=100&page=%d", base(repo), sha, page)
			if err := c.json(ctx, "GET", route, nil, &response); err != nil {
				return nil, err
			}
			for _, suite := range response.CheckSuites {
				all = append(all, CheckSuite{
					ID: suite.ID, App: suite.App.Slug, Status: suite.Status,
					Conclusion: suite.Conclusion, CreatedAt: suite.CreatedAt, UpdatedAt: suite.UpdatedAt,
				})
			}
			if len(response.CheckSuites) < 100 {
				break
			}
			if page == 100 {
				return nil, errors.New("check pagination limit")
			}
		}
		return all, nil
	})
	return slices.Clone(suites), err
}

type checkSuiteRef struct {
	id  int64
	app string
}

// checkEvidence is the per-name state of a head's checks plus the run or
// status URL it was read from, and, for each name whose latest run is
// cancelled, when that run completed.
type checkEvidence struct {
	states    map[string]CI
	urls      map[string]string
	cancelled map[string]time.Time
	skipped   map[string]checkSuiteRef
	runSuites map[checkSuiteRef]struct{}
	ids       map[string]checkIDs
}

type checkIDs struct {
	run, status     int64
	decidedByStatus bool
}

func (ev checkEvidence) needsSuites(required []string) bool {
	if len(ev.skipped) == 0 {
		return false
	}
	for _, name := range required {
		skip, ok := ev.skipped[name]
		if ok && ev.hasNewerRun(skip) {
			return true
		}
	}
	return false
}

func (ev checkEvidence) hasNewerRun(skip checkSuiteRef) bool {
	for suite := range ev.runSuites {
		if suite.app == skip.app && suite.id > skip.id {
			return true
		}
	}
	return false
}

type headCheckRuns struct {
	runs     []checkRun
	statuses []status
}

type orderedCheckRead struct {
	suites              []CheckSuite
	aggregate, perCheck foldedCheckRead
}

type foldedCheckRead struct {
	evidence checkEvidence
	err      error
}

func (c *Client) readOrderedChecks(ctx context.Context, repo, sha string, preserveVerdicts bool) (orderedCheckRead, error) {
	read := func() (orderedCheckRead, error) {
		fresh := pastCache(FreshEvidence(ctx))
		suites, err := c.HeadCheckSuites(fresh, repo, sha)
		if err != nil {
			return orderedCheckRead{}, err
		}
		runs, err := c.readHeadCheckRuns(fresh, repo, sha)
		if err != nil {
			return orderedCheckRead{}, err
		}
		observed, observedErr := c.observeHeadCheckRuns(fresh, repo, sha, runs, preserveVerdicts)
		other, otherErr := foldChecks(runs.runs, runs.statuses, !preserveVerdicts)
		result := orderedCheckRead{
			suites:    suites,
			aggregate: foldedCheckRead{observed, observedErr},
			perCheck:  foldedCheckRead{other, otherErr},
		}
		if preserveVerdicts {
			result.aggregate, result.perCheck = result.perCheck, result.aggregate
		}
		return result, nil
	}
	observation, _ := ctx.Value(checkObservationKey{}).(*checkObservation)
	if observation == nil {
		return read()
	}

	// Share the ordered observation across required-name sets and fold modes.
	// Each caller still checks its initial evidence for signs of a lagging read.
	key := memoKey{client: c, repo: normalizeMemoRepo(repo), id: sha}
	observation.mu.Lock()
	load := observation.heads[key]
	if load == nil {
		load = sync.OnceValues(read)
		if observation.heads == nil {
			observation.heads = map[memoKey]func() (orderedCheckRead, error){}
		}
		observation.heads[key] = load
	}
	observation.mu.Unlock()
	return load()
}

// Resolve skips using runs read after the suite snapshot. A completed suite
// has already created its runs. Missing or older evidence can only hold a gate.
func (c *Client) resolveSkippedChecks(ctx context.Context, repo, sha string, initial checkEvidence, required []string, preserveVerdicts bool) (checkEvidence, error) {
	for _, name := range required {
		if state := initial.states[name]; state != Green && state != Skipped {
			return initial, nil
		}
	}
	if !initial.needsSuites(required) {
		return initial, nil
	}

	ordered, err := c.readOrderedChecks(ctx, repo, sha, preserveVerdicts)
	if err != nil {
		return checkEvidence{}, err
	}
	fold := ordered.aggregate
	if preserveVerdicts {
		fold = ordered.perCheck
	}
	if fold.err != nil {
		return checkEvidence{}, fold.err
	}
	confirmed := fold.evidence

	const queuedSuiteGrace = 20 * time.Minute
	cutoff := c.now().Add(-queuedSuiteGrace)
	blocking := map[string]int64{}
	known := map[checkSuiteRef]struct{}{}
	for _, suite := range ordered.suites {
		ref := checkSuiteRef{id: suite.ID, app: suite.App}
		known[ref] = struct{}{}
		_, hasRun := confirmed.runSuites[ref]
		oldQueue := suite.Status == "queued" && !hasRun && !suite.CreatedAt.IsZero() && suite.CreatedAt.Before(cutoff)
		if suite.Status != "completed" && !oldQueue {
			blocking[suite.App] = max(blocking[suite.App], suite.ID)
		}
	}
	for suite := range confirmed.runSuites {
		if _, ok := known[suite]; !ok {
			blocking[suite.app] = max(blocking[suite.app], suite.id)
		}
	}
	// The later run list can lag as a whole, including on the newer suite
	// that triggered the lookup. A missing witness is evidence of lag only.
	for suite := range initial.runSuites {
		if _, ok := confirmed.runSuites[suite]; !ok {
			blocking[suite.app] = max(blocking[suite.app], suite.id)
		}
	}

	var pending []string
	for _, name := range required {
		before, after := initial.ids[name], confirmed.ids[name]
		// Runs and statuses have separate ID sequences. Check either source
		// that decided the name, including when the deciding source changes.
		runLag := (!before.decidedByStatus || !after.decidedByStatus) && after.run < before.run
		statusLag := (before.decidedByStatus || after.decidedByStatus) && after.status < before.status
		lagging := runLag || statusLag
		if skip, ok := confirmed.skipped[name]; ok && blocking[skip.app] > skip.id {
			lagging = lagging || initial.hasNewerRun(skip) || confirmed.hasNewerRun(skip)
		}
		if lagging || confirmed.states[name] == "" {
			pending = append(pending, name)
		}
	}
	if len(pending) > 0 {
		confirmed.states = maps.Clone(confirmed.states)
		confirmed.cancelled = maps.Clone(confirmed.cancelled)
		confirmed.urls = maps.Clone(confirmed.urls)
		for _, name := range pending {
			confirmed.states[name] = Pending
			delete(confirmed.cancelled, name)
			delete(confirmed.urls, name)
		}
	}
	return confirmed, nil
}

func (c *Client) checkEvidence(ctx context.Context, repo, sha string, preserveVerdicts bool) (checkEvidence, error) {
	runs, err := c.readHeadCheckRuns(ctx, repo, sha)
	if err != nil {
		return checkEvidence{}, err
	}
	return c.observeHeadCheckRuns(ctx, repo, sha, runs, preserveVerdicts)
}

func (c *Client) readHeadCheckRuns(ctx context.Context, repo, sha string) (headCheckRuns, error) {
	var all []checkRun
	for page := 1; page <= 100; page++ {
		var runs struct {
			CheckRuns []checkRun `json:"check_runs"`
		}
		if e := c.json(ctx, "GET", fmt.Sprintf("%s/commits/%s/check-runs?filter=latest&per_page=100&page=%d", base(repo), sha, page), nil, &runs); e != nil {
			return headCheckRuns{}, e
		}
		all = append(all, runs.CheckRuns...)
		if len(runs.CheckRuns) < 100 {
			break
		}
		if page == 100 {
			return headCheckRuns{}, errors.New("check pagination limit")
		}
	}
	statuses, err := list[status](ctx, c, base(repo)+"/commits/"+sha+"/statuses")
	return headCheckRuns{runs: all, statuses: statuses}, err
}

func (c *Client) observeHeadCheckRuns(ctx context.Context, repo, sha string, checks headCheckRuns, preserveVerdicts bool) (checkEvidence, error) {
	ev, err := foldChecks(checks.runs, checks.statuses, preserveVerdicts)
	c.shadowChecks(repo, sha, checks.runs, checks.statuses, preserveVerdicts, ev, err)
	if err == nil {
		c.writeChecks(ctx, repo, sha, checks.runs, checks.statuses)
	}
	return ev, err
}

// foldChecks reduces a head's check runs and commit statuses to one state per
// check name. It is the one place that judges them, so a read from the API and
// a read from stored webhook state cannot disagree about how.
func foldChecks(runs []checkRun, statuses []status, preserveVerdicts bool) (checkEvidence, error) {
	states := map[string]CI{}
	urls := map[string]string{}
	cancelledAt := map[string]time.Time{}
	ids := map[string]checkIDs{}
	ran := map[string]bool{}
	var skippedSuites map[string]checkSuiteRef
	for _, r := range runs {
		// Two workflows can define a job with the same name (a CI "test" and a
		// release "test" that skips on PRs). A skipped or neutral run never
		// overrides a sibling that actually ran; it only counts when it is the
		// sole run of that name. Per-check gate evidence also preserves a
		// sibling verdict against a cancellation; aggregate Check retains its
		// original latest-run behavior.
		idle := r.Status == "completed" && (r.Conclusion == "skipped" || r.Conclusion == "neutral" || (preserveVerdicts && r.Conclusion == "cancelled"))
		// A skipped or neutral run holds no verdict either, so it never
		// replaces a cancellation: the cancelled run still has to be rerun.
		holdsNothing := r.Conclusion == "skipped" || r.Conclusion == "neutral"
		if idle && (ran[r.Name] || (holdsNothing && states[r.Name] == Cancelled)) {
			continue
		}
		if !idle && !ran[r.Name] {
			ran[r.Name] = true
			ids[r.Name] = checkIDs{}
		}
		if r.ID < ids[r.Name].run {
			continue
		}
		ids[r.Name] = checkIDs{run: r.ID}
		state := Pending
		delete(cancelledAt, r.Name)
		if r.Status == "completed" {
			switch r.Conclusion {
			case "success":
				state = Green
			case "cancelled":
				state = Cancelled
				cancelledAt[r.Name] = r.CompletedAt
			case "skipped", "neutral":
				state = Skipped
				if skippedSuites == nil {
					skippedSuites = map[string]checkSuiteRef{}
				}
				skippedSuites[r.Name] = checkSuiteRef{id: r.CheckSuite.ID, app: r.App.Slug}
			case "failure", "timed_out", "action_required", "startup_failure", "stale":
				state = Red
			}
		}
		// Check treats cancelled evidence as pending for aggregate consumers.
		states[r.Name] = state
		urls[r.Name] = r.DetailsURL
	}
	latest := map[string]status{}
	for _, s := range statuses {
		if latest[s.Context].ID < s.ID {
			latest[s.Context] = s
		}
	}
	for _, name := range slices.Sorted(maps.Keys(latest)) {
		s := latest[name]
		identity := ids[name]
		identity.status = s.ID
		ids[name] = identity
		v := Pending
		switch s.State {
		case "success":
			v = Green
		case "failure", "error":
			v = Red
		}
		// An unknown value (pending, cancelled or skipped) never conflicts with
		// a decisive one of the same name: an any-ref status can settle a commit
		// whose own run was skipped or cancelled. Two decisive values that
		// disagree stay an error; two unknown values read as the status.
		if old, ok := states[name]; ok && old != v {
			decisive := func(x CI) bool { return x == Green || x == Red }
			if decisive(old) && decisive(v) {
				return checkEvidence{}, fmt.Errorf("%w named %q", ErrAmbiguousCheck, name)
			}
			if decisive(old) {
				continue
			}
		}
		identity.decidedByStatus = true
		ids[name] = identity
		states[name] = v
		urls[name] = s.TargetURL
		delete(cancelledAt, name)
	}
	var runSuites map[checkSuiteRef]struct{}
	for _, run := range runs {
		if run.App.Slug != "" && run.CheckSuite.ID > 0 {
			if runSuites == nil {
				runSuites = map[checkSuiteRef]struct{}{}
			}
			runSuites[checkSuiteRef{id: run.CheckSuite.ID, app: run.App.Slug}] = struct{}{}
		}
	}
	maps.DeleteFunc(skippedSuites, func(name string, suite checkSuiteRef) bool {
		return states[name] != Skipped || suite.app == "" || suite.id <= 0
	})
	return checkEvidence{states: states, urls: urls, cancelled: cancelledAt, skipped: skippedSuites, runSuites: runSuites, ids: ids}, nil
}

func (c *Client) Check(ctx context.Context, repo, sha string, required []string) (CI, error) {
	if len(required) == 0 {
		return Pending, errors.New("no required checks configured")
	}
	ev, e := c.checkEvidence(ctx, repo, sha, false)
	if e != nil {
		return Pending, e
	}
	ev, e = c.resolveSkippedChecks(ctx, repo, sha, ev, required, false)
	if e != nil {
		return Pending, e
	}
	result := Green
	for _, n := range required {
		v, ok := ev.states[n]
		if ok && v == Red {
			return Red, nil
		}
		if !ok || v != Green {
			result = Pending
		}
	}
	return result, nil
}

// CheckStates resolves each required name, distinguishing completed runs without
// a verdict from pending evidence. A name with no run or status on the head is
// Absent.
func (c *Client) CheckStates(ctx context.Context, repo, sha string, required []string) (map[string]CI, error) {
	ev, e := c.headChecks(ctx, repo, sha, required)
	if e != nil {
		return nil, e
	}
	out := make(map[string]CI, len(required))
	for _, n := range required {
		v, ok := ev.states[n]
		if !ok {
			v = Absent
		}
		out[n] = v
	}
	return out, nil
}

// CheckEvidence is CheckStates plus the run or status URL each state was read
// from, so a caller can record where a verdict came from.
type CheckEvidence struct {
	Name  string
	State CI
	URL   string
}

// CheckEvidence resolves each required name with the URL of the evidence that
// decided it. A name with no run or status on the head is Absent.
func (c *Client) CheckEvidence(ctx context.Context, repo, sha string, required []string) ([]CheckEvidence, error) {
	ev, e := c.headChecks(ctx, repo, sha, required)
	if e != nil {
		return nil, e
	}
	out := make([]CheckEvidence, 0, len(required))
	for _, n := range required {
		state, ok := ev.states[n]
		if !ok {
			state = Absent
		}
		out = append(out, CheckEvidence{Name: n, State: state, URL: ev.urls[n]})
	}
	return out, nil
}

// CheckSnapshot is CheckStates plus, for each required name whose latest run
// on sha is cancelled, when that run completed (a zero time means GitHub gave
// none). Both come from one read, so a run that replaces a cancelled one
// cannot land between them.
func (c *Client) CheckSnapshot(ctx context.Context, repo, sha string, required []string) (map[string]CI, map[string]time.Time, error) {
	ev, e := c.headChecks(ctx, repo, sha, required)
	if e != nil {
		return nil, nil, e
	}
	states := make(map[string]CI, len(required))
	at := map[string]time.Time{}
	for _, n := range required {
		v, ok := ev.states[n]
		if !ok {
			v = Absent
		}
		states[n] = v
		if t, ok := ev.cancelled[n]; ok {
			at[n] = t
		}
	}
	return states, at, nil
}

func (c *Client) headChecks(ctx context.Context, repo, sha string, required []string) (checkEvidence, error) {
	ctx = context.WithValue(ctx, requiredChecksKey{}, required)
	if ev, ok := c.storedHeadChecks(ctx, repo, sha, required); ok {
		return ev, nil
	}
	ev, err := cachedEvidence(ctx, c, evidenceKey{repo, "checks", sha}, func() (checkEvidence, error) {
		return c.checkEvidence(freshRequest(ctx), repo, sha, true)
	})
	if err != nil {
		return checkEvidence{}, err
	}
	return c.resolveSkippedChecks(ctx, repo, sha, ev, required, true)
}

type Review struct {
	ID          int64      `json:"id"`
	Body        string     `json:"body"`
	CommitID    string     `json:"commit_id"`
	SubmittedAt *time.Time `json:"submitted_at"`
	State       string     `json:"state"`
	User        struct {
		Login string `json:"login"`
	} `json:"user"`
}
type Finding struct {
	Severity string `json:"severity,omitempty"`
	Path     string `json:"path"`
	Line     int    `json:"line"`
	Body     string `json:"body"`
	// Advisory is the reviewer's claim that the finding lies outside the PR's
	// Acceptance contract. It is honoured only when a contract was supplied.
	Advisory bool `json:"advisory,omitempty"`
	// Anchor says where the finding can be posted. The pipeline sets it after
	// checking the path and line against the diff; a reviewer cannot.
	Anchor Anchor `json:"-"`
}

// Anchor is the place on the PR a finding is posted.
type Anchor string

const (
	// AnchorLine is an inline comment: the line is a new-side line of the diff.
	AnchorLine Anchor = ""
	// AnchorOutside is a list in the review body: the path or the line is not
	// in the diff, so GitHub cannot hold a review comment there.
	AnchorOutside Anchor = "outside"
)

// AdvisoryMarker tags a posted finding that lies outside the PR's Acceptance
// contract; ThreadSeverity grades such a finding as low, so it never holds a
// merge.
const AdvisoryMarker = "<!-- mergewake-advisory -->"

func Marker(sha string) string { return "<!-- mergewake-review:" + sha + " -->" }

// PassReceipt is the durable per-pass record embedded in each posted review.
type PassReceipt struct {
	Pass       int    `json:"pass"`
	Lens       string `json:"lens,omitempty"`
	Reviewer   string `json:"reviewer,omitempty"`
	Family     string `json:"family,omitempty"`
	SameFamily bool   `json:"same_family"`
	// AuthorFamily is the author family the reviewer family was compared
	// against; empty when the author family was not known. SameFamily is
	// true only when both families are known and equal.
	AuthorFamily string `json:"author_family,omitempty"`
	// AnsweredContext counts the already-answered findings the prompt carried,
	// so the effect of that context can be measured later.
	AnsweredContext int `json:"answered_context"`
	// OutsideShown lists the refs of the open outside-diff findings the
	// prompt actually rendered, space separated — a string keeps
	// PassReceipt comparable. Only a pass shown a finding may later stay
	// silent on it as a re-review; passes posted before the list entered
	// prompts carry none and can clear nothing.
	OutsideShown string `json:"outside_shown,omitempty"`
	// Executor names a non-default pass executor ("panewire"); Fallback records
	// why a configured panewire pass ran headless instead.
	Executor string `json:"executor,omitempty"`
	Fallback string `json:"fallback,omitempty"`
	// Patch is the `git patch-id --stable` of the PR diff the pass reviewed. A
	// later head with the same patch inherits the pass.
	Patch string `json:"patch,omitempty"`
	// Round is the review round of this head: 1 for the first reviewed head,
	// then one more for each later head that carried changed lines. Delta names
	// the previously reviewed head whose interdiff this pass reviewed; empty
	// means the whole diff. Quiet marks a pass limited to critical and high
	// findings (the round budget was spent, or nothing changed).
	Round int    `json:"round,omitempty"`
	Delta string `json:"delta,omitempty"`
	Quiet bool   `json:"quiet,omitempty"`
	// DiffSource names how the pass obtained a diff the GitHub API refused:
	// "local" is the checkout fallback built after HTTP 406. DiffSummarized
	// lists, one path per line, every file whose content that diff left out (a
	// pure rename, or a block elided for the reviewer budget), so no file is
	// silently dropped. A string keeps PassReceipt comparable.
	DiffSource     string `json:"diff_source,omitempty"`
	DiffSummarized string `json:"diff_summarized,omitempty"`
}

// ReviewedPass is one posted pass together with the head it reviewed.
type ReviewedPass struct {
	Head        string
	SubmittedAt *time.Time
	PassReceipt
	// OutsideBlocking counts the critical, high and blocking findings the pass
	// listed in its review body because their path is not in the diff.
	OutsideBlocking int
	// Outside is those findings parsed back out of the review body, empty for
	// reviews posted before the body listed them and for hk-served history.
	Outside []OutsideFinding
}

// OutsideFinding is one outside-diff finding a pass listed in its review
// body, parsed back so the merge gate can track it across heads.
type OutsideFinding struct {
	// Ref is OutsideRef of the posted line's fields: the same finding content
	// on any head names the same ref, so an answer or a re-review finds it.
	Ref      string
	Path     string
	Line     int
	Severity string
	Advisory bool
	// Body is the folded, clipped text the review body carried.
	Body string
}

// Blocking reports whether the finding holds the merge gate: critical, high
// or blocking, and not advisory.
func (f OutsideFinding) Blocking() bool {
	return blockingFinding(f.Severity) && !f.Advisory
}

// OutsideRef is the stable identity of one outside-diff finding as posted:
// path, line, severity, advisory flag and folded body. It is computed from
// the review-body line, so every parse of the same review yields the same ref.
func OutsideRef(path string, line int, severity string, advisory bool, body string) string {
	adv := "0"
	if advisory {
		adv = "1"
	}
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s\n%d\n%s\n%s\n%s", path, line, severity, adv, body)))
	return "od-" + hex.EncodeToString(sum[:])[:10]
}

// OutsideMarker opens the line that records how many of a review's outside-diff
// findings are critical, high or blocking. The gate reads it from the trusted
// review identity's body; finding text is folded onto list lines, so it never
// starts a line with the marker.
const OutsideMarker = "<!-- mergewake-outside-diff:"

var outsideCount = regexp.MustCompile(`(?m)^<!-- mergewake-outside-diff:([0-9]+) -->$`)

// outsideBodyLimit bounds one finding's text in the review body, which GitHub
// caps at 65536 characters for the whole review.
const outsideBodyLimit = 600

func blockingFinding(severity string) bool {
	return severity == "critical" || severity == "high" || severity == "blocking"
}

// oneLine folds s onto one line of at most limit bytes.
func oneLine(s string, limit int) string {
	s = strings.Join(strings.Fields(s), " ")
	if len(s) <= limit {
		return s
	}
	cut := limit
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut] + "…"
}

// OutsideBlockingCount is how many of findings are critical, high or blocking,
// not advisory, and outside the diff: the count the review body's marker
// carries for the gate.
func OutsideBlockingCount(findings []Finding) int {
	n := 0
	for _, f := range findings {
		if f.Anchor == AnchorOutside && blockingFinding(f.Severity) && !f.Advisory {
			n++
		}
	}
	return n
}

// blockingOutside counts the parsed outside-diff findings the gate would
// hold on.
func blockingOutside(findings []OutsideFinding) int {
	n := 0
	for _, f := range findings {
		if f.Blocking() {
			n++
		}
	}
	return n
}

// OutsideDiffSection is the review-body list of findings whose path is not in
// the diff, with the marker that carries the gate's count. It is empty when
// there are none.
func OutsideDiffSection(findings []Finding) string {
	var lines []string
	blocking := OutsideBlockingCount(findings)
	for _, f := range findings {
		if f.Anchor != AnchorOutside {
			continue
		}
		severity := f.Severity
		if severity == "" {
			severity = "unspecified"
		}
		if f.Advisory {
			severity += ", advisory"
		}
		lines = append(lines, fmt.Sprintf("- `%s:%d` (%s): %s", oneLine(f.Path, 200), f.Line, severity, oneLine(f.Body, outsideBodyLimit)))
	}
	if len(lines) == 0 {
		return ""
	}
	return fmt.Sprintf("\n\nOutside the diff (these paths or lines are not changed by this PR; critical and high hold the merge):\n%s\n%s%d -->", strings.Join(lines, "\n"), OutsideMarker, blocking)
}

// outsideLine is one finding line of the outside-diff section:
// "- `path:line` (severity[, advisory]): folded body". The path group is
// lazy up to the last ":<line>" before the closing backtick, so a path may
// itself contain backticks or colons.
var outsideLine = regexp.MustCompile("^- `(.+?:[0-9]+)` \\(([^)]*)\\): (.*)$")

// parseOutsideFindings reads the outside-diff section back out of a review
// body, last section wins. It returns nil when the body has no section.
func parseOutsideFindings(body string) []OutsideFinding {
	idx := strings.LastIndex(body, "\nOutside the diff (")
	if idx < 0 {
		return nil
	}
	var out []OutsideFinding
	for _, line := range strings.Split(body[idx:], "\n") {
		m := outsideLine.FindStringSubmatch(line)
		if m == nil {
			continue
		}
		at := strings.LastIndex(m[1], ":")
		if at < 0 {
			continue
		}
		lineNo, err := strconv.Atoi(m[1][at+1:])
		if err != nil {
			continue
		}
		severity := strings.TrimSpace(m[2])
		advisory := false
		if i := strings.Index(severity, ","); i >= 0 {
			for _, p := range strings.Split(severity[i+1:], ",") {
				advisory = advisory || strings.TrimSpace(p) == "advisory"
			}
			severity = strings.TrimSpace(severity[:i])
		}
		f := OutsideFinding{
			Path:     m[1][:at],
			Line:     lineNo,
			Severity: severity,
			Advisory: advisory,
			Body:     m[3],
		}
		f.Ref = OutsideRef(f.Path, f.Line, f.Severity, f.Advisory, f.Body)
		out = append(out, f)
	}
	return out
}

func PassMarker(r PassReceipt) string {
	b, _ := json.Marshal(r)
	return "<!-- mergewake-pass:" + string(b) + " -->"
}

var passMarker = regexp.MustCompile(`<!-- mergewake-pass:(\{.*?\}) -->`)

// ReviewPasses lists the completed review passes recorded for an exact head,
// oldest first. Pass numbers come from the posted meta marker; legacy reviews
// without one count as sequential passes.
func (c *Client) ReviewPasses(ctx context.Context, repo string, n int, sha, login string) ([]PassReceipt, error) {
	if login == "" {
		return nil, errors.New("review.login is required")
	}
	var history []ReviewedPass
	var e error
	if hk := c.hkPrimaryChange(ctx, repo, n); hasHead(hk.Reviews, sha) {
		history = hkPasses(hk.Reviews)
	} else {
		history, e = c.githubHistory(ctx, repo, n, login)
	}
	var out []PassReceipt
	for _, p := range history {
		if p.Head == sha {
			out = append(out, p.PassReceipt)
		}
	}
	return out, e
}

// ReviewHistory lists every completed pass the trusted review identity posted
// on the PR, across all heads, oldest first. A review counts only when its body
// carries the marker of the commit it was posted on.
func (c *Client) ReviewHistory(ctx context.Context, repo string, n int, login string) ([]ReviewedPass, error) {
	if login == "" {
		return nil, errors.New("review.login is required")
	}
	if hk := c.hkPrimaryChange(ctx, repo, n); hkServesHistory(hk) {
		return hkPasses(hk.Reviews), nil
	}
	return c.githubHistory(ctx, repo, n, login)
}

// githubHistory reads the history from GitHub; in phase 1 it also compares it
// with hk's record of the PR.
func (c *Client) githubHistory(ctx context.Context, repo string, n int, login string) ([]ReviewedPass, error) {
	out, e := memoized(ctx, c, memoKey{client: c, repo: repo, kind: "reviews", id: strconv.Itoa(n) + " " + login}, func() ([]ReviewedPass, error) {
		history, e := c.reviewHistory(ctx, repo, n, login)
		if e == nil && !c.hkPrimary && c.hk != nil {
			gh := make([]HKReview, len(history))
			for i, p := range history {
				gh[i] = ghAsHK(p)
			}
			c.compareHK(repo, n, c.hkChange(ctx, repo, n).Reviews, gh)
		}
		return history, e
	})
	// The memo's slice is shared: hand each caller its own.
	return slices.Clone(out), e
}

func (c *Client) reviewHistory(ctx context.Context, repo string, n int, login string) ([]ReviewedPass, error) {
	if reviews, ok := c.storedReviews(ctx, repo, n); ok {
		return passesFrom(reviews, login)
	}
	reviews, e := list[Review](ctx, c, fmt.Sprintf("%s/pulls/%d/reviews", base(repo), n))
	if e != nil {
		return nil, e
	}
	c.shadowReviews(repo, n, reviews)
	return passesFrom(reviews, login)
}

// passesFrom lists the passes login posted among reviews, oldest first.
func passesFrom(reviews []Review, login string) ([]ReviewedPass, error) {
	var out []ReviewedPass
	next := map[string]int{}
	for _, r := range reviews {
		if r.User.Login != login || r.CommitID == "" || !strings.HasPrefix(r.Body, Marker(r.CommitID)+"\n") {
			continue
		}
		if r.State != "COMMENTED" && r.State != "APPROVED" && r.State != "CHANGES_REQUESTED" {
			continue
		}
		var receipt PassReceipt
		if m := passMarker.FindStringSubmatch(r.Body); len(m) == 2 {
			if e := json.Unmarshal([]byte(m[1]), &receipt); e != nil {
				return out, errors.New("unparseable mergewake pass marker")
			}
		}
		if receipt.Pass <= 0 {
			receipt.Pass = next[r.CommitID] + 1
		}
		next[r.CommitID] = receipt.Pass
		pass := ReviewedPass{Head: r.CommitID, SubmittedAt: r.SubmittedAt, PassReceipt: receipt}
		// The marker is the body's last line; an earlier one is a file name
		// from the diff summary, not ours.
		if all := outsideCount.FindAllStringSubmatch(r.Body, -1); len(all) > 0 && strings.HasSuffix(r.Body, all[len(all)-1][0]) {
			pass.OutsideBlocking, _ = strconv.Atoi(all[len(all)-1][1])
			pass.Outside = parseOutsideFindings(r.Body)
			// Bodies from before advisory outside findings carried the
			// ", advisory" tag list them with a bare severity, so they parse
			// as blocking and outnumber the marker's count. The parsed set
			// is then unusable: fall back to the opaque count, which keeps
			// its current-head-only semantics.
			if blockingOutside(pass.Outside) > pass.OutsideBlocking {
				pass.Outside = nil
			}
		}
		out = append(out, pass)
	}
	return out, nil
}
func (c *Client) Reviewed(ctx context.Context, repo string, n int, sha, login string) (bool, error) {
	passes, e := c.ReviewPasses(ctx, repo, n, sha, login)
	return len(passes) > 0, e
}

// ReviewedHead is one head of a PR that mergewake has posted a review on.
type ReviewedHead struct {
	SHA string
	// Round is the round recorded on the head's first pass; 0 for a review that
	// predates round counting.
	Round int
}

// ReviewedHeads lists the distinct heads login has reviewed on the PR, oldest
// first. A head counts from its first posted pass.
func (c *Client) ReviewedHeads(ctx context.Context, repo string, n int, login string) ([]ReviewedHead, error) {
	if login == "" {
		return nil, errors.New("review.login is required")
	}
	if hk := c.hkPrimaryChange(ctx, repo, n); hkServesHistory(hk) {
		return hkHeads(hk.Reviews), nil
	}
	reviews, e := list[Review](ctx, c, fmt.Sprintf("%s/pulls/%d/reviews", base(repo), n))
	if e != nil {
		return nil, e
	}
	var out []ReviewedHead
	seen := map[string]bool{}
	for _, r := range reviews {
		if r.User.Login != login || r.CommitID == "" || seen[r.CommitID] || !strings.HasPrefix(r.Body, Marker(r.CommitID)+"\n") {
			continue
		}
		if r.State != "COMMENTED" && r.State != "APPROVED" && r.State != "CHANGES_REQUESTED" {
			continue
		}
		seen[r.CommitID] = true
		head := ReviewedHead{SHA: r.CommitID}
		if m := passMarker.FindStringSubmatch(r.Body); len(m) == 2 {
			var receipt PassReceipt
			if json.Unmarshal([]byte(m[1]), &receipt) == nil {
				head.Round = receipt.Round
			}
		}
		out = append(out, head)
	}
	if !c.hkPrimary && c.hk != nil {
		c.compareHKHeads(repo, n, c.hkChange(ctx, repo, n).Reviews, out)
	}
	return out, nil
}

// CompareDiff returns the unified diff from the merge base of base and head to
// head: the PR-only patch head carries against base.
func (c *Client) CompareDiff(ctx context.Context, repo, baseRef, head string) (string, error) {
	b, e := c.request(ctx, "GET", base(repo)+"/compare/"+url.PathEscape(baseRef)+"..."+url.PathEscape(head), "application/vnd.github.diff", nil)
	return string(b), e
}

// CommitsSince lists the commits reachable from head and not from since: on a
// base branch, the commits that landed after since. GitHub answers the list
// newest first.
func (c *Client) CommitsSince(ctx context.Context, repo, since, head string) ([]Commit, error) {
	var r struct {
		Commits []Commit `json:"commits"`
	}
	if e := c.json(ctx, "GET", base(repo)+"/compare/"+url.PathEscape(since)+"..."+url.PathEscape(head), nil, &r); e != nil {
		return nil, e
	}
	return r.Commits, nil
}

// CIStarted reports whether any check run or status exists for sha.
func (c *Client) CIStarted(ctx context.Context, repo, sha string) (bool, error) {
	ev, e := c.checkEvidence(ctx, repo, sha, false)
	return len(ev.states) > 0, e
}

func (c *Client) Unresolved(ctx context.Context, repo string, n int) (int, error) {
	return cachedEvidence(ctx, c, evidenceKey{repo, "unresolved", strconv.Itoa(n)}, func() (int, error) { return c.unresolved(freshRequest(ctx), repo, n) })
}
func (c *Client) unresolved(ctx context.Context, repo string, n int) (int, error) {
	parts := strings.Split(repo, "/")
	cursor := (*string)(nil)
	total := 0
	reviews, e := list[Review](ctx, c, fmt.Sprintf("%s/pulls/%d/reviews", base(repo), n))
	if e != nil {
		return 0, e
	}
	latest := map[string]Review{}
	for _, r := range reviews {
		if (r.State == "APPROVED" || r.State == "CHANGES_REQUESTED" || r.State == "DISMISSED") && latest[r.User.Login].ID < r.ID {
			latest[r.User.Login] = r
		}
	}
	for _, r := range latest {
		if r.State == "CHANGES_REQUESTED" {
			total++
		}
	}

	for page := 0; page < 100; page++ {
		var result struct {
			Errors []json.RawMessage `json:"errors"`
			Data   *struct {
				Repository *struct {
					PullRequest *struct {
						ReviewDecision string `json:"reviewDecision"`
						ReviewThreads  *struct {
							Nodes []struct {
								IsResolved *bool `json:"isResolved"`
							} `json:"nodes"`
							PageInfo *struct {
								HasNextPage bool   `json:"hasNextPage"`
								EndCursor   string `json:"endCursor"`
							} `json:"pageInfo"`
						} `json:"reviewThreads"`
					} `json:"pullRequest"`
				} `json:"repository"`
			} `json:"data"`
		}
		query := `query($owner:String!,$name:String!,$number:Int!,$cursor:String){repository(owner:$owner,name:$name){pullRequest(number:$number){reviewDecision reviewThreads(first:100,after:$cursor){nodes{isResolved} pageInfo{hasNextPage endCursor}}}}}`
		if e := c.graphql(ctx, repo, query, map[string]any{"owner": parts[0], "name": parts[1], "number": n, "cursor": cursor}, &result); e != nil {
			return 0, e
		}
		if len(result.Errors) > 0 || result.Data == nil || result.Data.Repository == nil || result.Data.Repository.PullRequest == nil {
			return 0, errors.New("GitHub review resolution query failed")
		}
		pr := result.Data.Repository.PullRequest
		if page == 0 && total == 0 && pr.ReviewDecision == "CHANGES_REQUESTED" {
			total++
		}
		if pr.ReviewThreads == nil || pr.ReviewThreads.PageInfo == nil {
			return 0, errors.New("GitHub returned incomplete review threads")
		}
		for _, t := range pr.ReviewThreads.Nodes {
			if t.IsResolved == nil {
				return 0, errors.New("missing review resolution state")
			}
			if !*t.IsResolved {
				total++
			}
		}
		if !pr.ReviewThreads.PageInfo.HasNextPage {
			return total, nil
		}
		next := pr.ReviewThreads.PageInfo.EndCursor
		if next == "" {
			return 0, errors.New("missing review cursor")
		}
		cursor = &next
	}
	return 0, errors.New("review pagination limit")
}

// FindingBody is the comment text posted for f: the severity and advisory
// markers the merge gate reads, then the finding.
func FindingBody(f Finding) string {
	body := f.Body
	if f.Advisory {
		body = AdvisoryMarker + "\n**Advisory** (outside the PR's Acceptance contract; does not block).\n\n" + body
	}
	if f.Severity != "" {
		body = "<!-- mergewake-severity:" + f.Severity + " -->\n" + body
	}
	return body
}

func (c *Client) PostReview(ctx context.Context, repo string, n int, sha string, findings []Finding, meta PassReceipt) error {
	comments := []map[string]any{}
	for _, f := range findings {
		body := FindingBody(f)
		switch f.Anchor {
		case AnchorOutside:
			continue
		default:
			comments = append(comments, map[string]any{"path": f.Path, "line": f.Line, "side": "RIGHT", "body": body})
		}
	}
	body := Marker(sha) + "\n" + PassMarker(meta) + "\nOne independent diff-only pass (lens: " + meta.Lens + "). Whether a finding holds the merge depends on the repository's review gate; the author answers each thread with a disposition."
	if meta.DiffSource != "" {
		body += "\n\nDiff source: " + meta.DiffSource + " checkout fallback; GitHub refused the PR diff, so the patch was built from the reviewed head and base locally."
	}
	if meta.DiffSummarized != "" {
		body += "\n\nListed without content (pure renames or over the local diff budget):\n" + meta.DiffSummarized
	}
	body += OutsideDiffSection(findings)
	err := c.json(ctx, "POST", fmt.Sprintf("%s/pulls/%d/reviews", base(repo), n), map[string]any{"commit_id": sha, "body": body, "event": "COMMENT", "comments": comments}, nil)
	if err == nil {
		c.writePostedFindings(repo, n, sha, findings, meta)
	}
	return err
}

// IssueComment is one comment on a PR's conversation.
type IssueComment struct {
	ID        int64     `json:"id"`
	Body      string    `json:"body"`
	User      PullUser  `json:"user"`
	CreatedAt time.Time `json:"created_at"`
}

func (c *Client) IssueComments(ctx context.Context, repo string, n int) ([]IssueComment, error) {
	return list[IssueComment](ctx, c, fmt.Sprintf("%s/issues/%d/comments", base(repo), n))
}

func (c *Client) PostIssueComment(ctx context.Context, repo string, n int, body string) error {
	return c.json(ctx, "POST", fmt.Sprintf("%s/issues/%d/comments", base(repo), n), map[string]any{"body": body}, nil)
}

type Commit struct {
	SHA     string `json:"sha"`
	Parents []Ref  `json:"parents"`
	Commit  struct {
		Tree    Ref    `json:"tree"`
		Message string `json:"message"`
		Author  struct {
			Name  string `json:"name"`
			Email string `json:"email"`
		} `json:"author"`
		Committer struct {
			Name  string    `json:"name"`
			Email string    `json:"email"`
			Date  time.Time `json:"date"`
		} `json:"committer"`
	} `json:"commit"`
}

// MergedPulls lists recently updated closed PRs newest-first and keeps those
// merged into branch within the window: the bound is merge recency, so a
// repo with hundreds of old merged PRs does not relist them every pass.
// Pages stop once an item's updated_at predates since; merged_at never
// postdates updated_at, so the page cut cannot drop a PR the window keeps.
// REST pull objects carry no merge_commit_sha under this client's API version;
// a caller that needs one reads the pull through Pull, which resolves it from
// GraphQL for that pull alone.
func (c *Client) MergedPulls(ctx context.Context, repo, branch string, since time.Time) ([]Pull, error) {
	var out []Pull
	for page := 1; page <= 10; page++ {
		var batch []Pull
		route := fmt.Sprintf("%s/pulls?state=closed&sort=updated&direction=desc&per_page=100&page=%d", base(repo), page)
		if e := c.json(ctx, "GET", route, nil, &batch); e != nil {
			return nil, e
		}
		stop := false
		for _, p := range batch {
			if t, err := time.Parse(time.RFC3339, p.UpdatedAt); err != nil || t.Before(since) {
				stop = true
			}
			recent := false
			if p.MergedAt != nil {
				if at, e := time.Parse(time.RFC3339, *p.MergedAt); e == nil && !at.Before(since) {
					recent = true
				}
			}
			if recent && p.Base.Ref == branch {
				out = append(out, p)
			}
		}
		if len(batch) < 100 || stop {
			return out, nil
		}
	}
	return out, nil
}

func (c *Client) Commit(ctx context.Context, repo, sha string) (Commit, error) {
	return immutable[Commit](ctx, c, repo, kindCommit, sha, base(repo)+"/commits/"+url.PathEscape(sha))
}

// PullCommitsLimit is the most commits GitHub's PR commit list returns. A PR
// with more commits lists only its oldest PullCommitsLimit, so a list of that
// length does not show every commit of the PR.
const PullCommitsLimit = 250

// PullCommits lists the PR's own commits, oldest first, as GitHub's PR commit
// list gives them (at most PullCommitsLimit): never the base branch's.
func (c *Client) PullCommits(ctx context.Context, repo string, n int) ([]Commit, error) {
	return list[Commit](ctx, c, fmt.Sprintf("%s/pulls/%d/commits", base(repo), n))
}
func (c *Client) PRsForCommit(ctx context.Context, repo, sha string) ([]Pull, error) {
	pulls, e := list[Pull](ctx, c, base(repo)+"/commits/"+sha+"/pulls")
	if e != nil {
		return nil, e
	}
	// The watch role brackets a red main by a merged PR's landing SHA, and this
	// list body carries no merge_commit_sha under this client's API version.
	for i := range pulls {
		pulls[i] = c.mergeCommitOf(ctx, repo, pulls[i])
	}
	return pulls, nil
}

// MergeBase is the merge base of the base ref's tip and head: the revision the
// old side of the PR diff comes from.
func (c *Client) MergeBase(ctx context.Context, repo, baseRef, head string) (string, error) {
	var r struct {
		MergeBaseCommit Ref `json:"merge_base_commit"`
	}
	if e := c.json(ctx, "GET", base(repo)+"/compare/"+url.PathEscape(baseRef)+"..."+url.PathEscape(head), nil, &r); e != nil {
		return "", e
	}
	return r.MergeBaseCommit.SHA, nil
}

func (c *Client) Ancestor(ctx context.Context, repo, older, newer string) (bool, error) {
	var r struct {
		Status          string `json:"status"`
		MergeBaseCommit Ref    `json:"merge_base_commit"`
	}
	e := c.json(ctx, "GET", base(repo)+"/compare/"+url.PathEscape(older)+"..."+url.PathEscape(newer), nil, &r)
	return (r.Status == "ahead" || r.Status == "identical") && r.MergeBaseCommit.SHA == older, e
}

type TreeEntry struct {
	Path string `json:"path"`
	Mode string `json:"mode"`
	Type string `json:"type"`
	SHA  string `json:"sha"`
}

type treeResponse struct {
	Tree      []TreeEntry `json:"tree"`
	Truncated bool        `json:"truncated"`
}
type blobResponse struct {
	Content  string `json:"content"`
	Encoding string `json:"encoding"`
	Size     int64  `json:"size"`
}

func (c *Client) Entry(ctx context.Context, repo, tree, name string) (TreeEntry, error) {
	if !safePath(name) {
		return TreeEntry{}, errors.New("unsafe source path")
	}
	parts := strings.Split(name, "/")
	for i, p := range parts {
		t, e := immutable[treeResponse](ctx, c, repo, kindTree, tree, base(repo)+"/git/trees/"+tree)
		if e != nil {
			return TreeEntry{}, e
		}
		if t.Truncated {
			return TreeEntry{}, errors.New("truncated Git tree")
		}
		found := false
		for _, v := range t.Tree {
			if v.Path == p {
				found = true
				if i == len(parts)-1 {
					v.Path = name
					return v, nil
				}
				if v.Type != "tree" {
					return TreeEntry{}, errors.New("source path crosses non-directory")
				}
				tree = v.SHA
				break
			}
		}
		if !found {
			return TreeEntry{Path: name}, nil
		}
	}
	return TreeEntry{}, errors.New("missing source")
}
func (c *Client) ReadFile(ctx context.Context, repo, sha, name string) ([]byte, error) {
	if c.Objects != nil && cacheable(sha, name) {
		if body, ok := c.cacheGet(ctx, repo, kindFile, sha, name); ok {
			passOf(ctx).noteCache(true)
			return body, nil
		}
		passOf(ctx).noteCache(false)
	}
	data, e := c.readFile(ctx, repo, sha, name)
	if e == nil {
		c.cachePut(ctx, repo, kindFile, sha, name, data)
	}
	return data, e
}
func (c *Client) readFile(ctx context.Context, repo, sha, name string) ([]byte, error) {
	commit, e := c.Commit(ctx, repo, sha)
	if e != nil {
		return nil, e
	}
	entry, e := c.Entry(ctx, repo, commit.Commit.Tree.SHA, name)
	if e != nil {
		return nil, e
	}
	if entry.SHA == "" {
		return nil, fmt.Errorf("source %s not found in %s@%s", name, repo, sha)
	}
	if entry.Type != "blob" || (entry.Mode != "100644" && entry.Mode != "100755") {
		return nil, fmt.Errorf("source %s in %s@%s is a %s (mode %s); must be a regular Git blob", name, repo, sha, entry.Type, entry.Mode)
	}
	b, e := immutable[blobResponse](ctx, c, repo, kindBlob, entry.SHA, base(repo)+"/git/blobs/"+entry.SHA)
	if e != nil {
		return nil, e
	}
	if b.Encoding != "base64" || b.Size > maxFileSize {
		return nil, errors.New("unsupported or oversized Git blob")
	}
	data, e := base64.StdEncoding.DecodeString(strings.ReplaceAll(b.Content, "\n", ""))
	if e == nil && int64(len(data)) != b.Size {
		e = errors.New("Git blob size mismatch")
	}
	return data, e
}

// PullUser is a PR's author account; Type is "Bot" for app accounts such as
// Renovate.
type PullUser struct {
	Login string `json:"login"`
	Type  string `json:"type"`
}

// PRFresh is one GraphQL read of a PR's current state: its head, the check
// rollup of that head, the unresolved review threads and GitHub's mergeable
// state. It is evidence for a caller that does not trust the daemon's last
// pass; it never feeds the merge gate.
type PRFresh struct {
	Head string `json:"head"`
	// ChecksRollup is GitHub's status check rollup state for the head
	// (SUCCESS, FAILURE, PENDING, ERROR, EXPECTED), empty when none ran.
	ChecksRollup      string `json:"checks_rollup"`
	UnresolvedThreads int    `json:"unresolved_threads"`
	// ThreadsCapped is set when the PR has more threads than one query reads,
	// so UnresolvedThreads counts only the first 100.
	ThreadsCapped bool `json:"unresolved_threads_capped,omitempty"`
	// Mergeable is MERGEABLE, CONFLICTING or UNKNOWN; MergeState is GitHub's
	// merge state status (CLEAN, BEHIND, BLOCKED, DIRTY, ...).
	Mergeable  string    `json:"mergeable"`
	MergeState string    `json:"merge_state"`
	ObservedAt time.Time `json:"observed_at"`
}

// PRFresh makes exactly one GraphQL request, bypassing every cache.
func (c *Client) PRFresh(ctx context.Context, repo string, n int) (PRFresh, error) {
	parts := strings.Split(repo, "/")
	if len(parts) != 2 {
		return PRFresh{}, errors.New("repo must be owner/name")
	}
	const query = `query($owner:String!,$name:String!,$number:Int!){repository(owner:$owner,name:$name){pullRequest(number:$number){headRefOid mergeable mergeStateStatus reviewThreads(first:100){nodes{isResolved} pageInfo{hasNextPage}} commits(last:1){nodes{commit{statusCheckRollup{state}}}}}}}`
	var result struct {
		Errors []json.RawMessage `json:"errors"`
		Data   *struct {
			Repository *struct {
				PullRequest *struct {
					HeadRefOid       string `json:"headRefOid"`
					Mergeable        string `json:"mergeable"`
					MergeStateStatus string `json:"mergeStateStatus"`
					ReviewThreads    struct {
						Nodes []struct {
							IsResolved bool `json:"isResolved"`
						} `json:"nodes"`
						PageInfo struct {
							HasNextPage bool `json:"hasNextPage"`
						} `json:"pageInfo"`
					} `json:"reviewThreads"`
					Commits struct {
						Nodes []struct {
							Commit struct {
								StatusCheckRollup *struct {
									State string `json:"state"`
								} `json:"statusCheckRollup"`
							} `json:"commit"`
						} `json:"nodes"`
					} `json:"commits"`
				} `json:"pullRequest"`
			} `json:"repository"`
		} `json:"data"`
	}
	vars := map[string]any{"owner": parts[0], "name": parts[1], "number": n}
	if e := c.json(freshRequest(ctx), "POST", "/graphql", map[string]any{"query": query, "variables": vars}, &result); e != nil {
		return PRFresh{}, e
	}
	if len(result.Errors) > 0 || result.Data == nil || result.Data.Repository == nil || result.Data.Repository.PullRequest == nil {
		return PRFresh{}, errors.New("GitHub fresh status query failed")
	}
	pr := result.Data.Repository.PullRequest
	out := PRFresh{Head: pr.HeadRefOid, Mergeable: pr.Mergeable, MergeState: pr.MergeStateStatus, ThreadsCapped: pr.ReviewThreads.PageInfo.HasNextPage, ObservedAt: c.now().UTC()}
	for _, t := range pr.ReviewThreads.Nodes {
		if !t.IsResolved {
			out.UnresolvedThreads++
		}
	}
	if len(pr.Commits.Nodes) > 0 && pr.Commits.Nodes[0].Commit.StatusCheckRollup != nil {
		out.ChecksRollup = pr.Commits.Nodes[0].Commit.StatusCheckRollup.State
	}
	return out, nil
}
