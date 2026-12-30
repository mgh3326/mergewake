package integrations

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// The record read sends the bearer credential and returns the record's
// projection; a 404 is ErrJobNotFound and a redirect is never followed.
func TestHKJobsGet(t *testing.T) {
	var auth, path string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth, path = r.Header.Get("Authorization"), r.URL.Path
		json.NewEncoder(w).Encode(map[string]any{"state": "completed", "family": "openai", "result": map[string]any{"findings": []any{}}})
	}))
	defer srv.Close()
	c := &hkJobs{base: srv.URL, token: "tok"}
	rec, e := c.get(context.Background(), "job-1")
	if e != nil || rec.State != "completed" || rec.Family != "openai" || len(rec.Result) == 0 {
		t.Fatalf("%+v %v", rec, e)
	}
	if auth != "Bearer tok" || path != "/v1/jobs/job-1" {
		t.Fatalf("%q %q", auth, path)
	}

	srv404 := httptest.NewServer(http.NotFoundHandler())
	defer srv404.Close()
	c.base = srv404.URL
	if _, e = c.get(context.Background(), "job-1"); !errors.Is(e, ErrJobNotFound) {
		t.Fatal(e)
	}
}

// A job panewire stopped on an exhausted quota pool carries its end_reason.
func TestHKJobsGetEndReason(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(map[string]any{"state": "lost", "end_reason": "quota_stop pool=devin reset_at=2026-11-06T01:02:03Z"})
	}))
	defer srv.Close()
	rec, e := (&hkJobs{base: srv.URL, token: "tok"}).get(context.Background(), "job-1")
	if e != nil || rec.State != "lost" || rec.EndReason != "quota_stop pool=devin reset_at=2026-11-06T01:02:03Z" {
		t.Fatalf("%+v %v", rec, e)
	}
}

// Job records go through mergewake's own hk credential, read from the
// environment only; an http URL off loopback and the tailnet is refused.
// Values are never printed.
func TestHKJobEndpoint(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("HOME", dir)
	for name, tc := range map[string]struct {
		env map[string]string
		err string
	}{
		"unconfigured":      {env: map[string]string{}, err: "unconfigured"},
		"http remote":       {env: map[string]string{"HANDOFFKEEP_URL": "http://hk.example.invalid", "HANDOFFKEEP_TOKEN_SVC_MERGEWAKE": "t"}, err: "HTTPS"},
		"http loopback":     {env: map[string]string{"HANDOFFKEEP_URL": "http://127.0.0.1:9", "HANDOFFKEEP_TOKEN_SVC_MERGEWAKE": "t"}},
		"http tailnet ip":   {env: map[string]string{"HANDOFFKEEP_URL": "http://100.64.0.1:8800", "HANDOFFKEEP_TOKEN_SVC_MERGEWAKE": "t"}},
		"http tailnet name": {env: map[string]string{"HANDOFFKEEP_URL": "http://hk.example.ts.net:8800", "HANDOFFKEEP_TOKEN_SVC_MERGEWAKE": "t"}},
		"http LOCALHOST":    {env: map[string]string{"HANDOFFKEEP_URL": "http://LOCALHOST:9", "HANDOFFKEEP_TOKEN_SVC_MERGEWAKE": "t"}},
		"http past cgnat":   {env: map[string]string{"HANDOFFKEEP_URL": "http://100.128.0.1:8800", "HANDOFFKEEP_TOKEN_SVC_MERGEWAKE": "t"}, err: "HTTPS"},
		"userinfo":          {env: map[string]string{"HANDOFFKEEP_URL": "https://u:p@hk.example.invalid", "HANDOFFKEEP_TOKEN_SVC_MERGEWAKE": "t"}, err: "invalid"},
		"cf half pair":      {env: map[string]string{"HANDOFFKEEP_URL": "https://hk.example.invalid", "HANDOFFKEEP_TOKEN_SVC_MERGEWAKE": "t", "HANDOFFKEEP_CF_ACCESS_CLIENT_ID": "id"}, err: "pair"},
		"https ok":          {env: map[string]string{"HANDOFFKEEP_URL": "https://hk.example.invalid", "HANDOFFKEEP_TOKEN_SVC_MERGEWAKE": "t"}},
	} {
		t.Run(name, func(t *testing.T) {
			for _, k := range []string{"HANDOFFKEEP_URL", "HANDOFFKEEP_TOKEN_SVC_MERGEWAKE", "HANDOFFKEEP_CF_ACCESS_CLIENT_ID", "HANDOFFKEEP_CF_ACCESS_CLIENT_SECRET"} {
				t.Setenv(k, "")
			}
			for k, v := range tc.env {
				t.Setenv(k, v)
			}
			c, e := hkJobEndpoint()
			if tc.err == "" {
				if e != nil || c.token != "t" {
					t.Fatalf("%v %+v", e, c)
				}
				return
			}
			if e == nil || !strings.Contains(e.Error(), tc.err) {
				t.Fatal(e)
			}
		})
	}
}

// The task's job list is read with the same credential as a record, and only
// an explicit list is an answer.
func TestHKJobsTaskList(t *testing.T) {
	var auth, target string
	body := `{"jobs":[{"job_id":"a","state":"completed","parent_job":""},{"job_id":"b","state":"working","parent_job":"a","host":"node-a"}]}`
	status := http.StatusOK
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth, target = r.Header.Get("Authorization"), r.URL.RequestURI()
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}))
	defer srv.Close()
	c := &hkJobs{base: srv.URL, token: "tok"}
	jobs, err := c.taskJobs(context.Background(), 3074)
	if err != nil || len(jobs) != 2 || jobs[0].JobID != "a" || jobs[1].ParentJob != "a" || jobs[1].State != "working" || jobs[1].Host != "node-a" {
		t.Fatalf("%+v %v", jobs, err)
	}
	if auth != "Bearer tok" || target != "/v1/jobs?task=3074&limit=1000" {
		t.Fatalf("%q %q", auth, target)
	}
	body = `{"jobs":[]}`
	if jobs, err = c.taskJobs(context.Background(), 3074); err != nil || len(jobs) != 0 {
		t.Fatal(jobs, err)
	}
	for name, tc := range map[string]struct {
		status int
		body   string
	}{
		"refused": {http.StatusForbidden, `{"error":"secret words"}`},
		"missing": {http.StatusNotFound, `{}`},
		"no list": {http.StatusOK, `{}`},
		"null":    {http.StatusOK, `{"jobs":null}`},
		"garbage": {http.StatusOK, `not json`},
	} {
		status, body = tc.status, tc.body
		jobs, err = c.taskJobs(context.Background(), 3074)
		if err == nil || jobs != nil || errors.Is(err, ErrJobNotFound) || strings.Contains(err.Error(), "secret words") {
			t.Fatalf("%s: %v %v", name, jobs, err)
		}
	}
}
