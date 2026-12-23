package pipeline

import (
	"context"
	"errors"
	"net/http"
	"os"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/mgh3326/mergewake/internal/integrations"
)

// archiveBoundaryRunner calls published right after the manifest publish, and
// boundaryRead on the first session read that follows it: the liveness read at
// the delete boundary.
type archiveBoundaryRunner struct {
	base         integrations.Runner
	published    func()
	boundaryRead func(context.Context) error
	afterPublish bool
	read         bool
}

func (r *archiveBoundaryRunner) Run(ctx context.Context, name string, args []string, input, dir string) ([]byte, error) {
	if r.afterPublish && !r.read && name == "herdr" {
		r.read = true
		if err := r.boundaryRead(ctx); err != nil {
			return nil, err
		}
	}
	out, err := r.base.Run(ctx, name, args, input, dir)
	if err == nil && name == "sh" && strings.Contains(strings.Join(args, " "), `mv -f "$1.partial" "$1"`) {
		r.afterPublish = true
		r.published()
	}
	return out, err
}

// The delete-boundary liveness read is bounded by its own minute on the
// caller's context, not by max_run. The fake clock of synctest stands still
// while the run's commands execute, so max_run ends exactly where a case
// sleeps past it.
func TestArchiveJobsDeleteBoundaryLivenessBound(t *testing.T) {
	const maxRun = time.Hour
	for _, tc := range []struct {
		name string
		// publish and read run at the two points of archiveBoundaryRunner.
		publish func(cancel context.CancelFunc)
		read    func(context.Context) error
		deleted bool
		row     string
	}{
		{
			name:    "max_run ends during publish",
			publish: func(context.CancelFunc) { time.Sleep(2 * maxRun) },
			deleted: true,
			row:     `"job":"old-job","result":"archived"`,
		},
		{
			name:    "caller cancels during publish",
			publish: func(cancel context.CancelFunc) { time.Sleep(2 * maxRun); cancel() },
			row:     `caller cancelled during archive apply`,
		},
		{
			name: "liveness read reaches its bound",
			read: func(ctx context.Context) error {
				started := time.Now()
				<-ctx.Done()
				if waited := time.Since(started); waited != time.Minute {
					return errors.New("liveness read bound was " + waited.String())
				}
				return ctx.Err()
			},
			row: `"result":"error","reason":"refresh: pane read: herdr session list: context deadline exceeded`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// The hk client's idle connections would keep the fake clock from
			// advancing, so each request closes its connection.
			transport := http.DefaultTransport.(*http.Transport)
			keepAlives := transport.DisableKeepAlives
			transport.DisableKeepAlives = true
			t.Cleanup(func() { transport.DisableKeepAlives = keepAlives })
			f := newArchiveFixture(t, noAgents)
			dir := jobDir(t, f.jobs, "old-job", 20*24*time.Hour)
			f.s.Config.Reap.Archive.MaxRun = maxRun.String()
			now := time.Now()
			f.s.Now = func() time.Time { return now }
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				runner := &archiveBoundaryRunner{base: f.run, published: func() {}, boundaryRead: func(context.Context) error { return nil }}
				if tc.publish != nil {
					runner.published = func() { tc.publish(cancel) }
				}
				if tc.read != nil {
					runner.boundaryRead = tc.read
				}
				f.s.Runner = runner
				err := f.s.ArchiveJobs(ctx, "", 14*24*time.Hour, Options{})
				if tc.deleted && err != nil {
					t.Fatalf("run: %v", err)
				}
			})
			if !strings.Contains(f.out.String(), tc.row) {
				t.Fatalf("missing row %q: %s", tc.row, f.out)
			}
			_, err := os.Stat(dir)
			if tc.deleted && !os.IsNotExist(err) {
				t.Fatalf("unchanged job dir was not deleted (%v): %s", err, f.out)
			}
			if !tc.deleted && err != nil {
				t.Fatalf("job dir lost: %v", err)
			}
		})
	}
}
