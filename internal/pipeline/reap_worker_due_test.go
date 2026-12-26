package pipeline

import (
	"context"
	"errors"
	"fmt"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/mgh3326/mergewake/internal/github"
	"github.com/mgh3326/mergewake/internal/integrations"
)

// Each unrecorded host gets an equal share of the remaining time. Of what that
// leaves the recorded ones, half is divided equally between them and half by
// their due counts.
func TestWorkerHostShare(t *testing.T) {
	const left = 2 * time.Minute
	pct := func(n time.Duration) time.Duration { return left * n / 100 }
	rec := func(due int) workerHostDue { return workerHostDue{due: due, recorded: true} }
	var unknown workerHostDue
	for _, tc := range []struct {
		name  string
		hosts []workerHostDue
		// want is each host's share when all of them are left.
		want []time.Duration
	}{
		{"nothing due", []workerHostDue{rec(0), rec(0), rec(0), rec(0)}, []time.Duration{left / 4, left / 4, left / 4, left / 4}},
		{"90 and 10", []workerHostDue{rec(90), rec(10)}, []time.Duration{pct(70), pct(30)}},
		{"one host left", []workerHostDue{rec(0)}, []time.Duration{left}},
		{"one host left with due", []workerHostDue{rec(7)}, []time.Duration{left}},
		{"due 0 beside a long one", []workerHostDue{rec(0), rec(100)}, []time.Duration{pct(25), pct(75)}},
		{"three with due", []workerHostDue{rec(104), rec(56), rec(20)}, []time.Duration{
			(left/3 + left*104/180) / 2, (left/3 + left*56/180) / 2, (left/3 + left*20/180) / 2}},
		{"one long one among three", []workerHostDue{rec(0), rec(1000), rec(0)}, []time.Duration{left / 6, (left/3 + left) / 2, left / 6}},
		{"one due each", []workerHostDue{rec(1), rec(1), rec(1)}, []time.Duration{left / 3, left / 3, left / 3}},
		{"unrecorded beside 50 due", []workerHostDue{unknown, rec(50)}, []time.Duration{left / 2, left / 2}},
		{"50 due beside unrecorded", []workerHostDue{rec(50), unknown}, []time.Duration{left / 2, left / 2}},
		{"one unrecorded of three", []workerHostDue{rec(90), unknown, rec(10)}, []time.Duration{
			(left/3 + left*2/3*90/100) / 2, left / 3, (left/3 + left*2/3*10/100) / 2}},
		{"one unrecorded and nothing due", []workerHostDue{unknown, rec(0), rec(0), rec(0)}, []time.Duration{left / 4, left / 4, left / 4, left / 4}},
		{"all unrecorded", []workerHostDue{unknown, unknown, unknown}, []time.Duration{left / 3, left / 3, left / 3}},
		{"one unrecorded left", []workerHostDue{unknown}, []time.Duration{left}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var together time.Duration
			for i, want := range tc.want {
				got := workerHostShare(left, tc.hosts, i)
				if got != want {
					t.Errorf("host %d share %s, want %s", i, got, want)
				}
				if half := left / time.Duration(len(tc.hosts)) / 2; got < half {
					t.Errorf("host %d share %s, under half of the equal share %s", i, got, half)
				}
				together += got
			}
			// Each share rounds down by under a few nanoseconds.
			if short := left - together; short < 0 || short > time.Duration(2*len(tc.hosts)) {
				t.Errorf("shares add up to %s, want %s", together, left)
			}
			// In turn, each using all of its share, they take the whole.
			rest := left
			for i := range tc.hosts {
				rest -= workerHostShare(rest, tc.hosts[i:], 0)
			}
			if rest != 0 {
				t.Errorf("taken in turn, %s is left", rest)
			}
		})
	}
	if got := workerHostShare(0, []workerHostDue{rec(3), rec(1)}, 0); got != 0 {
		t.Errorf("share of no time %s", got)
	}
}

// The record knows nothing of a host it has no entry for, or one whose listing
// was cut before its first row. A host listed whole with nothing on it, or one
// with a row from a partial listing, is recorded.
func TestWorkerHostUnrecorded(t *testing.T) {
	now := seenNow(0).UTC()
	// The record a first pass over nothing writes.
	first := func(sight workerSighting) workerSeenHost { return updateWorkerSeenHost(workerSeenHost{}, sight, now) }
	cut := first(workerSighting{})
	if !cut.ListedAt.IsZero() || len(cut.Entries) != 0 {
		t.Fatalf("cut listing record %+v, want neither listed_at nor entries", cut)
	}
	f := newShareFix(t)
	writeKeptJSON(t, f.s.workerSeenPath(testRepo.Name), workerSeen{Hosts: map[string]workerSeenHost{
		"cut":     cut,
		"empty":   first(workerSighting{whole: true}),
		"partial": first(workerSighting{cands: []workerCand{{path: "/work/a.wt", branch: "wk/a"}}}),
	}})
	due := (&workerPass{s: f.s, r: testRepo, now: now, resumable: true}).dueCounts()
	if want := map[string]int{"empty": 0, "partial": 1}; !reflect.DeepEqual(due, want) {
		t.Fatalf("due %v, want %v", due, want)
	}
}

// A host whose listing was cut before its first row is given an equal share
// again, whatever the others have due.
func TestWorkerShareForAHostCutBeforeItsFirstRow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		useInProcessHub(t)
		f := newShareFix(t)
		f.add("node", "a1", "claimed")
		f.add("second", "b1", "claimed")
		f.hub.hangList = map[string]string{"node-a": ""}
		hosts := f.scan(t)
		f.run(budgetCtx(t, 4*time.Second), hosts, true)
		seen := f.seenFile(t)
		if got, ok := seen.Hosts["node"]; !ok || !got.ListedAt.IsZero() || len(got.Entries) != 0 {
			t.Fatalf("cut host record %+v (present %v), want one with neither", got, ok)
		}
		entries := map[string]workerSeenEntry{}
		for i := range 50 {
			entries[listedName("second", i)] = workerSeenEntry{}
		}
		seen.Hosts["second"] = workerSeenHost{ListedAt: time.Now().UTC(), Entries: entries}
		writeKeptJSON(t, f.s.workerSeenPath(testRepo.Name), seen)

		f.run(budgetCtx(t, 4*time.Second), hosts, true)
		if got := f.summary(t, "node")["share_ms"]; got != 2000.0 {
			t.Fatalf("unrecorded host share_ms %v, want 2000", got)
		}
	})
}

// A checkout is due when no judgment of its due age covers it, no open PR holds
// it and it was seen in the last day; a host the record does not name has none.
func TestWorkerSeenDue(t *testing.T) {
	now := seenNow(12)
	ago := func(d time.Duration) workerSeenEntry { return workerSeenEntry{JudgedAt: now.Add(-d).UTC()} }
	all := map[string]workerSeenEntry{}
	for _, tc := range []struct {
		name  string
		entry workerSeenEntry
		want  int
	}{
		{"never judged", workerSeenEntry{}, 1},
		{"judged 5h59m ago", ago(5*time.Hour + 59*time.Minute), 0},
		{"judged 6h ago", ago(6 * time.Hour), 1},
		{"judged a day ago", ago(24 * time.Hour), 1},
		{"reverted 59m ago", workerSeenEntry{Reason: "reverted", JudgedAt: now.Add(-59 * time.Minute).UTC()}, 0},
		{"reverted 1h ago", workerSeenEntry{Reason: "reverted", JudgedAt: now.Add(-time.Hour).UTC()}, 1},
		{"last seen 23h59m ago", workerSeenEntry{LastSeen: now.Add(-(23*time.Hour + 59*time.Minute)).UTC()}, 1},
		{"last seen 24h ago", workerSeenEntry{LastSeen: now.Add(-24 * time.Hour).UTC()}, 1},
		{"last seen 24h01m ago", workerSeenEntry{LastSeen: now.Add(-(24*time.Hour + time.Minute)).UTC()}, 0},
		{"last seen 24h01m ago, due by age", workerSeenEntry{JudgedAt: now.Add(-48 * time.Hour).UTC(), LastSeen: now.Add(-(24*time.Hour + time.Minute)).UTC()}, 0},
		{"open PR, never judged", workerSeenEntry{OpenPR: true}, 0},
		{"open PR, judged a day ago", workerSeenEntry{OpenPR: true, JudgedAt: now.Add(-24 * time.Hour)}, 0},
	} {
		all[tc.name] = tc.entry
		host := workerSeenHost{Entries: map[string]workerSeenEntry{"/work/a.wt": tc.entry}}
		if got := workerSeenDue(host, now); got != tc.want {
			t.Errorf("%s: due %d, want %d", tc.name, got, tc.want)
		}
	}
	f := newShareFix(t)
	writeKeptJSON(t, f.s.workerSeenPath(testRepo.Name), workerSeen{Hosts: map[string]workerSeenHost{"node": {Entries: all}}})
	due := (&workerPass{s: f.s, r: testRepo, now: now, resumable: true}).dueCounts()
	if due["node"] != 6 || due["second"] != 0 {
		t.Fatalf("due %v, want node 6 and none for the unrecorded host", due)
	}
}

// pacedJobs answers each job read after each, or with the cut when the caller's
// time ends first, so a host judges as many candidates as its share holds.
type pacedJobs struct {
	*jobSink
	each time.Duration
}

func (p pacedJobs) Job(ctx context.Context, id string) (integrations.JobRecord, error) {
	select {
	case <-time.After(p.each):
	case <-ctx.Done():
		return integrations.JobRecord{}, ctx.Err()
	}
	return p.jobSink.Job(ctx, id)
}

// recordUnjudged writes a seen record of counts never-judged entries per host.
func (f *shareFix) recordUnjudged(t *testing.T, counts map[string]int) {
	t.Helper()
	seen := workerSeen{Hosts: map[string]workerSeenHost{}}
	for host, n := range counts {
		entries := map[string]workerSeenEntry{}
		for i := range n {
			entries[listedName(host, i)] = workerSeenEntry{Reason: workerSeenNotJudged}
		}
		seen.Hosts[host] = workerSeenHost{ListedAt: time.Now().UTC(), Entries: entries}
	}
	writeKeptJSON(t, f.s.workerSeenPath(testRepo.Name), seen)
}

// listedName is the path of host's i-th recorded checkout.
func listedName(host string, i int) string {
	return fmt.Sprintf("%s/%s%02d.wt", shareHosts[host].root, host, i)
}

// A host with a long unjudged list gets more of the stage than one whose short
// list was judged an hour ago, and judges more than an equal share holds.
func TestWorkerShareFollowsDueCandidates(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		useInProcessHub(t)
		f := newShareFix(t)
		recent := map[string]workerSeenEntry{}
		for i := range 5 {
			f.add("second", fmt.Sprintf("second%02d", i), "claimed")
			recent[listedName("second", i)] = workerSeenEntry{JudgedAt: time.Now().Add(-time.Hour)}
		}
		unjudged := map[string]workerSeenEntry{}
		for i := range 40 {
			f.add("node", fmt.Sprintf("node%02d", i), "claimed")
			unjudged[listedName("node", i)] = workerSeenEntry{}
		}
		writeKeptJSON(t, f.s.workerSeenPath(testRepo.Name), workerSeen{Hosts: map[string]workerSeenHost{
			"node": {Entries: unjudged}, "second": {Entries: recent}}})
		f.s.Sink = pacedJobs{f.sink, 100 * time.Millisecond}
		hosts := f.scan(t)

		rows, errs := f.run(budgetCtx(t, 4*time.Second), hosts, true)
		if err := ReapNonBudgetErrors(errors.Join(errs...)); err != nil {
			t.Fatal(err)
		}
		judged := 0
		for _, r := range rows {
			if r.Host == "node" {
				judged++
			}
		}
		// Half of 4 s holds 20 reads of 100 ms.
		if judged <= 20 {
			t.Errorf("long host judged %d, want more than the 20 an equal share holds", judged)
		}
		long, short := f.summary(t, "node"), f.summary(t, "second")
		longShare, _ := long["share_ms"].(float64)
		shortShare, _ := short["share_ms"].(float64)
		if longShare <= shortShare {
			t.Errorf("long host share_ms %v, short host %v, want the long one larger", long["share_ms"], short["share_ms"])
		}
		if long["due"] != 40.0 || short["due"] != 0.0 || long["used_ms"] != 3000.0 {
			t.Errorf("summaries %v and %v, want due 40 and 0 and the long turn 3000 ms", long, short)
		}
	})
}

// A record that is missing, unusable or not read divides the stage equally; the
// stage runs and the file is reported no more than by the pass's own save.
func TestWorkerShareWithoutARecordDividesEqually(t *testing.T) {
	write := func(raw string) func(*testing.T, *shareFix, string) {
		return func(t *testing.T, f *shareFix, path string) {
			if err := os.WriteFile(path, []byte(raw), 0o600); err != nil {
				t.Fatal(err)
			}
		}
	}
	heavy := func(t *testing.T, f *shareFix, _ string) {
		f.recordUnjudged(t, map[string]int{"node": 9, "second": 0})
	}
	for _, tc := range []struct {
		name    string
		prepare func(*testing.T, *shareFix, string)
		durable bool
		share   float64
		errors  int
	}{
		// The control: a usable record does move the share.
		{"usable record", heavy, true, 3000, 0},
		{"missing", func(*testing.T, *shareFix, string) {}, true, 2000, 0},
		{"not JSON", write("{not json"), true, 2000, 1},
		// node decodes before the type error: none of it counts.
		{"partly decodable", write(`{"hosts":{"node":{"entries":{"/work/x.wt":{}}},"second":[]}}`), true, 2000, 1},
		{"I/O error", func(t *testing.T, _ *shareFix, path string) {
			if err := os.Symlink(path, path); err != nil {
				t.Fatal(err)
			}
		}, true, 2000, 1},
		{"dry run", heavy, false, 2000, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				useInProcessHub(t)
				f := newShareFix(t)
				f.add("node", "a1", "claimed")
				f.add("second", "b1", "claimed")
				if err := os.MkdirAll(f.s.state(testRepo.Name), 0o700); err != nil {
					t.Fatal(err)
				}
				tc.prepare(t, f, f.s.workerSeenPath(testRepo.Name))
				hosts := f.scan(t)
				rows, errs := f.run(budgetCtx(t, 4*time.Second), hosts, tc.durable)
				if len(rows) != 2 {
					t.Fatalf("rows %+v, want both hosts judged", rows)
				}
				if len(errs) != tc.errors || (tc.errors == 1 && !strings.Contains(errs[0].Error(), "worker worktrees: seen file")) {
					t.Fatalf("errors %v, want %d of the seen file", errs, tc.errors)
				}
				if got := f.summary(t, "node")["share_ms"]; got != tc.share {
					t.Fatalf("first host share_ms %v, want %v", got, tc.share)
				}
				// The last host takes all that is left.
				if got := f.summary(t, "second")["share_ms"]; got != 4000.0 {
					t.Fatalf("last host share_ms %v, want 4000", got)
				}
			})
		})
	}
}

// With time enough, a record of checkouts never judged changes no verdict,
// reason or order.
func TestWorkerShareRecordDoesNotChangeJudgments(t *testing.T) {
	type result struct {
		rows    []reapReceipt
		removed []string
		share   any
	}
	pass := func(t *testing.T, nodeDue int) (got result) {
		synctest.Test(t, func(t *testing.T) {
			useInProcessHub(t)
			f := newShareFix(t)
			f.add("node", "a1", "claimed")
			f.add("node", "a2", "completed")
			f.merged(42, "a2", headSHA, mergedPull.MergeCommitSHA)
			used := f.add("node", "a3", "claimed")
			f.hub.agents["panes"] = []any{map[string]any{"pane_id": "w1:p2", "agent_status": "unknown", "cwd": used}}
			f.add("node", "a4", "completed")
			f.gh.open = []github.Pull{openedPR(44, "a4")}
			f.add("second", "b1", "completed")
			f.merged(45, "b1", headSHA, mergedPull.MergeCommitSHA)
			f.add("second", "b2", "claimed")
			f.recordUnjudged(t, map[string]int{"node": nodeDue, "second": 10})
			hosts := f.scan(t)
			rows, errs := f.run(budgetCtx(t, time.Minute), hosts, true)
			if len(errs) != 0 {
				t.Fatal(errs)
			}
			got = result{rows, f.removed(), f.summary(t, "node")["share_ms"]}
		})
		return got
	}
	none, many := pass(t, 0), pass(t, 100)
	if none.share == many.share {
		t.Fatalf("both records gave share_ms %v: the test does not compare two shares", none.share)
	}
	if len(none.rows) != 6 || len(none.removed) != 2 {
		t.Fatalf("rows %+v, removed %v, want six judged and two removed", none.rows, none.removed)
	}
	if !reflect.DeepEqual(none.rows, many.rows) || !slices.Equal(none.removed, many.removed) {
		t.Fatalf("due 0: rows %+v, removed %v\ndue 100: rows %+v, removed %v", none.rows, none.removed, many.rows, many.removed)
	}
}
