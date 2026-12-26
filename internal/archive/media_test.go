package archive

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/mergewake/internal/reap"
)

// mediaJob lays out a finished panewire job folder: media the omit rule must
// take, next to the files the rules before it leave alone (a checkout, a cache
// path, a credential-like folder, AppleDouble metadata, a symlink with a media
// name) and SVG and text that is always copied.
func mediaJob(t *testing.T, jobs, name string) string {
	t.Helper()
	dir := filepath.Join(jobs, name)
	write(t, filepath.Join(dir, "events", "00001-job.task_link.json"), `{"payload":{"task_id":2402}}`)
	write(t, filepath.Join(dir, "events", "00005-job.completed.json"), `{}`)
	write(t, filepath.Join(dir, "shot-one.png"), strings.Repeat("p", 50))
	write(t, filepath.Join(dir, "clip-two.MP4"), strings.Repeat("v", 60))
	write(t, filepath.Join(dir, "big-clip.mov"), strings.Repeat("m", 150))
	write(t, filepath.Join(dir, "diagram.svg"), "<svg/>\n")
	write(t, filepath.Join(dir, "notes.md"), "# notes\n")
	write(t, filepath.Join(dir, "run.log"), "log\n")
	write(t, filepath.Join(dir, "repo", ".git", "HEAD"), "ref\n")
	write(t, filepath.Join(dir, "repo", "checkout-shot.png"), "inside a checkout\n")
	write(t, filepath.Join(dir, "node_modules", "pkg.png"), "cache\n")
	write(t, filepath.Join(dir, "keys", "pic.png"), "below a credential-like folder\n")
	write(t, filepath.Join(dir, "._shot-one.png"), "appledouble\n")
	if err := os.Symlink("/etc/hosts", filepath.Join(dir, "sym.png")); err != nil {
		t.Fatal(err)
	}
	return dir
}

// mediaArchiver is the archiver for mediaJob: a 100-byte Drive cap, so
// big-clip.mov is over it, and the switch as given.
func mediaArchiver(e env, omit bool) *Archiver {
	a := archiver(e, "")
	a.OmitMedia = omit
	a.DriveMaxFileBytes = 100
	return a
}

// omittedNames returns the paths of the omitted media, in plan order.
func omittedNames(files []File) string {
	var names []string
	for _, f := range files {
		names = append(names, f.Path)
	}
	return strings.Join(names, ",")
}

var mediaHost = reap.Host{Name: "h1"}

func planMedia(t *testing.T, e env, a *Archiver, job string) *Plan {
	t.Helper()
	h := mediaHost
	h.Jobs = e.jobs
	p, err := a.Plan(context.Background(), h, job)
	if err != nil {
		t.Fatalf("plan %s: %v", job, err)
	}
	return p
}

// TestPlanOmitsPlainMediaAndKeepsTheRest is the table of the omit rule: only
// plain media (the png, the upper-case MP4 and the video over the Drive cap) is
// omitted; every other entry is handled as it is without the switch.
func TestPlanOmitsPlainMediaAndKeepsTheRest(t *testing.T) {
	e := setup(t)
	mediaJob(t, e.jobs, "wk-media")
	p := planMedia(t, e, mediaArchiver(e, true), "wk-media")

	if got := omittedNames(p.OmittedMedia); got != "big-clip.mov,clip-two.MP4,shot-one.png" {
		t.Fatalf("omitted = %s", got)
	}
	if p.OmittedMediaBytes != 260 {
		t.Fatalf("omitted bytes = %d", p.OmittedMediaBytes)
	}
	if got := strings.Join(p.Move, ","); got != "diagram.svg,events/00001-job.task_link.json,events/00005-job.completed.json,notes.md,run.log" {
		t.Fatalf("moves = %s", got)
	}
	if p.Files != 5 || len(p.Oversized) != 0 || p.OversizedBytes != 0 {
		t.Fatalf("files=%d oversized=%+v", p.Files, p.Oversized)
	}
	if strings.Join(p.Excluded, ",") != "keys/pic.png" {
		t.Fatalf("excluded = %v", p.Excluded)
	}
	reasons := map[string]string{}
	for _, x := range p.ExcludedEntries {
		reasons[x.Path] = x.Reason
	}
	want := map[string]string{"repo": "git-tracked", "node_modules": "cache", "keys/pic.png": "credential-path", "._shot-one.png": "appledouble", "sym.png": "non-regular"}
	for path, reason := range want {
		if reasons[path] != reason {
			t.Fatalf("exclusion %s = %q, want %q (all: %v)", path, reasons[path], reason, reasons)
		}
	}
	for _, path := range []string{"shot-one.png", "clip-two.MP4", "big-clip.mov"} {
		if _, ok := reasons[path]; ok {
			t.Fatalf("omitted media %s listed as an exclusion", path)
		}
	}
	b, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	var printed struct {
		OmittedMedia      []map[string]any `json:"omitted_media"`
		OmittedMediaBytes float64          `json:"omitted_media_bytes"`
	}
	if err := json.Unmarshal(b, &printed); err != nil {
		t.Fatal(err)
	}
	if printed.OmittedMediaBytes != 260 || len(printed.OmittedMedia) != 3 {
		t.Fatalf("plan JSON omitted = %+v", printed)
	}
	for _, m := range printed.OmittedMedia {
		if len(m) != 2 || m["path"] == nil || m["size"] == nil {
			t.Fatalf("omitted entry is not path and size only: %v", m)
		}
	}
}

// TestPlanWithoutOmitMediaCopiesMediaAsBefore pins the switch off: the same
// folder plans media as it always did, and the plan JSON has no new keys.
func TestPlanWithoutOmitMediaCopiesMediaAsBefore(t *testing.T) {
	e := setup(t)
	mediaJob(t, e.jobs, "wk-media")
	p := planMedia(t, e, mediaArchiver(e, false), "wk-media")
	if len(p.OmittedMedia) != 0 || p.OmittedMediaBytes != 0 {
		t.Fatalf("switch off omitted %+v", p.OmittedMedia)
	}
	if got := strings.Join(p.Move, ","); !strings.Contains(got, "clip-two.MP4") || !strings.Contains(got, "shot-one.png") {
		t.Fatalf("media not copied: %s", got)
	}
	if got := omittedNames(p.Oversized); got != "big-clip.mov" {
		t.Fatalf("oversized = %s", got)
	}
	b, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(b), "omitted_media") {
		t.Fatalf("switch off plan JSON has omitted keys: %s", b)
	}
}

// TestPlanCopiesWholeFolderInEachKeepCondition: each of the three conditions
// copies the folder's media, and the folder is planned as it is without the switch.
func TestPlanCopiesWholeFolderInEachKeepCondition(t *testing.T) {
	cases := []struct {
		name  string
		job   string
		setup func(t *testing.T, dir string)
		keep  []string
	}{
		{"no events entry", "wk-noevents", func(t *testing.T, dir string) {
			if err := os.RemoveAll(filepath.Join(dir, "events")); err != nil {
				t.Fatal(err)
			}
		}, nil},
		{"job name in media_keep", "wk-keep-1", nil, []string{"wk-keep-*"}},
		{"KEEP-WHOLE at the root", "wk-marked", func(t *testing.T, dir string) {
			write(t, filepath.Join(dir, "KEEP-WHOLE"), "kept\n")
		}, nil},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			e := setup(t)
			dir := mediaJob(t, e.jobs, c.job)
			if c.setup != nil {
				c.setup(t, dir)
			}
			a := mediaArchiver(e, true)
			a.MediaKeep = c.keep
			p := planMedia(t, e, a, c.job)
			if len(p.OmittedMedia) != 0 || p.OmittedMediaBytes != 0 {
				t.Fatalf("copied-whole folder omitted %s", omittedNames(p.OmittedMedia))
			}
			if got := strings.Join(p.Move, ","); !strings.Contains(got, "shot-one.png") || !strings.Contains(got, "clip-two.MP4") {
				t.Fatalf("media not copied: %s", got)
			}
			if got := omittedNames(p.Oversized); got != "big-clip.mov" {
				t.Fatalf("oversized = %s", got)
			}
			if c.name == "KEEP-WHOLE at the root" && !strings.Contains(strings.Join(p.Move, ","), "KEEP-WHOLE") {
				t.Fatalf("KEEP-WHOLE marker not copied: %v", p.Move)
			}
		})
	}
}

// TestApplyWithoutOmitMediaRecordsNothingNew: with the switch off the manifest,
// hk document and comment carry no omitted-media key or line.
func TestApplyWithoutOmitMediaRecordsNothingNew(t *testing.T) {
	e := setup(t)
	mediaJob(t, e.jobs, "wk-media")
	a := mediaArchiver(e, false)
	p := planMedia(t, e, a, "wk-media")
	res, err := a.Apply(context.Background(), p, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if res.OmittedMediaFiles != 0 || res.OmittedMediaBytes != 0 {
		t.Fatalf("result counts %+v", res)
	}
	m, err := os.ReadFile(filepath.Join(res.Dest, "manifest.json"))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(m), "omitted") {
		t.Fatalf("manifest has omitted keys: %s", m)
	}
	if doc := e.hk.Documents()["archive/2402/wk-media"].Body; strings.Contains(doc, "omitted") {
		t.Fatalf("hk document has omitted line: %s", doc)
	}
	if strings.Contains(e.comment(2402), "omitted") {
		t.Fatalf("hk comment has omitted line: %s", e.comment(2402))
	}
}

// TestApplyOmitsMediaFromDriveAndRecordsCounts: omitted files never reach the
// Drive side, the manifest has their paths and sizes and the total, the hk
// document and comment get one count line with no file names, and the source
// folder is deleted.
func TestApplyOmitsMediaFromDriveAndRecordsCounts(t *testing.T) {
	e := setup(t)
	dir := mediaJob(t, e.jobs, "wk-media")
	a := mediaArchiver(e, true)
	p := planMedia(t, e, a, "wk-media")
	res, err := a.Apply(context.Background(), p, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if !res.Deleted || res.Files != 5 || res.OmittedMediaFiles != 3 || res.OmittedMediaBytes != 260 {
		t.Fatalf("result = %+v", res)
	}
	for _, name := range []string{"shot-one.png", "clip-two.MP4", "big-clip.mov"} {
		if _, err := os.Stat(filepath.Join(res.Dest, name)); !os.IsNotExist(err) {
			t.Fatalf("omitted %s reached Drive: %v", name, err)
		}
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatalf("source folder remains: %v", err)
	}
	raw, err := os.ReadFile(filepath.Join(res.Dest, "manifest.json"))
	if err != nil {
		t.Fatal(err)
	}
	var m struct {
		Files             []map[string]any `json:"files"`
		TotalBytes        int64            `json:"total_bytes"`
		Oversized         []File           `json:"oversized"`
		OmittedMedia      []map[string]any `json:"omitted_media"`
		OmittedMediaBytes int64            `json:"omitted_media_bytes"`
	}
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatal(err)
	}
	if len(m.Files) != 5 || m.TotalBytes != p.Bytes || p.Bytes == 0 {
		t.Fatalf("files=%d total=%d plan bytes=%d", len(m.Files), m.TotalBytes, p.Bytes)
	}
	if len(m.OmittedMedia) != 3 || m.OmittedMediaBytes != 260 || len(m.Oversized) != 0 {
		t.Fatalf("manifest omitted = %+v bytes=%d oversized=%+v", m.OmittedMedia, m.OmittedMediaBytes, m.Oversized)
	}
	for _, f := range m.OmittedMedia {
		if len(f) != 2 || f["path"] == nil || f["size"] == nil {
			t.Fatalf("omitted entry has more than path and size: %v", f)
		}
	}
	for _, f := range m.Files {
		if strings.Contains(f["path"].(string), "png") || strings.Contains(f["path"].(string), "mov") {
			t.Fatalf("omitted media listed as copied: %v", f)
		}
	}
	doc := e.hk.Documents()["archive/2402/wk-media"].Body
	if !strings.Contains(doc, "\nomitted_media: 3 files 260 bytes\n") {
		t.Fatalf("hk document lacks the count line: %s", doc)
	}
	if strings.Contains(doc, "- shot-one.png") || strings.Contains(doc, "- clip-two.MP4") || strings.Contains(doc, "- big-clip.mov") {
		t.Fatalf("hk document names omitted media: %s", doc)
	}
	note := e.comment(2402)
	if !strings.Contains(note, "omitted_media: 3 files 260 bytes") || strings.Contains(note, "shot-one") || strings.Contains(note, "clip-two") || strings.Contains(note, "big-clip") {
		t.Fatalf("hk comment = %s", note)
	}
	if len(e.uploads()) != 0 {
		t.Fatalf("attachments uploaded: %v", e.uploads())
	}
}

// TestApplyKeepsFolderWhenAnOmittedFileChanged: an omitted file that changes,
// one that is added and one that is removed between plan and delete each keep
// the folder as job-changed.
func TestApplyKeepsFolderWhenAnOmittedFileChanged(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(t *testing.T, dir string)
	}{
		{"changed", func(t *testing.T, dir string) {
			write(t, filepath.Join(dir, "shot-one.png"), strings.Repeat("P", 51))
		}},
		{"added", func(t *testing.T, dir string) {
			write(t, filepath.Join(dir, "extra.gif"), "gif\n")
		}},
		{"removed", func(t *testing.T, dir string) {
			if err := os.Remove(filepath.Join(dir, "shot-one.png")); err != nil {
				t.Fatal(err)
			}
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			e := setup(t)
			dir := mediaJob(t, e.jobs, "wk-media")
			a := mediaArchiver(e, true)
			p := planMedia(t, e, a, "wk-media")
			c.mutate(t, dir)
			_, err := a.Apply(context.Background(), p, time.Now())
			var s *Skip
			if !errors.As(err, &s) || s.Reason != "job-changed" {
				t.Fatalf("apply error = %v, want job-changed", err)
			}
			if _, err := os.Stat(dir); err != nil {
				t.Fatalf("folder deleted after %s media: %v", c.name, err)
			}
		})
	}
}

// TestResumeWithOmittedMediaCases are the three resume rows of the table.
func TestResumeWithOmittedMediaCases(t *testing.T) {
	t.Run("manifest copied the media before the switch", func(t *testing.T) {
		e := setup(t)
		a := mediaArchiver(e, false)
		a.DriveMaxFileBytes = 0 // no cap: the media was copied whole before the switch
		dir := mediaJob(t, e.jobs, "wk-media")
		if _, err := a.Apply(context.Background(), planMedia(t, e, a, "wk-media"), time.Now()); err != nil {
			t.Fatal(err)
		}
		mediaJob(t, e.jobs, "wk-media")
		on := mediaArchiver(e, true)
		on.DriveMaxFileBytes = 0
		p := planMedia(t, e, on, "wk-media")
		if !p.Resume || len(p.OmittedMedia) != 0 || !strings.Contains(strings.Join(p.Move, ","), "shot-one.png") {
			t.Fatalf("plan resume=%v omitted=%s move=%v", p.Resume, omittedNames(p.OmittedMedia), p.Move)
		}
		// The manifest's split wins: a content change to the copied media keeps the folder.
		write(t, filepath.Join(dir, "shot-one.png"), strings.Repeat("Q", 50))
		_, err := on.Apply(context.Background(), p, time.Now())
		var s *Skip
		if !errors.As(err, &s) || s.Reason != "drive-dir-exists" {
			t.Fatalf("changed copied media: apply error = %v", err)
		}
		if _, err := os.Stat(dir); err != nil {
			t.Fatalf("folder deleted: %v", err)
		}
	})
	t.Run("manifest omitted the media and the plan omits it", func(t *testing.T) {
		e := setup(t)
		mediaJob(t, e.jobs, "wk-media")
		first := mediaArchiver(e, true)
		if _, err := first.Apply(context.Background(), planMedia(t, e, first, "wk-media"), time.Now()); err != nil {
			t.Fatal(err)
		}
		dir := mediaJob(t, e.jobs, "wk-media")
		p := planMedia(t, e, mediaArchiver(e, true), "wk-media")
		if !p.Resume || omittedNames(p.OmittedMedia) != "big-clip.mov,clip-two.MP4,shot-one.png" {
			t.Fatalf("plan resume=%v omitted=%s", p.Resume, omittedNames(p.OmittedMedia))
		}
		res, err := mediaArchiver(e, true).Apply(context.Background(), p, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		if !res.Deleted || res.OmittedMediaFiles != 3 || res.OmittedMediaBytes != 260 {
			t.Fatalf("resume result = %+v", res)
		}
		if _, err := os.Stat(dir); !os.IsNotExist(err) {
			t.Fatalf("resume kept the folder: %v", err)
		}
	})
	t.Run("manifest omitted the media and the plan would copy it", func(t *testing.T) {
		for _, c := range []struct {
			name  string
			omit  bool
			extra func(t *testing.T, dir string)
		}{
			{"switch off", false, nil},
			{"KEEP-WHOLE added", true, func(t *testing.T, dir string) { write(t, filepath.Join(dir, "KEEP-WHOLE"), "kept\n") }},
		} {
			t.Run(c.name, func(t *testing.T) {
				e := setup(t)
				mediaJob(t, e.jobs, "wk-media")
				first := mediaArchiver(e, true)
				if _, err := first.Apply(context.Background(), planMedia(t, e, first, "wk-media"), time.Now()); err != nil {
					t.Fatal(err)
				}
				dir := mediaJob(t, e.jobs, "wk-media")
				if c.extra != nil {
					c.extra(t, dir)
				}
				a := mediaArchiver(e, c.omit)
				h := mediaHost
				h.Jobs = e.jobs
				_, err := a.Plan(context.Background(), h, "wk-media")
				var s *Skip
				if !errors.As(err, &s) || s.Reason != "drive-dir-exists" {
					t.Fatalf("plan error = %v, want drive-dir-exists", err)
				}
				if _, err := os.Stat(dir); err != nil {
					t.Fatalf("folder deleted: %v", err)
				}
			})
		}
	})
}
