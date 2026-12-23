// SPDX-License-Identifier: MIT

package tailer

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/agent/logchain"
)

const (
	cutTestCap     = 1024
	cutTestTimeout = 50 * time.Millisecond
)

// newCutTailer is a synchronously driven tailer that has done its initial
// scan, so a log written afterwards is read from its beginning.
func newCutTailer(dir string, exp *fakeExporter, multiline bool) *Tailer {
	tl := driveTailer(dir, exp)
	if multiline {
		tl = driveMultilineTailer(dir, exp)
	}
	tl.cfg.MaxEntryBytes = cutTestCap
	tl.cfg.MultilineTimeout = cutTestTimeout
	tl.scanDir(tl.loadCheckpoints(), true)
	return tl
}

// criRun is one application line of stdout split into fragments; the last one
// closes the run.
func criRun(fragments ...string) []string {
	lines := openCRIRun(fragments...)
	last := len(lines) - 1
	lines[last] = strings.Replace(lines[last], " stdout P ", " stdout F ", 1)
	return lines
}

// openCRIRun is criRun without the closing fragment.
func openCRIRun(fragments ...string) []string {
	ts := timeNowCRI()
	lines := make([]string, 0, len(fragments))
	for _, fragment := range fragments {
		lines = append(lines, ts+" stdout P "+fragment)
	}
	return lines
}

type cutRecord struct {
	body string
	cut  bool
}

func exportedCutRecords(exp *fakeExporter) []cutRecord {
	var out []cutRecord
	for i := range exp.get() {
		lr, _ := exp.record(i)
		v, ok := lr.Attributes().Get(logchain.AttrTruncated)
		out = append(out, cutRecord{body: lr.Body().Str(), cut: ok && v.Bool()})
	}
	return out
}

func forBothMultilineModes(t *testing.T, test func(t *testing.T, multiline bool)) {
	for name, multiline := range map[string]bool{"multiline off": false, "multiline on": true} {
		t.Run(name, func(t *testing.T) { test(t, multiline) })
	}
}

// driveCutRecords sweeps and flushes until want records have been exported.
func driveCutRecords(t *testing.T, tl *Tailer, exp *fakeExporter, want int) []cutRecord {
	t.Helper()
	driveUntil(t, context.Background(), tl, func() bool { return len(exp.get()) >= want }, "the records are exported")
	got := exportedCutRecords(exp)
	if len(got) != want {
		t.Fatalf("exported %d records, want %d: %q", len(got), want, exp.get())
	}
	return got
}

// wantCutLine checks a record holding a marked, proper prefix of full.
func wantCutLine(t *testing.T, got cutRecord, full string) {
	t.Helper()
	if got.body == "" || len(got.body) >= len(full) || !strings.HasPrefix(full, got.body) {
		t.Fatalf("body of %d bytes is not a cut of the %d-byte line", len(got.body), len(full))
	}
	if !got.cut {
		t.Error("the cut record carries no log.truncated")
	}
}

func TestAFragmentedLineOverTheEntryLimitIsMarkedCut(t *testing.T) {
	forBothMultilineModes(t, func(t *testing.T, multiline bool) {
		dir, exp := t.TempDir(), &fakeExporter{}
		tl := newCutTailer(dir, exp, multiline)

		fragment := strings.Repeat("x", 400)
		writeLog(t, dir, criRun(fragment, fragment, fragment, fragment)...)
		writeLog(t, dir, criRun("whole ", "fragmented line")...)
		writeLog(t, dir, criRun("plain full line")...)
		tl.scanDir(nil, false)

		got := driveCutRecords(t, tl, exp, 3)
		wantCutLine(t, got[0], strings.Repeat(fragment, 4))
		for i, want := range []string{"whole fragmented line", "plain full line"} {
			if got[i+1] != (cutRecord{body: want}) {
				t.Errorf("record %d = %+v, want %q unmarked", i+1, got[i+1], want)
			}
		}
	})
}

func TestAnEntryJoinedFromACutLineIsMarkedCut(t *testing.T) {
	dir, exp := t.TempDir(), &fakeExporter{}
	tl := newCutTailer(dir, exp, true)

	// Short fragments spend enough of the limit on their CRI prefixes that the
	// cut line still fits a joined entry of the same limit.
	fragments := slices.Repeat([]string{strings.Repeat("x", 100)}, 12)
	writeLog(t, dir, criRun(`Exception in thread "main" java.lang.RuntimeException: first`)...)
	writeLog(t, dir, criRun("\tat com.example.Main.main(Main.java:1)")...)
	writeLog(t, dir, criRun(append([]string{"Caused by: java.lang.IllegalStateException: "}, fragments...)...)...)
	writeLog(t, dir, criRun("\tat com.example.Main.main(Main.java:2)")...)
	writeLog(t, dir, criRun(`Exception in thread "main" java.lang.RuntimeException: second`)...)
	writeLog(t, dir, criRun("\tat com.example.Main.main(Main.java:3)")...)
	writeLog(t, dir, criRun("plain full line")...)
	tl.scanDir(nil, false)

	got := driveCutRecords(t, tl, exp, 3)
	// The last frame is present, so the joined entry itself fitted the limit:
	// only its fragmented line was cut.
	if !strings.HasSuffix(got[0].body, "Main.java:2)") || strings.Contains(got[0].body, strings.Join(fragments, "")) {
		t.Fatalf("setup: want one joined entry holding a cut line, got %q", got[0].body)
	}
	if !got[0].cut {
		t.Error("the entry holding a cut line carries no log.truncated")
	}
	if !strings.HasSuffix(got[1].body, "Main.java:3)") || got[1].cut {
		t.Errorf("the next joined entry = %+v, want it whole and unmarked", got[1])
	}
	if got[2] != (cutRecord{body: "plain full line"}) {
		t.Errorf("the last record = %+v, want it unmarked", got[2])
	}
}

func TestARunClosedByTheTailerIsMarkedCut(t *testing.T) {
	forBothMultilineModes(t, func(t *testing.T, multiline bool) {
		ctx := context.Background()
		dir, exp := t.TempDir(), &fakeExporter{}
		tl := newCutTailer(dir, exp, multiline)
		tl.cfg.MultilineTimeout = time.Hour // only the forced close may end a run

		// 40 fragments of about 140 raw bytes cross double the limit twice.
		fragments := slices.Repeat([]string{strings.Repeat("x", 100)}, 40)
		writeLog(t, dir, openCRIRun(fragments...)...)
		tl.scanDir(nil, false)
		tl.sweep(ctx, true)
		tl.flush(ctx)

		got := exportedCutRecords(exp)
		if len(got) != 2 {
			t.Fatalf("exported %d records, want the 2 forcibly closed runs", len(got))
		}
		for _, record := range got {
			wantCutLine(t, record, strings.Join(fragments, ""))
		}
	})
}

func TestACutRunFlushedWithoutItsClosingFragmentIsMarkedCut(t *testing.T) {
	forBothMultilineModes(t, func(t *testing.T, multiline bool) {
		dir, exp := t.TempDir(), &fakeExporter{}
		tl := newCutTailer(dir, exp, multiline)

		fragment := strings.Repeat("x", 600)
		writeLog(t, dir, openCRIRun(fragment, fragment, fragment)...)
		tl.scanDir(nil, false)

		// An unclosed run is exported fragment by fragment, and the text was
		// lost after the last one kept.
		got := driveCutRecords(t, tl, exp, 2)
		if got[0] != (cutRecord{body: fragment}) {
			t.Errorf("the whole first fragment: %d bytes, marked %v; want %d bytes unmarked",
				len(got[0].body), got[0].cut, len(fragment))
		}
		wantCutLine(t, got[1], fragment)
	})
}

func TestAnUncutRunFlushedWithoutItsClosingFragmentIsNotMarked(t *testing.T) {
	forBothMultilineModes(t, func(t *testing.T, multiline bool) {
		dir, exp := t.TempDir(), &fakeExporter{}
		tl := newCutTailer(dir, exp, multiline)

		writeLog(t, dir, openCRIRun("first", "second")...)
		tl.scanDir(nil, false)

		got := driveCutRecords(t, tl, exp, 2)
		if got[0] != (cutRecord{body: "first"}) || got[1] != (cutRecord{body: "second"}) {
			t.Errorf("records = %+v, want both fragments unmarked", got)
		}
	})
}

func TestTheCutMarkerSurvivesAFailedExport(t *testing.T) {
	forBothMultilineModes(t, func(t *testing.T, multiline bool) {
		ctx := context.Background()
		dir, exp := t.TempDir(), &fakeExporter{}
		tl := newCutTailer(dir, exp, multiline)

		fragment := strings.Repeat("x", 400)
		writeLog(t, dir, criRun("before")...)
		writeLog(t, dir, criRun(fragment, fragment, fragment, fragment)...)
		writeLog(t, dir, criRun("after")...)
		tl.scanDir(nil, false)

		exp.fail = 3 // one flush's whole retry budget, so the file is rewound
		tl.sweep(ctx, true)
		tl.flush(ctx)
		if exp.fail != 0 || len(exp.get()) != 0 {
			t.Fatalf("setup: %d failures left, %d records exported; want the first flush to fail", exp.fail, len(exp.get()))
		}

		got := driveCutRecords(t, tl, exp, 3)
		if got[0] != (cutRecord{body: "before"}) || got[2] != (cutRecord{body: "after"}) {
			t.Errorf("neighbours = %+v and %+v, want them unmarked", got[0], got[2])
		}
		wantCutLine(t, got[1], strings.Repeat(fragment, 4))
	})
}
