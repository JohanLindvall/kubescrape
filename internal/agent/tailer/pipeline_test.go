// SPDX-License-Identifier: MIT

package tailer

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JohanLindvall/multiline"
	"github.com/JohanLindvall/multiline/patterns"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"

	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/internal/testrace"
	"github.com/JohanLindvall/kubescrape/internal/testsupport"
	"github.com/JohanLindvall/kubescrape/pkg/logattrs"
)

func TestMultiline(t *testing.T) {
	dir := t.TempDir()
	exp := &fakeExporter{}
	tl := New(Config{
		Dir:              dir,
		PollInterval:     20 * time.Millisecond,
		FlushInterval:    50 * time.Millisecond,
		BatchSize:        1000,
		Multiline:        true,
		MultilineTimeout: 200 * time.Millisecond,
		MetadataWait:     time.Second,
		Metadata:         fakeMeta{},
		Exporter:         exp,
	})
	tl.retryBackoff = 10 * time.Millisecond
	stop := startTailer(t, tl)
	defer stop()

	// The trace joins into one entry.
	writeLog(t, dir,
		"2026-07-05T10:00:00Z stderr F panic: boom",
		"2026-07-05T10:00:00Z stderr F ",
		"2026-07-05T10:00:00Z stderr F goroutine 1 [running]:",
		"2026-07-05T10:00:00Z stderr F main.main()",
		"2026-07-05T10:00:00Z stderr F \t/app/main.go:10 +0x20",
		"2026-07-05T10:00:01Z stdout F normal line",
	)
	testsupport.WaitFor(t, "aggregated records", func() bool { return len(exp.get()) >= 2 })

	var joined, plain bool
	for _, r := range exp.get() {
		if strings.Contains(r, "panic: boom") && strings.Contains(r, "\n") &&
			strings.Contains(r, "main.go:10") {
			joined = true
		}
		if r == "normal line" {
			plain = true
		}
	}
	if !joined || !plain {
		t.Fatalf("joined=%v plain=%v records=%q", joined, plain, exp.get())
	}
}

func TestNonCRILinePassthrough(t *testing.T) {
	dir := t.TempDir()
	exp := &fakeExporter{}
	tl := newTestTailer(dir, "", exp)
	stop := startTailer(t, tl)
	defer stop()

	// A line that is not CRI-formatted is forwarded as it is.
	writeLog(t, dir, "plain text, no CRI prefix")
	testsupport.WaitFor(t, "passthrough record", func() bool { return len(exp.get()) == 1 })
	if exp.get()[0] != "plain text, no CRI prefix" {
		t.Fatalf("records = %v", exp.get())
	}
}

// A run closed by an F line is emitted while that line is fed, with the run's own range
// [runStart, F-line end). A P fragment fed afterwards starts a run that the watermark
// covers.
func TestClosedRunEmissionOffsets(t *testing.T) {
	dir := t.TempDir()
	exp := &fakeExporter{}
	tl := newTestTailer(dir, "", exp)
	f := &file{
		path:        filepath.Join(dir, logName),
		source:      &compiledSource{name: "containers", containerd: true},
		containerID: "0123456789abcdef",
		resolved:    true,
		resource:    pcommon.NewResource(),
	}
	tl.newPipeline(f)
	tl.files[f.path] = f

	l1 := timeNowCRI() + " stdout P hello-"
	l2 := timeNowCRI() + " stdout F world"
	l3 := timeNowCRI() + " stdout P dangling-"
	ctx := context.Background()
	off := int64(0)
	for _, l := range []string{l1, l2, l3} {
		end := off + int64(len(l)) + 1
		tl.feedLine(ctx, f, l, off, end, time.Now())
		off = end
	}
	endF := int64(len(l1) + len(l2) + 2)

	// One entry, bounded by the run's own lines.
	if len(tl.batch) != 1 {
		t.Fatalf("batch entries: %d", len(tl.batch))
	}
	e := tl.batch[0]
	if e.body != "hello-world" {
		t.Fatalf("body %q", e.body)
	}
	if e.start.off != 0 || e.end.off != endF {
		t.Fatalf("entry range [%d,%d), want [0,%d)", e.start.off, e.end.off, endF)
	}
	// The dangling fragment still holds the watermark.
	wm, ok := f.watermark()
	if !ok || wm.off != endF {
		t.Fatalf("watermark = %+v,%v, want off %d,true (fragment lost coverage)", wm, ok, endF)
	}
}

// The multiline matcher gates its start-state regexes on literals derived from the
// patterns. If a pattern change makes them underivable it falls back to full regex
// evaluation: correct, but over the per-line CPU budget.
func TestPrefilterEnabled(t *testing.T) {
	lits := patterns.MustCompile(patterns.All...).StartLiterals()
	if len(lits) == 0 {
		t.Fatal("the compiled matcher has no start literals; the prefilter is disabled and per-line CPU regresses ~12x")
	}
	t.Logf("start literals: %q", lits)
}

// Pause mode loses nothing: the backlog drains as tokens refill.
func TestRateLimitPause(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		exp := &fakeExporter{}
		tl := newTestTailer(dir, "", exp)
		tl.cfg.RateLimit = 40 // lines/s
		tl.cfg.RateBurst = 10
		stop := startTailer(t, tl)
		defer stop()

		start := time.Now()
		rateLines(t, dir, 0, 60)

		time.Sleep(300 * time.Millisecond)
		// The burst of 10, plus at most the 12 tokens that 300ms refills.
		if n := len(exp.get()); n < 10 || n > 22 {
			t.Fatalf("%d records after 300ms, want between 10 and 22", n)
		}

		// Everything arrives, in order.
		testsupport.WaitFor(t, "all 60 records", func() bool { return len(exp.get()) == 60 })
		// 50 lines beyond the burst, at 40 a second.
		if took := time.Since(start); took < 1250*time.Millisecond {
			t.Fatalf("all 60 records took %s, want at least 1.25s", took)
		}
		got := exp.get()
		for i, body := range got {
			if want := fmt.Sprintf("line-%03d", i); body != want {
				t.Fatalf("record %d = %q, want %q (order must be preserved)", i, body, want)
			}
		}
	})
}

// Drop mode: excess lines are discarded, reading never stalls.
func TestRateLimitDrop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		exp := &fakeExporter{}
		tl := newTestTailer(dir, "", exp)
		tl.cfg.RateLimit = 20
		tl.cfg.RateBurst = 10
		tl.cfg.RateDrop = true
		stop := startTailer(t, tl)
		defer stop()

		before := obs.LogRateLimited.WithLabelValues("drop").Value()
		rateLines(t, dir, 0, 200)

		time.Sleep(500 * time.Millisecond)
		// One sweep reads the whole file, so only the burst survives.
		if n := len(exp.get()); n != 10 {
			t.Fatalf("drop mode exported %d records, want the burst of 10", n)
		}
		if n := obs.LogRateLimited.WithLabelValues("drop").Value() - before; n != 190 {
			t.Fatalf("%v lines counted as dropped, want 190: reading must not stall", n)
		}
		// Survivors keep their order.
		got := exp.get()
		last := -1
		for _, body := range got {
			var idx int
			if _, err := fmt.Sscanf(body, "line-%d", &idx); err != nil {
				t.Fatalf("unexpected body %q", body)
			}
			if idx <= last {
				t.Fatalf("out-of-order survivor %q after line-%03d", body, last)
			}
			last = idx
		}
	})
}

// A paused file holds complete lines in pending. A truncation in place must not discard
// them: pause mode promises no loss.
func TestPausePendingSurvivesTruncation(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := driveTailer(dir, exp)
	tl.cfg.RateLimit = 1
	tl.cfg.RateBurst = 1

	tl.scanDir(tl.loadCheckpoints(), true)
	writeLog(t, dir,
		"2026-07-05T10:00:00Z stdout F line-1",
		"2026-07-05T10:00:01Z stdout F line-2",
		"2026-07-05T10:00:02Z stdout F line-3",
	)
	tl.scanDir(nil, false)
	tl.sweep(ctx, true) // the burst covers line-1; the rest pause
	path := filepath.Join(dir, logName)
	f := tl.files[path]
	if f == nil || !f.limited || len(f.pending) == 0 {
		t.Fatalf("precondition: want paused file with pending (limited=%v pending=%d)",
			f != nil && f.limited, len(f.pending))
	}

	// A copytruncate while paused, with shorter content.
	if err := os.WriteFile(path, []byte("2026-07-05T10:00:03Z stdout F fresh\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	driveUntil(t, ctx, tl, func() bool {
		refillTokens(tl)
		got := exp.get()
		return slices.Contains(got, "line-2") && slices.Contains(got, "line-3") && slices.Contains(got, "fresh")
	}, "pause-retained lines survive the truncation")
}

// The rotated-away inode's paused backlog must still drain; the drain bypasses the
// limiter.
func TestRateLimitPauseAcrossRotation(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := driveTailer(dir, exp)
	tl.cfg.RateLimit = 5 // lines/s
	tl.cfg.RateBurst = 2 // two lines pass before the pause

	tl.scanDir(tl.loadCheckpoints(), true)
	var lines []string
	for i := range 20 {
		lines = append(lines, fmt.Sprintf("2026-07-05T10:00:00Z stdout F line-%02d", i))
	}
	writeLog(t, dir, lines...)
	tl.scanDir(nil, false)

	tl.sweep(ctx, true) // uses up the burst, then pauses
	tl.flush(ctx)
	if f := tl.files[filepath.Join(dir, logName)]; !f.limited {
		t.Fatalf("setup: file not paused by the rate limit (tokens=%v)", f.tokens)
	}

	// The backlog is now only in the rotated-away inode.
	rotateAway(t, dir, 1)
	writeLog(t, dir, "2026-07-05T10:00:01Z stdout F after-rotation")

	// The new inode is rate-limited too; the bucket refills at 5/s.
	for i := 0; i < 30 && !slices.Contains(exp.get(), "after-rotation"); i++ {
		tl.sweep(ctx, true)
		tl.flush(ctx)
		time.Sleep(50 * time.Millisecond)
	}

	got := exp.get()
	for i := range 20 {
		want := fmt.Sprintf("line-%02d", i)
		if !slices.Contains(got, want) {
			t.Fatalf("AT-LEAST-ONCE VIOLATED: %q lost — rate-limit pause + rotation; exported = %v", want, got)
		}
	}
	if !slices.Contains(got, "after-rotation") {
		t.Fatalf("post-rotation line missing: %v", got)
	}
}

// Discarding an oversized line must keep lineStart+len(pending) == readPos, or every later
// checkpoint and log.file.position is wrong.
func TestOversizedUnterminatedLineKeepsOffsetsExact(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := driveTailer(dir, exp)
	tl.cfg.MaxEntryBytes = 1024
	tl.cfg.FileAttributes = true

	tl.scanDir(tl.loadCheckpoints(), true)
	// 6000 bytes with no newline exceed MaxEntryBytes+4096.
	path := filepath.Join(dir, logName)
	if err := os.WriteFile(path, []byte(strings.Repeat("y", 6000)), 0o644); err != nil {
		t.Fatal(err)
	}
	tl.scanDir(nil, false)
	tl.sweep(ctx, true) // discarded, with the discard window open
	tl.flush(ctx)
	if got := exp.get(); len(got) != 0 {
		t.Fatalf("discarded blob exported: %v", got)
	}

	// The terminator closes the window without exporting the rest of the line, and the
	// next line's position is its true offset.
	fh, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fh.WriteString("suffix-of-oversized-line\n"); err != nil {
		t.Fatal(err)
	}
	_ = fh.Close()
	writeLog(t, dir, "2026-07-05T10:00:01Z stdout F tail")
	tl.sweep(ctx, true)
	tl.flush(ctx)
	got := exp.get()
	if slices.Contains(got, "suffix-of-oversized-line") {
		t.Fatalf("mid-line suffix of the discarded line exported as a record: %v", got)
	}
	if !slices.Contains(got, "tail") {
		t.Fatalf("tail line missing: %v", got)
	}
	f := tl.files[path]
	st, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if f.frontier() != st.Size() {
		t.Fatalf("committed = %d, want file size %d (offset invariant broken by the discard)", f.frontier(), st.Size())
	}
	idx := slices.Index(got, "tail")
	rec, ok := exp.record(idx)
	if !ok {
		t.Fatal("tail record not found")
	}
	// 6000 bytes, then a 25-byte suffix with its newline.
	if pos, ok := rec.Attributes().Get("log.file.position"); !ok || pos.Int() != 6025 {
		t.Fatalf("log.file.position = %v, want 6025", pos.Int())
	}
}

// consume advances f.pending by re-slicing, which uses up its capacity. Without reusing
// the base array every chunk would allocate 64 KiB or more.
func TestPendingBufferIsReusedAcrossChunks(t *testing.T) {
	if testrace.Enabled {
		t.Skip("-race perturbs allocation counts")
	}
	ctx := context.Background()
	tl, f := benchTailer(t, Config{Multiline: true})
	chunk, lines := benchChunk()

	allocs := testing.AllocsPerRun(20, func() {
		tl.ingestChunk(ctx, f, chunk, false)
		tl.batch = tl.batch[:0]
	})
	if allocs > float64(lines) {
		t.Fatalf("ingestChunk allocated %v times for %d lines: the carry buffer is "+
			"being reallocated per chunk (want <= one string(line) per line)", allocs, lines)
	}
	if cap(f.pendingBase) < len(chunk) {
		t.Fatalf("carry buffer cap = %d, want >= the chunk size %d (it must be REUSED, not regrown)",
			cap(f.pendingBase), len(chunk))
	}
}

// The replay's carry is re-sliced the same way, so it must reuse one array per pass.
func TestSegmentReplayCarryBufferIsReused(t *testing.T) {
	if testrace.Enabled {
		t.Skip("-race perturbs allocation counts")
	}
	ctx := context.Background()
	tl, f := benchTailer(t, Config{Multiline: true, MaxBytesPerSweep: 64 << 20})
	chunk, perChunk := benchChunk()
	const chunks = 16 // 16 reads of the tailer's 64 KiB scratch buffer
	data := bytes.Repeat(chunk, chunks)
	path := filepath.Join(t.TempDir(), "rotated.log")
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
	fh, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = fh.Close() }()

	f.ledger.newIncarnation()
	p := &segment{id: f.tail, to: int64(len(data)), fd: fh, fed: true}
	f.ledger.newIncarnation()
	f.segments = []*segment{p}
	f.feeding = p.id

	allocs := testing.AllocsPerRun(3, func() {
		p.committed, p.fedTo, p.skipTo, p.discarding = 0, 0, 0, false
		if !tl.replaySegment(ctx, f, p) {
			t.Fatal("the replay pass did not finish its owed range")
		}
		tl.batch = tl.batch[:0]
	})
	// One string(line) per line and two more; the slack is well under one per read.
	if lines := perChunk * chunks; allocs > float64(lines+4) {
		t.Fatalf("a replay pass of %d lines in %d reads allocated %v times: the carry buffer is "+
			"being reallocated per read (want about one string(line) per line)", lines, chunks, allocs)
	}
}

// Holds what BenchmarkIngestLine reports. Only the batch slice may allocate, which
// amortizes to well under one per line.
func TestIngestLineAllocationBudget(t *testing.T) {
	if testrace.Enabled {
		t.Skip("-race perturbs allocation counts")
	}
	tl, f := benchTailer(t, Config{Multiline: true})
	lines := benchLines(1024)
	feedAll(tl, f, lines) // grow the batch and warm the caches
	tl.batch = tl.batch[:0]

	i := 0
	allocs := testing.AllocsPerRun(len(lines), func() {
		feedOne(tl, f, lines[i])
		if i++; i == len(lines) {
			i = 0
			tl.batch = tl.batch[:0]
		}
	})
	if allocs > 0.5 {
		t.Fatalf("the per-line path allocates %v times per line, want ~0 "+
			"(BenchmarkIngestLine reports 0 allocs/op and the design depends on it)", allocs)
	}
}

// Holds every shape BenchmarkIngestFlush reports to its ceiling: each record costs a small
// constant, whatever the line holds.
//
// saturated-observed is the enrich shape with the observed set at maxObservedEntries, as
// when a multi-line group stays open across the batch: the cap must add no allocation.
func TestIngestFlushAllocationBudget(t *testing.T) {
	if testrace.Enabled {
		t.Skip("-race perturbs allocation counts")
	}
	measure := func(t *testing.T, tl *Tailer, f *file, lines []string) float64 {
		t.Helper()
		ctx := context.Background()
		i := 0
		return testing.AllocsPerRun(len(lines), func() {
			feedOne(tl, f, lines[i])
			if i++; i == len(lines) {
				i = 0
				tl.flush(ctx)
			}
		})
	}
	warm := func(tl *Tailer, f *file, lines []string) {
		feedAll(tl, f, lines)
		tl.flush(context.Background())
	}

	shapes := flushShapes(t)
	for _, tc := range shapes {
		t.Run(tc.name, func(t *testing.T) {
			tl, f := benchTailer(t, tc.cfg)
			warm(tl, f, tc.lines)
			if allocs := measure(t, tl, f, tc.lines); allocs > tc.ceiling {
				t.Fatalf("the %s flush path allocates %v times per line, want <= %v "+
					"(BenchmarkIngestFlush/%s)", tc.name, allocs, tc.ceiling, tc.name)
			}
		})
	}

	t.Run("saturated-observed", func(t *testing.T) {
		enrich := shapes[slices.IndexFunc(shapes, func(s flushShape) bool { return s.name == "enrich" })]
		tl, f := benchTailer(t, enrich.cfg)
		warm(tl, f, enrich.lines)
		// Identities no real entry can hit and that reReadable keeps, so the set stays at
		// the cap and every lookup is hashed.
		f.observed = make(map[obsKey]struct{}, maxObservedEntries)
		for i := range maxObservedEntries {
			f.observed[obsKey{startSeg: f.tail, endSeg: f.tail, start: 1 << 50, end: 1<<50 + int64(i), body: uint64(i)}] = struct{}{}
		}
		if allocs := measure(t, tl, f, enrich.lines); allocs > enrich.ceiling {
			t.Fatalf("the flush path allocates %v times per line with the observed set at its cap, want <= %v "+
				"(alreadyObserved documents the count as unchanged)", allocs, enrich.ceiling)
		}
		if len(f.observed) != maxObservedEntries {
			t.Fatalf("observed set holds %d identities after the run, want %d: the subcase did not measure a saturated set",
				len(f.observed), maxObservedEntries)
		}
	})
}

// liftLines each lift a resource and a scope attribute, over a few distinct values so the
// grouper's maps stay warm.
func liftLines(n int) []string {
	base := time.Date(2026, 7, 11, 10, 0, 0, 0, time.UTC)
	out := make([]string, n)
	for i := range out {
		ts := base.Add(time.Duration(i) * time.Millisecond).Format(time.RFC3339Nano)
		out[i] = fmt.Sprintf(`%s stdout F {"level":"info","tenant":"t%d","component":"c%d","msg":"handled request"}`,
			ts, i%4, i%2)
	}
	return out
}

func liftExtractor(tb testing.TB) *logattrs.Extractor {
	tb.Helper()
	ex, err := logattrs.New(&logattrs.Config{Rules: []logattrs.Rule{
		{Key: "tenant", Attribute: "tenant.id", Target: logattrs.TargetResource},
		{Key: "component", Target: logattrs.TargetScope},
	}})
	if err != nil {
		tb.Fatal(err)
	}
	return ex
}

// A node tracks thousands of files, so one long line's buffer must be released once the
// file drains.
func TestOversizedPendingBufferIsReleasedWhenIdle(t *testing.T) {
	ctx := context.Background()
	tl, f := benchTailer(t, Config{MaxEntryBytes: 1 << 20})

	// Just under the discard bound, so the buffer grows past maxIdlePendingBytes.
	big := make([]byte, tl.cfg.MaxEntryBytes)
	for i := range big {
		big[i] = 'y'
	}
	tl.ingestChunk(ctx, f, append(big, '\n'), false)
	if cap(f.pendingBase) != 0 {
		t.Fatalf("carry buffer of %d bytes kept after the oversized line drained", cap(f.pendingBase))
	}

	// Still usable, and a steady-state buffer is kept.
	chunk, _ := benchChunk()
	tl.ingestChunk(ctx, f, chunk, false)
	if cap(f.pendingBase) == 0 || cap(f.pendingBase) > maxIdlePendingBytes {
		t.Fatalf("carry buffer cap = %d after a normal chunk, want (0, %d]",
			cap(f.pendingBase), maxIdlePendingBytes)
	}
	if !emitted(tl, "handled request") && len(bodies(tl)) == 0 {
		t.Fatal("no records produced after the buffer was released")
	}
}

// Drops count per line, so the counter is resolved once, not through the vec per line.
// Binding publishes the series, so it is bound only for a configured rate limit and its
// action.
func TestRateLimitCounterIsBoundForTheConfiguredActionOnly(t *testing.T) {
	base := Config{Metadata: fakeMeta{}, Exporter: nullExporter{}}
	if New(base).rateLimited != nil {
		t.Fatal("a tailer without rate limiting bound a rate-limit series")
	}
	for drop, action := range map[bool]string{true: "drop", false: "pause"} {
		cfg := base
		cfg.RateLimit, cfg.RateDrop = 1, drop
		if got := New(cfg).rateLimited; got != obs.LogRateLimited.WithLabelValues(action) {
			t.Errorf("RateDrop=%v: bound %p, want the %q series", drop, got, action)
		}
	}
}

// The newline ending an oversized discarded line is not a line. If the limiter consumed
// it, the discard window would stay open and swallow the next good line.
func TestOversizedLineTailNotSwallowedInRateDropMode(t *testing.T) {
	ctx := context.Background()
	tl, f := benchTailer(t, Config{
		MaxEntryBytes: 1024,
		RateLimit:     1, // no refill within the test
		RateBurst:     1,
		RateDrop:      true,
	})

	// The discarded prefix opens the window.
	tl.ingestChunk(ctx, f, []byte(strings.Repeat("y", tl.cfg.MaxEntryBytes+4097)), false)
	if !f.discarding {
		t.Fatal("precondition: oversized prefix was not discarded")
	}

	// With the bucket empty, the terminating fragment must close the window without
	// consulting the limiter.
	f.tokens, f.lastRefill = 0, time.Now()
	tl.ingestChunk(ctx, f, []byte("suffix-of-oversized-line\n"), false)
	if f.discarding {
		t.Fatal("the oversized line's terminator did not close the discard window")
	}

	// The next good line must be exported.
	f.tokens, f.lastRefill = 1, time.Now()
	tl.ingestChunk(ctx, f, []byte(timeNowCRI()+" stdout F survivor\n"), false)

	if emitted(tl, "suffix-of-oversized-line") {
		t.Fatalf("mid-line suffix exported as a record: %v", bodies(tl))
	}
	if !emitted(tl, "survivor") {
		t.Fatalf("the line after the oversized one was swallowed: %v", bodies(tl))
	}
}

func TestTruncatedEntryCarriesAttribute(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		ctx := context.Background()
		exp := &fakeExporter{}
		tl := driveMultilineTailer(dir, exp)

		tl.scanDir(tl.loadCheckpoints(), true)
		// The joined panic exceeds the 64-byte cap, so the group is truncated and flagged.
		start, rest := panicLines()
		writeLog(t, dir, append(start, rest...)...)
		tl.scanDir(nil, false)
		tl.sweep(ctx, true)
		time.Sleep(80 * time.Millisecond) // age the buffered group out
		tl.sweep(ctx, true)               // FlushBefore emits it, truncated
		tl.flush(ctx)

		got := exp.get()
		if len(got) == 0 {
			t.Fatal("nothing exported")
		}
		found := false
		for i := range got {
			rec, ok := exp.record(i)
			if !ok {
				break
			}
			if v, ok := rec.Attributes().Get("log.truncated"); ok && v.Bool() {
				found = true
				if len(rec.Body().Str()) > 64 {
					t.Fatalf("truncated record body is %d bytes, cap 64", len(rec.Body().Str()))
				}
			}
		}
		if !found {
			t.Fatalf("no record carries log.truncated (exports: %d records, first %q)", len(got), got[0])
		}
	})
}

// An unclosed run is flushed line by line, and each line's start is the position captured
// when it was fed. Taken from the tail id at flush time, fragments carried across a
// rotation would move to the new segment and the old one would retire with its lines still
// buffered.
func TestFlushedPRunKeepsFeedTimeSegment(t *testing.T) {
	dir := t.TempDir()
	exp := &fakeExporter{}
	tl := newTestTailer(dir, "", exp)
	f := &file{
		path:        filepath.Join(dir, logName),
		source:      &compiledSource{name: "containers", containerd: true, multiline: true},
		containerID: "0123456789abcdef",
		resolved:    true,
		resource:    pcommon.NewResource(),
	}
	tl.newPipeline(f)
	tl.files[f.path] = f

	ctx := context.Background()
	off := int64(0)
	for _, l := range []string{
		timeNowCRI() + " stdout P frag-a",
		timeNowCRI() + " stdout P frag-b",
	} {
		end := off + int64(len(l)) + 1
		tl.feedLine(ctx, f, l, off, end, time.Now())
		off = end
	}
	oldSeg := f.curSeg()

	// A rename rotation with the run buffered carries the pipeline, records the old tail
	// as a segment and issues a fresh tail id.
	tl.reopen(ctx, f, true, true)
	if len(f.segments) != 1 || f.segments[0].id != oldSeg {
		t.Fatalf("segments = %+v, want the old tail recorded as %d", f.segments, oldSeg)
	}

	// The fragments' positions must stay in the old segment.
	if err := f.criStage.FlushBefore(ctx, time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	if len(tl.batch) == 0 {
		t.Fatal("the flushed run emitted nothing")
	}
	for _, e := range tl.batch {
		if e.start.seg != oldSeg || e.end.seg != oldSeg {
			t.Fatalf("entry %q spans segments [%d,%d], want [%d,%d]: a flush-time tail id leaked into a carried fragment",
				e.body, e.start.seg, e.end.seg, oldSeg, oldSeg)
		}
	}
}

// The CRI stage buffers runs even with multiline off, so its age-out clocks must be
// stamped too. On the wall clock, a run split across sweeps during a backlog would be torn
// into fragments.
func TestBackloggedPRunSurvivesSweepBoundaryWithMultilineOff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		ctx := context.Background()
		exp := &fakeExporter{}
		tl := New(Config{
			Dir:              dir,
			PollInterval:     20 * time.Millisecond,
			FlushInterval:    time.Millisecond,
			BatchSize:        1 << 20,
			MultilineTimeout: 300 * time.Millisecond,
			MetadataWait:     time.Second,
			Metadata:         fakeMeta{},
			Exporter:         exp,
		})
		tl.retryBackoff = time.Millisecond
		tl.scanDir(tl.loadCheckpoints(), true)

		// The lines' own timestamps are far behind the wall clock.
		old := time.Now().Add(-time.Hour).UTC()
		l1 := old.Format(time.RFC3339) + " stdout P frag-a"
		l2 := old.Add(time.Second).Format(time.RFC3339) + " stdout F frag-b"
		writeLog(t, dir, l1, l2)
		tl.scanDir(nil, false)

		tl.cfg.MaxBytesPerSweep = len(l1) + 1
		tl.sweep(ctx, true) // reads only the P fragment; the age-out must not tear its run
		tl.cfg.MaxBytesPerSweep = 1 << 20
		tl.sweep(ctx, true) // the F line closes the run

		// Past the timeout the wall-clock fallback flushes it.
		time.Sleep(350 * time.Millisecond)
		tl.sweep(ctx, true)
		tl.flush(ctx)

		got := exp.get()
		if slices.Contains(got, "frag-a") {
			t.Fatalf("backlogged P-run torn at the sweep boundary: %q", got)
		}
		if !slices.Contains(got, "frag-afrag-b") {
			t.Fatalf("joined record missing: %q", got)
		}
	})
}

// The multiline library charges lines dropped by its caps to the last emitted entry's
// Lines, so every FIFO item is popped. Otherwise the watermark would report the file
// buffered forever and a gone file would never settle.
func TestGoneFileSettlesDespiteCapDroppedTrailingLines(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := driveMultilineTailer(dir, exp) // MaxEntryBytes: 64
	tl.scanDir(tl.loadCheckpoints(), true)
	path := filepath.Join(dir, logName)

	// Over the 64-byte cap, and the last line lands in a non-accepting state: it is
	// consumed and dropped but still charged to the group's entry.
	ts := timeNowCRI()
	writeLog(t, dir,
		ts+" stderr F thread 'main' panicked at src/main.rs:5:5:",
		ts+" stderr F index out of bounds: the len is 1 but the index is 99",
		ts+" stderr F stack backtrace:",
	)
	tl.scanDir(nil, false)
	tl.sweep(ctx, true)

	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	tl.scanDir(nil, false) // the listing proves the file gone
	driveUntil(t, ctx, tl, func() bool {
		_, tracked := tl.files[path]
		return !tracked
	}, "gone file settled and released")
}

// A header followed by endless continuation lines must not grow the offset FIFO without
// bound or pin `committed`: past maxGroupBuffered lines boundGroup flushes the group.
func TestNeverCompletingGroupIsBounded(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := driveMultilineTailer(dir, exp) // MaxEntryBytes: 64
	tl.scanDir(tl.loadCheckpoints(), true)

	ts := timeNowCRI()
	lines := make([]string, 0, maxGroupBuffered+6)
	lines = append(lines, ts+` stdout F Exception in thread "main" java.lang.RuntimeException: boom`)
	for range maxGroupBuffered + 5 {
		lines = append(lines, ts+" stdout F \tat com.example.Main.main(Main.java:1)")
	}
	writeLog(t, dir, lines...)
	tl.scanDir(nil, false)
	tl.sweep(ctx, true)
	tl.flush(ctx)

	f := tl.files[filepath.Join(dir, logName)]
	if n := len(f.stStdout.live()); n >= maxGroupBuffered {
		t.Fatalf("offset FIFO unbounded under a never-completing group: %d live items", n)
	}
	if len(exp.get()) == 0 {
		t.Fatal("no truncated entry emitted for the bounded group")
	}
	if f.frontier() == 0 {
		t.Fatal("committed still pinned at the group start after the bound flush")
	}
}

// The stage-1 counterpart: P fragments whose F never arrives. boundGroup does not see
// them, and each one refreshes the age-out, so the watermark would stay at runStart. Past
// double MaxEntryBytes the crossing fragment is rewritten as the F line that closes the
// run.
func TestEndlessFragmentRunDoesNotWedgeTheCheckpoint(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	tl := newTestTailer(dir, "", exp)
	tl.cfg.MaxEntryBytes = 256 // closes a run past 512 consumed bytes

	tl.scanDir(tl.loadCheckpoints(), true)
	ts := timeNowCRI()
	frag := strings.Repeat("x", 40)
	lines := make([]string, 0, 64)
	for range 64 { // about 5 KiB of fragments
		lines = append(lines, ts+" stdout P "+frag)
	}
	writeLog(t, dir, lines...)
	tl.scanDir(nil, false)
	tl.sweep(ctx, true)
	tl.flush(ctx)

	f := tl.files[filepath.Join(dir, logName)]
	if f == nil {
		t.Fatal("file not tracked")
	}
	if f.frontier() == 0 {
		t.Fatal("committed still pinned at the run start: the endless P-run wedged the checkpoint")
	}
	if len(exp.get()) == 0 {
		t.Fatal("no entry emitted from the force-closed run")
	}
}

// The library's contract says Lines never exceeds the FIFO, so the clamp is exercised
// directly: without it the panic would end log collection for the whole node.
func TestTraceEmitSurvivesAnEntryClaimingMoreLinesThanTheFifoHolds(t *testing.T) {
	dir := t.TempDir()
	exp := &fakeExporter{}
	tl := newTestTailer(dir, "", exp)
	f := &file{
		path:        filepath.Join(dir, logName),
		source:      &compiledSource{name: "containers", containerd: true},
		containerID: "0123456789abcdef",
		resolved:    true,
		resource:    pcommon.NewResource(),
	}
	tl.newPipeline(f)
	tl.files[f.path] = f

	st := f.stStdout
	st.push(logItem{start: pos{seg: f.tail, off: 0}, end: pos{seg: f.tail, off: 10}})

	err := tl.traceEmitFunc(f)(context.Background(), multiline.Entry[time.Time]{
		Key: f.keyStdout, Text: "joined", Data: time.Now(), Lines: 5,
	})
	if err != nil {
		t.Fatalf("emit: %v", err)
	}
	if len(tl.batch) != 1 {
		t.Fatalf("batch = %v, want the one entry the FIFO could account for", bodies(tl))
	}
	if got := tl.batch[0].end; got != (pos{seg: f.tail, off: 10}) {
		t.Fatalf("entry end = %+v, want the last item the FIFO actually held", got)
	}
	if n := len(st.live()); n != 0 {
		t.Fatalf("%d items left in the FIFO: the over-count must consume what is there, no more", n)
	}
}

// slowExporter delays each export and records when the first one returned.
type slowExporter struct {
	delay     time.Duration
	firstDone time.Time
	exports   int
}

func (s *slowExporter) ExportLogs(context.Context, plog.Logs) error {
	time.Sleep(s.delay)
	s.exports++
	if s.firstDone.IsZero() {
		s.firstDone = time.Now()
	}
	return nil
}

// consume reads the clock once per chunk, so a flush inside the loop must stamp it again.
// A reading from before a slow export makes the file look idle, and the sweep would age
// its groups out on the wall clock, tearing runs during a catch-up.
//
// The order of two instants is asserted, not a duration, so a loaded machine cannot make
// this flaky.
func TestLastFedIsRestampedAfterAMidChunkFlush(t *testing.T) {
	ctx := context.Background()
	tl, f := benchTailer(t, Config{Multiline: true, BatchSize: 4})
	exp := &slowExporter{delay: 10 * time.Millisecond}
	tl.cfg.Exporter = exp

	// BatchSize 4 flushes repeatedly within the chunk, so most lines are fed after an
	// export has blocked.
	lines := benchLines(64)
	var chunk []byte
	for _, l := range lines {
		chunk = append(chunk, l...)
		chunk = append(chunk, '\n')
	}

	tl.ingestChunk(ctx, f, chunk, false)

	if exp.exports < 2 {
		t.Fatalf("the chunk produced %d exports; the test needs a flush with lines still to feed", exp.exports)
	}
	if f.lastFed.Before(exp.firstDone) {
		t.Fatalf("lastFed (%v) predates the first export's return (%v): the flush inside "+
			"consume did not re-stamp the chunk clock, so every line after a slow export "+
			"carries a reading from before it and sweep reads a busy file as idle",
			f.lastFed, exp.firstDone)
	}
}

// A blank line produces no record, so it must not spend a token, pause the file or count
// as a discarded line.
func TestABlankLineSpendsNoRateLimitToken(t *testing.T) {
	ctx := context.Background()
	for _, drop := range []bool{false, true} {
		mode := "pause"
		if drop {
			mode = "drop"
		}
		t.Run(mode, func(t *testing.T) {
			tl, f := benchTailer(t, Config{
				MaxEntryBytes: 1024,
				RateLimit:     1, // no refill within the test
				RateBurst:     1,
				RateDrop:      drop,
			})
			dropped := obs.LogRateLimited.WithLabelValues("drop").Value()
			paused := obs.LogRateLimited.WithLabelValues("pause").Value()

			// One token, and a blank line ahead of a real one.
			f.tokens, f.lastRefill = 1, time.Now()
			tl.ingestChunk(ctx, f, []byte("\n"+timeNowCRI()+" stdout F survivor\n"), false)

			if f.limited {
				t.Fatal("a blank line paused the file: read.go stops reading it entirely, so every real line " +
					"queued behind waits burst/rate seconds for a byte that can never become a record")
			}
			if !emitted(tl, "survivor") {
				t.Fatalf("the blank line spent the only token and the real line behind it was refused: %v", bodies(tl))
			}
			if got := obs.LogRateLimited.WithLabelValues("drop").Value() - dropped; got != 0 {
				t.Fatalf("kubescrape_log_rate_limited_total{action=\"drop\"} moved by %v for a blank line: "+
					"the counter means lines DISCARDED, and a fleet padding its output with blank lines then "+
					"reads as dropping far more log lines than it does", got)
			}
			if got := obs.LogRateLimited.WithLabelValues("pause").Value() - paused; got != 0 {
				t.Fatalf("kubescrape_log_rate_limited_total{action=\"pause\"} moved by %v for a blank line", got)
			}
		})
	}
}

// allowLine refills from the caller's per-chunk clock reading: reading the clock per line
// is a measurable cost on this path.
func TestTheRateBucketIsMeteredByTheCallersChunkClock(t *testing.T) {
	tl, f := benchTailer(t, Config{MaxEntryBytes: 1024, RateLimit: 1e6, RateBurst: 2})

	// Not time.Now(), so only the caller's reading can end up in f.lastRefill.
	now := time.Now().Add(-time.Hour)
	f.tokens, f.lastRefill = 0, now.Add(-time.Second)

	if !tl.allowLine(f, now) {
		t.Fatal("the first line was refused although a full second of refill was owed")
	}
	if !f.lastRefill.Equal(now) {
		t.Fatalf("lastRefill = %v, want the caller's chunk clock %v: allowLine is reading time.Now() per "+
			"physical line again", f.lastRefill, now)
	}
	// At the same reading, the second call spends the last token and the third is refused.
	if !tl.allowLine(f, now) {
		t.Fatal("the second line was refused although the burst held two tokens")
	}
	if tl.allowLine(f, now) {
		t.Fatalf("a third line was granted at an unchanged clock with RateLimit=%v: the bucket refilled "+
			"per line, i.e. from a clock allowLine read itself", tl.cfg.RateLimit)
	}
}

// An entry that maps to no fed line is discarded. The multiline library's contract makes
// that unreachable, so it is driven directly: if it ever happens it must be counted.
func TestAnUnmappableEntryIsCountedRatherThanSilentlyDropped(t *testing.T) {
	ctx := context.Background()
	tl, f := benchTailer(t, Config{MaxEntryBytes: 1024, Multiline: true})

	before := obs.LogEntriesUnmapped.Value()
	batched := len(tl.batch)
	if err := tl.traceEmitFunc(f)(ctx, multiline.Entry[time.Time]{
		Key: f.keyStdout, Text: "assembled body nothing owes bytes for", Lines: 0,
	}); err != nil {
		t.Fatal(err)
	}

	if got := obs.LogEntriesUnmapped.Value() - before; got != 1 {
		t.Fatalf("kubescrape_log_entries_unmapped_total moved by %v, want 1: an assembled entry was dropped "+
			"with no counter, no log line and no record", got)
	}
	if len(tl.batch) != batched {
		t.Fatalf("the unmappable entry was batched anyway: %v", bodies(tl))
	}
}
