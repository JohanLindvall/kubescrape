// SPDX-License-Identifier: MIT

package tailer

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"
)

// FuzzFeedLine pushes arbitrary lines through feedLine, with trace joining on and off and
// varying entry limits. The watermark stays within the bytes fed, every entry's [start,
// offset) is in bounds, offsets do not decrease per stream, and stopPipeline drains
// without panicking.
func FuzzFeedLine(f *testing.F) {
	ts := timeNowCRI()
	seeds := []string{
		ts + " stdout F hello\n" + ts + " stderr F world\n",
		// Fragment runs, one left open.
		ts + " stdout P frag1\n" + ts + " stdout P frag2\n" + ts + " stdout F end\n" + ts + " stdout P dangling\n",
		// Stack-trace continuation lines.
		ts + " stderr F panic: boom\n" + ts + " stderr F \tat main.go:1\n" + ts + " stderr F \tat main.go:2\n",
		// Non-CRI passthrough, NULs, invalid UTF-8, CRI lookalikes.
		"not a cri line\n\x00\x01\x02\n\xff\xfe bad utf8\n" +
			"2026-13-45T99:99:99Z stdout F corrupt timestamp\n" +
			ts + " stdin F unknown stream\n" +
			ts + " stdoutF missing space\n" +
			ts + " stdout X bad tag\n" +
			ts + " stdout P\n" + ts + " stdout F\n",
		// Timestamps going backwards mid-run.
		"2026-07-05T10:00:01Z stdout P new\n2020-01-01T00:00:00Z stdout F old\n",
		"\n\n   \n\t\n",
		// Interleaved streams splitting fragment runs.
		ts + " stdout P a\n" + ts + " stderr P b\n" + ts + " stdout F c\n" + ts + " stderr F d\n",
	}
	for _, s := range seeds {
		f.Add([]byte(s), true, byte(0))
		f.Add([]byte(s), false, byte(0))
		f.Add([]byte(s), true, byte(1)) // tiny entry cap, to reach truncation and drops
	}
	f.Fuzz(func(t *testing.T, data []byte, multiline bool, sizeClass byte) {
		maxEntry := 1 << 20
		if sizeClass%2 == 1 {
			maxEntry = 96 // small cap, to reach truncation and drops
		}
		tl, file := benchTailer(t, Config{Multiline: multiline, MaxEntryBytes: maxEntry})
		ctx := context.Background()

		var total int64
		checkWatermark := func(when string) {
			if wm, ok := file.watermark(); ok && (wm.off < 0 || wm.off > total || wm.seg != file.tail) {
				t.Fatalf("%s: watermark %+v out of range [0, %d] (tail seg %d)", when, wm, total, file.tail)
			}
		}

		for line := range bytes.SplitSeq(data, []byte{'\n'}) {
			start := total
			total += int64(len(line)) + 1
			if len(line) == 0 {
				continue // consume drops empty lines but advances the offset
			}
			tl.feedLine(ctx, file, string(line), start, total, time.Now())
			checkWatermark("after feed")
		}
		file.lineStart, file.readPos = total, total

		tl.stopPipeline(ctx, file)
		checkWatermark("after stop")

		lastOffset := map[string]int64{}
		for i, e := range tl.batch {
			if e.file != file {
				t.Fatalf("entry %d: unexpected file", i)
			}
			if e.start.off < 0 || e.end.off > total || e.start.off > e.end.off {
				t.Fatalf("entry %d (stream %q body %q): range [%d, %d) outside fed bytes [0, %d]",
					i, e.stream, clip(e.body), e.start.off, e.end.off, total)
			}
			if e.start.seg != file.tail || e.end.seg != file.tail {
				t.Fatalf("entry %d: segment ids %d/%d, want tail %d", i, e.start.seg, e.end.seg, file.tail)
			}
			if prev, ok := lastOffset[e.stream]; ok && e.end.off < prev {
				t.Fatalf("entry %d (stream %q body %q): offset %d went backwards (prev %d)",
					i, e.stream, clip(e.body), e.end.off, prev)
			}
			lastOffset[e.stream] = e.end.off
		}
	})
}

// FuzzIngestChunk drives consume, the line splitter that produces checkpoint offsets, at
// arbitrary chunk boundaries. Rate limiting is off, in drop mode or in pause mode, with an
// entry cap small enough to reach the oversized-line discard. After every chunk and pause
// retry:
//
//   - lineStart + len(pending) == readPos;
//   - skipEnd <= lineStart, and skipEnd is 0 or follows a '\n';
//   - committed <= lineStart, on a line boundary;
//   - the watermark is at or below lineStart;
//   - limited implies pending begins with a whole, non-blank line: blank lines and
//     discarded tails are handled before the limiter, so they cannot pause the file.
//
// After stopPipeline every entry's range lies on line boundaries within [0, lineStart].
// With rate limiting off the entries do not depend on the chunking, except for an
// oversized line: it is discarded when it arrives in pieces but fed, truncated, when one
// read holds it whole.
func FuzzIngestChunk(f *testing.F) {
	ts := timeNowCRI()
	long := strings.Repeat("x", 4096+200) // past a 96-byte cap's MaxEntryBytes+oversizeSlack
	seeds := []string{
		ts + " stdout F hello\n" + ts + " stderr F world\n",
		ts + " stdout P frag1\n" + ts + " stdout P frag2\n" + ts + " stdout F end\n" + ts + " stdout P dangling",
		ts + " stderr F panic: boom\n" + ts + " stderr F \tat main.go:1\n\n\n" + ts + " stdout F after-blanks\n",
		"not a cri line\n\x00\x01\n\xff\xfe bad utf8\n\n",
		ts + " stdout F " + long + "\n" + ts + " stdout F next\n",
		long + long + "\n" + ts + " stdout F after-discard\n\n" + ts + " stdout F tail",
	}
	cutSets := [][]byte{nil, {0}, {6, 40, 255}, {199, 255, 7}}
	for _, s := range seeds {
		for i, cuts := range cutSets {
			f.Add([]byte(s), cuts, byte(i%3), i%2 == 0)
		}
	}
	f.Fuzz(func(t *testing.T, data []byte, cuts []byte, mode byte, multiline bool) {
		cfg := Config{Multiline: multiline, MaxEntryBytes: 96}
		switch mode % 3 {
		case 1:
			cfg.RateLimit, cfg.RateBurst, cfg.RateDrop = 1, 2, true
		case 2:
			cfg.RateLimit, cfg.RateBurst = 1, 2
		}
		ctx := context.Background()
		boundary := func(off int64) bool {
			return off == 0 || (off <= int64(len(data)) && data[off-1] == '\n')
		}

		run := func(chunked bool) (*Tailer, *file) {
			tl, fl := benchTailer(t, cfg)
			check := func(when string) {
				t.Helper()
				if fl.lineStart+int64(len(fl.pending)) != fl.readPos {
					t.Fatalf("%s: lineStart %d + pending %d != readPos %d", when, fl.lineStart, len(fl.pending), fl.readPos)
				}
				if skipped := fl.skipped(); skipped > fl.lineStart || !boundary(skipped) {
					t.Fatalf("%s: skipEnd %d (lineStart %d) is not a line boundary at or below lineStart", when, fl.skipped(), fl.lineStart)
				}
				if fl.frontier() > fl.lineStart || !boundary(fl.frontier()) {
					t.Fatalf("%s: committed %d (lineStart %d) is not a line boundary at or below lineStart", when, fl.frontier(), fl.lineStart)
				}
				if wm, ok := fl.watermark(); ok && wm.off > fl.lineStart {
					t.Fatalf("%s: watermark %d above lineStart %d", when, wm.off, fl.lineStart)
				}
				if fl.limited {
					if i := bytes.IndexByte(fl.pending, '\n'); i <= 0 || fl.discarding {
						t.Fatalf("%s: paused on %q (discarding=%v), want a whole non-blank line at the head of pending",
							when, clip(string(fl.pending)), fl.discarding)
					}
				}
			}
			// Like readFile: stop reading a paused file and retry once tokens refill.
			unpause := func() {
				for n := 0; fl.limited; n++ {
					if n > len(data)+2 {
						t.Fatal("a paused file never resumed across bucket refills")
					}
					fl.tokens = cfg.RateBurst
					if tl.consume(ctx, fl, false) {
						t.Fatal("consume reported a rewind with a null exporter")
					}
					check("after a pause retry")
				}
			}
			rest := data
			for i := 0; len(rest) > 0; i++ {
				n := len(rest)
				if chunked && len(cuts) > 0 {
					n = min(n, int(cuts[i%len(cuts)])+1)
				}
				unpause()
				if tl.ingestChunk(ctx, fl, rest[:n], false) {
					t.Fatal("ingestChunk reported a rewind with a null exporter")
				}
				rest = rest[n:]
				check("after a chunk")
			}
			unpause()
			tl.stopPipeline(ctx, fl)
			for i, e := range tl.batch {
				if e.start.off < 0 || e.start.off > e.end.off || e.end.off > fl.lineStart ||
					!boundary(e.start.off) || !boundary(e.end.off) {
					t.Fatalf("entry %d (body %q): range [%d, %d) is not line boundaries within [0, %d]",
						i, clip(e.body), e.start.off, e.end.off, fl.lineStart)
				}
			}
			return tl, fl
		}

		tlA, fA := run(true)
		if mode%3 != 0 {
			return
		}
		tlB, fB := run(false)
		if fA.oversized != 0 || fB.oversized != 0 {
			return // the exception documented above
		}
		if len(tlA.batch) != len(tlB.batch) {
			t.Fatalf("chunking changed the entry count: %d chunked vs %d whole", len(tlA.batch), len(tlB.batch))
		}
		for i := range tlA.batch {
			a, b := tlA.batch[i], tlB.batch[i]
			if a.body != b.body || a.start != b.start || a.end != b.end {
				t.Fatalf("entry %d depends on the chunking: %q [%d,%d) chunked vs %q [%d,%d) whole",
					i, clip(a.body), a.start.off, a.end.off, clip(b.body), b.start.off, b.end.off)
			}
		}
	})
}

func clip(s string) string {
	if len(s) > 80 {
		return s[:80] + "..."
	}
	return strings.ToValidUTF8(s, "�")
}
