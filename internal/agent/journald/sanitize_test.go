// SPDX-License-Identifier: MIT

package journald

// sanitize runs per entry on the single reader goroutine, which also flushes, and its
// output is held in the batch, so both its CPU and its memory matter.

import (
	"runtime"
	"strings"
	"testing"
	"unicode/utf8"
	"unsafe"

	"github.com/JohanLindvall/kubescrape/internal/testrace"
)

var benchBody string

func sanitizer(maxEntry int) *Reader {
	return New(Config{MaxEntryBytes: maxEntry})
}

// A truncated body must be cloned: a reslice pins the whole message for the life of the
// batch while batchBytes counts only the truncated length, so MaxBatchBytes would bound
// nothing.
func TestTruncatedBodyDoesNotPinTheWholeMessage(t *testing.T) {
	r := sanitizer(1 << 10)
	msg := strings.Repeat("a", 64<<10)

	body, origLen := r.sanitize(msg, "unit.service")
	if origLen != len(msg) {
		t.Fatalf("origLen = %d, want the raw length %d", origLen, len(msg))
	}
	if len(body) != 1<<10 {
		t.Fatalf("body = %d bytes, want the entry cap", len(body))
	}
	if unsafe.StringData(body) == unsafe.StringData(msg) {
		t.Fatal("the truncated body still aliases the journal message: it pins every byte the batch accounting says it dropped")
	}
	// The same must hold once the message needed UTF-8 repair as well.
	dirty := "\xff\xfe" + msg
	body, _ = r.sanitize(dirty, "unit.service")
	if unsafe.StringData(body) == unsafe.StringData(dirty) {
		t.Fatal("the repaired-and-truncated body still aliases the journal message")
	}
	if !utf8.ValidString(body) || len(body) > 1<<10 {
		t.Fatalf("body: valid=%v len=%d, want valid UTF-8 within the cap", utf8.ValidString(body), len(body))
	}
}

// A message under the cap can exceed it once invalid bytes widen into U+FFFD. Resliced,
// the body would pin the validated copy, not the raw message, so an alias check cannot
// see it. The test compares the bytes held with the bytes charged.
func TestUnderCapInvalidBodyDoesNotPinTheValidatedCopy(t *testing.T) {
	const (
		maxEntry = 1 << 10
		messages = 4096
	)
	r := sanitizer(maxEntry)
	// 1000 raw bytes, under the cap, with 500 invalid runs that each widen to three
	// bytes, so the validated string is over it.
	msg := strings.Repeat("a\xff", 500)
	if len(msg) > maxEntry {
		t.Fatalf("fixture is %d bytes: it must be UNDER the cap before validation", len(msg))
	}

	bodies := make([]string, 0, messages)
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	accounted := 0
	for range messages {
		body, _ := r.sanitize(msg, "unit.service")
		accounted += len(body) // exactly what ingest adds to batchBytes
		bodies = append(bodies, body)
	}
	runtime.GC()
	runtime.ReadMemStats(&after)
	live := after.HeapAlloc - before.HeapAlloc
	runtime.KeepAlive(bodies)

	if accounted == 0 || live > uint64(accounted)*3/2 {
		t.Fatalf("the batch holds %d live bytes for %d accounted: the truncated body still pins the validated copy, so MaxBatchBytes bounds a fraction of the real memory",
			live, accounted)
	}
}

// The cut must come before the validation: ToValidUTF8 walks the whole string and copies
// it when invalid, so a 4 MiB message would cost a 4 MiB copy to produce a 1 KiB record.
func TestOverCapMessageIsValidatedOnlyUpToTheCap(t *testing.T) {
	const (
		maxEntry = 1 << 10
		msgLen   = 4 << 20
		calls    = 8
	)
	r := sanitizer(maxEntry)
	// Invalid bytes throughout, so ToValidUTF8 cannot short-circuit.
	msg := strings.Repeat("x\xff", msgLen/2)

	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	for range calls {
		body, _ := r.sanitize(msg, "unit.service")
		runtime.KeepAlive(body)
	}
	runtime.ReadMemStats(&after)

	perCall := (after.TotalAlloc - before.TotalAlloc) / calls
	// One clone of at most the cap, plus slack for the test's own bookkeeping.
	if perCall > 64<<10 {
		t.Fatalf("sanitize allocated %d bytes per call for a %d-byte message capped at %d: it is validating (and copying) what it then throws away",
			perCall, len(msg), maxEntry)
	}
}

// The common case, a valid message under the cap, must hand back the message itself.
func TestValidMessageUnderTheCapIsFree(t *testing.T) {
	if testrace.Enabled {
		t.Skip("-race perturbs allocation counts")
	}
	r := sanitizer(1 << 20)
	msg := strings.Repeat("kubelet: pod sandbox ready\n", 64)
	if n := testing.AllocsPerRun(200, func() {
		body, _ := r.sanitize(msg, "unit.service")
		if len(body) == 0 {
			t.Fatal("empty body")
		}
	}); n != 0 {
		t.Fatalf("sanitize allocated %v times for a valid in-cap message, want 0", n)
	}
	body, origLen := r.sanitize(msg, "unit.service")
	if origLen != 0 || body != msg {
		t.Fatalf("sanitize(valid) = (%d bytes, origLen %d), want the message untouched", len(body), origLen)
	}
}

func TestSanitizeRepairsAndCaps(t *testing.T) {
	r := sanitizer(16)
	// origLen is 0 for a message exported whole and the raw length for a truncated
	// one, never a post-repair length. A 0 where a cut happened would be a silent
	// truncation, so every branch that cuts has a case here.
	for _, tc := range []struct {
		name     string
		in       string
		wantOrig int
	}{
		{"valid in cap", "hello", 0},
		{"invalid in cap", "he\xffllo", 0},
		{"valid over cap", strings.Repeat("é", 32), 64},
		{"invalid over cap", strings.Repeat("\xff", 64), 64},
		{"multibyte on the boundary", strings.Repeat("a", 15) + "é", 17},
		// 12 raw bytes fit the cap, but each \xff becomes 3 bytes, so the repaired
		// message is 24 bytes and is cut.
		{"invalid in cap, grows past it", strings.Repeat("a\xff", 6), 12},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body, origLen := r.sanitize(tc.in, "unit.service")
			if !utf8.ValidString(body) {
				t.Errorf("body %q is not valid UTF-8", body)
			}
			if len(body) > 16 {
				t.Errorf("body = %d bytes, want at most the cap", len(body))
			}
			if origLen != tc.wantOrig {
				t.Errorf("origLen = %d, want %d", origLen, tc.wantOrig)
			}
		})
	}
}

// The valid path should cost a probe, and the over-cap path should validate only the cut.
func BenchmarkSanitize(b *testing.B) {
	run := func(b *testing.B, maxEntry int, msg string) {
		b.Helper()
		r := sanitizer(maxEntry)
		b.ReportAllocs()
		b.SetBytes(int64(len(msg)))
		for b.Loop() {
			benchBody, _ = r.sanitize(msg, "unit.service")
		}
	}
	b.Run("valid/small", func(b *testing.B) {
		run(b, 1<<20, strings.Repeat("kubelet: pod sandbox ready\n", 8))
	})
	b.Run("valid/1MiB", func(b *testing.B) {
		run(b, 4<<20, strings.Repeat("a", 1<<20))
	})
	b.Run("overcap/4MiB-into-1KiB", func(b *testing.B) {
		run(b, 1<<10, strings.Repeat("a", 4<<20))
	})
}
