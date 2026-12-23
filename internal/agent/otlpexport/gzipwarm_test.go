// SPDX-License-Identifier: MIT

package otlpexport

import (
	"bytes"
	"io"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/testrace"
	"github.com/klauspost/compress/gzip"
)

// A gzip writer must survive a GC between exports. Every collection drains
// sync.Pool, and the agent collects about as often as the tailer flushes, so
// without the warm slot most exports would rebuild an encoder (17 allocations,
// about 1 MiB).
func TestGzipWriterSurvivesGCAllocationBudget(t *testing.T) {
	if testrace.Enabled {
		t.Skip("the race detector's bookkeeping allocations make the ceiling meaningless")
	}
	c := &gzipCodec{}
	body := benchBody()
	compress := func() {
		w, err := c.Compress(io.Discard)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.Write(body); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
	}
	compress() // fill the warm slot

	got := testing.AllocsPerRun(10, func() {
		// The first collection moves the pool's contents to its victim cache
		// and the second drops them, so only the warm slot can carry a writer
		// across both.
		runtime.GC()
		runtime.GC()
		compress()
	})
	// One allocation is the per-message wrapper. The rest is slack for the
	// runtime's own accounting, well below a rebuilt encoder (17).
	if want := 6.0; got > want {
		t.Errorf("a compression after two GCs allocates %.1f times, want <= %.1f "+
			"(a rebuilt klauspost encoder is 17 allocations and ~1 MiB)", got, want)
	}
}

// The reader half. The send path pays it too: grpc-go decompresses an
// ExportResponse for every export.
func TestGzipReaderSurvivesGCAllocationBudget(t *testing.T) {
	if testrace.Enabled {
		t.Skip("the race detector's bookkeeping allocations make the ceiling meaningless")
	}
	c := &gzipCodec{}
	gz := gzipTestBytes(t, []byte{0x0a, 0x00}, nil) // an OTLP ExportResponse
	src := bytes.NewReader(nil)
	var sink [64]byte
	decompress := func() {
		src.Reset(gz)
		r, err := c.Decompress(src)
		if err != nil {
			t.Fatal(err)
		}
		for {
			if _, err := r.Read(sink[:]); err != nil {
				break
			}
		}
		if err := r.(io.Closer).Close(); err != nil {
			t.Fatal(err)
		}
	}
	decompress() // fill the warm slot

	got := testing.AllocsPerRun(10, func() {
		runtime.GC()
		runtime.GC()
		decompress()
	})
	// One allocation is the per-message wrapper, plus one bufio on a reader's
	// first release. A rebuilt gzip.Reader is 10.
	if want := 6.0; got > want {
		t.Errorf("a decompression after two GCs allocates %.1f times, want <= %.1f "+
			"(a rebuilt gzip.Reader is 10 allocations and ~37 kB)", got, want)
	}
}

// A writer from the warm slot must be reset onto the new sink, not still write
// to the previous one.
func TestWarmGzipWriterIsReusable(t *testing.T) {
	c := &gzipCodec{}
	for i := range 3 {
		var sink countingWriter
		w, err := c.Compress(&sink)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.Write([]byte("hello gzip")); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		if sink.n == 0 {
			t.Fatalf("round %d: the writer wrote nothing to its own sink", i)
		}
	}
}

type countingWriter struct{ n int }

func (w *countingWriter) Write(p []byte) (int, error) { w.n += len(p); return len(p), nil }

// finalizedSink has a pointer field, so it gets its own heap object and a
// finalizer on it observes only its own reachability.
type finalizedSink struct{ buf []byte }

func (w *finalizedSink) Write(p []byte) (int, error) { w.buf = append(w.buf, p...); return len(p), nil }

// A pooled writer must not hold the sink it wrote to: the warm slot would keep
// it for the life of the process, and callers recycle that sink's buffers.
func TestPooledGzipWriterReleasesItsSink(t *testing.T) {
	c := &gzipCodec{}
	var collected atomic.Bool
	func() {
		// Not countingWriter: a small pointer-free struct goes through the tiny
		// allocator, where a finalizer waits for every object sharing the
		// block.
		sink := &finalizedSink{}
		runtime.SetFinalizer(sink, func(any) { collected.Store(true) })
		w, err := c.Compress(sink)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.Write([]byte("a message worth compressing")); err != nil {
			t.Fatal(err)
		}
		if err := w.Close(); err != nil { // the writer is pooled here
			t.Fatal(err)
		}
	}()
	// Hold the writer alive: the sink must be unreachable while the writer that
	// wrote to it still exists.
	z := c.writers.get()
	if z == nil {
		t.Fatal("the writer never reached the cache; this test would prove nothing")
	}
	for i := 0; i < 50 && !collected.Load(); i++ {
		runtime.GC()
		time.Sleep(time.Millisecond)
	}
	runtime.KeepAlive(z)
	if !collected.Load() {
		t.Fatal("a pooled gzip writer still references the sink it wrote to, and the warm slot holds that reference for the life of the process")
	}
}

// gzipWriterCache holds one writer per level because a warm one retains about 1
// MiB. This fails if that changes by an order of magnitude.
func TestWarmGzipWriterRetainedSize(t *testing.T) {
	if testrace.Enabled {
		t.Skip("the detector's own bookkeeping is charged to the heap this measures")
	}
	const writers = 8
	body := benchBody()
	keep := make([]*gzip.Writer, 0, writers)
	var ms runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&ms)
	base := ms.HeapAlloc
	for range writers {
		z := newGzipWriter(gzip.DefaultCompression)
		z.Reset(io.Discard)
		if _, err := z.Write(body); err != nil {
			t.Fatal(err)
		}
		if err := z.Close(); err != nil {
			t.Fatal(err)
		}
		keep = append(keep, z)
	}
	runtime.GC()
	runtime.ReadMemStats(&ms)
	per := float64(ms.HeapAlloc-base) / writers
	runtime.KeepAlive(keep)
	t.Logf("a warm gzip writer retains %.0f KiB", per/1024)
	// Wide bounds around 1 MiB: an alarm, not a pin on the allocator's layout.
	if per < 128<<10 || per > 4<<20 {
		t.Errorf("a warm gzip writer retains %.0f KiB, want roughly 1 MiB "+
			"(the gzipWriterCache doc's one-slot argument is sized on it)", per/1024)
	}
}

// A second put would hand one writer to two concurrent Compress calls and
// interleave their streams into two corrupt bodies.
func TestPooledGzipWriterCloseIsIdempotent(t *testing.T) {
	if testrace.Enabled {
		t.Skip("sync.Pool deliberately drops one Put in four under the race detector, so pool identity says nothing")
	}
	c := &gzipCodec{}
	var buf bytes.Buffer
	w, err := c.Compress(&buf)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write([]byte("hello")); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("second Close: %v, want a no-op", err)
	}
	first := c.writers.get()
	if first == nil {
		t.Fatal("the first Close did not pool the writer at all")
	}
	if second := c.writers.get(); second != nil {
		t.Fatalf("a second Close pooled the writer AGAIN (%p vs %p): two concurrent compressions would share one deflate stream", first, second)
	}
}
