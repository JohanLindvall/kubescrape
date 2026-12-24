// SPDX-License-Identifier: MIT

package otlpexport

// The gRPC gzip codec pools its readers. That is safe only while nothing can
// still read from one that has gone back, so these tests pin the release rules:
// exactly once, never under a live reader, and holding nothing of the last
// message.

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/klauspost/compress/gzip"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/plog/plogotlp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/mem"

	"github.com/JohanLindvall/kubescrape/internal/testrace"
)

// requirePoolIdentity guards assertions that follow one reader from a Put to
// the next Get. Under -race sync.Pool deliberately drops one Put in four, so
// identity is not observable there.
func requirePoolIdentity(t *testing.T) {
	t.Helper()
	if testrace.Enabled {
		t.Skip("sync.Pool drops one Put in four under the race detector; reader identity across the pool is not observable")
	}
	withSingleP(t)
}

// withSingleP makes sync.Pool deterministic: Put and Get use the current P's
// private slot, so a goroutine that migrates between Ps would miss the pooled
// reader.
func withSingleP(t *testing.T) {
	t.Helper()
	prev := runtime.GOMAXPROCS(1)
	t.Cleanup(func() { runtime.GOMAXPROCS(prev) })
}

func gzipTestBytes(tb testing.TB, body []byte, hdr func(*gzip.Writer)) []byte {
	tb.Helper()
	var out bytes.Buffer
	z := gzip.NewWriter(&out)
	if hdr != nil {
		hdr(z)
	}
	if _, err := z.Write(body); err != nil {
		tb.Fatal(err)
	}
	if err := z.Close(); err != nil {
		tb.Fatal(err)
	}
	return out.Bytes()
}

func decompressTest(tb testing.TB, c *gzipCodec, gz []byte) (*pooledGzipReader, *gzip.Reader) {
	tb.Helper()
	r, err := c.Decompress(bytes.NewReader(gz))
	if err != nil {
		tb.Fatalf("Decompress: %v", err)
	}
	p, ok := r.(*pooledGzipReader)
	if !ok {
		tb.Fatalf("Decompress returned %T, not a pooled reader", r)
	}
	return p, p.z
}

// A reader that has ended goes back to the pool and the next message reuses it.
func TestGzipReaderIsPooledAndReused(t *testing.T) {
	requirePoolIdentity(t)
	c := &gzipCodec{}
	gz := gzipTestBytes(t, []byte("hello, collector"), nil)

	p1, z1 := decompressTest(t, c, gz)
	got, err := io.ReadAll(p1)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if string(got) != "hello, collector" {
		t.Fatalf("decompressed %q", got)
	}
	if p1.z != nil {
		t.Fatal("a reader read to EOF was not released")
	}

	_, z2 := decompressTest(t, c, gz)
	if z2 != z1 {
		t.Fatal("the next message allocated a fresh gzip reader: 36.7 kB per received message, which is what the pool exists to stop")
	}
}

// grpc-go closes a reader that a terminal Read has usually already released. A
// second Put would hand one reader to two consumers and corrupt both messages.
func TestGzipReaderIsReleasedExactlyOnce(t *testing.T) {
	requirePoolIdentity(t)
	c := &gzipCodec{}
	gz := gzipTestBytes(t, []byte("released once"), nil)

	p, z := decompressTest(t, c, gz)
	if _, err := io.ReadAll(p); err != nil {
		t.Fatalf("read: %v", err)
	}
	if err := p.Close(); err != nil { // the Close grpc-go always makes
		t.Fatalf("Close: %v", err)
	}

	// Two readers held at the same time are the same object if one was pooled
	// twice.
	_, za := decompressTest(t, c, gz)
	_, zb := decompressTest(t, c, gz)
	if za == zb {
		t.Fatal("two live readers share one *gzip.Reader: the reader was pooled twice, and two concurrent messages would decode through one window")
	}
	if za != z && zb != z {
		t.Fatal("the released reader never came back from the pool")
	}
}

// grpc-go stops short of EOF when a message exceeds the receive limit, so
// releasing on EOF alone would let a hostile sender drain the pool. Close must
// release too.
func TestGzipReaderClosedShortOfEOFIsPooled(t *testing.T) {
	requirePoolIdentity(t)
	c := &gzipCodec{}
	gz := gzipTestBytes(t, bytes.Repeat([]byte("payload over the limit. "), 4000), nil)

	p, z := decompressTest(t, c, gz)
	var head [8]byte
	if _, err := p.Read(head[:]); err != nil {
		t.Fatalf("first read: %v", err)
	}
	if err := p.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if p.z != nil {
		t.Fatal("Close did not release a reader that had not reached EOF")
	}
	if _, z2 := decompressTest(t, c, gz); z2 != z {
		t.Fatal("a reader closed short of EOF was not pooled: every over-limit message would allocate 36.7 kB and drop it")
	}
}

// A handle whose reader has gone back to the pool must answer from its own
// recorded end: reading through would consume the next holder's bytes.
func TestGzipReadAfterReleaseDoesNotTouchThePooledReader(t *testing.T) {
	requirePoolIdentity(t)
	c := &gzipCodec{}

	stale, z := decompressTest(t, c, gzipTestBytes(t, []byte("first message"), nil))
	if _, err := io.ReadAll(stale); err != nil {
		t.Fatalf("read: %v", err)
	}

	next, z2 := decompressTest(t, c, gzipTestBytes(t, []byte("second message"), nil))
	if z2 != z {
		t.Fatal("the pool did not hand the same reader back: without the reuse there is nothing for a stale handle to steal from, and this test would prove nothing")
	}

	var b [64]byte
	n, err := stale.Read(b[:])
	if n != 0 || !errors.Is(err, io.EOF) {
		t.Fatalf("a late Read on a released handle returned (%d, %v), want (0, EOF)", n, err)
	}
	got, err := io.ReadAll(next)
	if err != nil {
		t.Fatalf("read of the reader's new owner: %v", err)
	}
	if string(got) != "second message" {
		t.Fatalf("the stale handle stole bytes from the reader's new owner: got %q", got)
	}
}

// A message closed before it ended must not later read as a clean EOF, or a
// truncated payload decodes as a whole one.
func TestGzipReadAfterCloseIsNotReportedAsEOF(t *testing.T) {
	c := &gzipCodec{}
	p, _ := decompressTest(t, c, gzipTestBytes(t, bytes.Repeat([]byte("x"), 100000), nil))
	var head [8]byte
	if _, err := p.Read(head[:]); err != nil {
		t.Fatalf("first read: %v", err)
	}
	if err := p.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := p.Read(head[:]); !errors.Is(err, errGzipReadAfterClose) {
		t.Fatalf("a Read after an early Close returned %v; io.EOF here would report a truncated message as a complete one", err)
	}
}

// The gzip header is sender-controlled (FEXTRA up to 64 KiB) and the listeners
// are unauthenticated by design, so a pooled reader must not keep it.
func TestPooledGzipReaderHoldsNoSenderMemory(t *testing.T) {
	c := &gzipCodec{}
	extra := bytes.Repeat([]byte{7}, 8192)
	gz := gzipTestBytes(t, []byte("body"), func(z *gzip.Writer) {
		z.Name = "sender-chosen-name"
		z.Comment = "sender-chosen-comment"
		z.Extra = extra
	})

	p, z := decompressTest(t, c, gz)
	if len(z.Extra) != len(extra) || z.Name == "" || z.Comment == "" {
		t.Fatalf("the header under test was not parsed (extra=%d name=%q); the assertion below would pass vacuously", len(z.Extra), z.Name)
	}
	if _, err := io.ReadAll(p); err != nil {
		t.Fatalf("read: %v", err)
	}
	if z.Extra != nil || z.Name != "" || z.Comment != "" {
		t.Fatalf("a pooled reader still holds the sender's header: %d extra bytes, name %q, comment %q", len(z.Extra), z.Name, z.Comment)
	}
}

// putGzipReader treats a failed Reset onto the hard-coded idle stream as
// unreachable and drops the reader, so a wrong byte here would silently turn
// pooling off.
func TestIdleGzipStreamParses(t *testing.T) {
	zr, err := gzip.NewReader(bytes.NewReader(idleGzipStream[:]))
	if err != nil {
		t.Fatalf("the idle stream is not a gzip stream: %v", err)
	}
	b, err := io.ReadAll(zr)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if len(b) != 0 {
		t.Fatalf("the idle stream decodes to %d bytes, want 0", len(b))
	}
	// Any flag would make readHeader read optional fields.
	if flg := idleGzipStream[3]; flg != 0 {
		t.Fatalf("FLG = %#x, want 0 (any flag makes readHeader read sender-shaped optional fields)", flg)
	}
}

// A pooled reader must not keep a pointer to the message's source. gzip
// re-points its flate decompressor only at the end of readHeader, so a Reset
// whose header read fails leaves the old source, or the bufio.Reader wrapping
// it, referenced. The two source shapes are retained through different fields.
func TestPooledGzipReaderReleasesTheMessagesSource(t *testing.T) {
	requirePoolIdentity(t)
	for _, byteReader := range []bool{true, false} {
		name := "plain source"
		if byteReader {
			name = "ByteReader source"
		}
		t.Run(name, func(t *testing.T) {
			c := &gzipCodec{}
			var collected atomic.Bool
			// A function of its own, so no live stack slot keeps the source
			// reachable.
			func() {
				gz := gzipTestBytes(t, []byte("a message"), nil)
				var src io.Reader = &plainSource{r: bytes.NewReader(gz)}
				if byteReader {
					src = &byteSource{plainSource{r: bytes.NewReader(gz)}}
				}
				runtime.SetFinalizer(src, func(any) { collected.Store(true) })
				r, err := c.Decompress(src)
				if err != nil {
					t.Fatalf("Decompress: %v", err)
				}
				got, err := io.ReadAll(r) // reads to EOF: the reader is pooled here
				if err != nil || string(got) != "a message" {
					t.Fatalf("read %q: %v", got, err)
				}
			}()
			// The source must be unreachable while the reader that read it is
			// alive, so take the reader back out.
			z := c.readers.get()
			if z == nil {
				t.Fatal("the reader never reached the pool; this test would prove nothing")
			}
			// A finalizer runs on its own goroutine after the collection that
			// queued it, so allow it time to be scheduled.
			for i := 0; i < 50 && !collected.Load(); i++ {
				runtime.GC()
				time.Sleep(time.Millisecond)
			}
			// Otherwise the source could be collected only because the reader
			// was.
			runtime.KeepAlive(z)
			if !collected.Load() {
				t.Fatal("a pooled reader still references the message's source, and it holds that reference for as long as the pool holds the reader")
			}
		})
	}
}

// grpc-go frees each buffer of a message as it is read, so the source is
// drained by the time its reader is pooled. This pins that dependency
// behaviour: if it changes, a source retained by a pooled reader would hold
// real bytes.
func TestGRPCSourceIsDrainedWhenTheReaderIsPooled(t *testing.T) {
	c := &gzipCodec{}
	gz := gzipTestBytes(t, bytes.Repeat([]byte("a message worth compressing "), 100), nil)
	// What rpc_util.go's decompress passes.
	src := mem.BufferSlice{mem.SliceBuffer(gz)}.Reader()
	if got := src.Remaining(); got != len(gz) {
		t.Fatalf("the source holds %d of %d compressed bytes before the read; the assertion below would pass vacuously", got, len(gz))
	}

	r, err := c.Decompress(src)
	if err != nil {
		t.Fatalf("Decompress: %v", err)
	}
	if _, err := io.ReadAll(r); err != nil { // reads to EOF: the reader is pooled here
		t.Fatalf("read: %v", err)
	}
	if got := src.Remaining(); got != 0 {
		t.Fatalf("grpc-go's message reader still holds %d compressed bytes at the moment the gzip reader is pooled: the exposure putGzipReader's Reset removes is bytes after all, and its comment says it is only a reference", got)
	}
}

// plainSource is only an io.Reader, so gzip wraps it in a bufio.Reader, the
// field a retained reference can hide in.
type plainSource struct{ r *bytes.Reader }

func (s *plainSource) Read(p []byte) (int, error) { return s.r.Read(p) }

// byteSource is an io.ByteReader, which gzip stores directly, as it does
// grpc-go's source.
type byteSource struct{ plainSource }

func (s *byteSource) ReadByte() (byte, error) { return s.r.ReadByte() }

// An unauthenticated sender can produce malformed headers at will. Dropping the
// reader on that path would let junk turn pooling off for the process.
func TestMalformedGzipHeaderKeepsTheReaderInThePool(t *testing.T) {
	requirePoolIdentity(t)
	c := &gzipCodec{}
	gz := gzipTestBytes(t, []byte("good"), nil)

	p, z := decompressTest(t, c, gz)
	if _, err := io.ReadAll(p); err != nil {
		t.Fatalf("read: %v", err)
	}
	if _, err := c.Decompress(bytes.NewReader([]byte("definitely not a gzip stream"))); err == nil {
		t.Fatal("a malformed header must be an error")
	}
	if _, z2 := decompressTest(t, c, gz); z2 != z {
		t.Fatal("a malformed header leaked the reader out of the pool")
	}
}

// Close may come from a different goroutine than the reads, and must not pool
// the reader under an in-flight Read. Run with -race.
func TestGzipReaderCloseIsSafeAgainstAnInFlightRead(t *testing.T) {
	c := &gzipCodec{}
	gz := gzipTestBytes(t, bytes.Repeat([]byte("concurrent close. "), 200000), nil)

	for range 20 {
		p, _ := decompressTest(t, c, gz)
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			buf := make([]byte, 4096)
			for {
				if _, err := p.Read(buf); err != nil {
					return
				}
			}
		}()
		go func() {
			defer wg.Done()
			_ = p.Close()
		}()
		wg.Wait()
		if p.z != nil {
			t.Fatal("the reader was not released")
		}
	}
}

// One allocation, the per-message wrapper; an unpooled reader costs 17 here.
func TestGzipDecompressAllocationBudget(t *testing.T) {
	if testrace.Enabled {
		t.Skip("the race detector's bookkeeping allocations make the ceiling meaningless")
	}
	c := &gzipCodec{}
	gz := gzipTestBytes(t, benchBody(), nil)
	src := bytes.NewReader(nil)
	sink := make([]byte, 32*1024)

	got := testing.AllocsPerRun(20, func() {
		src.Reset(gz)
		r, err := c.Decompress(src)
		if err != nil {
			t.Fatal(err)
		}
		for {
			if _, err := r.Read(sink); err != nil {
				break
			}
		}
		_ = r.(io.Closer).Close()
	})
	if want := 2.0; got > want {
		t.Errorf("decompressing a message allocates %.0f times, want <= %.0f (unpooled, measured, this is 17)", got, want)
	}
}

// Concurrent exports over real gRPC, with bodies the server verifies. A reader
// shared by two in-flight messages would corrupt them and fail an export.
func TestGRPCGzipConcurrentRoundTripIsIntact(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	sink := &verifyingLogSink{}
	srv := grpc.NewServer()
	plogotlp.RegisterGRPCServer(srv, sink)
	go func() { _ = srv.Serve(lis) }()
	defer srv.Stop()

	c, err := New(Config{
		Endpoint: lis.Addr().String(), Protocol: "grpc", Insecure: true,
		Compression: "gzip", Timeout: 10 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()

	const senders, rounds = 8, 25
	var wg sync.WaitGroup
	for s := range senders {
		wg.Add(1)
		go func(s int) {
			defer wg.Done()
			ld := verifiableLogs(fmt.Sprintf("sender-%d", s))
			for range rounds {
				if err := c.ExportLogs(context.Background(), ld); err != nil {
					t.Errorf("export: %v", err)
					return
				}
			}
		}(s)
	}
	wg.Wait()
	if got, want := sink.records.Load(), int64(senders*rounds*verifiableRecords); got != want {
		t.Errorf("collector received %d records, want %d", got, want)
	}
}

const verifiableRecords = 200

// verifiableLogs names the sender and the index in every record, so the server
// can check that the bytes are the ones this sender wrote.
func verifiableLogs(tag string) plog.Logs {
	ld := plog.NewLogs()
	lrs := ld.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords()
	for i := range verifiableRecords {
		lrs.AppendEmpty().Body().SetStr(fmt.Sprintf("%s/%04d/%s", tag, i, "padding to make the payload worth compressing "))
	}
	return ld
}

type verifyingLogSink struct {
	plogotlp.UnimplementedGRPCServer
	records atomic.Int64
}

func (s *verifyingLogSink) Export(_ context.Context, req plogotlp.ExportRequest) (plogotlp.ExportResponse, error) {
	recs := req.Logs().ResourceLogs().At(0).ScopeLogs().At(0).LogRecords()
	if recs.Len() != verifiableRecords {
		return plogotlp.NewExportResponse(), fmt.Errorf("got %d records, want %d", recs.Len(), verifiableRecords)
	}
	tag, _, _ := bytes.Cut([]byte(recs.At(0).Body().Str()), []byte("/"))
	for i := 0; i < recs.Len(); i++ {
		if want := fmt.Sprintf("%s/%04d/%s", tag, i, "padding to make the payload worth compressing "); recs.At(i).Body().Str() != want {
			return plogotlp.NewExportResponse(), fmt.Errorf("record %d is %q, want %q", i, recs.At(i).Body().Str(), want)
		}
	}
	s.records.Add(int64(recs.Len()))
	return plogotlp.NewExportResponse(), nil
}
