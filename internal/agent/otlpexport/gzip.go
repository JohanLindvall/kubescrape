// SPDX-License-Identifier: MIT

package otlpexport

import (
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"

	"github.com/JohanLindvall/bufpool"
	"github.com/klauspost/compress/gzip"
	"google.golang.org/grpc/encoding"
)

// The gRPC "gzip" compressor is registered here backed by klauspost/compress. Do NOT
// also import google.golang.org/grpc/encoding/gzip: whichever init runs last wins the
// registration.
func init() {
	encoding.RegisterCompressor(&gzipCodec{})
}

const gzipName = "gzip"

// assertGzipCodec verifies our codec still owns the gRPC "gzip" registration. A
// dependency displacing it would silently bypass -otlp-compression-level and the pooled
// writers.
func assertGzipCodec() error {
	if _, ok := encoding.GetCompressor(gzipName).(*gzipCodec); !ok {
		return fmt.Errorf("gRPC %q compressor displaced (another package registered one after ours; do not import google.golang.org/grpc/encoding/gzip)", gzipName)
	}
	return nil
}

type gzipCodec struct {
	writers gzipWriterCache
	readers gzipReaderCache
}

type (
	gzipWriterCache = warmPool[gzip.Writer]
	gzipReaderCache = warmPool[gzip.Reader]
)

// warmPool is a sync.Pool with ONE slot in front of it that the garbage collector
// cannot take back. The agent GCs about as often as the tailer flushes, so a bare
// sync.Pool misses on most exports.
//
// A miss costs, in allocations (BenchmarkGzipCompressGCBetween,
// BenchmarkGzipDecompressResponseGCBetween; do not quote a warm-path B/op, which only
// amortises the one cold construction):
//
//	compress a 460 kB body           1 alloc  ->  1,078,328 B / 17 allocs
//	decompress the 2-byte response   1 alloc  ->     43,288 B / 10 allocs
//
// ONE slot, because the price is retained memory: a warm writer holds 996 KiB
// (TestWarmGzipWriterRetainedSize pins it) and a reader ~37 kB, and the agent's exports
// are mostly serial. The total is bounded by one object per cache used: one pair for
// the gRPC codec and one writer per HTTP gzip level in use.
type warmPool[T any] struct {
	warm atomic.Pointer[T]
	pool sync.Pool // *T, the overflow for concurrent use
}

// get returns an object to reuse, or nil when there is none. The caller Resets it.
func (c *warmPool[T]) get() *T {
	if v := c.warm.Swap(nil); v != nil {
		return v
	}
	v, _ := c.pool.Get().(*T)
	return v
}

// put offers a finished object back, to the warm slot first.
func (c *warmPool[T]) put(v *T) {
	if c.warm.CompareAndSwap(nil, v) {
		return
	}
	c.pool.Put(v)
}

// effectiveGzipLevel maps Config.CompressionLevel (0 = the library default) onto a real
// gzip level, so two spellings of the same level never conflict.
func effectiveGzipLevel(level int) int {
	if level == 0 {
		return gzip.DefaultCompression
	}
	return level
}

// codecGzipLevel is the level the gRPC codec compresses at. It cannot be per-client:
// gRPC resolves a compressor by NAME from a process-global registry. pinGzipLevel
// records the first client's level and REFUSES a later one that disagrees; letting the
// last win would silently change every destination's level.
var (
	codecGzipLevel  atomic.Int32 // read by the codec's writer pool
	gzipPinMu       sync.Mutex
	gzipPinned      bool
	gzipPinnedLevel int
)

func init() { codecGzipLevel.Store(gzip.DefaultCompression) }

func pinGzipLevel(level int) error {
	gzipPinMu.Lock()
	defer gzipPinMu.Unlock()
	if gzipPinned && gzipPinnedLevel != level {
		return fmt.Errorf("gzip compression level %d conflicts with level %d already in use by another gRPC destination in this process: "+
			"the gRPC %q compressor is registered by name process-wide and cannot differ per destination (use one level for every gRPC destination, or the http protocol, whose level is per-destination)",
			level, gzipPinnedLevel, gzipName)
	}
	gzipPinned, gzipPinnedLevel = true, level
	codecGzipLevel.Store(int32(level))
	return nil
}

func newGzipWriter(level int) *gzip.Writer {
	w, err := gzip.NewWriterLevel(nil, level)
	if err != nil {
		return gzip.NewWriter(nil)
	}
	return w
}

func (c *gzipCodec) Compress(w io.Writer) (io.WriteCloser, error) {
	z := c.writers.get()
	if z == nil {
		z = newGzipWriter(int(codecGzipLevel.Load()))
	}
	z.Reset(w)
	return &pooledGzipWriter{Writer: z, cache: &c.writers}, nil
}

// Decompress hands back a POOLED reader: a gzip reader costs ~37 kB, paid per received
// message, including the collector's response to every export. pooledGzipReader alone
// returns it to the pool, because nothing may still read from a reader that has gone
// back.
func (c *gzipCodec) Decompress(r io.Reader) (io.Reader, error) {
	z := c.readers.get()
	if z == nil {
		z = new(gzip.Reader) // a zero Reader + Reset IS gzip.NewReader
	}
	if err := z.Reset(r); err != nil {
		// An unauthenticated sender produces malformed headers at will, so this path
		// must not leak the reader out of the pool. It is reusable whatever Reset
		// returned.
		putGzipReader(&c.readers, z)
		return nil, err
	}
	return &pooledGzipReader{z: z, pool: &c.readers}, nil
}

// putGzipReader scrubs a reader of everything belonging to its last message and pools
// it.
//
// The HEADER is sender-controlled (FEXTRA up to 64 KiB) and must go: pooled, its size
// would be picked by an unauthenticated pusher. Any Reset clears it.
//
// The SOURCE survives a Reset whose header read fails, as on an empty source: gzip
// re-points the decompressor only at the end of readHeader. The reader would then hold
// a pointer into grpc-go's recycled buffers for the process' lifetime
// (TestPooledGzipReaderReleasesTheMessagesSource). So it parks on a complete, valid,
// EMPTY gzip stream instead.
func putGzipReader(pool *gzipReaderCache, z *gzip.Reader) {
	if err := z.Reset(idleGzipSource{}); err != nil {
		// Unreachable (TestIdleGzipStreamParses pins the constant), but a reader in an
		// unknown state must not reach the next message.
		return
	}
	pool.put(z)
}

// idleGzipStream is a complete gzip stream of no bytes: a 10-byte header, one empty
// final deflate block, then a zero CRC32 and ISIZE. Only the header is ever read.
var idleGzipStream = [20]byte{
	0x1f, 0x8b, 0x08, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xff,
	0x03, 0x00,
	0x00, 0x00, 0x00, 0x00,
	0x00, 0x00, 0x00, 0x00,
}

// idleGzipSource is the source a pooled reader points at while it waits. Stateless, so
// nothing is allocated per release.
//
// It must NOT implement io.ByteReader: gzip stores a ByteReader source directly and
// leaves a bufio.Reader it retains pointing at the previous message.
type idleGzipSource struct{}

func (idleGzipSource) Read(p []byte) (int, error) { return copy(p, idleGzipStream[:]), nil }

func (*gzipCodec) Name() string { return gzipName }

// pooledGzipReader decides when a reader may go back to the pool: on a terminal Read or
// on Close, whichever comes first, and exactly once. Close matters because grpc-go
// stops reading an over-limit message SHORT of EOF, which a hostile sender can do at
// will.
//
// The pool holds the bare *gzip.Reader, never this wrapper: a caller with a stale
// handle could otherwise read a reader since handed to someone else. The mutex makes a
// Close racing an in-flight Read wait for it.
type pooledGzipReader struct {
	mu   sync.Mutex
	z    *gzip.Reader // nil once released
	err  error        // the terminal error, repeated to every later Read
	pool *gzipReaderCache
}

func (p *pooledGzipReader) Read(b []byte) (int, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.z == nil {
		return 0, p.err
	}
	n, err := p.z.Read(b)
	if err != nil {
		p.err = err
		p.releaseLocked()
	}
	return n, err
}

// Close releases the reader. A later Read gets errGzipReadAfterClose rather than
// io.EOF, because a truncated message reported as a clean EOF decodes as a whole one.
func (p *pooledGzipReader) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.err == nil {
		p.err = errGzipReadAfterClose
	}
	p.releaseLocked()
	return nil
}

// releaseLocked is idempotent: a second put would hand ONE reader to two consumers.
func (p *pooledGzipReader) releaseLocked() {
	if p.z == nil {
		return
	}
	z := p.z
	p.z = nil
	putGzipReader(p.pool, z)
}

var errGzipReadAfterClose = errors.New("otlpexport: gzip reader read after close")

// putGzipWriter releases a finished writer's SINK before pooling it. Close does not
// clear it, and the sink is a pooled buffer that grpc-go or our caller recycles, so the
// warm slot would pin it for the process' lifetime. Reset(nil) drops the sink and keeps
// the compressor's window and tables.
func putGzipWriter(cache *gzipWriterCache, z *gzip.Writer) {
	z.Reset(nil)
	cache.put(z)
}

type pooledGzipWriter struct {
	*gzip.Writer
	cache *gzipWriterCache
}

// Close is IDEMPOTENT: a second put would hand ONE writer to two concurrent Compress
// calls and interleave two gRPC messages. No mutex, because nothing Writes to this
// after Close.
func (p *pooledGzipWriter) Close() error {
	if p.Writer == nil {
		return nil
	}
	z := p.Writer
	p.Writer = nil
	err := z.Close()
	putGzipWriter(p.cache, z)
	return err
}

// httpGzipWriters pools writers for the OTLP/HTTP body path, ONE POOL PER LEVEL: a
// pooled writer carries its level. httpGzipBufs pools the compressed-body buffers.
var (
	// Index 0 is gzip.DefaultCompression, 1..9 are the explicit levels. get can return
	// nil, which gzipBody handles.
	httpGzipWriters [10]gzipWriterCache
	// bufpool.Pool must not be copied.
	httpGzipBufs bufpool.Pool
)

// gzipWriterPool selects the cache for an effective gzip level.
func gzipWriterPool(level int) *gzipWriterCache {
	if level < 1 || level > 9 {
		return &httpGzipWriters[0] // DefaultCompression (and any level gzip refuses)
	}
	return &httpGzipWriters[level]
}

// gzipBody compresses an OTLP/HTTP request body into a pooled buffer at the caller's
// level.
//
// The returned buffer must NOT be handed to net/http as the request body: bufpool's
// Close IS Release, and net/http can close a body while the transport is still reading
// it. Wrap it in a pooledBody. A caller that never reaches the transport releases it
// itself.
func gzipBody(body []byte, level int) (*bufpool.Buffer, error) {
	buf := httpGzipBufs.Get()
	pool := gzipWriterPool(level)
	z := pool.get()
	if z == nil {
		z = newGzipWriter(level)
	}
	z.Reset(buf)
	if _, err := z.Write(body); err != nil {
		buf.Release()
		// A writer is reusable after a Write/Close error. putGzipWriter keeps the
		// just-released buffer from being pinned.
		putGzipWriter(pool, z)
		return nil, err
	}
	if err := z.Close(); err != nil {
		buf.Release()
		putGzipWriter(pool, z)
		return nil, err
	}
	putGzipWriter(pool, z)
	return buf, nil
}
