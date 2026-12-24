// SPDX-License-Identifier: MIT

package otlpingest

// The OTLP/HTTP request seam, shared by the ingest server and the trace tier's
// internal receiver (cmd/kubescrape-agent/sgreceiver.go). The receivers differ in
// cap, byte budget and observation. What is refused, and with which status, is
// shared: the internal hop's sender reads 400 as permanent and drops the batch.

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"net"
	"net/http"
	"os"
	"strings"
	"syscall"
	"time"

	"github.com/klauspost/compress/gzip"
	"google.golang.org/grpc/encoding"

	"github.com/JohanLindvall/kubescrape/internal/logdedupe"
	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/internal/peerip"

	"github.com/JohanLindvall/kubescrape/internal/clip"
)

var (
	// ErrBodyTooLarge maps to 413; truncating silently could ack a payload whose
	// tail was dropped.
	ErrBodyTooLarge = errors.New("request body exceeds the receiver's limit")
	// ErrUnsupportedType maps to 415.
	ErrUnsupportedType = errors.New("unsupported Content-Type")
	// errUnsupportedEncoding maps to 400, but is counted apart from a malformed
	// body: the sender is configured for a codec this receiver lacks.
	errUnsupportedEncoding = errors.New("unsupported Content-Encoding")
	// errClientAborted is an upload that ended rather than arrived: the peer went
	// away, or ReadTimeout expired. The request was not wrong, so it must not be
	// counted as malformed or warned about. It maps to 503 (BodyErrorStatus).
	errClientAborted = errors.New("the sender's upload did not complete")
)

// BodyReader reads one OTLP/HTTP protobuf request body — media type checked,
// gzip decompressed, capped in both the compressed and decompressed direction —
// optionally charging a byte budget for what it accumulates.
type BodyReader struct {
	// max caps both the compressed upload and the decompressed result.
	max int64
	// budget, when non-nil, is charged for the bytes held while reading; the
	// caller releases the returned charge once the body is no longer referenced.
	budget *byteBudget
	// observe gates the counter and the warning together (see NewBodyReader).
	observe bool
	log     *slog.Logger
	warns   *logdedupe.Table
}

// NewBodyReader returns a reader capping bodies at max bytes with no byte budget
// and no observation, for the trace tier's authenticated internal hop.
//
// It must stay out of kubescrape_ingest_body_rejected_total, which means an
// application push was refused at an unauthenticated listener; the trace tier runs
// both kinds of listener in one process. The sending shard counts a failed hop.
func NewBodyReader(limit int64) *BodyReader { return &BodyReader{max: limit} }

// newIngestBodyReader returns the application-facing reader: charged to the ingest
// byte budget and observed.
func newIngestBodyReader(limit int64, budget *byteBudget, log *slog.Logger) *BodyReader {
	if log == nil {
		log = slog.Default()
	}
	return &BodyReader{
		max:     limit,
		budget:  budget,
		observe: true,
		log:     log,
		// One key per reason, so the table can never saturate.
		warns: logdedupe.New(len(bodyRejectReasons), bodyRejectWarnEvery),
	}
}

const bodyRejectWarnEvery = time.Minute

// The reason label of obs.IngestBodyRejected. All but reasonAborted describe a
// request the sender must change before a retry can work.
const (
	reasonTooLarge  = "too_large"
	reasonMedia     = "media_type"
	reasonEncoding  = "content_encoding"
	reasonMalformed = "malformed"
	reasonAborted   = "aborted"
	// reasonTooDeep is a body whose nesting would recurse the decoder too far
	// (depth.go). It is not malformed: it would decode.
	reasonTooDeep = "too_deep"
)

// bodyRejectReasons is the label set, which sizes the throttle table.
var bodyRejectReasons = []string{reasonTooLarge, reasonMedia, reasonEncoding, reasonMalformed, reasonAborted, reasonTooDeep}

// bodyRejectReason classifies a refusal for the counter's reason label. The
// byte-budget refusal must not reach here: it is retryable and counts into
// obs.IngestRejected.
func bodyRejectReason(err error) string {
	switch {
	case errors.Is(err, ErrBodyTooLarge):
		return reasonTooLarge
	case errors.Is(err, ErrUnsupportedType):
		return reasonMedia
	case errors.Is(err, errUnsupportedEncoding):
		return reasonEncoding
	case errors.Is(err, errClientAborted):
		return reasonAborted
	case errors.Is(err, errBodyTooDeep):
		return reasonTooDeep
	}
	return reasonMalformed
}

// noteRejected counts a body refused at the door and warns about it, throttled per
// reason. The peer is only on the log line, never a label: it is unbounded.
//
// An aborted upload is counted but not warned about: every rolling deployment
// produces some, and there is nothing to fix.
func (br *BodyReader) noteRejected(r *http.Request, err error) {
	if !br.observe {
		return
	}
	reason := bodyRejectReason(err)
	obs.IngestBodyRejected.WithLabelValues(reason).Inc()
	if reason == reasonAborted {
		return
	}
	if allow, _ := br.warns.Allow(reason); !allow {
		return
	}
	br.log.Warn("ingest: refused an OTLP/HTTP push at the door; the sender's request is wrong and retrying it will not help",
		"reason", reason,
		"status", BodyErrorStatus(err),
		"peer", peerip.ForLog(r.RemoteAddr),
		"path", clipForLog(r.URL.Path),
		"contentType", clipForLog(r.Header.Get("Content-Type")),
		"contentEncoding", clipForLog(r.Header.Get("Content-Encoding")),
		"contentLength", r.ContentLength,
		"error", err)
}

// maxLoggedValueBytes bounds one sender-supplied value on a log line. The listener
// is unauthenticated and headers may be tens of KiB; the throttle bounds how often
// a line is written, not how big it is.
const maxLoggedValueBytes = 96

func clipForLog(v string) string { return clip.Ellipsis(v, maxLoggedValueBytes) }

// noteMalformed counts a body that read cleanly and then did not decode as OTLP.
func (br *BodyReader) noteMalformed(r *http.Request, err error) {
	br.noteRejected(r, err) // no sentinel matches: bodyRejectReason's default arm
}

func (br *BodyReader) tooLarge() error {
	return fmt.Errorf("%w of %d bytes", ErrBodyTooLarge, br.max)
}

// Release returns a charge taken by Read to the budget (a no-op without one).
func (br *BodyReader) Release(charged int64) {
	if br.budget != nil {
		br.budget.release(charged)
	}
}

// Read reads and decompresses one request body, charging the byte budget for what
// it accumulates. It returns the bytes charged, which the caller releases once the
// body is no longer referenced; on error it releases them itself and returns 0.
func (br *BodyReader) Read(r *http.Request) ([]byte, int64, error) {
	// Charge as the body is read, never from Content-Length: that is the sender's
	// claim, and a few sockets declaring 16 MiB each could take the whole budget
	// without sending a byte.
	bd := &budgetReader{b: br.budget}
	// Records transport failures underneath gzip and the caps: a client that
	// disappears mid-gzip and a corrupt stream both surface as
	// io.ErrUnexpectedEOF from the decompressor (see classify).
	body := &requestBody{r: r.Body}
	// Every refusal goes through fail, so none is answered but uncounted.
	fail := func(err error) ([]byte, int64, error) {
		br.Release(bd.held)
		if errors.Is(err, errBufferBudget) {
			obs.IngestRejected.WithLabelValues(shedBuffer).Inc()
			return nil, 0, err
		}
		br.noteRejected(r, err)
		return nil, 0, err
	}
	if ct := r.Header.Get("Content-Type"); ct != "" {
		// Parameterized types ("application/x-protobuf; charset=...") are fine.
		if mt, _, err := mime.ParseMediaType(ct); err != nil || mt != "application/x-protobuf" {
			// Clipped in the error too, which is both logged and sent back.
			return fail(fmt.Errorf("%w %q (want application/x-protobuf)", ErrUnsupportedType, clipForLog(ct)))
		}
	}
	var src io.Reader = body
	var capped *cappedReader
	// Content-coding tokens are case-insensitive (RFC 9110 8.4.1), and `x-gzip` is
	// the same coding. An exact match would refuse `Gzip` permanently.
	switch enc := strings.ToLower(strings.TrimSpace(r.Header.Get("Content-Encoding"))); enc {
	case "", "identity":
	case "gzip", "x-gzip": // OTel SDKs commonly gzip OTLP/HTTP
		// Allow one byte over the cap so an exactly-at-cap compressed body is
		// not misreported as oversized; the decompressed cap below still holds.
		capped = &cappedReader{r: body, remain: br.max + 1}
		zr, err := openGzip(capped)
		if err != nil {
			if capped.remain <= 0 {
				// Our own truncation, not the sender's payload: 413, not 400.
				return fail(br.tooLarge())
			}
			return fail(body.classify(r, fmt.Errorf("gzip body: %w", err)))
		}
		// Close is required: it returns the pooled reader, which an over-cap
		// read never does because it stops short of EOF (see openGzip).
		defer func() { _ = zr.Close() }()
		src = zr
	default:
		return fail(fmt.Errorf("%w %q (want gzip or identity)", errUnsupportedEncoding, clipForLog(enc)))
	}
	// The cap applies to the decompressed size too (zip-bomb guard); read one byte
	// past it to tell at-cap from over-cap.
	bd.r = io.LimitReader(src, br.max+1)
	// Content-Length only sizes the buffer, and only for an identity-encoded body:
	// a gzip body declares its compressed length.
	hint := int64(0)
	if capped == nil {
		hint = r.ContentLength
	}
	buf, err := readAllCapped(bd, hint, br.max)
	if err != nil {
		if capped != nil && capped.remain <= 0 {
			// Our own truncation, as above.
			return fail(br.tooLarge())
		}
		return fail(body.classify(r, err))
	}
	if int64(len(buf)) > br.max {
		return fail(br.tooLarge())
	}
	// Checked before any caller decodes: pdata recurses per nesting level, which
	// no size cap bounds. It lives here so the internal hop gets it too.
	if err := checkNesting(buf); err != nil {
		return fail(err)
	}
	return buf, bd.held, nil
}

// openGzip opens a gzip reader over r through the registered gRPC "gzip"
// compressor (otlpexport's pooled codec), because a fresh reader costs ~37 kB of
// garbage per request.
//
// The caller must Close it, or a body the caps cut short never returns its reader
// to the pool. The fallbacks cover a registry without a gzip compressor and a
// compressor whose reader has no Close.
func openGzip(r io.Reader) (io.ReadCloser, error) {
	c := encoding.GetCompressor("gzip")
	if c == nil {
		zr, err := gzip.NewReader(r)
		if err != nil {
			return nil, err
		}
		return zr, nil
	}
	zr, err := c.Decompress(r)
	if err != nil {
		return nil, err
	}
	if rc, ok := zr.(io.ReadCloser); ok {
		return rc, nil
	}
	return io.NopCloser(zr), nil
}

// requestBody is r.Body with the first transport-level failure remembered, so an
// upload that stopped can be told from a payload that is wrong.
type requestBody struct {
	r   io.ReadCloser
	err error // the first non-EOF error the transport reported
}

func (b *requestBody) Read(p []byte) (int, error) {
	n, err := b.r.Read(p)
	if err != nil && b.err == nil && !errors.Is(err, io.EOF) {
		b.err = err
	}
	return n, err
}

// classify rewrites a read failure that is really the sender's upload ending early
// as errClientAborted. Everything else passes through, including an invalid chunk
// header, which is a wrong request and does not cancel the context.
//
// errBufferBudget outranks a coinciding transport failure: one Read can carry
// both, and reclassifying it would lose the 429, the Retry-After and the
// back-pressure count.
func (b *requestBody) classify(r *http.Request, err error) error {
	if b.err == nil {
		return err // the failure belongs to a layer above the transport
	}
	if errors.Is(err, errBufferBudget) {
		return err
	}
	if !isTransportAbort(b.err) && r.Context().Err() == nil {
		return err
	}
	return fmt.Errorf("%w: %w", errClientAborted, b.err)
}

func isTransportAbort(err error) bool {
	switch {
	case errors.Is(err, io.ErrUnexpectedEOF), // fewer bytes than Content-Length declared
		errors.Is(err, syscall.ECONNRESET),
		errors.Is(err, syscall.EPIPE),
		errors.Is(err, os.ErrDeadlineExceeded), // the server's ReadTimeout
		errors.Is(err, net.ErrClosed),
		errors.Is(err, context.Canceled),
		errors.Is(err, context.DeadlineExceeded):
		return true
	}
	return false
}

// cappedReader bounds the compressed request body. Reads past the cap fail with
// ErrBodyTooLarge rather than the gzip error the truncation would produce.
type cappedReader struct {
	r      io.Reader
	remain int64
}

func (c *cappedReader) Read(p []byte) (int, error) {
	if c.remain <= 0 {
		return 0, ErrBodyTooLarge
	}
	if int64(len(p)) > c.remain {
		p = p[:c.remain]
	}
	n, err := c.r.Read(p)
	c.remain -= int64(n)
	return n, err
}

func BodyErrorStatus(err error) int {
	switch {
	case errors.Is(err, ErrBodyTooLarge):
		return http.StatusRequestEntityTooLarge
	case errors.Is(err, ErrUnsupportedType):
		return http.StatusUnsupportedMediaType
	case errors.Is(err, errBufferBudget):
		return http.StatusTooManyRequests
	case errors.Is(err, errClientAborted):
		// A half-closed peer or a proxy may still read this status. OTLP/HTTP
		// retries only 429, 502, 503 and 504, so 400 or 408 would drop an intact
		// batch. 429 is this receiver's back-pressure answer and 502/504 blame an
		// upstream, which leaves 503.
		return http.StatusServiceUnavailable
	}
	return http.StatusBadRequest
}

// WriteBodyError answers a failed read. Only the budget refusal carries
// Retry-After; for an aborted upload the receiver cannot know when to retry, and
// the sender falls back to its own backoff.
func WriteBodyError(w http.ResponseWriter, err error) {
	if errors.Is(err, errBufferBudget) {
		writeShed(w, err)
		return
	}
	http.Error(w, err.Error(), BodyErrorStatus(err))
}

type ProtoMarshaler interface{ MarshalProto() ([]byte, error) }

func WriteProto(w http.ResponseWriter, m ProtoMarshaler) {
	b, err := m.MarshalProto()
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/x-protobuf")
	_, _ = w.Write(b)
}

// maxPresizeBytes bounds what an unverified Content-Length may allocate before the
// sender has produced a byte. Most real pushes still fit in one allocation.
const maxPresizeBytes = 64 << 10

// readAllCapped is io.ReadAll with a bounded pre-sized destination. Past it the
// buffer doubles, so growth stays proportional to the bytes actually sent, and
// only the last step is trimmed to the declared length. Sizes carry one extra byte
// because the loop needs a short read to see EOF.
func readAllCapped(r io.Reader, hint, limit int64) ([]byte, error) {
	if hint > limit {
		hint = limit
	}
	start := min(hint, maxPresizeBytes)
	if start <= 0 {
		start = 511 // unknown length: start where io.ReadAll does
	}
	buf := make([]byte, 0, start+1)
	for {
		if len(buf) == cap(buf) {
			// Over the cap: stop rather than double into a body the caller
			// rejects from len(buf), which would hold ~3x its budget charge.
			if int64(len(buf)) > limit {
				return buf, nil
			}
			// Double, except when that would overshoot a declared length ahead.
			next := int64(cap(buf)) * 2
			if hint > int64(cap(buf)) && hint < next {
				next = hint
			}
			grown := make([]byte, len(buf), next+1)
			copy(grown, buf)
			buf = grown
		}
		n, err := r.Read(buf[len(buf):cap(buf)])
		buf = buf[:len(buf)+n]
		if err != nil {
			if errors.Is(err, io.EOF) {
				err = nil
			}
			return buf, err
		}
	}
}
