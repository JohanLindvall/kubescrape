// SPDX-License-Identifier: MIT

package otlpingest

// Refusals at the OTLP/HTTP door. The listeners are unauthenticated, so a
// refusal that is not counted makes "nobody is pushing" and "everybody is
// pushing wrong" look the same. An upload that ended early (a killed pod, an
// SDK timeout) must not be counted or logged as the sender's mistake.

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	mathrand "math/rand"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/klauspost/compress/gzip"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/plog/plogotlp"

	"github.com/JohanLindvall/kubescrape/internal/agent/otlpexport"
	"github.com/JohanLindvall/kubescrape/internal/obs"
)

func bodyRejectCount(reason string) float64 {
	return obs.IngestBodyRejected.WithLabelValues(reason).Value()
}

// snapshotRejects reads every reason at once: a refusal must move exactly one
// of them.
func snapshotRejects() map[string]float64 {
	m := make(map[string]float64, len(bodyRejectReasons))
	for _, r := range bodyRejectReasons {
		m[r] = bodyRejectCount(r)
	}
	return m
}

func gzipped(tb testing.TB, b []byte) []byte {
	tb.Helper()
	var out bytes.Buffer
	z := gzip.NewWriter(&out)
	if _, err := z.Write(b); err != nil {
		tb.Fatal(err)
	}
	if err := z.Close(); err != nil {
		tb.Fatal(err)
	}
	return out.Bytes()
}

// The four refusals that mean the sender's request is wrong. The fifth reason,
// aborted, is an upload that ended and has its own tests below.
func TestBodyRefusalsAreCountedByReasonAndKeepTheirStatus(t *testing.T) {
	const limit = 64
	cases := []struct {
		name       string
		reason     string
		wantStatus int
		req        func() *http.Request
	}{
		{
			name: "media type", reason: "media_type", wantStatus: http.StatusUnsupportedMediaType,
			req: func() *http.Request {
				r := httptest.NewRequest("POST", "/v1/logs", strings.NewReader("{}"))
				r.Header.Set("Content-Type", "application/json")
				return r
			},
		},
		{
			name: "content encoding", reason: "content_encoding", wantStatus: http.StatusBadRequest,
			req: func() *http.Request {
				r := httptest.NewRequest("POST", "/v1/logs", strings.NewReader("payload"))
				r.Header.Set("Content-Type", "application/x-protobuf")
				r.Header.Set("Content-Encoding", "deflate")
				return r
			},
		},
		{
			name: "malformed gzip", reason: "malformed", wantStatus: http.StatusBadRequest,
			req: func() *http.Request {
				r := httptest.NewRequest("POST", "/v1/logs", strings.NewReader("this is not gzip"))
				r.Header.Set("Content-Type", "application/x-protobuf")
				r.Header.Set("Content-Encoding", "gzip")
				return r
			},
		},
		{
			name: "too large", reason: "too_large", wantStatus: http.StatusRequestEntityTooLarge,
			req: func() *http.Request {
				r := httptest.NewRequest("POST", "/v1/logs", bytes.NewReader(bytes.Repeat([]byte{0x0a}, limit*4)))
				r.Header.Set("Content-Type", "application/x-protobuf")
				return r
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			br := newIngestBodyReader(limit, nil, discardLogger())
			before := snapshotRejects()
			_, _, err := br.Read(tc.req())
			if err == nil {
				t.Fatal("the request must be refused")
			}
			if got := BodyErrorStatus(err); got != tc.wantStatus {
				t.Errorf("status = %d, want %d (the responses must not change)", got, tc.wantStatus)
			}
			after := snapshotRejects()
			for _, r := range bodyRejectReasons {
				want := before[r]
				if r == tc.reason {
					want++
				}
				if after[r] != want {
					t.Errorf("kubescrape_ingest_body_rejected_total{reason=%q} = %v, want %v", r, after[r], want)
				}
			}
		})
	}
}

// compressedOnlyOverCap builds a gzip body over the cap compressed and inside
// it once decompressed. Only that shape exercises the cap on uploaded bytes:
// compressible text over the cap is also refused by the decompressed cap.
// Random bytes do not shrink, so the gzip framing is pure growth. Both
// premises are asserted, since the ratio is the library's business.
func compressedOnlyOverCap(tb testing.TB, max int64) []byte {
	tb.Helper()
	// A few bytes under the cap, so the decompressed guard cannot refuse it.
	raw := make([]byte, max-4)
	if _, err := mathrand.New(mathrand.NewSource(1)).Read(raw); err != nil {
		tb.Fatal(err)
	}
	gz := gzipped(tb, raw)
	if int64(len(gz)) <= max {
		tb.Fatalf("the compressed body is %d bytes, inside the %d-byte cap: nothing would refuse it", len(gz), max)
	}
	if int64(len(raw)) > max {
		tb.Fatalf("the decompressed body is %d bytes, over the %d-byte cap as well: the decompressed guard would answer 413 on its own and this payload would prove nothing about the compressed one", len(raw), max)
	}
	return gz
}

// The gzip reader fails because the cap truncated the stream, so the refusal
// is too_large, not malformed.
func TestOversizeCompressedBodyCountsAsTooLargeNotMalformed(t *testing.T) {
	const limit = 64
	br := newIngestBodyReader(limit, nil, discardLogger())
	r := httptest.NewRequest("POST", "/v1/logs", bytes.NewReader(compressedOnlyOverCap(t, limit)))
	r.Header.Set("Content-Type", "application/x-protobuf")
	r.Header.Set("Content-Encoding", "gzip")

	before := snapshotRejects()
	_, _, err := br.Read(r)
	if err == nil {
		t.Fatal("a compressed upload over the cap was accepted: the cap is on the bytes the sender sends, and without it a gzipping sender decides how much this receiver reads")
	}
	if got := BodyErrorStatus(err); got != http.StatusRequestEntityTooLarge {
		t.Fatalf("status = %d, want 413", got)
	}
	after := snapshotRejects()
	if after["too_large"] != before["too_large"]+1 || after["malformed"] != before["malformed"] {
		t.Errorf("an over-cap gzip counted as %v; it must be too_large, not malformed",
			map[string]float64{"too_large": after["too_large"] - before["too_large"], "malformed": after["malformed"] - before["malformed"]})
	}
}

// The byte-budget refusal is retryable back-pressure and belongs to
// kubescrape_ingest_rejected_total, not to the counter that means "senders are
// misconfigured".
func TestBudgetRefusalStaysOnTheAdmissionCounter(t *testing.T) {
	br := newIngestBodyReader(1<<20, &byteBudget{limit: 8}, discardLogger())
	r := httptest.NewRequest("POST", "/v1/logs", bytes.NewReader(bytes.Repeat([]byte{0x0a}, 4096)))
	r.Header.Set("Content-Type", "application/x-protobuf")

	before, beforeAdmission := snapshotRejects(), ingestRejectedTotal()
	if _, _, err := br.Read(r); err == nil {
		t.Fatal("the request must be refused")
	}
	if got := ingestRejectedTotal(); got != beforeAdmission+1 {
		t.Errorf("kubescrape_ingest_rejected_total = %v, want %v", got, beforeAdmission+1)
	}
	for _, reason := range bodyRejectReasons {
		if bodyRejectCount(reason) != before[reason] {
			t.Errorf("a budget refusal moved kubescrape_ingest_body_rejected_total{reason=%q}", reason)
		}
	}
}

// budgetReader can return errBufferBudget for a Read that also carried a
// transport failure. The receiver's own decision has to win, or the refusal
// loses its 429, its Retry-After and its place on
// kubescrape_ingest_rejected_total.
func TestBudgetRefusalKeepsItsClassWhenTheUploadAlsoAborted(t *testing.T) {
	// limit 1 refuses the first granule, on the same Read the transport fails.
	br := newIngestBodyReader(1<<20, &byteBudget{limit: 1}, discardLogger())
	r := httptest.NewRequest("POST", "/v1/logs", &abortingBody{err: syscall.ECONNRESET})
	r.Header.Set("Content-Type", "application/x-protobuf")

	before, beforeAdmission := snapshotRejects(), ingestRejectedTotal()
	_, _, err := br.Read(r)
	if !errors.Is(err, errBufferBudget) {
		t.Fatalf("Read returned %v, want the budget refusal", err)
	}
	if got := BodyErrorStatus(err); got != http.StatusTooManyRequests {
		t.Errorf("status = %d, want 429", got)
	}
	w := httptest.NewRecorder()
	WriteBodyError(w, err)
	if got := w.Header().Get("Retry-After"); got != "1" {
		t.Errorf("Retry-After = %q, want \"1\": the sender still holds an intact payload", got)
	}
	if got := ingestRejectedTotal(); got != beforeAdmission+1 {
		t.Errorf("kubescrape_ingest_rejected_total = %v, want %v", got, beforeAdmission+1)
	}
	for _, reason := range bodyRejectReasons {
		if bodyRejectCount(reason) != before[reason] {
			t.Errorf("a budget refusal moved kubescrape_ingest_body_rejected_total{reason=%q}", reason)
		}
	}
}

// abortingBody delivers bytes and fails in the same Read, so the budget
// refusal and the transport failure coincide.
type abortingBody struct{ err error }

func (b *abortingBody) Read(p []byte) (int, error) {
	for i := range p {
		p[i] = 0x0a
	}
	return len(p), b.err
}

// The warn names the peer, to tell a misconfigured sender from a probe, and
// repeats at most once per reason per window, because such a sender retries
// forever.
func TestDoorRefusalWarnsOncePerReasonAndNamesThePeer(t *testing.T) {
	var logged bytes.Buffer
	br := newIngestBodyReader(64, nil, slog.New(slog.NewTextHandler(&logged, nil)))

	badType := func() *http.Request {
		r := httptest.NewRequest("POST", "/v1/logs", strings.NewReader("{}"))
		r.Header.Set("Content-Type", "application/json")
		r.RemoteAddr = "10.42.7.9:54321"
		return r
	}
	for range 5 {
		if _, _, err := br.Read(badType()); err == nil {
			t.Fatal("the request must be refused")
		}
	}
	if got := strings.Count(logged.String(), "reason=media_type"); got != 1 {
		t.Errorf("five identical refusals logged %d lines, want 1: a misconfigured sender retries forever", got)
	}
	if !strings.Contains(logged.String(), "10.42.7.9") {
		t.Errorf("the warning does not name the peer, which is the only way to find the sender:\n%s", logged.String())
	}

	// A different reason must not be suppressed by the first one's window.
	enc := httptest.NewRequest("POST", "/v1/logs", strings.NewReader("payload"))
	enc.Header.Set("Content-Type", "application/x-protobuf")
	enc.Header.Set("Content-Encoding", "deflate")
	if _, _, err := br.Read(enc); err == nil {
		t.Fatal("the request must be refused")
	}
	if got := strings.Count(logged.String(), "reason=content_encoding"); got != 1 {
		t.Errorf("a second, different reason logged %d lines, want 1", got)
	}
}

// The shared BodyReader's counting must reach the ingest server's own HTTP
// door.
func TestServerDoorRefusalIsCounted(t *testing.T) {
	srv := httpTestServer(t, &captureExporter{})
	req, err := http.NewRequest("POST", srv.URL+"/v1/logs", strings.NewReader("this is not gzip"))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/x-protobuf")
	req.Header.Set("Content-Encoding", "gzip")

	before := bodyRejectCount("malformed")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", resp.StatusCode)
	}
	if got := bodyRejectCount("malformed"); got != before+1 {
		t.Errorf("kubescrape_ingest_body_rejected_total{reason=\"malformed\"} = %v, want %v", got, before+1)
	}
}

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil))
}

// An upload that ended rather than arrived is not a wrong request, and the
// sender's retry is right, so it is neither counted as malformed nor warned
// about. The tests below use the shapes a transport failure takes against a
// real net/http server.

// doorServer serves the real /v1/logs handler and reports when a handler has
// returned, so a counter read cannot race the upload.
func doorServer(t *testing.T, readTimeout time.Duration) (addr string, served <-chan struct{}, logged *bytes.Buffer) {
	t.Helper()
	var buf bytes.Buffer
	s := NewServer(ServerConfig{
		Enricher: newEnricher(newMeta(), MetricsAuto),
		Exporter: &captureExporter{},
		Logger:   slog.New(slog.NewTextHandler(&buf, nil)),
	})
	done := make(chan struct{}, 8)
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/logs", func(w http.ResponseWriter, r *http.Request) {
		defer func() { done <- struct{}{} }()
		s.handleHTTPLogs(w, r)
	})
	srv := httptest.NewUnstartedServer(mux)
	if readTimeout > 0 {
		srv.Config.ReadTimeout = readTimeout
	}
	srv.Start()
	t.Cleanup(srv.Close)
	return srv.Listener.Addr().String(), done, &buf
}

// waitServed fails the test, rather than hanging it, when no handler returns.
func waitServed(t *testing.T, served <-chan struct{}) {
	t.Helper()
	select {
	case <-served:
	case <-time.After(30 * time.Second):
		t.Fatal("no handler ran: the request never reached one")
	}
}

// rawPost writes a request head and a partial body over a raw socket, then
// lets finish abort the connection.
func rawPost(t *testing.T, addr, head string, body []byte, finish func(*net.TCPConn)) {
	t.Helper()
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(c, head); err != nil {
		t.Fatal(err)
	}
	if len(body) > 0 {
		if _, err := c.Write(body); err != nil {
			t.Fatal(err)
		}
	}
	finish(c.(*net.TCPConn))
}

func TestAbortedUploadIsNotCountedAsMalformed(t *testing.T) {
	const readTimeout = 300 * time.Millisecond
	addr, served, logged := doorServer(t, readTimeout)

	cases := []struct {
		name   string
		head   string
		body   []byte
		finish func(*net.TCPConn)
	}{
		{
			// The killed pod: FIN with the declared body unfinished.
			name:   "peer closes mid-body",
			head:   "POST /v1/logs HTTP/1.1\r\nHost: x\r\nContent-Type: application/x-protobuf\r\nContent-Length: 4096\r\n\r\n",
			body:   bytes.Repeat([]byte{0x0a}, 16),
			finish: func(c *net.TCPConn) { _ = c.Close() },
		},
		{
			// The evicted pod whose socket is reset rather than closed.
			name: "peer resets mid-body",
			head: "POST /v1/logs HTTP/1.1\r\nHost: x\r\nContent-Type: application/x-protobuf\r\nContent-Length: 4096\r\n\r\n",
			body: bytes.Repeat([]byte{0x0a}, 16),
			finish: func(c *net.TCPConn) {
				_ = c.SetLinger(0) // RST, not FIN
				_ = c.Close()
			},
		},
		{
			// The trickle the server's own ReadTimeout gives up on.
			name: "server read timeout",
			head: "POST /v1/logs HTTP/1.1\r\nHost: x\r\nContent-Type: application/x-protobuf\r\nContent-Length: 4096\r\n\r\n",
			body: bytes.Repeat([]byte{0x0a}, 16),
			finish: func(c *net.TCPConn) {
				time.Sleep(readTimeout + 500*time.Millisecond)
				_ = c.Close()
			},
		},
		{
			// The decompressor reports the same io.ErrUnexpectedEOF a corrupt
			// payload would, so only the layer the error came from tells them
			// apart.
			name:   "peer closes mid-gzip",
			head:   "POST /v1/logs HTTP/1.1\r\nHost: x\r\nContent-Type: application/x-protobuf\r\nContent-Encoding: gzip\r\nContent-Length: 4096\r\n\r\n",
			body:   gzipped(t, bytes.Repeat([]byte("a log line worth compressing "), 200))[:64],
			finish: func(c *net.TCPConn) { _ = c.Close() },
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			before := snapshotRejects()
			rawPost(t, addr, tc.head, tc.body, tc.finish)
			waitServed(t, served)
			after := snapshotRejects()
			for _, r := range bodyRejectReasons {
				want := before[r]
				if r == reasonAborted {
					want++
				}
				if after[r] != want {
					t.Errorf("kubescrape_ingest_body_rejected_total{reason=%q} = %v, want %v (an upload that ended is not a request that is wrong)",
						r, after[r], want)
				}
			}
		})
	}
	// A rolling deployment produces one of these per evicted pod, and there is
	// nothing to fix.
	if strings.Contains(logged.String(), "refused an OTLP/HTTP push") {
		t.Errorf("an aborted upload warned; the line asserts the sender is wrong and it is not:\n%s", logged.String())
	}
}

// Invalid chunked framing fails in the same place but is a wrong request, so
// it must keep its own reason.
func TestMalformedFramingIsNotAnAbort(t *testing.T) {
	addr, served, _ := doorServer(t, 0)
	before := snapshotRejects()
	rawPost(t, addr,
		"POST /v1/logs HTTP/1.1\r\nHost: x\r\nContent-Type: application/x-protobuf\r\nTransfer-Encoding: chunked\r\n\r\n",
		[]byte("ZZZZ\r\n"),
		func(c *net.TCPConn) { t.Cleanup(func() { _ = c.Close() }) })
	waitServed(t, served)
	after := snapshotRejects()
	if after[reasonMalformed] != before[reasonMalformed]+1 || after[reasonAborted] != before[reasonAborted] {
		t.Errorf("bad chunk framing counted malformed+%v aborted+%v, want malformed+1 aborted+0",
			after[reasonMalformed]-before[reasonMalformed], after[reasonAborted]-before[reasonAborted])
	}
}

// otlpRetryableStatuses is the OTLP/HTTP spec's whole retryable set; every
// other 4xx or 5xx, 408 included, MUST NOT be retried.
var otlpRetryableStatuses = []int{
	http.StatusTooManyRequests,    // 429
	http.StatusBadGateway,         // 502
	http.StatusServiceUnavailable, // 503
	http.StatusGatewayTimeout,     // 504
}

func isOTLPRetryable(code int) bool {
	return slices.Contains(otlpRetryableStatuses, code)
}

// A half-closed peer or a proxy still reads the status, and any code outside
// the retryable set tells an SDK to drop an intact batch.
func TestAbortedUploadAnswersRetryableStatus(t *testing.T) {
	addr, served, _ := doorServer(t, 0)
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	if _, err := fmt.Fprintf(c, "POST /v1/logs HTTP/1.1\r\nHost: x\r\nContent-Type: application/x-protobuf\r\nContent-Length: 4096\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Write(bytes.Repeat([]byte{0x0a}, 16)); err != nil {
		t.Fatal(err)
	}
	if err := c.(*net.TCPConn).CloseWrite(); err != nil { // half close: still reading
		t.Fatal(err)
	}
	waitServed(t, served)
	if err := c.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	head := make([]byte, 15)
	if _, err := io.ReadFull(c, head); err != nil {
		t.Fatalf("the half-closed peer got no response at all: %v", err)
	}
	want := fmt.Sprintf("HTTP/1.1 %d ", http.StatusServiceUnavailable)
	if got := string(head); !strings.HasPrefix(got, want) {
		t.Errorf("response %q, want %q — anything outside the OTLP/HTTP retryable set makes the sender drop a batch it should resend", got, want)
	}
}

// The status must satisfy both the spec's list, which third-party SDKs follow,
// and otlpexport.IsPermanent, which governs the internal hop that shares this
// mapping. 400 fails both; 408 fails the first.
func TestTheAbortStatusIsRetryableToThisReposOwnSender(t *testing.T) {
	abort := fmt.Errorf("%w: %w", errClientAborted, io.ErrUnexpectedEOF)
	got := BodyErrorStatus(abort)
	if !isOTLPRetryable(got) {
		t.Fatalf("the abort status is %d, which is not one of OTLP/HTTP's retryable codes %v: a conformant SDK MUST NOT retry it, so the batch its upload was carrying is dropped", got, otlpRetryableStatuses)
	}
	if isOTLPRetryable(http.StatusRequestTimeout) {
		t.Error("408 has entered the spec's retryable set; the reason this door does not answer 408 is gone and the comment on BodyErrorStatus needs re-arguing")
	}
	if otlpexport.IsPermanent(&otlpexport.HTTPStatusError{Code: got}) {
		t.Error("the abort status is permanent to our own exporter: a shard whose upload was cut off would drop the spans instead of resending them")
	}
	if !otlpexport.IsPermanent(&otlpexport.HTTPStatusError{Code: http.StatusBadRequest}) {
		t.Error("400 is no longer permanent to our own exporter; this test's premise, and the reason for not answering 400, is gone")
	}
}

// One shape per error identity, without needing a socket to produce it.
func TestTransportErrorsClassifyAsAborted(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"unexpected EOF", io.ErrUnexpectedEOF},
		{"connection reset", &net.OpError{Op: "read", Err: os.NewSyscallError("read", syscall.ECONNRESET)}},
		{"read deadline", &net.OpError{Op: "read", Err: os.ErrDeadlineExceeded}},
		{"closed connection", net.ErrClosed},
		{"context cancelled", context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			br := newIngestBodyReader(1<<20, nil, discardLogger())
			r := httptest.NewRequest("POST", "/v1/logs", &failingBody{err: tc.err})
			r.Header.Set("Content-Type", "application/x-protobuf")
			before := snapshotRejects()
			_, _, err := br.Read(r)
			if !errors.Is(err, errClientAborted) {
				t.Fatalf("Read returned %v, which does not classify as an aborted upload", err)
			}
			if !errors.Is(err, tc.err) {
				t.Errorf("the cause was flattened away: %v", err)
			}
			if got := BodyErrorStatus(err); !isOTLPRetryable(got) {
				t.Errorf("status = %d, which is not in OTLP/HTTP's retryable set %v", got, otlpRetryableStatuses)
			}
			after := snapshotRejects()
			if after[reasonAborted] != before[reasonAborted]+1 || after[reasonMalformed] != before[reasonMalformed] {
				t.Errorf("counted aborted+%v malformed+%v, want aborted+1 malformed+0",
					after[reasonAborted]-before[reasonAborted], after[reasonMalformed]-before[reasonMalformed])
			}
		})
	}
}

// The gzip header read is a separate place a body can fail: an upload that
// stops within ten bytes never reaches the decompressed read. Both sites have
// to classify.
func TestUploadCutShortInsideTheGzipHeaderIsAnAbort(t *testing.T) {
	br := newIngestBodyReader(1<<20, nil, discardLogger())
	r := httptest.NewRequest("POST", "/v1/logs", &failingBody{err: io.ErrUnexpectedEOF})
	r.Header.Set("Content-Type", "application/x-protobuf")
	r.Header.Set("Content-Encoding", "gzip")

	before := snapshotRejects()
	_, _, err := br.Read(r)
	if !errors.Is(err, errClientAborted) {
		t.Fatalf("Read returned %v, which does not classify as an aborted upload", err)
	}
	after := snapshotRejects()
	if after[reasonAborted] != before[reasonAborted]+1 || after[reasonMalformed] != before[reasonMalformed] {
		t.Errorf("counted aborted+%v malformed+%v, want aborted+1 malformed+0",
			after[reasonAborted]-before[reasonAborted], after[reasonMalformed]-before[reasonMalformed])
	}
}

// A transport failure of an unknown shape is an abort if the request context,
// which net/http cancels when the peer goes away, is done. The context is
// consulted only for transport failures: a probe that hangs up after a
// complete malformed body must keep its reason.
func TestUnrecognisedTransportFailureIsAnAbortOnlyWhenTheClientIsGone(t *testing.T) {
	odd := errors.New("stream error: stream ID 3; CANCEL")
	for _, tc := range []struct {
		name       string
		cancelled  bool
		wantReason string
	}{
		{"client gone", true, reasonAborted},
		{"client still there", false, reasonMalformed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			br := newIngestBodyReader(1<<20, nil, discardLogger())
			r := httptest.NewRequest("POST", "/v1/logs", &failingBody{err: odd})
			r.Header.Set("Content-Type", "application/x-protobuf")
			if tc.cancelled {
				ctx, cancel := context.WithCancel(context.Background())
				cancel()
				r = r.WithContext(ctx)
			}
			before := snapshotRejects()
			if _, _, err := br.Read(r); err == nil {
				t.Fatal("the request must be refused")
			}
			after := snapshotRejects()
			for _, reason := range bodyRejectReasons {
				want := before[reason]
				if reason == tc.wantReason {
					want++
				}
				if after[reason] != want {
					t.Errorf("kubescrape_ingest_body_rejected_total{reason=%q} = %v, want %v", reason, after[reason], want)
				}
			}
		})
	}
}

// The classifier asks which layer failed: a corrupt gzip stream in a body that
// arrived whole is a malformed payload.
func TestCorruptGzipFromAnIntactUploadStaysMalformed(t *testing.T) {
	br := newIngestBodyReader(1<<20, nil, discardLogger())
	gz := gzipped(t, bytes.Repeat([]byte("payload "), 500))
	corrupt := append([]byte(nil), gz[:len(gz)-8]...) // truncated, but fully delivered
	r := httptest.NewRequest("POST", "/v1/logs", bytes.NewReader(corrupt))
	r.Header.Set("Content-Type", "application/x-protobuf")
	r.Header.Set("Content-Encoding", "gzip")

	before := snapshotRejects()
	if _, _, err := br.Read(r); err == nil {
		t.Fatal("a truncated gzip stream must be refused")
	} else if errors.Is(err, errClientAborted) {
		t.Fatalf("a body that arrived whole was classified as an aborted upload: %v", err)
	}
	after := snapshotRejects()
	if after[reasonMalformed] != before[reasonMalformed]+1 || after[reasonAborted] != before[reasonAborted] {
		t.Errorf("counted malformed+%v aborted+%v, want malformed+1 aborted+0",
			after[reasonMalformed]-before[reasonMalformed], after[reasonAborted]-before[reasonAborted])
	}
}

// failingBody delivers a few bytes and then fails the way a transport does.
type failingBody struct {
	err  error
	sent bool
}

func (f *failingBody) Read(p []byte) (int, error) {
	if !f.sent {
		f.sent = true
		n := copy(p, []byte{0x0a, 0x01, 0x02})
		return n, nil
	}
	return 0, f.err
}

// A body that reads fine but is not OTLP protobuf is refused at the same door
// under the same reason.
func TestUndecodablePayloadIsCountedAtTheDoor(t *testing.T) {
	srv := httpTestServer(t, &captureExporter{})
	before := snapshotRejects()
	resp, err := http.Post(srv.URL+"/v1/logs", "application/x-protobuf", strings.NewReader("this reads fine and is not protobuf"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400 (the response must not change)", resp.StatusCode)
	}
	after := snapshotRejects()
	for _, r := range bodyRejectReasons {
		want := before[r]
		if r == reasonMalformed {
			want++
		}
		if after[r] != want {
			t.Errorf("kubescrape_ingest_body_rejected_total{reason=%q} = %v, want %v", r, after[r], want)
		}
	}
}

// A payload that decodes counts nothing.
func TestDecodablePayloadCountsNothing(t *testing.T) {
	srv := httpTestServer(t, &captureExporter{})
	ld := plog.NewLogs()
	ld.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords().AppendEmpty().Body().SetStr("hi")
	body, err := plogotlp.NewExportRequestFromLogs(ld).MarshalProto()
	if err != nil {
		t.Fatal(err)
	}
	before := snapshotRejects()
	resp, err := http.Post(srv.URL+"/v1/logs", "application/x-protobuf", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	for _, r := range bodyRejectReasons {
		if got := bodyRejectCount(r); got != before[r] {
			t.Errorf("an accepted push moved kubescrape_ingest_body_rejected_total{reason=%q}", r)
		}
	}
}

// The trace tier serves the application ports and the authenticated internal
// hop in one process. The counter means "refused at an unauthenticated
// listener", so sibling-shard traffic must not move it.
func TestInternalHopBodyReaderIsNotOnTheApplicationCounter(t *testing.T) {
	br := NewBodyReader(64) // what cmd/kubescrape-agent/sgreceiver.go builds
	cases := []func() *http.Request{
		func() *http.Request {
			r := httptest.NewRequest("POST", "/v1/traces", strings.NewReader("{}"))
			r.Header.Set("Content-Type", "application/json")
			return r
		},
		func() *http.Request {
			r := httptest.NewRequest("POST", "/v1/traces", strings.NewReader("not gzip"))
			r.Header.Set("Content-Type", "application/x-protobuf")
			r.Header.Set("Content-Encoding", "gzip")
			return r
		},
		func() *http.Request {
			r := httptest.NewRequest("POST", "/v1/traces", bytes.NewReader(bytes.Repeat([]byte{0x0a}, 4096)))
			r.Header.Set("Content-Type", "application/x-protobuf")
			return r
		},
		func() *http.Request {
			r := httptest.NewRequest("POST", "/v1/traces", &failingBody{err: io.ErrUnexpectedEOF})
			r.Header.Set("Content-Type", "application/x-protobuf")
			return r
		},
	}
	before := snapshotRejects()
	for _, mk := range cases {
		if _, _, err := br.Read(mk()); err == nil {
			t.Fatal("the request must still be refused")
		}
	}
	for _, r := range bodyRejectReasons {
		if got := bodyRejectCount(r); got != before[r] {
			t.Errorf("the authenticated internal hop moved kubescrape_ingest_body_rejected_total{reason=%q} by %v",
				r, got-before[r])
		}
	}
}

// Only the observation differs on the internal hop, not the statuses.
func TestInternalHopKeepsItsStatuses(t *testing.T) {
	const limit = 64
	br := NewBodyReader(limit)
	r := httptest.NewRequest("POST", "/v1/traces", bytes.NewReader(compressedOnlyOverCap(t, limit)))
	r.Header.Set("Content-Type", "application/x-protobuf")
	r.Header.Set("Content-Encoding", "gzip")
	_, _, err := br.Read(r)
	if err == nil {
		t.Fatal("the internal hop accepted a compressed upload over its cap: it shares this reader precisely so the cap on the upload applies here too")
	}
	if got := BodyErrorStatus(err); got != http.StatusRequestEntityTooLarge {
		t.Fatalf("status = %d, want 413 — a kubescrape sender reads 400 as permanent and drops the batch", got)
	}
}
