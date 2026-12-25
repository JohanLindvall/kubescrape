// SPDX-License-Identifier: MIT

package otlpingest

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"time"

	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/plog/plogotlp"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/JohanLindvall/kubescrape/internal/testsupport"
)

// budgetTestServer wires the HTTP handlers with a small buffer budget.
func budgetTestServer(t *testing.T, limit int64) (*Server, *httptest.Server) {
	t.Helper()
	s, srv, _ := probedBudgetTestServer(t, limit)
	return s, srv
}

// probedBudgetTestServer is budgetTestServer with its handler behind a
// handlerProbe.
func probedBudgetTestServer(t *testing.T, limit int64) (*Server, *httptest.Server, *handlerProbe) {
	t.Helper()
	s := NewServer(ServerConfig{
		Enricher: newEnricher(newMeta(), MetricsAuto),
		Exporter: exporterFunc(func(plog.Logs) error { return nil }),
	})
	s.buffer.limit = limit
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/logs", s.handleHTTPLogs)
	probe := &handlerProbe{next: mux}
	srv := httptest.NewServer(probe)
	t.Cleanup(srv.Close)
	return s, srv, probe
}

// handlerProbe lets a raw-socket test wait for the server side of its request.
// A fixed sleep that ends before the handler has run turns every later
// assertion into a vacuous pass.
//
// reading counts handlers that have entered their first body Read, by when
// everything done on the strength of the headers alone has happened. returned
// counts handlers that have finished. parked counts handlers that read on
// after expect body bytes, so one refused on its last bytes is not among them.
type handlerProbe struct {
	next                      http.Handler
	expect                    int64 // set before the first request
	reading, parked, returned atomic.Int64
}

func (p *handlerProbe) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	defer p.returned.Add(1)
	r.Body = &firstReadBody{ReadCloser: r.Body, first: func() { p.reading.Add(1) },
		expect: p.expect, parked: func() { p.parked.Add(1) }}
	p.next.ServeHTTP(w, r)
}

// await blocks until n reaches want, failing the test after five seconds.
func (p *handlerProbe) await(t *testing.T, what string, n *atomic.Int64, want int64) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for n.Load() < want {
		if time.Now().After(deadline) {
			t.Fatalf("%s: %d of %d handlers got there within 5s; the assertions that follow would be vacuous",
				what, n.Load(), want)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

type firstReadBody struct {
	io.ReadCloser
	once, full    sync.Once
	first, parked func()
	expect, read  int64
}

func (b *firstReadBody) Read(p []byte) (int, error) {
	b.once.Do(b.first)
	if b.expect > 0 && b.read >= b.expect {
		b.full.Do(b.parked)
	}
	n, err := b.ReadCloser.Read(p)
	b.read += int64(n)
	return n, err
}

// The HTTP arm reads the whole body before taking an in-flight slot (a
// trickled upload must not hold one), so the count bound does not bound the
// memory of those reads. Senders over the byte budget must be refused
// retryably, and resident bytes must stay near the budget, not senders x body
// cap.
func TestHTTPBufferBudgetBoundsResidentBytes(t *testing.T) {
	const (
		limit   = 8 << 20
		body    = 4 << 20
		senders = 16
	)
	_, srv, probe := probedBudgetTestServer(t, limit)
	probe.expect = body - 1
	addr := srv.Listener.Addr().String()

	var (
		wg      sync.WaitGroup
		refused atomic.Int64
		holding atomic.Int64
	)
	release := make(chan struct{})
	// Shared, so that senders still writing add nothing to the measured heap.
	payload := make([]byte, body-1)
	for range senders {
		wg.Go(func() {
			conn, err := net.Dial("tcp", addr)
			if err != nil {
				return
			}
			defer func() { _ = conn.Close() }()
			_, _ = fmt.Fprintf(conn, "POST /v1/logs HTTP/1.1\r\nHost: x\r\n"+
				"Content-Type: application/x-protobuf\r\nContent-Length: %d\r\n\r\n", body)
			// All but the last byte: an admitted handler is now parked in its
			// read.
			if _, err := conn.Write(payload); err != nil {
				// The 429 arrived while we were still writing, and closing on an
				// undrained body reset the socket before the response could be
				// read. TestHTTPBufferBudgetRefusalIsRetryable pins the response
				// itself.
				refused.Add(1)
				return
			}
			_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
			br := bufio.NewReader(conn)
			resp, err := http.ReadResponse(br, nil)
			if err != nil {
				holding.Add(1) // still parked in the read: nothing answered yet
				<-release
				return
			}
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusTooManyRequests {
				refused.Add(1)
			}
		})
	}

	testsupport.WaitFor(t, "every sender to be parked on its last byte or refused", func() bool {
		return probe.parked.Load()+probe.returned.Load() == senders
	})
	runtime.GC()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	resident := int64(ms.HeapAlloc)
	close(release)
	wg.Wait()

	t.Logf("heap in use with %d senders x %d MiB mid-upload: %.1f MiB (budget %d MiB); %d admitted-and-parked, %d refused",
		senders, body>>20, float64(resident)/(1<<20), limit>>20, holding.Load(), refused.Load())

	if refused.Load() == 0 {
		t.Fatal("no sender was refused: the budget never bound, so this proves nothing")
	}
	// Every sender buffered would be 64 MiB. The slack is for the test binary's
	// own heap.
	if max := int64(4 * limit); resident > max {
		t.Errorf("heap in use %d bytes exceeds %d: the read path buffered past the budget", resident, max)
	}
}

// Growth is a small head, then steps towards the declared length, so check the
// bytes: a wrong copy in the grow branch corrupts the payload.
func TestReadAllCappedIsFaithfulAcrossPresizeBoundary(t *testing.T) {
	const bodyMax = 1 << 20
	sizes := []int{0, 1, 511, 512, maxPresizeBytes - 1, maxPresizeBytes, maxPresizeBytes + 1, 3 * maxPresizeBytes, bodyMax}
	for _, size := range sizes {
		want := make([]byte, size)
		for i := range want {
			want[i] = byte(i * 31)
		}
		// Every hint a sender can offer: none, exact, a lie in each direction,
		// and one over the receiver's cap.
		for _, hint := range []int64{0, int64(size), int64(size) / 2, int64(size) * 4, bodyMax * 8} {
			// One-byte reads cross the growth branch mid-payload.
			got, err := readAllCapped(iotest.OneByteReader(bytes.NewReader(want)), hint, bodyMax)
			if err != nil {
				t.Fatalf("size %d hint %d: %v", size, hint, err)
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("size %d hint %d: read %d bytes, want %d (identical=%v)",
					size, hint, len(got), len(want), bytes.Equal(got, want))
			}
			// The destination stays proportional to what arrived: jumping to the
			// declaration once the head fills would let a peer buy the whole
			// allocation with maxPresizeBytes of real bytes.
			if limit := 4 * max(int64(size), maxPresizeBytes); int64(cap(got)) > limit {
				t.Fatalf("size %d hint %d: buffer capacity %d for %d bytes received (want <= %d)",
					size, hint, cap(got), size, limit)
			}
		}
	}
}

// A large honest body must land intact, be charged, and be released.
func TestLargeIdentityBodyRoundTrips(t *testing.T) {
	var exported atomic.Int64
	s := NewServer(ServerConfig{
		Enricher: newEnricher(newMeta(), MetricsAuto),
		Exporter: exporterFunc(func(ld plog.Logs) error {
			exported.Add(int64(ld.LogRecordCount()))
			return nil
		}),
	})
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/logs", s.handleHTTPLogs)
	srv := httptest.NewServer(mux)
	defer srv.Close()

	body := bigLogsPayload(t, 4<<20)
	if len(body) <= maxPresizeBytes {
		t.Fatalf("payload of %d bytes does not cross the pre-size boundary", len(body))
	}
	resp, err := http.Post(srv.URL+"/v1/logs", "application/x-protobuf", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status %d, want 200", resp.StatusCode)
	}
	if exported.Load() == 0 {
		t.Error("a 4 MiB body was ACKed without being exported")
	}
	if got := s.buffer.used.Load(); got != 0 {
		t.Errorf("%d budget bytes still charged after the handler returned", got)
	}
}

// A budget refusal must be retryable on the wire, 429 plus Retry-After:
// anything else makes the sender drop the batch.
func TestHTTPBufferBudgetRefusalIsRetryable(t *testing.T) {
	_, srv := budgetTestServer(t, 1) // no room for any push

	ld := plog.NewLogs()
	ld.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords().AppendEmpty().Body().SetStr("x")
	body, err := plogotlp.NewExportRequestFromLogs(ld).MarshalProto()
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.Post(srv.URL+"/v1/logs", "application/x-protobuf", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("status = %d, want 429", resp.StatusCode)
	}
	if resp.Header.Get("Retry-After") == "" {
		t.Error("no Retry-After: a shed that a sender cannot schedule is a shed that loses data")
	}
}

// Content-Length is only the sender's claim. Charging or allocating on it
// would let a few peers that send nothing exhaust the budget and the heap.
func TestHTTPDeclaredLengthIsNotCredited(t *testing.T) {
	const (
		limit   = 4 * maxIngestBody
		sockets = 8
	)
	s, srv, probe := probedBudgetTestServer(t, limit)
	addr := srv.Listener.Addr().String()

	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)

	for range sockets {
		conn, err := net.Dial("tcp", addr)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = conn.Close() }()
		// A full-size declaration, then silence: twice the budget between them.
		if _, err := fmt.Fprintf(conn, "POST /v1/logs HTTP/1.1\r\nHost: x\r\n"+
			"Content-Type: application/x-protobuf\r\nContent-Length: %d\r\n\r\n", maxIngestBody); err != nil {
			t.Fatal(err)
		}
	}
	// By its first Read a handler has done everything it does on the
	// declaration alone.
	probe.await(t, "handlers inside their body read", &probe.reading, sockets)

	runtime.GC()
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	grown := int64(after.HeapAlloc) - int64(before.HeapAlloc)
	charged := s.buffer.used.Load()
	t.Logf("%d sockets declaring %d MiB each and sending nothing: budget %d of %d, heap %+.1f MiB",
		sockets, maxIngestBody>>20, charged, limit, float64(grown)/(1<<20))

	if charged != 0 {
		t.Errorf("budget charged %d bytes for %d bytes actually received: an unverified declaration is not a payload", charged, 0)
	}
	// Pre-sizing from the declaration would be sockets*16 MiB here.
	if max := int64(sockets * 4 * maxPresizeBytes); grown > max {
		t.Errorf("heap grew %d bytes, want <= %d: the destination is still pre-allocated from an unverified Content-Length", grown, max)
	}

	// The receiver still serves honest pushes.
	body, err := oneLog().MarshalProto()
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.Post(srv.URL+"/v1/logs", "application/x-protobuf", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Errorf("honest push while the liars idle: status %d, want 200", resp.StatusCode)
	}
}

// A sender is charged for the bytes it has actually transmitted, so the budget
// still bounds resident bytes.
func TestHTTPChargesBytesActuallyRead(t *testing.T) {
	const limit = 4 << 20
	s, srv := budgetTestServer(t, limit)
	addr := srv.Listener.Addr().String()

	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	if _, err := fmt.Fprintf(conn, "POST /v1/logs HTTP/1.1\r\nHost: x\r\n"+
		"Content-Type: application/x-protobuf\r\nContent-Length: %d\r\n\r\n", maxIngestBody); err != nil {
		t.Fatal(err)
	}
	const sent = 1 << 20
	if _, err := conn.Write(make([]byte, sent)); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if s.buffer.used.Load() >= sent {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("budget holds %d bytes after %d were received: charge-as-you-read stopped charging", s.buffer.used.Load(), sent)
}

// The refusal is issued from the tap, the only hook that runs before grpc-go
// decodes the message. It must carry RetryInfo, without which senders treat
// ResourceExhausted as permanent.
func TestGRPCBufferBudgetRefusalCarriesRetryInfo(t *testing.T) {
	s := NewServer(ServerConfig{
		Enricher: newEnricher(newMeta(), MetricsAuto),
		Exporter: exporterFunc(func(plog.Logs) error { return nil }),
		Traces:   nil,
	})
	s.buffer.limit = 1

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer(
		grpc.InTapHandle(s.tapAdmit),
		grpc.UnaryInterceptor(s.limitUnary),
	)
	plogotlp.RegisterGRPCServer(srv, &logsGRPC{s: s})
	go func() { _ = srv.Serve(lis) }()
	defer srv.Stop()

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ld := plog.NewLogs()
	ld.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords().AppendEmpty().Body().SetStr("x")
	_, err = plogotlp.NewGRPCClient(conn).Export(ctx, plogotlp.NewExportRequestFromLogs(ld))
	if err == nil {
		t.Fatal("a push was accepted with an exhausted buffer budget")
	}
	st, ok := status.FromError(err)
	if !ok || st.Code() != codes.ResourceExhausted {
		t.Fatalf("status = %v, want ResourceExhausted", err)
	}
	found := false
	for _, d := range st.Details() {
		if _, ok := d.(*errdetails.RetryInfo); ok {
			found = true
		}
	}
	if !found {
		t.Fatal("no RetryInfo detail: ResourceExhausted alone reads as permanent, and conformant senders drop the batch")
	}
}

// The reservation is taken before the message is read and handed to the count
// bound once it is decoded. A leak would shed every later push, so it must
// return to zero after success, after an application error, and after a stream
// abandoned before the interceptor.
func TestGRPCReservationIsAlwaysReleased(t *testing.T) {
	var heldDuringForward atomic.Int64
	var s *Server
	s = NewServer(ServerConfig{
		Enricher: newEnricher(newMeta(), MetricsAuto),
		Exporter: exporterFunc(func(plog.Logs) error {
			// The message is decoded and the count bound has taken over, so the
			// reservation must be back: holding it across a slow collector's ack
			// would bound gRPC pushes by the byte budget, not
			// -ingest-max-in-flight.
			heldDuringForward.Store(s.buffer.used.Load())
			return context.DeadlineExceeded
		}),
	})
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer(
		grpc.InTapHandle(s.tapAdmit),
		grpc.UnaryInterceptor(s.limitUnary),
	)
	plogotlp.RegisterGRPCServer(srv, &logsGRPC{s: s})
	go func() { _ = srv.Serve(lis) }()
	defer srv.Stop()

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	client := plogotlp.NewGRPCClient(conn)
	ld := plog.NewLogs()
	ld.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords().AppendEmpty().Body().SetStr("x")

	for range 20 {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_, _ = client.Export(ctx, plogotlp.NewExportRequestFromLogs(ld)) // the exporter fails: an error path
		cancel()
	}
	if got := heldDuringForward.Load(); got != 0 {
		t.Errorf("%d budget bytes still reserved while forwarding: the decode-window reservation outlived the decode", got)
	}
	// Cancelled before the interceptor runs: only the context backstop can
	// return this reservation.
	for range 20 {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, _ = client.Export(ctx, plogotlp.NewExportRequestFromLogs(ld))
	}

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if s.buffer.used.Load() == 0 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("buffer budget still holds %d bytes after every RPC finished", s.buffer.used.Load())
}

// grpcTestServer wires the tap and the interceptor onto a real gRPC listener
// with a small buffer budget and a short reservation window.
func grpcTestServer(t *testing.T, limit int64, window time.Duration) (*Server, plogotlp.GRPCClient, *grpc.ClientConn) {
	t.Helper()
	s := NewServer(ServerConfig{
		Enricher: newEnricher(newMeta(), MetricsAuto),
		Exporter: exporterFunc(func(plog.Logs) error { return nil }),
	})
	s.buffer.limit = limit
	s.reserveWindow = window

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer(
		grpc.InTapHandle(s.tapAdmit),
		grpc.UnaryInterceptor(s.limitUnary),
	)
	plogotlp.RegisterGRPCServer(srv, &logsGRPC{s: s})
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return s, plogotlp.NewGRPCClient(conn), conn
}

func oneLog() plogotlp.ExportRequest {
	ld := plog.NewLogs()
	ld.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords().AppendEmpty().Body().SetStr("x")
	return plogotlp.NewExportRequestFromLogs(ld)
}

func export(t *testing.T, c plogotlp.GRPCClient) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := c.Export(ctx, oneLog())
	return err
}

// The reservation is taken on the HEADERS frame, so a peer can take one by
// opening a stream and doing nothing. The interceptor never runs, the stream
// context ends only when the peer chooses, and MaxConnectionIdle ignores a
// connection with an open stream. So the reservation must expire on a clock
// the sender does not hold, or a few such streams shed all ingest.
func TestGRPCHeadersOnlyStreamsDoNotPinTheBudget(t *testing.T) {
	const window = 300 * time.Millisecond
	s, client, conn := grpcTestServer(t, 4*maxIngestGRPCMessage, window)

	if err := export(t, client); err != nil {
		t.Fatalf("warm-up push: %v", err) // also establishes the connection
	}

	// Enough headers-only streams to exhaust the budget, never written to and
	// never closed.
	ctx := t.Context()
	streams := make([]grpc.ClientStream, 0, 4)
	for i := range 4 {
		st, err := conn.NewStream(ctx, &grpc.StreamDesc{ServerStreams: true, ClientStreams: true},
			"/opentelemetry.proto.collector.logs.v1.LogsService/Export")
		if err != nil {
			t.Fatalf("open stream %d: %v", i, err)
		}
		streams = append(streams, st)
	}

	pinned := false
	for range 50 {
		if s.buffer.used.Load() == s.buffer.limit {
			pinned = true
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !pinned {
		t.Fatalf("the headers-only streams never took the budget (used=%d limit=%d): this test proves nothing",
			s.buffer.used.Load(), s.buffer.limit)
	}

	// After the window the bytes come back and the listener serves again.
	deadline := time.Now().Add(10 * window)
	for s.buffer.used.Load() != 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if got := s.buffer.used.Load(); got != 0 {
		t.Fatalf("%d budget bytes still pinned %v after the reservation window: streams that send nothing hold the receiver hostage",
			got, 10*window)
	}
	if err := export(t, client); err != nil {
		t.Fatalf("honest push after the reclaim: %v", err)
	}

	// The reaped RPCs must be over: a reservation released while grpc-go still
	// waits for the message would leave the decode unaccounted for.
	for i, st := range streams {
		done := make(chan error, 1)
		go func() { done <- st.RecvMsg(new(plogotlp.ExportResponse)) }()
		select {
		case err := <-done:
			if err == nil {
				t.Errorf("stream %d: a push that never sent a message succeeded", i)
			}
		case <-time.After(5 * time.Second):
			t.Errorf("stream %d is still open after its reservation was reclaimed: the decode window outlives the budget that accounts for it", i)
		}
	}
}

// The reclaim must be exclusive with the handover: a message landing as the
// window elapses may be refused or served, but the budget must not go
// negative, double-release or drift.
func TestGRPCReserveWindowRacesTheHandoverSafely(t *testing.T) {
	var served, refused atomic.Int64
	// From "always reclaims" to "never reclaims", so both orderings occur.
	for _, window := range []time.Duration{time.Nanosecond, 50 * time.Microsecond, 500 * time.Microsecond, 5 * time.Millisecond, 100 * time.Millisecond} {
		s, client, _ := grpcTestServer(t, 64*maxIngestGRPCMessage, window)
		var wg sync.WaitGroup
		for range 8 {
			wg.Go(func() {
				for range 25 {
					if err := export(t, client); err != nil {
						refused.Add(1) // reclaimed: legitimate here
					} else {
						served.Add(1)
					}
				}
			})
		}
		wg.Wait()

		settled := false
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			got := s.buffer.used.Load()
			if got < 0 {
				t.Fatalf("window %v: budget went negative (%d): a reservation was released twice", window, got)
			}
			if got == 0 {
				settled = true
				break
			}
			time.Sleep(20 * time.Millisecond)
		}
		if !settled {
			t.Fatalf("window %v: budget did not settle at zero: %d", window, s.buffer.used.Load())
		}
	}
	t.Logf("%d served, %d reclaimed mid-flight across the sweep", served.Load(), refused.Load())
	if served.Load() == 0 {
		t.Error("no push was ever served: the window is reclaiming everything, so nothing raced the handover")
	}
	if refused.Load() == 0 {
		t.Error("no push was ever reclaimed mid-flight: the window never fired, so nothing raced the handover")
	}
}

// The buffer budget must scale with a raised MaxRecvBytes, or it leaves room
// for fewer than four reservations, and past 4x the HTTP cap for none.
func TestMaxRecvBytesScalesCapAndBudget(t *testing.T) {
	def := NewServer(ServerConfig{})
	if def.grpcMaxRecv != maxIngestGRPCMessage || def.buffer.limit != maxBufferBytes {
		t.Fatalf("defaults: grpcMaxRecv=%d budget=%d", def.grpcMaxRecv, def.buffer.limit)
	}
	raised := NewServer(ServerConfig{MaxRecvBytes: 40 << 20})
	if raised.grpcMaxRecv != 40<<20 {
		t.Fatalf("grpcMaxRecv = %d, want 40 MiB", raised.grpcMaxRecv)
	}
	if raised.buffer.limit != 4*(40<<20) {
		t.Fatalf("budget = %d, want 4x the raised cap", raised.buffer.limit)
	}
	// A small cap must not shrink what the HTTP arm may buffer.
	small := NewServer(ServerConfig{MaxRecvBytes: 1 << 20})
	if small.buffer.limit != maxBufferBytes {
		t.Fatalf("budget = %d, want the %d floor", small.buffer.limit, int64(maxBufferBytes))
	}
}

// A push over gRPC's 4 MiB default is accepted once MaxRecvBytes covers it,
// and refused by a default-capped server.
func TestMaxRecvBytesAdmitsLargePush(t *testing.T) {
	big := plog.NewLogs()
	big.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords().AppendEmpty().
		Body().SetStr(strings.Repeat("x", 5<<20))

	push := func(s *Server) error {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		srv := grpc.NewServer(
			grpc.MaxRecvMsgSize(s.grpcMaxRecv), // Run's wiring
			grpc.InTapHandle(s.tapAdmit),
			grpc.UnaryInterceptor(s.limitUnary),
		)
		plogotlp.RegisterGRPCServer(srv, &logsGRPC{s: s})
		go func() { _ = srv.Serve(lis) }()
		defer srv.Stop()
		conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = conn.Close() }()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, err = plogotlp.NewGRPCClient(conn).Export(ctx, plogotlp.NewExportRequestFromLogs(big))
		return err
	}

	raised := NewServer(ServerConfig{
		Enricher:     newEnricher(newMeta(), MetricsAuto),
		Exporter:     exporterFunc(func(plog.Logs) error { return nil }),
		MaxRecvBytes: 8 << 20,
	})
	if err := push(raised); err != nil {
		t.Fatalf("5 MiB push refused by an 8 MiB cap: %v", err)
	}

	def := NewServer(ServerConfig{
		Enricher: newEnricher(newMeta(), MetricsAuto),
		Exporter: exporterFunc(func(plog.Logs) error { return nil }),
	})
	err := push(def)
	if st, ok := status.FromError(err); !ok || st.Code() != codes.ResourceExhausted {
		t.Fatalf("5 MiB push against the default cap: err = %v, want ResourceExhausted", err)
	}
}

// A body already over the cap must not be grown into: the read has its limit+1
// bytes of evidence, and doubling the buffer would allocate about twice the
// cap, beyond what the byte budget charged, for a body that is refused.
func TestOverCapBodyIsNotGrownIntoBeforeItIsRefused(t *testing.T) {
	const limit = 1 << 20
	// Every shape that reaches the growth branch over the cap: a declaration
	// that trims the last step onto limit+1, an over-cap declaration (clamped
	// to limit), and none.
	for _, hint := range []int64{limit, limit * 8, 0} {
		src := io.LimitReader(neverEnding{}, limit+1) // exactly what bodyReader.Read offers
		buf, err := readAllCapped(src, hint, limit)
		if err != nil {
			t.Fatalf("hint %d: %v", hint, err)
		}
		// The over-cap evidence has to come back, or the caller's refusal does
		// not fire.
		if int64(len(buf)) <= limit {
			t.Fatalf("hint %d: read %d bytes, want the limit+1 that proves the body is over the cap",
				hint, len(buf))
		}
		// One granule of slack over the evidence.
		if max := int64(limit) + budgetGranule; int64(cap(buf)) > max {
			t.Errorf("hint %d: buffer capacity %d (%.2f MiB) for a body that is refused anyway; "+
				"growth past the cap buys nothing and costs a full copy of what is already held",
				hint, cap(buf), float64(cap(buf))/(1<<20))
		}
	}
}

// neverEnding fills every read, so only the LimitReader cuts the body.
type neverEnding struct{}

func (neverEnding) Read(p []byte) (int, error) { return len(p), nil }
