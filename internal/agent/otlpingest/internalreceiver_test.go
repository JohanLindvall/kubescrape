// SPDX-License-Identifier: MIT

package otlpingest

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	mathrand "math/rand"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/klauspost/compress/gzip"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/tap"

	"github.com/JohanLindvall/kubescrape/internal/agent/otlpexport"
	"github.com/JohanLindvall/kubescrape/internal/bearer"
	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/internal/testsupport"
)

// tokenSet is a fixed accept set, whose two views may differ.
type tokenSet struct{ tokens, cached []string }

func (s tokenSet) Tokens() []string { return s.tokens }
func (s tokenSet) Cached() []string { return s.cached }

var testTokens = tokenSet{tokens: []string{"s3cr3t"}, cached: []string{"s3cr3t"}}

// runInternalReceiver serves cfg until the test ends and returns once it is ready.
// Tokens, Consume and Logger have defaults that accept, ignore and discard.
func runInternalReceiver(t *testing.T, cfg InternalConfig) *InternalReceiver {
	t.Helper()
	if cfg.Tokens == nil {
		cfg.Tokens = testTokens
	}
	if cfg.Consume == nil {
		cfg.Consume = func(context.Context, ptrace.Traces) error { return nil }
	}
	cfg.Logger = slog.New(slog.DiscardHandler)
	ready := make(chan struct{})
	cfg.Ready = func() { close(ready) }
	r := NewInternalReceiver(cfg)
	runUntilCleanup(t, r.Run, ready)
	return r
}

// runUntilCleanup runs a receiver until the test ends and returns once it is ready.
// Run must then return nil.
func runUntilCleanup(t *testing.T, run func(context.Context) error, ready <-chan struct{}) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	errc := make(chan error, 1)
	go func() { errc <- run(ctx) }()
	select {
	case <-ready:
	case err := <-errc:
		cancel()
		t.Fatalf("receiver stopped before it was ready: %v", err)
	case <-time.After(5 * time.Second):
		cancel()
		t.Fatal("the receiver never became ready")
	}
	t.Cleanup(func() {
		cancel()
		if err := <-errc; err != nil {
			t.Errorf("Run returned %v on a cancelled shutdown, want nil", err)
		}
	})
}

func oneTrace() ptrace.Traces {
	td := ptrace.NewTraces()
	td.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Spans().AppendEmpty().SetName("ok")
	return td
}

// The auth tap runs on grpc-go's frame-read goroutine with the transport's mutex
// held, so blocking on the token mount would freeze every stream on the
// connection. The mount is a FIFO with no writer, where open(2) hangs, and the
// clock is stepped so that a refresh is due.
func TestInternalReceiverAuthTapNeverReadsTheTokenFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(path, []byte("s3cr3t\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	now := time.Now()
	clock := func() time.Time { mu.Lock(); defer mu.Unlock(); return now }
	log := slog.New(slog.DiscardHandler)
	tok, err := bearer.NewRotating(path, log, bearer.WithClock(clock))
	if err != nil {
		t.Fatal(err)
	}
	// Only after the initial, fatal read.
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := syscall.Mkfifo(path, 0o600); err != nil {
		t.Skipf("mkfifo unsupported here: %v", err)
	}
	// Release a reader parked in open(2).
	t.Cleanup(func() {
		if f, err := os.OpenFile(path, os.O_WRONLY|syscall.O_NONBLOCK, 0); err == nil {
			_ = f.Close()
		}
	})
	mu.Lock()
	now = now.Add(10 * time.Second) // past bearer.DefaultRefreshInterval
	mu.Unlock()

	rcv := NewInternalReceiver(InternalConfig{Tokens: tok, Logger: log})
	type verdict struct {
		ctx context.Context
		err error
	}
	done := make(chan verdict, 1)
	go func() {
		info := &tap.Info{Header: metadata.Pairs("authorization", "Bearer s3cr3t")}
		ctx, err := rcv.authTap(context.Background(), info)
		done <- verdict{ctx, err}
	}()
	select {
	case v := <-done:
		if v.err != nil || v.ctx == nil {
			t.Fatalf("authTap refused the current token while the mount was wedged: ctx=%v err=%v", v.ctx, v.err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("authTap blocked on the token file: the gRPC tap must answer from the cached accept set and never read the mount on the transport's goroutine")
	}

	// Returning in time is not enough: Tokens parks its read on another goroutine
	// after a grace the tap must not pay. Opening the write end without blocking
	// succeeds only if such a read has started. Polled, as it runs on its own
	// goroutine.
	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) {
		if f, err := os.OpenFile(path, os.O_WRONLY|syscall.O_NONBLOCK, 0); err == nil {
			_ = f.Close()
			t.Fatal("authTap started a read of the token file: the tap must read the cached set (Rotating.Cached) and leave the refresh to Rotating.Run")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// authUnary would refuse these too, but only once the message is in memory.
func TestInternalReceiverAuthTapRefusesBadCredentials(t *testing.T) {
	rcv := NewInternalReceiver(InternalConfig{Tokens: tokenSet{cached: []string{"s3cr3t"}}, Logger: slog.New(slog.DiscardHandler)})
	for name, info := range map[string]*tap.Info{
		"no info":     nil,
		"no token":    {},
		"wrong token": {Header: metadata.Pairs("authorization", "Bearer wrong")},
	} {
		before := obs.ServiceGraphUnauthorized.Value()
		if _, err := rcv.authTap(context.Background(), info); status.Code(err) != codes.Unauthenticated {
			t.Errorf("%s: authTap = %v, want Unauthenticated", name, err)
		}
		if d := obs.ServiceGraphUnauthorized.Value() - before; d != 1 {
			t.Errorf("%s: counted %v refusals, want 1", name, d)
		}
	}
}

// A token can leave the accept set between the tap and the interceptor. The tap
// passed such a push, so only the interceptor counts it.
func TestInternalReceiverPushRefusedAfterTheTapIsCountedOnce(t *testing.T) {
	addr := testsupport.FreeAddr(t)
	runInternalReceiver(t, InternalConfig{
		GRPCAddr: addr, MaxRecvBytes: 1 << 20,
		Tokens: tokenSet{cached: []string{"s3cr3t"}, tokens: []string{"rotated"}},
	})
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()

	before := obs.ServiceGraphUnauthorized.Value()
	ctx, cancel := context.WithTimeout(metadata.AppendToOutgoingContext(t.Context(), "authorization", "Bearer s3cr3t"), 10*time.Second)
	defer cancel()
	_, err = ptraceotlp.NewGRPCClient(conn).Export(ctx, ptraceotlp.NewExportRequestFromTraces(oneTrace()))
	if status.Code(err) != codes.Unauthenticated {
		t.Fatalf("Export = %v, want Unauthenticated", err)
	}
	if d := obs.ServiceGraphUnauthorized.Value() - before; d != 1 {
		t.Errorf("counted %v refusals, want 1", d)
	}
}

// A shard's exporter against a sibling's receiver, on both transports. An
// unauthenticated push must reach neither the owner chain nor an ack: this port's
// input is final, so its resource attributes are never corrected.
func TestInternalReceiverAuthenticatesAndPairs(t *testing.T) {
	dir := t.TempDir()
	tokenPath := filepath.Join(dir, "token")
	if err := os.WriteFile(tokenPath, []byte("s3cr3t\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	wrongPath := filepath.Join(dir, "wrong")
	if err := os.WriteFile(wrongPath, []byte("not-it"), 0o600); err != nil {
		t.Fatal(err)
	}
	log := slog.New(slog.DiscardHandler)
	tok, err := bearer.NewRotating(tokenPath, log)
	if err != nil {
		t.Fatal(err)
	}

	var spans atomic.Int64
	ready := make(chan struct{})
	grpcAddr, httpAddr := testsupport.FreeAddr(t), testsupport.FreeAddr(t)
	rcv := NewInternalReceiver(InternalConfig{
		GRPCAddr:     grpcAddr,
		HTTPAddr:     httpAddr,
		MaxRecvBytes: 1 << 20,
		Tokens:       tok,
		Consume: func(_ context.Context, td ptrace.Traces) error {
			spans.Add(int64(td.SpanCount()))
			return nil
		},
		Ready:  sync.OnceFunc(func() { close(ready) }),
		Logger: log,
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	errc := make(chan error, 1)
	go func() { errc <- rcv.Run(ctx) }()
	select {
	case <-ready:
	case err := <-errc:
		t.Fatalf("receiver stopped before it was ready: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("the receiver never became ready")
	}

	send := func(t *testing.T, endpoint, protocol, token string) error {
		t.Helper()
		c, err := otlpexport.New(otlpexport.Config{
			Endpoint: endpoint, Protocol: protocol, Insecure: true,
			BearerTokenFile: token, Compression: "gzip", Timeout: 5 * time.Second,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = c.Close() }()
		return c.ExportTraces(ctx, oneTrace())
	}

	unauthorized := obs.ServiceGraphUnauthorized.Value()
	if err := send(t, grpcAddr, "grpc", tokenPath); err != nil {
		t.Fatalf("an authenticated gRPC forward failed: %v", err)
	}
	if err := send(t, "http://"+httpAddr, "http", tokenPath); err != nil {
		t.Fatalf("an authenticated HTTP forward failed: %v", err)
	}
	if got := spans.Load(); got != 2 {
		t.Fatalf("pairing store saw %d spans, want 2 (one per transport)", got)
	}

	if d := obs.ServiceGraphUnauthorized.Value() - unauthorized; d != 0 {
		t.Errorf("the authenticated pushes counted %v refusals, want 0", d)
	}

	for _, tc := range []struct{ name, endpoint, protocol, token string }{
		{"gRPC, wrong token", grpcAddr, "grpc", wrongPath},
		{"HTTP, wrong token", "http://" + httpAddr, "http", wrongPath},
		{"gRPC, no token", grpcAddr, "grpc", ""},
		{"HTTP, no token", "http://" + httpAddr, "http", ""},
	} {
		before := obs.ServiceGraphUnauthorized.Value()
		if err := send(t, tc.endpoint, tc.protocol, tc.token); err == nil {
			t.Errorf("%s: the push was accepted", tc.name)
		}
		if d := obs.ServiceGraphUnauthorized.Value() - before; d != 1 {
			t.Errorf("%s: counted %v refusals, want 1", tc.name, d)
		}
	}
	if got := spans.Load(); got != 2 {
		t.Fatalf("a rejected push reached the pairing store (%d spans)", got)
	}

	cancel()
	select {
	case err := <-errc:
		if err != nil {
			t.Fatalf("Run returned %v on a cancelled shutdown, want nil", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return after the context was cancelled")
	}
}

// An over-cap gzip body must answer 413 and not fail decompression as a malformed
// 400. The sending shard drops the batch on either, but only a 413 makes it report
// the size limit to change (otlpexport.Diagnose).
func TestInternalReceiverHTTPOversizedGzipIs413(t *testing.T) {
	const limit = 1 << 20
	addr := testsupport.FreeAddr(t)
	runInternalReceiver(t, InternalConfig{HTTPAddr: addr, MaxRecvBytes: limit})

	post := func(body []byte) int {
		t.Helper()
		req, err := http.NewRequest(http.MethodPost, "http://"+addr+"/v1/traces", bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/x-protobuf")
		req.Header.Set("Content-Encoding", "gzip")
		req.Header.Set("Authorization", "Bearer s3cr3t")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("post: %v", err)
		}
		defer func() { _ = resp.Body.Close() }()
		return resp.StatusCode
	}

	// Incompressible, so the compressed body itself exceeds the cap.
	raw := make([]byte, limit+(1<<20))
	rnd := mathrand.New(mathrand.NewSource(1))
	_, _ = rnd.Read(raw)
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	_, _ = zw.Write(raw)
	_ = zw.Close()
	if buf.Len() <= limit {
		t.Fatalf("test payload compressed to %d bytes, below the cap", buf.Len())
	}
	if code := post(buf.Bytes()); code != http.StatusRequestEntityTooLarge {
		t.Errorf("oversized compressed body status = %d, want 413 (400 tells a kubescrape sender to drop the batch)", code)
	}

	// Zip bomb: small compressed, over the cap decompressed.
	var bomb bytes.Buffer
	zw = gzip.NewWriter(&bomb)
	_, _ = zw.Write(make([]byte, limit+2))
	_ = zw.Close()
	if code := post(bomb.Bytes()); code != http.StatusRequestEntityTooLarge {
		t.Errorf("zip-bomb status = %d, want 413", code)
	}

	// Not every read failure is a 413.
	req, _ := http.NewRequest(http.MethodPost, "http://"+addr+"/v1/traces", bytes.NewReader([]byte("x")))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer s3cr3t")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusUnsupportedMediaType {
		t.Errorf("wrong Content-Type status = %d, want 415", resp.StatusCode)
	}
}

func TestInternalReceiverWithoutAnAddressIsAnError(t *testing.T) {
	ready := false
	rcv := NewInternalReceiver(InternalConfig{MaxRecvBytes: 1 << 20, Tokens: testTokens, Ready: func() { ready = true }})
	if err := rcv.Run(t.Context()); err == nil {
		t.Error("Run without an address returned nil: the shard would receive nothing and look stopped, not broken")
	}
	if ready {
		t.Error("a receiver without a listener reported ready")
	}
}

func internalHTTPPush(t *testing.T, addr string, body []byte) (int, http.Header, string) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, "http://"+addr+"/v1/traces", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/x-protobuf")
	req.Header.Set("Authorization", "Bearer s3cr3t")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	text, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, resp.Header, string(text)
}

// The sender is a sibling shard, so the error keeps its words, which Server would
// withhold, and its class, which decides whether the application retries.
func TestInternalReceiverReturnsConsumeErrorsVerbatim(t *testing.T) {
	for _, tc := range []struct {
		name     string
		err      error
		text     string
		wantHTTP int
		wantGRPC codes.Code
	}{
		{"permanent", status.Error(codes.InvalidArgument, "collector-a:4317 refused it"), "collector-a:4317 refused it", http.StatusBadRequest, codes.InvalidArgument},
		{"transient", errors.New("collector-a:4317 unreachable"), "collector-a:4317 unreachable", http.StatusServiceUnavailable, codes.Unavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			grpcAddr, httpAddr := testsupport.FreeAddr(t), testsupport.FreeAddr(t)
			runInternalReceiver(t, InternalConfig{
				GRPCAddr: grpcAddr, HTTPAddr: httpAddr, MaxRecvBytes: 1 << 20,
				Consume: func(context.Context, ptrace.Traces) error { return tc.err },
			})
			body, err := ptraceotlp.NewExportRequestFromTraces(oneTrace()).MarshalProto()
			if err != nil {
				t.Fatal(err)
			}
			if code, _, text := internalHTTPPush(t, httpAddr, body); code != tc.wantHTTP || !strings.Contains(text, tc.text) {
				t.Errorf("HTTP = %d %q, want %d with %q", code, text, tc.wantHTTP, tc.text)
			}
			conn, err := grpc.NewClient(grpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = conn.Close() }()
			ctx, cancel := context.WithTimeout(metadata.AppendToOutgoingContext(t.Context(), "authorization", "Bearer s3cr3t"), 10*time.Second)
			defer cancel()
			_, err = ptraceotlp.NewGRPCClient(conn).Export(ctx, ptraceotlp.NewExportRequestFromTraces(oneTrace()))
			if st := status.Convert(err); st.Code() != tc.wantGRPC || st.Message() != tc.text {
				t.Errorf("gRPC = %v %q, want %v %q", st.Code(), st.Message(), tc.wantGRPC, tc.text)
			}
		})
	}
}

// Unlike Server, which acks an empty push itself.
func TestInternalReceiverPassesAnEmptyPayloadOn(t *testing.T) {
	addr := testsupport.FreeAddr(t)
	var consumed atomic.Int64
	runInternalReceiver(t, InternalConfig{
		HTTPAddr: addr, MaxRecvBytes: 1 << 20,
		Consume: func(context.Context, ptrace.Traces) error { consumed.Add(1); return nil },
	})
	if code, _, text := internalHTTPPush(t, addr, nil); code != http.StatusOK {
		t.Errorf("empty push = %d %q, want 200", code, text)
	}
	if got := consumed.Load(); got != 1 {
		t.Errorf("Consume ran %d times, want 1", got)
	}
}

// The refusal counter is for the unauthenticated application ports of the same
// process.
func TestInternalReceiverDoesNotCountAMalformedBody(t *testing.T) {
	addr := testsupport.FreeAddr(t)
	runInternalReceiver(t, InternalConfig{HTTPAddr: addr, MaxRecvBytes: 1 << 20})
	before := snapshotRejects()
	if code, _, text := internalHTTPPush(t, addr, []byte{0x0a, 0x05}); code != http.StatusBadRequest || text != "malformed OTLP traces payload\n" {
		t.Errorf("malformed push = %d %q, want 400 naming it malformed", code, text)
	}
	for _, r := range bodyRejectReasons {
		if got := bodyRejectCount(r); got != before[r] {
			t.Errorf("a malformed internal push moved kubescrape_ingest_body_rejected_total{reason=%q}", r)
		}
	}
}

func TestInternalReceiverHTTPChallengesABadCredential(t *testing.T) {
	addr := testsupport.FreeAddr(t)
	runInternalReceiver(t, InternalConfig{
		HTTPAddr: addr, MaxRecvBytes: 1 << 20,
		Tokens: tokenSet{tokens: []string{"other"}}, TokenSource: "the token setting",
	})
	code, hdr, text := internalHTTPPush(t, addr, nil)
	if code != http.StatusUnauthorized || text != "missing or invalid bearer token (the token setting)\n" {
		t.Errorf("answer = %d %q, want 401 naming the token source", code, text)
	}
	if got := hdr.Get("WWW-Authenticate"); got != `Bearer realm="kubescrape service-graph"` {
		t.Errorf("WWW-Authenticate = %q", got)
	}
	if got := hdr.Get("Cache-Control"); got != "no-store" {
		t.Errorf("Cache-Control = %q, want no-store", got)
	}
}
