// SPDX-License-Identifier: MIT

package otlpexport

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JohanLindvall/diskqueue"

	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/internal/testsupport"
)

// failSender always rejects with a fixed error and counts the attempts.
type failSender struct {
	err      error
	attempts atomic.Int64
	mu       sync.Mutex
	ok       []string
}

func (f *failSender) ExportLogs(_ context.Context, _ plog.Logs) error {
	f.attempts.Add(1)
	return f.err
}

func (f *failSender) ExportMetrics(_ context.Context, md pmetric.Metrics) error {
	f.attempts.Add(1)
	if f.err != nil {
		return f.err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.ok = append(f.ok, md.ResourceMetrics().At(0).ScopeMetrics().At(0).Metrics().At(0).Name())
	return nil
}

// The statuses and codes a real collector returns. Auth failures and 404 are
// deliberately transient.
func TestIsPermanentClassification(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"http 400 bad payload", &HTTPStatusError{Code: 400}, true},
		{"http 413 too large", &HTTPStatusError{Code: 413}, true},
		{"http 415 media type", &HTTPStatusError{Code: 415}, true},
		{"http 401 rotating token", &HTTPStatusError{Code: 401}, false},
		{"http 403", &HTTPStatusError{Code: 403}, false},
		{"http 404 collector rollout", &HTTPStatusError{Code: http.StatusNotFound}, false},
		{"http 429 throttled", &HTTPStatusError{Code: 429}, false},
		{"http 502", &HTTPStatusError{Code: 502}, false},
		{"http 503", &HTTPStatusError{Code: 503}, false},
		// The OTLP/HTTP twin of gRPC Unimplemented: this signal has no
		// pipeline. Transient, it would loop forever.
		{"http 501 not implemented", &HTTPStatusError{Code: 501}, true},
		{"grpc InvalidArgument", status.Error(codes.InvalidArgument, "bad"), true},
		{"grpc Unimplemented", status.Error(codes.Unimplemented, "no logs pipeline"), true},
		// grpc-go synthesizes this Unimplemented from a proxy's plain HTTP 404,
		// and 404 is transient on both protocols.
		// TestGRPC404FromANonGRPCProxyIsTransient pins the wording against a
		// real peer.
		{"grpc 404 from a non-gRPC proxy", status.Error(codes.Unimplemented,
			`unexpected HTTP status code received from server: 404 (Not Found); transport: received unexpected content-type "text/html"`), false},
		// The trace tier wraps the hop's error with the shard's name.
		{"wrapped grpc 404 from a non-gRPC proxy", fmt.Errorf("service-graph shard sg-1: %w", status.Error(codes.Unimplemented,
			`unexpected HTTP status code received from server: 404 (Not Found); transport: received unexpected content-type "text/html"`)), false},
		{"wrapped grpc Unimplemented", fmt.Errorf("service-graph shard sg-1: %w", status.Error(codes.Unimplemented, "no traces pipeline")), true},
		{"grpc Unimplemented quoting a 404", status.Error(codes.Unimplemented,
			"no pipeline: unexpected HTTP status code received from server: 404 (Not Found)"), true},
		{"grpc Unavailable", status.Error(codes.Unavailable, "down"), false},
		{"grpc ResourceExhausted", status.Error(codes.ResourceExhausted, "message larger than max"), false},
		{"grpc Unauthenticated", status.Error(codes.Unauthenticated, "token"), false},
		{"grpc DeadlineExceeded", status.Error(codes.DeadlineExceeded, "timeout"), false},
		{"plain error", errors.New("dial tcp: connection refused"), false},
		{"spool full", diskqueue.ErrFull, false},
	}
	for _, tc := range cases {
		if got := IsPermanent(tc.err); got != tc.want {
			t.Errorf("%s: IsPermanent = %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestJoinErrsClassification(t *testing.T) {
	bad, grpcBad := &HTTPStatusError{Code: 400, Body: "bad\npayload"}, status.Error(codes.InvalidArgument, "malformed")
	down, grpcDown := errors.New("connection refused"), status.Error(codes.Unavailable, "down")
	for _, tc := range []struct {
		name string
		errs []error
		want string
	}{
		{"none", nil, "ok"},
		{"all delivered", []error{nil, nil}, "ok"},
		{"one permanent beside a success", []error{nil, bad}, "permanent"},
		{"one transient beside a success", []error{down, nil}, "transient"},
		{"all permanent", []error{bad, grpcBad}, "permanent"},
		{"all transient", []error{down, grpcDown}, "transient"},
		{"permanent then transient", []error{bad, down}, "transient"},
		{"transient then permanent", []error{grpcDown, grpcBad}, "transient"},
		{"mixed failure nested beside a permanent one", []error{JoinErrs([]error{bad, down}), grpcBad}, "transient"},
	} {
		err := JoinErrs(tc.errs)
		if got := Class(err); got != tc.want {
			t.Errorf("%s: Class(%v) = %q, want %q", tc.name, err, got, tc.want)
		}
	}

	if got := JoinErrs([]error{nil, bad}); got != error(bad) {
		t.Errorf("a lone failure came back as %v, want it unchanged", got)
	}
	for _, errs := range [][]error{{bad, down}, {bad, grpcBad}, {down, bad}} {
		if isPartlyDelivered(JoinErrs(errs)) {
			t.Errorf("JoinErrs(%v) claims a partial delivery", errs)
		}
		errs[0] = MarkPartlyDelivered(errs[0])
		if err := JoinErrs(errs); !isPartlyDelivered(err) {
			t.Errorf("JoinErrs(%v) lost the partial delivery", errs)
		}
	}
	for _, errs := range [][]error{{bad, grpcBad}, {bad, down}} {
		msg := JoinErrs(errs).Error()
		if strings.Contains(msg, "\n") {
			t.Errorf("the message spans lines, and it reaches an HTTP body and a gRPC status: %q", msg)
		}
		for _, err := range errs {
			if !strings.Contains(msg, strings.ReplaceAll(err.Error(), "\n", " ")) {
				t.Errorf("the message %q does not name %v", msg, err)
			}
		}
	}
}

// A rejection classified transient (a payload over the collector's gRPC receive
// limit is a retryable ResourceExhausted) must not circle the spool forever. It
// is dropped and counted once it keeps failing while the collector accepts
// other batches, which tells poison from an outage.
func TestPoisonBatchIsDroppedOnceCollectorTakesOthers(t *testing.T) {
	send := &selectiveSender{reject: "huge", err: status.Error(codes.ResourceExhausted, "grpc: received message larger than max")}
	dir := t.TempDir()
	ls, err := OpenBuffer(dir+"/logs", 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ls.Close() }()
	ms, err := OpenBuffer(dir+"/metrics", 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ms.Close() }()
	b := NewBuffered(send, ls, ms, nil, time.Millisecond, nil)

	if err := b.ExportMetrics(context.Background(), metricsWith("huge")); err != nil {
		t.Fatal(err)
	}
	before := obs.BufferDroppedBatches.WithLabelValues("metrics").Value()

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel() // stop Run BEFORE the queue Closes deferred above; t.Context() alone ends after them
	go b.Run(ctx)

	// Good data behind it, produced continuously: every failed lap needs fresh
	// evidence that the collector is accepting other batches.
	done := make(chan struct{})
	defer close(done)
	go func() {
		for {
			select {
			case <-done:
				return
			default:
			}
			_ = b.ExportMetrics(context.Background(), metricsWith("good"))
			time.Sleep(2 * time.Millisecond)
		}
	}()

	testsupport.WaitFor(t, "poison batch dropped and counted", func() bool {
		return obs.BufferDroppedBatches.WithLabelValues("metrics").Value()-before == 1
	})
	if got := send.delivered(); got < 3 {
		t.Errorf("delivered %d good batches, want the collector to have kept accepting them", got)
	}
}

// In an outage every batch fails exactly like a poison one, so nothing may be
// dropped while nothing at all is getting through.
func TestOutageNeverDropsBufferedData(t *testing.T) {
	send := &failSender{err: status.Error(codes.Unavailable, "collector down")}
	dir := t.TempDir()
	ls, err := OpenBuffer(dir+"/logs", 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ls.Close() }()
	ms, err := OpenBuffer(dir+"/metrics", 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ms.Close() }()
	b := NewBuffered(send, ls, ms, nil, time.Millisecond, nil)

	for range 3 {
		if err := b.ExportMetrics(context.Background(), metricsWith("data")); err != nil {
			t.Fatal(err)
		}
	}
	before := obs.BufferDroppedBatches.WithLabelValues("metrics").Value()
	queued := ms.stats().BacklogBytes

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel() // stop Run BEFORE the queue Closes deferred above; t.Context() alone ends after them
	go b.Run(ctx)

	// Past the per-batch budget (maxDrainCycles cycles x stuckAfterAttempts
	// sends): if an outage could exhaust it, the data would be gone by now.
	const past = maxDrainCycles*stuckAfterAttempts + 1
	deadline := time.Now().Add(15 * time.Second)
	for send.attempts.Load() < past && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if got := send.attempts.Load(); got < past {
		t.Fatalf("only %d attempts; test did not exercise the retry loop past the budget (%d)", got, past)
	}
	if got := obs.BufferDroppedBatches.WithLabelValues("metrics").Value() - before; got != 0 {
		t.Errorf("dropped %v batches during an outage; buffered data must never be given up on "+
			"while the collector is accepting nothing", got)
	}
	if ms.stats().BacklogBytes < queued {
		t.Errorf("spool shrank from %d to %d bytes during an outage: data was discarded", queued, ms.stats().BacklogBytes)
	}
}

// selectiveSender accepts every batch except the one it is told to reject.
type selectiveSender struct {
	reject string
	err    error
	mu     sync.Mutex
	ok     []string
}

func (s *selectiveSender) ExportLogs(_ context.Context, _ plog.Logs) error { return nil }

func (s *selectiveSender) ExportMetrics(_ context.Context, md pmetric.Metrics) error {
	name := md.ResourceMetrics().At(0).ScopeMetrics().At(0).Metrics().At(0).Name()
	if name == s.reject {
		return s.err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ok = append(s.ok, name)
	return nil
}

func (s *selectiveSender) delivered() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.ok)
}

// A permanently rejected batch must not block the batches behind it.
func TestPermanentRejectionDoesNotBlockQueue(t *testing.T) {
	send := &fakeSender{}
	b, ls, ms := openBuffer(t, t.TempDir(), send, 0)
	defer func() { _ = ls.Close() }()
	defer func() { _ = ms.Close() }()
	_ = b
	if err := ms.add([]byte("not protobuf")); err != nil {
		t.Fatal(err)
	}
	if err := b.ExportMetrics(context.Background(), metricsWith("cpu")); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel() // stop Run BEFORE the queue Closes deferred above; t.Context() alone ends after them
	go b.Run(ctx)
	testsupport.WaitFor(t, "the batch behind the poison frame", func() bool { return len(send.gotMetrics()) == 1 })
}
