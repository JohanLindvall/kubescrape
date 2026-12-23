// SPDX-License-Identifier: MIT

package otlpingest

// kubescrape_ingest_rejected_total means an admission bound was reached, and
// operators scale on it. A reclaimed reservation is a peer that delivered
// nothing within the decode window while the budget had room, so it must count
// on kubescrape_ingest_reserve_expired_total instead: otherwise a headers-only
// prober could drive the scaling signal for free.

import (
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"

	"github.com/JohanLindvall/kubescrape/internal/obs"
)

func TestReserveWindowExpiryIsNotAnAdmissionRejection(t *testing.T) {
	const window = 300 * time.Millisecond
	// Room for eight reservations, of which the abandoned streams take two, so
	// nothing here can be refused for want of budget.
	s, client, conn := grpcTestServer(t, 8*maxIngestGRPCMessage, window)

	if err := export(t, client); err != nil {
		t.Fatalf("warm-up push: %v", err) // also establishes the connection
	}
	before := ingestRejectedTotal()
	expiredBefore := obs.IngestReserveExpired.Value()

	ctx := t.Context()
	for i := range 2 {
		if _, err := conn.NewStream(ctx, &grpc.StreamDesc{ServerStreams: true, ClientStreams: true},
			"/opentelemetry.proto.collector.logs.v1.LogsService/Export"); err != nil {
			t.Fatalf("open stream %d: %v", i, err)
		}
	}

	// Poll the metric, since a reclaim it does not count is invisible to an
	// operator.
	deadline := time.Now().Add(10 * window)
	for obs.IngestReserveExpired.Value()-expiredBefore < 2 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if got := obs.IngestReserveExpired.Value() - expiredBefore; got < 2 {
		t.Fatalf("kubescrape_ingest_reserve_expired_total moved by %v after %v, want the two abandoned "+
			"streams: the reclaim cancels a peer's stream on an unauthenticated listener and must be "+
			"visible to Prometheus, not only to whoever reads the throttled log line", got, 10*window)
	}
	if got := ingestRejectedTotal() - before; got != 0 {
		t.Fatalf("kubescrape_ingest_rejected_total moved by %v on reclaimed decode windows; it counts pushes "+
			"refused because an admission bound was reached, and nothing here was refused", got)
	}

	if err := export(t, client); err != nil {
		t.Fatalf("honest push after the reclaim: %v", err)
	}
	if got := s.buffer.used.Load(); got != 0 {
		t.Fatalf("%d budget bytes still held after every stream was reaped", got)
	}
}

// A push shed for want of budget must count as a rejection.
func TestBudgetRefusalStillCountsAsAnAdmissionRejection(t *testing.T) {
	// One reservation's worth of budget: the second concurrent push is refused.
	s, client, conn := grpcTestServer(t, maxIngestGRPCMessage, time.Minute)
	if err := export(t, client); err != nil {
		t.Fatalf("warm-up push: %v", err)
	}
	before := ingestRejectedTotal()
	expiredBefore := obs.IngestReserveExpired.Value()

	ctx := t.Context()
	// The window is a minute, so one abandoned stream holds the whole budget.
	if _, err := conn.NewStream(ctx, &grpc.StreamDesc{ServerStreams: true, ClientStreams: true},
		"/opentelemetry.proto.collector.logs.v1.LogsService/Export"); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for s.buffer.used.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if err := export(t, client); err == nil {
		t.Fatal("a push with no budget left was served")
	}
	if got := ingestRejectedTotal() - before; got != 1 {
		t.Fatalf("kubescrape_ingest_rejected_total moved by %v, want 1 for the shed push", got)
	}
	// A shed push must not count as a reclaimed window.
	if got := obs.IngestReserveExpired.Value() - expiredBefore; got != 0 {
		t.Fatalf("kubescrape_ingest_reserve_expired_total moved by %v on a push shed for want of budget; "+
			"nothing expired here — the window is a minute", got)
	}
}

// grpc-go runs the interceptor, the only release before expiry, once the whole
// message has been received, so the window spans the upload. It must scale
// with the message cap, or raising -ingest-grpc-max-recv-bytes imposes a
// hidden minimum bit rate and reaps honest slow senders.
func TestReserveWindowScalesWithTheConfiguredMessageCap(t *testing.T) {
	base := reserveWindowFor(maxIngestGRPCMessage)
	if base != grpcReserveWindow {
		t.Errorf("the default cap changed the default window: %v, want %v", base, grpcReserveWindow)
	}
	// A lowered cap keeps the full window, or it would reap honest senders.
	if got := reserveWindowFor(maxIngestGRPCMessage / 8); got != grpcReserveWindow {
		t.Errorf("a lowered message cap shortened the window to %v; the floor is %v", got, grpcReserveWindow)
	}
	if got := reserveWindowFor(0); got != grpcReserveWindow {
		t.Errorf("an unset cap yielded %v, want the default %v", got, grpcReserveWindow)
	}

	// The rate is held constant, so 16x the message gets ~16x the time.
	big := 16 * maxIngestGRPCMessage // 64 MiB, the documented reason the flag exists
	got := reserveWindowFor(big)
	if want := 16 * grpcReserveWindow; got < want-time.Second || got > want {
		t.Errorf("reserveWindowFor(%d MiB) = %v, want about %v (the same bit rate as the default)",
			big>>20, got, want)
	}
	// The window stays bounded, since it exists to reclaim a pin.
	if got := reserveWindowFor(1 << 40); got != maxReserveWindow {
		t.Errorf("an absurd cap yielded %v, want the %v ceiling", got, maxReserveWindow)
	}

	// NewServer must wire the scaled window.
	s := NewServer(ServerConfig{MaxRecvBytes: big})
	if s.reserveWindow != got {
		t.Errorf("NewServer wired a %v window for a %d MiB message cap, want %v",
			s.reserveWindow, big>>20, got)
	}
}

// An overflowing multiply would produce a short window and reap honest
// senders.
func TestReserveWindowNeverUnderflowsOnAnAbsurdMessageCap(t *testing.T) {
	for _, recv := range []int{math.MaxInt32, math.MaxInt / 2, math.MaxInt} {
		if got := reserveWindowFor(recv); got != maxReserveWindow {
			t.Errorf("reserveWindowFor(%d) = %v, want the %v ceiling", recv, got, maxReserveWindow)
		}
	}
	if got := reserveWindowFor(-1); got != grpcReserveWindow {
		t.Errorf("reserveWindowFor(-1) = %v, want the default %v", got, grpcReserveWindow)
	}
}

// NewServer's byte budgets are multiples of the message cap, so an overflow
// would turn them off or refuse every push. The cap is clamped to gRPC's
// uint32 length prefix before anything is derived from it.
func TestAbsurdMessageCapCannotOverflowTheByteBudgets(t *testing.T) {
	for _, recv := range []int{math.MaxUint32 + 1, math.MaxInt/8 + 1, math.MaxInt} {
		s := NewServer(ServerConfig{MaxRecvBytes: recv})
		if s.grpcMaxRecv != math.MaxUint32 {
			t.Errorf("MaxRecvBytes=%d: grpcMaxRecv = %d, want the %d gRPC frame ceiling", recv, s.grpcMaxRecv, uint32(math.MaxUint32))
		}
		if s.buffer.limit < 4*int64(s.grpcMaxRecv) {
			t.Errorf("MaxRecvBytes=%d: buffer budget = %d, want at least four reservations of %d", recv, s.buffer.limit, s.grpcMaxRecv)
		}
		if s.decoded.limit < s.buffer.limit {
			t.Errorf("MaxRecvBytes=%d: decoded budget = %d, below the raw budget %d (a wrapped multiply refuses every push)",
				recv, s.decoded.limit, s.buffer.limit)
		}
		// With bytes already held, a reservation must be accounted for and never
		// wrap the counter.
		held := int64(1 << 20)
		if !s.buffer.reserve(held) {
			t.Fatalf("MaxRecvBytes=%d: the budget refused 1 MiB", recv)
		}
		if s.buffer.reserve(int64(s.grpcMaxRecv)) {
			if used := s.buffer.used.Load(); used < held {
				t.Errorf("MaxRecvBytes=%d: an admitted reservation left the budget's in-use count at %d: "+
					"it wrapped, and a wrapped counter admits everything", recv, used)
			}
			s.buffer.release(int64(s.grpcMaxRecv))
		}
		if args := fmt.Sprint(s.budgetSourceArgs()); !strings.Contains(args, "-ingest-grpc-max-recv-bytes") {
			t.Errorf("MaxRecvBytes=%d: the shed line claims the budget is at its floor: %s", recv, args)
		}
	}
}
