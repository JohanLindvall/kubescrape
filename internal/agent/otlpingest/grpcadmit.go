// SPDX-License-Identifier: MIT

package otlpingest

// gRPC admission; admit.go describes the three bounds.

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/tap"

	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// One gRPC push reserves Server.grpcMaxRecv before grpc-go reads it: the tap runs
// on the HEADERS frame, where the message size is unknown. The reservation covers
// the whole upload and the decode, and is released when the interceptor takes over.

// grpcReserveWindow bounds how long one reservation may live at the default message
// cap; reserveWindowFor scales it. Without it a peer that opens streams and sends
// nothing holds the whole budget forever: the interceptor never runs, and a
// connection with an open stream is not idle.
//
// Expiry must cancel the stream as well as release the bytes, or grpc-go could
// decode a message the budget no longer covers. The sender sees codes.Canceled,
// which is retryable. A hostile peer can still spend the budget, but must keep
// opening streams to do so.
const grpcReserveWindow = 10 * time.Second

// maxReserveWindow caps what reserveWindowFor scales to: the window must stay
// finite however large the configured message is, or it stops reclaiming pins.
const maxReserveWindow = 5 * time.Minute

// reserveWindowFor scales the window with the message cap, holding the required
// upload rate (3.4 Mbit/s) constant: a fixed window would reap honest senders of
// large messages. It is never shorter than grpcReserveWindow, so lowering the cap
// does not tighten it.
//
// Divide first and apply the ceiling before the multiply, so no configured value
// overflows into a short window.
func reserveWindowFor(recv int) time.Duration {
	if recv <= maxIngestGRPCMessage {
		return grpcReserveWindow
	}
	const perByte = int64(grpcReserveWindow) / int64(maxIngestGRPCMessage) // ns per byte
	if int64(recv) > int64(maxReserveWindow)/perByte {
		return maxReserveWindow
	}
	return time.Duration(perByte * int64(recv))
}

// reservation is one gRPC push's budget claim, returned by whichever comes first:
// the interceptor, the stream context's cancellation, or the decode window
// elapsing. A leaked one shrinks the budget for the process' life.
//
// Every path claims through the same held.Swap, so exactly one sees a non-zero
// value: no double release, and no cancel once the handler has taken over.
type reservation struct {
	b      *byteBudget
	held   atomic.Int64
	cancel context.CancelFunc
	// expired is called only by expire. nil is tolerated for tests.
	expired func()
	// timer is atomic because release can run on another goroutine before it is
	// stored; the timer then fires and finds held already zero.
	timer atomic.Pointer[time.Timer]
	// decodedKey is the request message this stream's decoded claim is filed
	// under (claimReaper). Only the RPC's own handler goroutine touches it, so
	// it needs no synchronisation.
	decodedKey any
}

// release returns the reservation without touching the stream.
func (r *reservation) release() {
	if n := r.held.Swap(0); n > 0 {
		r.b.release(n)
		if t := r.timer.Load(); t != nil {
			t.Stop()
		}
	}
}

// expire is the decode window elapsing before the message was decoded: it reclaims
// the bytes and cancels the stream.
//
// It must not count into obs.IngestRejected, which means a bound was reached: one
// headers-only prober could then drive the rate an operator scales on. It has its
// own series, obs.IngestReserveExpired.
func (r *reservation) expire() {
	if n := r.held.Swap(0); n > 0 {
		r.b.release(n)
		if r.expired != nil {
			r.expired()
		}
		r.cancel()
	}
}

type reservationKey struct{}

// tapAdmit reserves buffer budget for a gRPC push before grpc-go reads its message.
// A status returned here reaches the client with its details, so RetryInfo
// survives (TestGRPCBufferBudgetRefusalCarriesRetryInfo).
//
// It runs with the transport's mutex held, so it must not block.
func (s *Server) tapAdmit(ctx context.Context, _ *tap.Info) (context.Context, error) {
	reserve := int64(s.grpcMaxRecv)
	if !s.buffer.reserve(reserve) {
		obs.IngestRejected.WithLabelValues(shedBuffer).Inc()
		// No peer: grpc-go has not exposed the address yet.
		s.noteShed(shedBuffer, "")
		return nil, exhaustedStatus(errBufferBudget.Error())
	}
	// grpc-go reads the message through this context, so cancelling it aborts a
	// read waiting for DATA frames that never arrive.
	ctx, cancel := context.WithCancel(ctx)
	r := &reservation{b: s.buffer, cancel: cancel, expired: s.noteReserveExpired}
	r.held.Store(reserve)
	ctx = context.WithValue(ctx, reservationKey{}, r)
	// Covers RPCs that end without reaching the interceptor.
	context.AfterFunc(ctx, r.release)
	// Covers the peer that never ends the stream. Armed last: expire is a no-op
	// until held is non-zero, and release tolerates a not-yet-stored timer.
	r.timer.Store(time.AfterFunc(s.reserveWindow, r.expire))
	return ctx, nil
}

const reserveExpiryWarnEvery = time.Minute

// noteReserveExpired counts and warns about a reaped pre-decode reservation. The
// local total only puts a magnitude on the throttled line.
func (s *Server) noteReserveExpired() {
	obs.IngestReserveExpired.Inc()
	total := s.reserveExpiries.Add(1)
	if s.reserveExpiryWarns.Allow(reserveExpiryWarnEvery) {
		s.log.Warn("reclaimed a gRPC pre-decode buffer reservation and cancelled the stream: "+
			"a peer opened a stream and did not finish delivering its message inside the decode window "+
			"(a headers-only probe, or a sender slower than reservedBytes per window)",
			"window", s.reserveWindow, "reservedBytes", s.grpcMaxRecv, "total", total)
	}
}

func releaseReservation(ctx context.Context) {
	if r, ok := ctx.Value(reservationKey{}).(*reservation); ok {
		r.release()
	}
}

// limitUnary settles the push's decoded claim, applies the count bound, and
// releases the pre-decode reservation.
//
// The slot must be taken before the reservation is released: the message is
// already decoded, and in between it would be charged to nothing.
func (s *Server) limitUnary(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	switch n := s.claims.take(req); {
	case n == claimRefused:
		// Nothing was decoded, so the reservation has nothing left to cover.
		releaseReservation(ctx)
		s.noteShed(shedDecoded, grpcPeerAddr(ctx))
		return nil, exhaustedStatus(errDecodedBudget.Error())
	case n > 0:
		defer s.decoded.release(n)
	}
	if !s.acquire() {
		s.noteShed(shedInFlight, grpcPeerAddr(ctx))
		return nil, exhaustedStatus(errInFlight.Error())
	}
	defer s.release()
	releaseReservation(ctx)
	return handler(ctx, req)
}

// decodedClaims carries each gRPC push's decoded charge from the codec, which takes
// it before the decode, to the interceptor, which releases it when the handler
// returns or answers the refusal. It is keyed by the message's identity, the only
// thing the two share: the codec gets no context.
//
// The codec never refuses itself: grpc-go turns its errors into codes.Internal,
// which senders read as permanent. An over-budget message is left undecoded and
// filed as claimRefused, and the interceptor answers retryably.
//
// The interceptor may never run (a peer that cancels after its message, or sends
// a second one), so claimReaper returns whatever is left when the RPC ends, and a
// failed decode returns its own claim (abandonDecode). A leaked claim would hold
// its budget and the decoded request for the process' life.
type decodedClaims struct {
	mu sync.Mutex
	m  map[any]int64
}

const claimRefused = -1

// put files n (bytes charged, or claimRefused) under v. A second message decoded
// into the same request must add to the charge already filed: overwriting it would
// leak bytes the budget still holds. A refusal never displaces a charge.
func (c *decodedClaims) put(v any, n int64) {
	c.mu.Lock()
	if c.m == nil {
		c.m = make(map[any]int64)
	}
	if old := c.m[v]; old > 0 {
		if n > 0 {
			n += old
		} else {
			n = old
		}
	}
	c.m[v] = n
	c.mu.Unlock()
}

// take collects and forgets v's claim: the bytes charged, claimRefused, or 0 when
// the codec filed nothing.
func (c *decodedClaims) take(v any) int64 {
	c.mu.Lock()
	n, ok := c.m[v]
	if ok {
		delete(c.m, v)
	}
	c.mu.Unlock()
	return n
}

// claimDecode charges what b decodes into and files the result for the interceptor.
// It reports whether the message may be decoded at all.
func (s *Server) claimDecode(v any, b []byte) bool {
	n := decodedSizeOf(v, b)
	if !s.chargeDecoded(n) {
		s.claims.put(v, claimRefused)
		return false
	}
	if n > 0 {
		s.claims.put(v, n)
	}
	return true
}

// abandonDecode returns a claim the interceptor will never collect. It is a no-op
// for one already taken.
func (s *Server) abandonDecode(v any) {
	if n := s.claims.take(v); n > 0 {
		s.decoded.release(n)
	}
}

// claimReaper returns the decoded claim of an RPC that ends before the interceptor
// collects it. A stats.Handler is the only hook that can: grpc-go runs no stream
// interceptor for a unary method, and pdata's RegisterGRPCServer takes a concrete
// *grpc.Server.
//
// InPayload carries the message the codec decoded into, which binds it to the
// stream's reservation. The claim is returned on End, not on context cancellation:
// End runs after the handler returns, so it cannot release a claim the interceptor
// is about to collect.
type claimReaper struct{ s *Server }

func (claimReaper) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context   { return ctx }
func (claimReaper) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context { return ctx }
func (claimReaper) HandleConn(context.Context, stats.ConnStats)                       {}

func (h claimReaper) HandleRPC(ctx context.Context, rs stats.RPCStats) {
	switch rs := rs.(type) {
	case *stats.InPayload:
		if r, ok := ctx.Value(reservationKey{}).(*reservation); ok {
			r.decodedKey = rs.Payload
		}
	case *stats.End:
		if r, ok := ctx.Value(reservationKey{}).(*reservation); ok && r.decodedKey != nil {
			h.s.abandonDecode(r.decodedKey)
			r.decodedKey = nil
		}
	}
}

// admissionOptions wires the tap, the interceptor, the codec and the claim reaper
// as one unit. They share per-RPC state, so wiring a subset leaks charges.
func (s *Server) admissionOptions() []grpc.ServerOption {
	return []grpc.ServerOption{
		grpc.InTapHandle(s.tapAdmit),
		grpc.UnaryInterceptor(s.limitUnary),
		s.codecOption(),
		grpc.StatsHandler(claimReaper{s: s}),
	}
}
