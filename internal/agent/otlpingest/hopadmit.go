// SPDX-License-Identifier: MIT

package otlpingest

// Admission control for the internal hop. It must stay separate from Server's
// (admit.go): with a shared budget, two full shards could refuse each other forever.
// For the same reason nothing here may wait for anything but an upload.
//
// Two amounts are bounded:
//
//   - pushes being received, compressed or not yet decoded, by a number of receive
//     slots, because their size is unknown until they have arrived. A push waits for
//     one, and both the wait and the upload are limited in time;
//   - decoded pushes, by a byte budget charged before the decode and held until
//     Consume returns. Over it, a push is refused retryably.
//
// Accepted residual (docs/CONFIGURATION.md, Accepted security residuals): a push
// larger than the whole budget is admitted when no other is held, and Server's own
// budgets come on top, so both listeners full can still exceed a 512 MiB limit.

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"

	"github.com/JohanLindvall/kubescrape/internal/logdedupe"
	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/internal/peerip"
)

// internalBudgetBytes bounds the decoded pushes held at once. A typical push is charged
// about 3.4x its wire size, so this takes what evenly spread siblings forward with all
// their in-flight slots full of 1 MiB pushes. 64 MiB refused such traffic noticeably
// more often. Not more, because Server's budgets can take most of a 512 MiB limit by
// themselves.
const internalBudgetBytes = 96 << 20

// internalReceiveBytes sizes the receive slots: this much at the full message cap.
// Decompressing and joining a message can hold up to three copies of it.
const internalReceiveBytes = 64 << 20

// internalStreamWindow is what a gRPC sender may upload before its push has a slot.
// It must be static: grpc-go otherwise grows it to 16 MiB per stream. Once the push is
// being read, grpc-go widens the window to the whole message.
const internalStreamWindow = 64 << 10

// internalConnWindow only has to keep a connection busy over a round trip: grpc-go
// refills it whether or not the data was read, so it bounds no memory.
const internalConnWindow = 4 << 20

// The reason label of obs.ServiceGraphReceiveExpired.
const (
	hopExpiredUpload = "upload"
	hopExpiredWait   = "wait"
)

// hopReceiveMin is how long an upload may hold a receive slot. At the default 17 MiB cap
// it asks for 28 Mbit/s, and 86 Mbit/s with all three slots busy: a fraction of an
// ordinary cluster network, and short enough that a push queued behind stalled ones is
// still taken before its sender gives up (-otlp-timeout, 15s by default).
const hopReceiveMin = 5 * time.Second

// hopReceiveRate keeps that rate at a larger cap, up to hopReceiveMax.
const (
	hopReceiveRate = 17 << 20 / 5 // bytes per second
	hopReceiveMax  = 10 * time.Second
)

// hopWaitLimit bounds the wait for a slot. A sender without a deadline would wait
// forever, and net/http does not notice that a client left before its body is read.
const hopWaitLimit = 10 * time.Second

const hopWarnEvery = time.Minute

var errHopBudget = errors.New("this shard is holding its maximum of forwarded spans; retry")

type hopAdmission struct {
	log       *slog.Logger
	receiving chan struct{}
	// receiveLimit is how long one upload may hold a slot.
	receiveLimit time.Duration
	budget       *byteBudget
	claims       decodedClaims
	warnGate     logdedupe.Throttle
	expiredWarns *logdedupe.Table // by reason
}

func newHopAdmission(maxRecvBytes int, log *slog.Logger) *hopAdmission {
	slots := max(1, internalReceiveBytes/max(1, maxRecvBytes))
	return &hopAdmission{
		log:          log,
		receiving:    make(chan struct{}, slots),
		receiveLimit: min(max(hopReceiveMin, time.Duration(maxRecvBytes/hopReceiveRate)*time.Second), hopReceiveMax),
		budget:       &byteBudget{limit: internalBudgetBytes},
		expiredWarns: logdedupe.New(2, hopWarnEvery),
	}
}

var errHopReceive = errors.New("this shard could not receive the push in time; retry")

// startReceive waits for a receive slot, at most hopWaitLimit. The caller must call done
// once the push is decoded or refused; calling it again does nothing. It must also end
// the upload after receiveLimit.
func (h *hopAdmission) startReceive(ctx context.Context) (done func(), err error) {
	done = sync.OnceFunc(func() { <-h.receiving })
	select {
	case h.receiving <- struct{}{}:
		return done, nil
	default:
	}
	giveUp := time.NewTimer(hopWaitLimit)
	defer giveUp.Stop()
	select {
	case h.receiving <- struct{}{}:
		return done, nil
	case <-ctx.Done():
	case <-giveUp.C:
	}
	return func() {}, errHopReceive
}

// noteExpired counts and logs a push given up on before it was read. Call it once per
// push.
func (h *hopAdmission) noteExpired(reason, peer string) {
	obs.ServiceGraphReceiveExpired.WithLabelValues(reason).Inc()
	if allow, _ := h.expiredWarns.Allow(reason); !allow {
		return
	}
	msg, limit := "gave up on a push from a sibling shard whose upload did not finish in time", h.receiveLimit
	if reason == hopExpiredWait {
		msg, limit = "gave up on a push from a sibling shard that found every receive slot taken by other uploads", hopWaitLimit
	}
	h.log.Warn(msg+"; the application is told to retry. The usual cause is a shard that stalls or a slow network between shards",
		"reason", reason, "limit", limit, "peer", peerip.ForLog(peer))
}

// charge reserves what body holds once decoded: its structure, plus its own length for
// the copied strings that decodedTracesSize leaves out.
func (h *hopAdmission) charge(body []byte) (int64, bool) {
	n := decodedTracesSize(body) + int64(len(body))
	if h.budget.reserveOrAlone(n) {
		return n, true
	}
	obs.ServiceGraphOverBudget.Inc()
	if h.warnGate.Allow(hopWarnEvery) {
		h.log.Warn("refused a push from a sibling shard: this shard already holds its maximum of forwarded spans; "+
			"the application is told to retry, so its traces arrive late or not at all while this lasts. "+
			"The usual cause is a slow collector, or most traces hashing to this shard",
			"estimatedBytes", n, "budgetBytes", h.budget.limit)
	}
	return 0, false
}

func (h *hopAdmission) claimDecode(v any, b []byte) bool {
	n, ok := h.charge(b)
	return h.claims.file(v, n, ok)
}

func (h *hopAdmission) abandonDecode(v any) { h.claims.abandon(v, h.budget) }

// grpcOptions must be installed together with h as the codec's decodeAdmission, and
// settle as the last interceptor: they share per-RPC state.
func (h *hopAdmission) grpcOptions() []grpc.ServerOption {
	return []grpc.ServerOption{
		grpc.StaticStreamWindowSize(internalStreamWindow),
		grpc.StaticConnWindowSize(internalConnWindow),
		grpc.StatsHandler(hopReceives{h}),
	}
}

// settle answers a push the codec refused or hopReceives gave up on, and otherwise holds
// its charge until the handler returns.
func (h *hopAdmission) settle(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	n := h.claims.take(req)
	if n == claimRefused {
		return nil, exhaustedStatus(errHopBudget.Error())
	}
	defer h.budget.release(n)
	if rpc, ok := ctx.Value(hopRPCKey{}).(*hopRPC); ok && rpc.expired {
		return nil, status.Error(codes.Unavailable, errHopReceive.Error())
	}
	return handler(ctx, req)
}

// hopReceives gives each RPC a receive slot from before grpc-go reads its message
// until the codec is done with it, or cancels it when that takes too long. It also
// returns the charge of an RPC that settle never saw. A stats.Handler is the only hook
// that runs on the RPC's own goroutine before the read; a tap would block the whole
// connection.
type hopReceives struct{ h *hopAdmission }

type hopRPC struct {
	cancel  context.CancelFunc
	done    func()
	message any         // what the codec decoded into, nil until then
	upload  *time.Timer // nil without a slot
	// expired: the push was given up on. It was counted as refused, so it must be
	// refused even if its message still arrived.
	expired bool
}

type hopRPCKey struct{}

// tap makes the RPC cancellable. Only the tap can: grpc-go reads the message under the
// context it returns, not under the one from TagRPC. An RPC cancelled this way is
// answered Canceled, which is retryable.
func (h *hopAdmission) tap(ctx context.Context) context.Context {
	ctx, cancel := context.WithCancel(ctx)
	return context.WithValue(ctx, hopRPCKey{}, &hopRPC{cancel: cancel, done: func() {}})
}

func (hopReceives) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context { return ctx }
func (hopReceives) HandleConn(context.Context, stats.ConnStats)                       {}
func (hopReceives) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context   { return ctx }

func (s hopReceives) HandleRPC(ctx context.Context, rs stats.RPCStats) {
	rpc, ok := ctx.Value(hopRPCKey{}).(*hopRPC)
	if !ok {
		return
	}
	switch rs := rs.(type) {
	case *stats.Begin:
		done, err := s.h.startReceive(ctx)
		if err != nil {
			s.h.noteExpired(hopExpiredWait, grpcPeerAddr(ctx))
			rpc.expired = true
			// It can now read no more than internalStreamWindow, which has already arrived.
			rpc.cancel()
			return
		}
		rpc.done = done
		// Expiry leaves the slot to End, because the RPC may still be decoding.
		rpc.upload = time.AfterFunc(s.h.receiveLimit, func() {
			s.h.noteExpired(hopExpiredUpload, grpcPeerAddr(ctx))
			rpc.cancel()
		})
	case *stats.InPayload:
		if rpc.upload != nil {
			rpc.expired = !rpc.upload.Stop()
		}
		rpc.done()
		rpc.message = rs.Payload
	case *stats.End:
		if rpc.upload != nil {
			rpc.upload.Stop()
		}
		rpc.done()
		if rpc.message != nil {
			s.h.abandonDecode(rpc.message)
		}
		rpc.cancel()
	}
}

// receiveHTTP reads one body and decodes it through decode, returning its charge. On
// failure it has answered the request and holds nothing.
func (h *hopAdmission) receiveHTTP(w http.ResponseWriter, req *http.Request, br *bodyReader, decode func([]byte) error) (charged int64, ok bool) {
	done, err := h.startReceive(req.Context())
	if err != nil {
		h.noteExpired(hopExpiredWait, req.RemoteAddr)
		writeShed(w, err)
		return 0, false
	}
	defer done()
	conn := http.NewResponseController(w)
	_ = conn.SetReadDeadline(time.Now().Add(h.receiveLimit))
	body, _, err := br.Read(req) // its charge is always 0: br has no budget
	if err != nil {
		if ne, ok := errors.AsType[net.Error](err); ok && ne.Timeout() {
			h.noteExpired(hopExpiredUpload, req.RemoteAddr)
		}
		writeBodyError(w, err)
		return 0, false
	}
	// Left in place, it would cancel the request while the collector is slow to answer.
	_ = conn.SetReadDeadline(time.Time{})
	charged, ok = h.charge(body)
	if !ok {
		writeShed(w, errHopBudget)
		return 0, false
	}
	if err := decode(body); err != nil {
		h.budget.release(charged)
		http.Error(w, "malformed OTLP traces payload", http.StatusBadRequest)
		return 0, false
	}
	return charged, true
}
