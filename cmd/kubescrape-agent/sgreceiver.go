// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"errors"
	"log/slog"
	"math"
	"net/http"
	"time"

	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/tap"

	"github.com/JohanLindvall/kubescrape/internal/agent/otlpingest"
	"github.com/JohanLindvall/kubescrape/internal/bearer"
	"github.com/JohanLindvall/kubescrape/internal/logdedupe"
	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/pkg/otlpsplit"
)

// sgReceiver is the tier's internal intake: a traces-only OTLP receiver behind the
// shared bearer token, over gRPC and optionally OTLP/HTTP.
//
// What arrives was enriched and routed by the sibling shard that received it, so
// this path never enriches and never re-shards. That is also why it must
// authenticate: a forged payload would be exported as is.
//
// It shares otlpingest's body reading and error mapping, so that both ports answer
// alike, but not its in-flight shed: the senders are known, and the message cap
// bounds each request.
type sgReceiver struct {
	grpcAddr string
	httpAddr string
	// tokens is the accepted set (bearer.Rotating.Tokens). It may wait briefly for
	// a re-read, so the gRPC tap must read cached instead.
	tokens func() []string
	// cached is the same set without the re-read, kept current by Rotating.Run.
	cached func() []string
	// consume runs the owner chain; safe for concurrent use. Its error must reach
	// the sending shard and, through it, the application, whose retry is all that
	// stands between a failed export and a lost span.
	consume func(context.Context, ptrace.Traces) error
	ready   func()
	log     *slog.Logger

	// body reads one OTLP/HTTP body under sgMaxRecvBytes. Run builds it.
	body *otlpingest.BodyReader

	warnGate logdedupe.Throttle
}

const sgAuthRealm = `Bearer realm="kubescrape service-graph"`

const sgUnauthorizedMsg = "missing or invalid bearer token (-service-graph-token-file)"

// msgShardNoListener is shared by compileConfig and sgReceiver.Run.
const msgShardNoListener = "-service-graph is set but -service-graph-listen (and -service-graph-http-listen) are empty: the shard would receive nothing"

// sgMaxRecvFloor is the lower bound when the sender's split size is unknown or
// small. It must not drop below the default split size, or a default sender's
// payloads would be refused.
const sgMaxRecvFloor = max(4<<20, otlpsplit.DefaultMaxBytes)

// sgEnrichHeadroom is allowed on top of the largest application push, for the
// resource attributes the entry shard adds to an unsplittable part.
const sgEnrichHeadroom = 1 << 20

// sgMaxRecvBytes caps one decoded payload on the internal hop. It must cover what
// the sending shard produces, or large traces fail depending on which shard owns
// them:
//
//   - parts split at -otlp-max-send-bytes, so the cap follows that flag;
//   - a single span over the split cap, which ships alone. Its size is bounded by
//     what the application ports admit, plus enrichment;
//   - with a negative flag, whole payloads, so there is no cap.
//
// The memory is bounded elsewhere: the port is authenticated, and siblings forward
// only what their own listeners admitted.
func sgMaxRecvBytes() int {
	ring := otlpingest.MaxPushBytes(*ingestGRPCMaxRecv) + sgEnrichHeadroom
	n := *otlpMaxSendBytes
	if n < 0 {
		// grpc-go's own ceiling, exceeded only if the application cap is.
		return max(math.MaxInt32, ring)
	}
	return max(sgMaxRecvFloor, n, ring)
}

// sgWarnEvery throttles the rejected-push warning, which could otherwise repeat
// for every forwarded batch.
const sgWarnEvery = 30 * time.Second

// Run serves until ctx is cancelled. A runtime listener failure propagates to the
// caller; a cancelled shutdown returns nil.
func (r *sgReceiver) Run(ctx context.Context) error {
	if r.body == nil {
		// The gRPC cap, for the same reasons. NewBodyReader neither charges the ingest
		// byte budget nor counts in kubescrape_ingest_body_rejected_total: both are for
		// the unauthenticated application ports this process also serves.
		r.body = otlpingest.NewBodyReader(int64(sgMaxRecvBytes()))
	}
	if r.grpcAddr == "" && r.httpAddr == "" {
		// Listeners.Run would treat this as a no-op, and the shard would report
		// ready forever.
		return errors.New(msgShardNoListener)
	}

	l := otlpingest.Listeners{Name: "service-graph internal", Logger: r.log, Ready: r.ready}
	if r.grpcAddr != "" {
		l.GRPCAddr = r.grpcAddr
		l.GRPC = grpc.NewServer(
			otlpingest.KeepaliveOption(),
			grpc.MaxRecvMsgSize(sgMaxRecvBytes()),
			// The credential arrives in the header block, so grpc-go decodes the
			// block before the tap can check it.
			otlpingest.MaxHeaderListSizeOption(),
			// Deeply nested values cost stack beyond what the message size bounds,
			// and only the codec can refuse them. nil: the refusal metric counts
			// application pushes only.
			otlpingest.NestingGuardOption(nil),
			// Authenticate before grpc-go reads the message: an interceptor runs only
			// after it is in memory, up to sgMaxRecvBytes per stream.
			grpc.InTapHandle(r.authTap),
			// grpc-go's default is unlimited, and there is no in-flight shed here.
			grpc.MaxConcurrentStreams(sgMaxConcurrentStreams),
			grpc.UnaryInterceptor(r.authUnary),
		)
		ptraceotlp.RegisterGRPCServer(l.GRPC, &sgTraces{r: r})
	}
	if r.httpAddr != "" {
		mux := http.NewServeMux()
		mux.HandleFunc("POST /v1/traces", r.handleHTTPTraces)
		l.HTTP = otlpingest.NewPushHTTPServer(r.httpAddr, mux)
	}
	return l.Run(ctx)
}

// sgMaxConcurrentStreams bounds concurrent RPCs per connection on the internal
// hop, and so the in-flight decodes of up to sgMaxRecvBytes each.
const sgMaxConcurrentStreams = 64

// authorized reports whether the metadata carries an accepted bearer token.
func authorized(md metadata.MD, tokens []string) bool {
	for _, v := range md.Get("authorization") {
		if bearer.Authorized(v, tokens) {
			return true
		}
	}
	return false
}

// authTap rejects an unauthenticated push on the HEADERS frame. It runs with the
// transport's mutex held, so it must not block: it reads cached, never tokens,
// whose file read on a wedged mount would freeze every stream on the connection.
//
// The returned context becomes the stream's, so success must return ctx, not nil.
func (r *sgReceiver) authTap(ctx context.Context, info *tap.Info) (context.Context, error) {
	if info != nil && authorized(info.Header, r.cached()) {
		return ctx, nil
	}
	r.noteUnauthorized("grpc")
	return nil, status.Error(codes.Unauthenticated, sgUnauthorizedMsg)
}

// authUnary re-checks the token after decode, in case a future grpc-go stops
// running taps, which are experimental.
func (r *sgReceiver) authUnary(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	if authorized(md, r.tokens()) {
		return handler(ctx, req)
	}
	r.noteUnauthorized("grpc")
	return nil, status.Error(codes.Unauthenticated, sgUnauthorizedMsg)
}

// noteUnauthorized counts a rejected push and logs it at most once per sgWarnEvery.
// Call it once per push: grpc-go never runs the interceptor for a push the tap refused.
func (r *sgReceiver) noteUnauthorized(transport string) {
	obs.ServiceGraphUnauthorized.Inc()
	if !r.warnGate.Allow(sgWarnEvery) {
		return
	}
	r.log.Warn("rejected a service-graph push with a missing or invalid bearer token; the agents' -service-graph-token-file must match this shard's",
		"transport", transport)
}

// sgTraces is the gRPC trace service; no other signal is registered.
type sgTraces struct {
	ptraceotlp.UnimplementedGRPCServer
	r *sgReceiver
}

func (g *sgTraces) Export(ctx context.Context, req ptraceotlp.ExportRequest) (ptraceotlp.ExportResponse, error) {
	// Ack only once the whole owner chain succeeded: the sending shard keeps no
	// copy. A retry is safe because the taps count only after a successful export.
	// The error mapping is the ingest receiver's, so that a permanent rejection
	// stays permanent.
	if err := g.r.consume(ctx, req.Traces()); err != nil {
		return ptraceotlp.ExportResponse{}, otlpingest.GRPCForwardStatus(err)
	}
	return ptraceotlp.NewExportResponse(), nil
}

func (r *sgReceiver) handleHTTPTraces(w http.ResponseWriter, req *http.Request) {
	if !bearer.Authorized(req.Header.Get("Authorization"), r.tokens()) {
		r.noteUnauthorized("http")
		w.Header().Set("WWW-Authenticate", sgAuthRealm)
		w.Header().Set("Cache-Control", "no-store")
		http.Error(w, sgUnauthorizedMsg, http.StatusUnauthorized)
		return
	}
	body, charged, err := r.body.Read(req)
	if err != nil {
		otlpingest.WriteBodyError(w, err)
		return
	}
	defer r.body.Release(charged)
	er := ptraceotlp.NewExportRequest()
	if err := er.UnmarshalProto(body); err != nil {
		http.Error(w, "malformed OTLP traces payload", http.StatusBadRequest)
		return
	}
	if err := r.consume(req.Context(), er.Traces()); err != nil {
		// A permanent rejection is a 400, anything else a retryable 503.
		http.Error(w, err.Error(), otlpingest.HTTPForwardStatus(err))
		return
	}
	otlpingest.WriteProto(w, ptraceotlp.NewExportResponse())
}
