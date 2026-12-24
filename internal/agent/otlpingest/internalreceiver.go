// SPDX-License-Identifier: MIT

package otlpingest

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/tap"

	"github.com/JohanLindvall/kubescrape/internal/bearer"
	"github.com/JohanLindvall/kubescrape/internal/logdedupe"
	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// AcceptedTokens is the set of bearer tokens a receiver accepts; *bearer.Rotating
// implements it. The caller keeps it current, starting before the receiver serves.
type AcceptedTokens interface {
	// Tokens may wait briefly for a re-read.
	Tokens() []string
	// Cached is the same set without the re-read. It must not block.
	Cached() []string
}

// InternalConfig configures an InternalReceiver. Every field but Ready and Logger is
// required, and of the two addresses at least one.
type InternalConfig struct {
	GRPCAddr string
	HTTPAddr string
	// MaxRecvBytes caps one decoded payload on both transports. It must admit
	// whatever a sending shard forwards (MaxPushBytes), or delivery depends on which
	// shard owns the trace.
	MaxRecvBytes int
	Tokens       AcceptedTokens
	// TokenSource names the setting the tokens come from, in the operator's terms.
	// Refusals quote it.
	TokenSource string
	// Consume takes one payload as the sender encoded it, internal markers included.
	// It must be safe for concurrent use. Its error, text included, goes back to the
	// sending shard and through it to the application, whose retry is all that stands
	// between a failed export and a lost span.
	Consume func(context.Context, ptrace.Traces) error
	// Ready is called once every configured listener is bound.
	Ready  func()
	Logger *slog.Logger // nil = slog.Default()
}

// InternalReceiver serves the trace tier's internal hop: a traces-only OTLP receiver
// behind a shared bearer token.
//
// What arrives was enriched and routed by the sibling shard that received it, so
// this path never enriches, strips or re-shards. That is also why it must
// authenticate: a forged payload would be exported as is.
//
// Its admission bounds are its own, not Server's (hopadmit.go).
type InternalReceiver struct {
	cfg      InternalConfig
	log      *slog.Logger
	body     *bodyReader
	hop      *hopAdmission
	warnGate logdedupe.Throttle
}

func NewInternalReceiver(cfg InternalConfig) *InternalReceiver {
	log := cfg.Logger
	if log == nil {
		log = slog.Default()
	}
	return &InternalReceiver{
		cfg: cfg, log: log,
		body: newBodyReader(int64(cfg.MaxRecvBytes)),
		hop:  newHopAdmission(cfg.MaxRecvBytes, log),
	}
}

// Run serves until ctx is cancelled and then returns nil. A listener failure is
// returned, and so is a config without an address, which would otherwise leave a
// shard that receives nothing.
func (r *InternalReceiver) Run(ctx context.Context) error {
	if r.cfg.GRPCAddr == "" && r.cfg.HTTPAddr == "" {
		return errors.New("the internal receiver has no listen address: it would receive nothing")
	}
	l := listeners{Name: "service-graph internal", Logger: r.log, Ready: r.cfg.Ready}
	if r.cfg.GRPCAddr != "" {
		l.GRPCAddr = r.cfg.GRPCAddr
		l.GRPC = r.grpcServer()
	}
	if r.cfg.HTTPAddr != "" {
		l.HTTP = r.httpServer()
	}
	return l.Run(ctx)
}

// internalMaxStreams bounds concurrent RPCs per connection, and so what a connection
// can upload without a receive slot (internalStreamWindow each).
const internalMaxStreams = 64

func (r *InternalReceiver) grpcServer() *grpc.Server {
	// No refusal hook, for the reason newBodyReader gives.
	srv := newPushGRPCServer(r.cfg.MaxRecvBytes, internalMaxStreams, newDepthGuardCodec(nil, r.hop),
		grpc.StaticStreamWindowSize(internalStreamWindow),
		grpc.StaticConnWindowSize(internalConnWindow),
		// Authenticate before grpc-go reads the message: an interceptor runs only
		// after it is in memory.
		grpc.InTapHandle(r.authTap),
		// The codec, the tap, hopReceives and settle share per-RPC state, and settle must
		// be the last interceptor.
		grpc.StatsHandler(hopReceives{r.hop}),
		grpc.ChainUnaryInterceptor(r.authUnary, r.hop.settle),
	)
	ptraceotlp.RegisterGRPCServer(srv, &internalTracesGRPC{r: r})
	return srv
}

func (r *InternalReceiver) httpServer() *http.Server {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/traces", r.handleHTTPTraces)
	return newPushHTTPServer(r.cfg.HTTPAddr, mux)
}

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
// transport's mutex held, so it must not block: it reads Cached, never Tokens,
// whose file read on a wedged mount would freeze every stream on the connection.
//
// The returned context becomes the stream's, so success must return ctx, not nil.
func (r *InternalReceiver) authTap(ctx context.Context, info *tap.Info) (context.Context, error) {
	if info != nil && authorized(info.Header, r.cfg.Tokens.Cached()) {
		return r.hop.tap(ctx), nil
	}
	r.noteUnauthorized("grpc")
	return nil, status.Error(codes.Unauthenticated, r.unauthorizedText())
}

// authUnary re-checks the token after decode, in case a future grpc-go stops
// running taps, which are experimental.
func (r *InternalReceiver) authUnary(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	if authorized(md, r.cfg.Tokens.Tokens()) {
		return handler(ctx, req)
	}
	r.noteUnauthorized("grpc")
	return nil, status.Error(codes.Unauthenticated, r.unauthorizedText())
}

func (r *InternalReceiver) unauthorizedText() string {
	return "missing or invalid bearer token (" + r.cfg.TokenSource + ")"
}

// unauthorizedWarnEvery throttles the rejected-push warning, which could otherwise
// repeat for every forwarded batch.
const unauthorizedWarnEvery = 30 * time.Second

// noteUnauthorized counts a rejected push and logs it at most once per
// unauthorizedWarnEvery. Call it once per push: grpc-go never runs the interceptor
// for a push the tap refused.
func (r *InternalReceiver) noteUnauthorized(transport string) {
	obs.ServiceGraphUnauthorized.Inc()
	if !r.warnGate.Allow(unauthorizedWarnEvery) {
		return
	}
	r.log.Warn("rejected a service-graph push with a missing or invalid bearer token; the agents' "+r.cfg.TokenSource+" must match this shard's",
		"transport", transport)
}

type internalTracesGRPC struct {
	ptraceotlp.UnimplementedGRPCServer
	r *InternalReceiver
}

func (g *internalTracesGRPC) Export(ctx context.Context, req ptraceotlp.ExportRequest) (ptraceotlp.ExportResponse, error) {
	// Ack only once Consume succeeded: the sending shard keeps no copy.
	if err := g.r.cfg.Consume(ctx, req.Traces()); err != nil {
		return ptraceotlp.ExportResponse{}, grpcForwardStatus(err)
	}
	return ptraceotlp.NewExportResponse(), nil
}

const internalAuthRealm = `Bearer realm="kubescrape service-graph"`

func (r *InternalReceiver) handleHTTPTraces(w http.ResponseWriter, req *http.Request) {
	if !bearer.Authorized(req.Header.Get("Authorization"), r.cfg.Tokens.Tokens()) {
		r.noteUnauthorized("http")
		w.Header().Set("WWW-Authenticate", internalAuthRealm)
		w.Header().Set("Cache-Control", "no-store")
		http.Error(w, r.unauthorizedText(), http.StatusUnauthorized)
		return
	}
	er := ptraceotlp.NewExportRequest()
	charged, ok := r.hop.receiveHTTP(w, req, r.body, er.UnmarshalProto)
	if !ok {
		return
	}
	defer r.hop.budget.release(charged)
	if err := r.cfg.Consume(req.Context(), er.Traces()); err != nil {
		http.Error(w, err.Error(), httpForwardStatus(err))
		return
	}
	writeProto(w, ptraceotlp.NewExportResponse())
}
