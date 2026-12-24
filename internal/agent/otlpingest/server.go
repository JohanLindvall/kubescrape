// SPDX-License-Identifier: MIT

package otlpingest

import (
	"context"
	"log/slog"
	"math"
	"net/http"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/plog/plogotlp"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/pmetric/pmetricotlp"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
	"google.golang.org/grpc"

	"github.com/JohanLindvall/kubescrape/internal/agent/logscrub"
	"github.com/JohanLindvall/kubescrape/internal/agent/transform"
	"github.com/JohanLindvall/kubescrape/internal/logdedupe"
	"github.com/JohanLindvall/kubescrape/internal/logline"
	"github.com/JohanLindvall/kubescrape/internal/metrics"
	"github.com/JohanLindvall/kubescrape/pkg/logattrs"
)

type Exporter interface {
	ExportLogs(ctx context.Context, ld plog.Logs) error
	ExportMetrics(ctx context.Context, md pmetric.Metrics) error
}

// TracesExporter forwards traces; implemented by otlpexport.Client and Buffered,
// which passes forwarded traces through unbuffered: the pushing sender owns the
// retry.
type TracesExporter interface {
	ExportTraces(ctx context.Context, td ptrace.Traces) error
}

// ServerConfig configures the ingest listeners. An empty address disables
// that transport; disabling both makes Run a no-op.
type ServerConfig struct {
	GRPCAddr string // default ":4317" when enabled
	HTTPAddr string // default ":4318" when enabled
	Enricher *Enricher
	// Exporter accepts pushed logs and metrics. nil disables both signals: the
	// services and routes are not registered, so a sender gets Unimplemented/404.
	// The trace tier runs without it.
	Exporter Exporter
	// Traces accepts pushed traces. nil disables them.
	Traces TracesExporter
	// RejectTraces refuses a trace payload before enrichment, on both transports,
	// so a refused push costs no metadata lookup and moves no ingest counter. nil
	// accepts everything. The trace tier uses it to refuse its own re-shard marker
	// on the application port.
	//
	// The error is classified like an export failure, so a permanent refusal must
	// satisfy otlpexport.IsPermanent. Its text reaches an unauthenticated sender
	// verbatim (receiveRefusal), so it must never name a destination.
	RejectTraces func(ctx context.Context, td ptrace.Traces) error
	// Admit, when set, is consulted once per pushed resource, after the reserved
	// strip and before enrichment: false removes the resource, which is counted,
	// and the push is still acked.
	//
	// The hook therefore sees neither the sender's Kubernetes identity claim
	// (stripped, since any pod may forge it) nor the resolved identity. A policy
	// must key on the lookup key (container.id / k8s.pod.uid) or the service
	// triple; one keyed on k8s.namespace.name matches nothing.
	Admit func(attrs pcommon.Map) bool
	// ReservedAttrs are the keys stripped from every accepted payload before
	// enrichment (reserved.go). The caller supplies them, so this package does not
	// know route's or transform's spellings. The zero value strips nothing.
	ReservedAttrs ReservedAttrs
	// Scrub redacts sensitive values from every pushed log body. It is the first
	// step of the log chain, because enrichment copies body slices into attributes
	// and the metrics and rules must match the scrubbed view. nil scrubs nothing.
	Scrub *logscrub.Scrubber
	// EnrichLines parses each log record's body for a timestamp, severity,
	// trace/span IDs and structured fields (-enrich), filling only fields the
	// sender left unset.
	EnrichLines bool
	// Rules is the global logs.rules chain, applied after enrichment so
	// __severity__ selects on the enriched severity. A dropped record is still
	// acked. nil forwards everything.
	Rules *logline.LineFilter
	// LogAttrs is the global logAttributes extractor, applied after scrubbing and
	// before enrichment, as the producers do. nil lifts nothing.
	//
	// Only the `target: log` half is written. Resource lifts still resolve for
	// metric labels and rule keys, but writing them onto the sender's shared
	// resource would stamp one record's values onto the others. Scope lifts are
	// dropped, unlike on a tailed line.
	LogAttrs *logattrs.Extractor
	// LogMetrics observes every log record, before Rules, so a rule that stops
	// shipping lines does not zero a metric counting them. Observations are once
	// per receive attempt, not per delivery (chainCommit). nil observes nothing.
	LogMetrics *metrics.DynamicMetricSet
	// MaxInFlight bounds concurrently-processed pushes across both transports
	// (0 = defaultMaxInFlight). Over it, senders are refused retryably.
	MaxInFlight int
	// MaxRecvBytes caps one decoded gRPC message (0 = maxIngestGRPCMessage). It is
	// a memory grant on an unauthenticated listener: each push reserves this much,
	// and the byte budgets scale with it. The HTTP body cap is unaffected. Values
	// past what gRPC can frame are clamped.
	MaxRecvBytes int
	// Ready is called once every configured listener is bound (listeners.Ready).
	Ready  func()
	Logger *slog.Logger
}

// defaultMaxInFlight bounds concurrently-processed pushes across both transports.
// Each holds its body plus the inflated pdata, so an unbounded count is an OOM on
// the process that also tails the node's logs. A slow collector holds every slot
// for up to -otlp-timeout.
const defaultMaxInFlight = 32

type Server struct {
	cfg         ServerConfig
	log         *slog.Logger
	inFlight    chan struct{}
	maxInFlight int
	// buffer and decoded are the byte budgets admit.go describes.
	buffer  *byteBudget
	decoded *byteBudget
	// claims hands a gRPC push's decoded charge from the codec to the interceptor.
	claims       decodedClaims
	decodedWarns logdedupe.Throttle
	// reserveWindow is how long a peer may take between its HEADERS frame and a
	// decoded message (reserveWindowFor).
	reserveWindow time.Duration
	// grpcMaxRecv is the per-message gRPC cap and the tap's per-push reservation.
	grpcMaxRecv int
	// stampPeer: the enricher reads the peer address, so stamp it (peer.go).
	stampPeer bool
	body      *bodyReader
	// reservedWarns is keyed by stripped key: the operator-wired ReservedAttrs,
	// never sender-chosen, so the table is sized to exactly that.
	reservedWarns *logdedupe.Table
	// reserveExpiries only puts a magnitude on the throttled log line; the series
	// is obs.IngestReserveExpired.
	reserveExpiries    atomic.Uint64
	reserveExpiryWarns logdedupe.Throttle
	emptyMetricWarns   logdedupe.Throttle
	// The keyed tables below keep one reason, bound or signal from suppressing
	// the line about another.
	chainSkipWarns *logdedupe.Table
	shedWarns      *logdedupe.Table
	tooDeepWarns   logdedupe.Throttle
	forwardWarns   *logdedupe.Table
}

func NewServer(cfg ServerConfig) *Server {
	log := cfg.Logger
	if log == nil {
		log = slog.Default()
	}
	n := EffectiveMaxInFlight(cfg.MaxInFlight)
	// Clamped to what gRPC can frame before anything is derived from it, or the
	// multiplications below could overflow into a budget that is off or negative.
	recv := EffectiveMaxRecvBytes(cfg.MaxRecvBytes)
	// The budget scales with the reservation size, or a raised MaxRecvBytes would
	// leave room for few pushes, or none.
	budget := int64(maxBufferBytes)
	if b := 4 * int64(recv); b > budget {
		budget = b
	}
	s := &Server{
		cfg: cfg, log: log,
		inFlight:      make(chan struct{}, n),
		maxInFlight:   n,
		grpcMaxRecv:   recv,
		stampPeer:     cfg.Enricher.usesPeerIP(),
		buffer:        &byteBudget{limit: budget},
		decoded:       &byteBudget{limit: decodedBudgetFactor * budget},
		reserveWindow: reserveWindowFor(recv),
		reservedWarns: logdedupe.New(len(cfg.ReservedAttrs.Resource)+len(cfg.ReservedAttrs.Element)+
			len(cfg.ReservedAttrs.Identity), reservedWarnEvery),
		shedWarns:      logdedupe.New(3, shedWarnEvery), // one key per admission bound
		chainSkipWarns: logdedupe.New(len(chainSkipReasons), chainSkipWarnEvery),
		forwardWarns:   logdedupe.New(3, forwardWarnEvery), // one key per signal
	}
	s.body = newIngestBodyReader(maxIngestBody, s.buffer, log)
	return s
}

// Run serves until ctx is cancelled, then shuts both listeners down.
func (s *Server) Run(ctx context.Context) error {
	l := listeners{Name: "otlp ingest", Logger: s.log, Ready: s.cfg.Ready}
	if s.cfg.GRPCAddr != "" {
		l.GRPCAddr = s.cfg.GRPCAddr
		l.GRPC = s.grpcServer()
	}
	if s.cfg.HTTPAddr != "" {
		l.HTTP = s.httpServer()
	}
	return l.Run(ctx)
}

// grpcServer builds the gRPC arm. The codec, the tap, the interceptor and the claim
// reaper share per-RPC state, so wiring a subset leaks charges.
//
// The tap's budget bounds concurrent buffering before grpc-go reads a message; the
// interceptor's semaphore runs only after the decode.
func (s *Server) grpcServer() *grpc.Server {
	srv := newPushGRPCServer(s.grpcMaxRecv, uint32(s.maxInFlight), newDepthGuardCodec(s.noteTooDeep, s),
		grpc.InTapHandle(s.tapAdmit),
		grpc.UnaryInterceptor(s.limitUnary),
		grpc.StatsHandler(claimReaper{s: s}),
	)
	if s.cfg.Exporter != nil {
		plogotlp.RegisterGRPCServer(srv, &logsGRPC{s: s})
		pmetricotlp.RegisterGRPCServer(srv, &metricsGRPC{s: s})
	}
	if s.cfg.Traces != nil {
		ptraceotlp.RegisterGRPCServer(srv, &tracesGRPC{s: s})
	}
	return srv
}

func (s *Server) httpServer() *http.Server {
	mux := http.NewServeMux()
	if s.cfg.Exporter != nil {
		mux.HandleFunc("POST /v1/logs", s.handleHTTPLogs)
		mux.HandleFunc("POST /v1/metrics", s.handleHTTPMetrics)
	}
	if s.cfg.Traces != nil {
		mux.HandleFunc("POST /v1/traces", s.handleHTTPTraces)
	}
	return newPushHTTPServer(s.cfg.HTTPAddr, mux)
}

// forwardLogs is the enrich-and-forward step for a decoded logs push, shared by
// both transports. The order matters: the strip runs before admission, so the
// operator's hook never decides on a forged identity; admission runs before
// enrichment, so a rejected sender costs no lookup; the log chain runs after
// enrichment.
//
// The export takes transform.Handoff because on failure the decoded payload dies
// with this request, so scripts may mutate it in place.
func (s *Server) forwardLogs(ctx context.Context, ld plog.Logs) error {
	s.sanitizeLogs(ld)
	s.admitLogs(ld)
	s.dedupeLogResources(ld)
	s.cfg.Enricher.EnrichLogs(ctx, ld)
	cc, forward := s.applyLogChain(ld)
	if !forward {
		cc.commit()
		return nil
	}
	if err := s.cfg.Exporter.ExportLogs(transform.Handoff(ctx), ld); err != nil {
		return err
	}
	cc.commit()
	return nil
}

// forwardMetrics is forwardLogs for metrics, plus the empty-metric prune before
// enrichment. A push emptied by admission or the prune is acked without a send.
func (s *Server) forwardMetrics(ctx context.Context, in pmetric.Metrics) error {
	s.sanitizeMetrics(in)
	s.admitMetrics(in)
	s.pruneEmptyMetrics(in)
	if in.ResourceMetrics().Len() == 0 {
		return nil
	}
	md := s.cfg.Enricher.EnrichMetrics(ctx, in)
	return s.cfg.Exporter.ExportMetrics(transform.Handoff(ctx), md)
}

// forwardTraces is forwardLogs for traces. rejectTraces must run first: it refuses
// on a marker the strip would remove. The export takes no Handoff, because the
// trace tier's tap reads a forwarded trace after the export.
func (s *Server) forwardTraces(ctx context.Context, td ptrace.Traces) error {
	if err := s.rejectTraces(ctx, td); err != nil {
		return err
	}
	s.sanitizeTraces(td)
	s.admitTraces(td)
	if td.ResourceSpans().Len() == 0 {
		return nil
	}
	s.cfg.Enricher.EnrichTraces(ctx, td)
	return s.cfg.Traces.ExportTraces(ctx, td)
}

func (s *Server) rejectTraces(ctx context.Context, td ptrace.Traces) error {
	if s.cfg.RejectTraces == nil {
		return nil
	}
	if err := s.cfg.RejectTraces(ctx, td); err != nil {
		return receiveRefusal{err}
	}
	return nil
}

const maxIngestBody = 16 << 20 // 16 MiB per request

// maxIngestGRPCMessage is the default per-message gRPC cap (grpc-go's own).
const maxIngestGRPCMessage = 4 << 20

// maxGRPCFrameBytes is the largest message gRPC can frame: its length prefix is a
// uint32.
const maxGRPCFrameBytes = math.MaxUint32
