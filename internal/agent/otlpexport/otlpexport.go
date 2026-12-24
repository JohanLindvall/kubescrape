// SPDX-License-Identifier: MIT

// Package otlpexport sends OTLP payloads to a collector over gRPC or HTTP.
package otlpexport

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"net/textproto"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/plog/plogotlp"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/pmetric/pmetricotlp"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/encoding"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"

	"github.com/JohanLindvall/bufpool"

	"github.com/JohanLindvall/kubescrape/internal/agent/backoff"
	"github.com/JohanLindvall/kubescrape/internal/bearer"
	"github.com/JohanLindvall/kubescrape/internal/logdedupe"
	"github.com/JohanLindvall/kubescrape/internal/obs"

	"github.com/JohanLindvall/kubescrape/pkg/otlpsplit"
)

// Config configures the exporter.
type Config struct {
	// Endpoint is host:port for gRPC, or a base URL (scheme required) for
	// HTTP, e.g. "otel-collector:4317" or "https://ingest.example.com:443".
	Endpoint string
	// Protocol is "grpc" or "http" (OTLP/HTTP protobuf on /v1/logs,
	// /v1/metrics and /v1/traces).
	Protocol string
	// Insecure uses plaintext for gRPC; for HTTP the endpoint's scheme decides.
	Insecure bool
	// InsecureSkipVerify disables TLS certificate verification.
	InsecureSkipVerify bool
	// CAFile adds a PEM CA bundle for verifying the collector.
	CAFile string
	// ClientCertFile/ClientKeyFile present a client certificate (mTLS). Both or
	// neither; loaded once, so rotation needs a restart.
	ClientCertFile string
	ClientKeyFile  string
	// Headers are static headers sent on every export (HTTP request headers / gRPC
	// metadata), e.g. a multi-tenant collector's X-Scope-OrgID. Keys the transport owns
	// are refused by Validate, because HTTP would overwrite the static value while gRPC
	// sends both.
	Headers map[string]string
	// BearerTokenFile is re-read every minute and sent as "Authorization: Bearer
	// <token>". Empty disables.
	BearerTokenFile string
	// Compression is "gzip" (the default) or "none".
	Compression string
	// CompressionLevel is the gzip level (1 fastest .. 9 smallest; 0 = the library
	// default).
	CompressionLevel int
	// Timeout bounds one export attempt.
	Timeout time.Duration
	// RetryAttempts is the number of tries per metrics export (logs are retried by the
	// tailer). Minimum 1.
	RetryAttempts int
	// RetryBackoff is the initial backoff between metric retries, doubled per attempt
	// up to backoff.Cap.
	RetryBackoff time.Duration
	// MaxSendBytes caps one payload's encoded (uncompressed protobuf) size; a larger
	// one is split, so that a batch past the collector's receive limit is not rejected
	// wholesale. 0 uses the default (just under 4 MiB); negative disables splitting.
	MaxSendBytes int
}

// Client exports logs and metrics to one OTLP endpoint.
type Client struct {
	cfg Config

	// partialLog rate-limits the partial_success warning, which would repeat on every
	// export.
	partialLog *logdedupe.Table
	// splitLog rate-limits noteSplit's refusals. Keyed, so that one condition does not
	// suppress the other.
	splitLog *logdedupe.Table
	// health narrates this destination's wire outcomes (report.go).
	health *FailureReporter

	// gRPC transport.
	conn    *grpc.ClientConn
	logs    plogotlp.GRPCClient
	metrics pmetricotlp.GRPCClient
	traces  ptraceotlp.GRPCClient
	// protoCodec is the registered "proto" codec, borrowed by rawCodec for RESPONSE
	// decoding (rawsend.go); nil withholds the raw path.
	protoCodec encoding.CodecV2

	// headerKV is cfg.Headers flattened and key-sorted. Both protocols send from it, so
	// they resolve one config identically and in a fixed order.
	headerKV []string

	// HTTP transport.
	httpClient *http.Client
	logsURL    string
	metricsURL string
	tracesURL  string

	// gzipLevel is the level for the OTLP/HTTP body path; the gRPC codec's is
	// process-wide (see gzip.go).
	gzipLevel int

	// token is the bearer credential this client presents (nil when BearerTokenFile is
	// unset). The last good value survives a failed re-read.
	token *bearer.File
}

// msgClientCertPair is shared by Validate and buildTLS.
const msgClientCertPair = "client certificate needs BOTH clientCertFile and clientKeyFile"

// Validate checks everything about a Config that can be judged WITHOUT touching the
// filesystem, the network or a TLS keypair, so -check-config catches what New would
// refuse. New calls it too.
func (cfg Config) Validate() error {
	if cfg.Protocol == "" {
		cfg.Protocol = "grpc"
	}
	switch cfg.Protocol {
	case "grpc", "http":
	default:
		return fmt.Errorf("protocol %q (want grpc or http)", cfg.Protocol)
	}
	switch cfg.Compression {
	case "", "gzip", "none":
	default:
		return fmt.Errorf("compression %q (want gzip or none)", cfg.Compression)
	}
	if cfg.CompressionLevel < 0 || cfg.CompressionLevel > 9 {
		return fmt.Errorf("compression level %d (want 0-9)", cfg.CompressionLevel)
	}
	if cfg.Endpoint == "" {
		return errors.New("no endpoint")
	}
	if err := validateHeaders(cfg); err != nil {
		return err
	}
	if (cfg.ClientCertFile == "") != (cfg.ClientKeyFile == "") {
		return errors.New(msgClientCertPair)
	}
	if cfg.Protocol == "http" && !strings.HasPrefix(cfg.Endpoint, "http://") && !strings.HasPrefix(cfg.Endpoint, "https://") {
		return fmt.Errorf("endpoint %q needs an http:// or https:// scheme for the http protocol", cfg.Endpoint)
	}
	// TLS material on a plaintext connection silently does nothing, so refuse it: the
	// operator wants TLS, and would otherwise ship telemetry in cleartext.
	if material := tlsMaterial(cfg); material != "" {
		if cfg.Protocol == "grpc" && cfg.Insecure {
			return fmt.Errorf("%s is set but the gRPC connection is plaintext; set insecure=false (-otlp-insecure=false) for this destination", material)
		}
		if cfg.Protocol == "http" && strings.HasPrefix(cfg.Endpoint, "http://") {
			return fmt.Errorf("%s is set but endpoint %q is plain http; use https://", material, cfg.Endpoint)
		}
	}
	return nil
}

// validateHeaders refuses static headers that would fail or be ignored on every send:
//
//   - The FRAMING keys (Content-Type, Content-Encoding, Content-Length), which the
//     transport owns. A configured Content-Type makes every HTTP export a 415, which is
//     permanent, so the drain drops the whole backlog.
//   - AUTHORIZATION beside a bearer token file: HTTP would replace one credential with
//     the other and gRPC send both. On its own it is legitimate.
//   - A name or value a transport refuses client-side. The accepted sets are the
//     INTERSECTION of both protocols' rules, because one header layer serves either: a
//     name is [0-9A-Za-z-_.], a value printable ASCII. Such a failure classifies as
//     transient, so the disk buffer would retry forever and fill (a YAML `|` block's
//     trailing newline is enough).
//   - Host, which net/http silently ignores in the header map.
//   - Two keys that differ only in case: both transports fold case, so they are one
//     header with two values.
//
// Errors name the KEY and never the value, which is often a credential. The walk is
// sorted so the same key is named on every run.
func validateHeaders(cfg Config) error {
	folded := make(map[string]string, len(cfg.Headers))
	for _, k := range slices.Sorted(maps.Keys(cfg.Headers)) {
		if err := validHeaderName(k); err != nil {
			return err
		}
		if !validHeaderValue(cfg.Headers[k]) {
			return fmt.Errorf("header %q has a value neither transport can send (only printable ASCII, 0x20-0x7E, is accepted — check for a trailing newline from a YAML block scalar)", k)
		}
		lower := strings.ToLower(k)
		if prev, dup := folded[lower]; dup {
			return fmt.Errorf("headers %q and %q differ only in case: both transports fold header names, so they are ONE header with two values — keep one", prev, k)
		}
		folded[lower] = k
		switch textproto.CanonicalMIMEHeaderKey(k) {
		case "Content-Type", "Content-Encoding", "Content-Length":
			return fmt.Errorf("header %q is set by the OTLP transport itself and cannot be overridden by a static header; remove it", k)
		case "Host":
			return fmt.Errorf("header %q cannot be set statically: net/http takes the host from the endpoint URL and ignores it in the header map; change the endpoint instead", k)
		case "Authorization":
			if cfg.BearerTokenFile != "" {
				return fmt.Errorf("header %q is set alongside a bearer token file (%s): that is two credentials for one destination — keep the token file, or drop it and send the header alone",
					k, cfg.BearerTokenFile)
			}
		}
	}
	return nil
}

// validHeaderName refuses a header name that either transport cannot send.
func validHeaderName(k string) error {
	if k == "" {
		return errors.New("a static header has an empty name")
	}
	for i := 0; i < len(k); i++ {
		switch c := k[i]; {
		case c >= '0' && c <= '9', c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c == '-', c == '_', c == '.':
		default:
			return fmt.Errorf("header %q has a name neither transport can send (only letters, digits, '-', '_' and '.' are accepted)", k)
		}
	}
	return nil
}

// validHeaderValue reports whether v is a value both transports send.
func validHeaderValue(v string) bool {
	for i := 0; i < len(v); i++ {
		if c := v[i]; c < 0x20 || c > 0x7e {
			return false
		}
	}
	return true
}

// Option configures a Client beyond its Config.
type Option func(*options)

type options struct {
	reportLog   *slog.Logger
	reportWhat  string
	reportAttrs []any
}

// WithReport names the destination in this client's health lines (report.go) instead of
// "the OTLP collector". attrs are prepended to the endpoint and protocol. A nil log
// uses the process default.
func WithReport(log *slog.Logger, what string, attrs ...any) Option {
	return func(o *options) { o.reportLog, o.reportWhat, o.reportAttrs = log, what, attrs }
}

// HealthReporter is implemented by an exporter that narrates its OWN destination's
// health (report.go). A layer fanning out to it, such as the router, must not narrate
// it again.
type HealthReporter interface {
	ReportsHealth() bool
}

// ReportsHealth implements HealthReporter.
func (c *Client) ReportsHealth() bool { return c.health != nil }

// New creates a Client for cfg.
func New(cfg Config, opts ...Option) (*Client, error) {
	var o options
	for _, opt := range opts {
		opt(&o)
	}
	if o.reportWhat == "" {
		o.reportWhat = "the OTLP collector"
	}
	if cfg.Protocol == "" {
		cfg.Protocol = "grpc"
	}
	if cfg.Compression == "" {
		cfg.Compression = "gzip"
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	partialLog := logdedupe.New(8, time.Minute)
	// Six keys is the whole space: three signals x two reasons.
	splitLog := logdedupe.New(6, time.Minute)
	if cfg.RetryAttempts < 1 {
		cfg.RetryAttempts = 1
	}
	if cfg.RetryBackoff <= 0 {
		cfg.RetryBackoff = time.Second
	}
	// A zero Timeout must NOT reach context.WithTimeout: every send would fail
	// instantly with a transient error that is no collector response, so the poison
	// budget never arms and the spool retries forever. "No timeout" is not offered,
	// because a hung send would stall the tailer's single sweep goroutine.
	if cfg.Timeout <= 0 {
		cfg.Timeout = 15 * time.Second
	}
	if cfg.MaxSendBytes == 0 {
		cfg.MaxSendBytes = otlpsplit.DefaultMaxBytes
	}
	c := &Client{
		cfg: cfg, partialLog: partialLog, splitLog: splitLog,
		gzipLevel: effectiveGzipLevel(cfg.CompressionLevel),
		health: NewFailureReporter(o.reportLog, o.reportWhat,
			append(slices.Clip(o.reportAttrs), "endpoint", cfg.Endpoint, "protocol", cfg.Protocol)...),
	}
	for _, k := range slices.Sorted(maps.Keys(cfg.Headers)) {
		c.headerKV = append(c.headerKV, k, cfg.Headers[k])
	}
	if cfg.BearerTokenFile != "" {
		// Not read here: a token that is not projected yet must not stop startup, and
		// every export surfaces the read error.
		c.token = bearer.NewFile(cfg.BearerTokenFile, nil)
	}

	tlsCfg, err := buildTLS(cfg)
	if err != nil {
		return nil, err
	}

	switch cfg.Protocol {
	case "grpc":
		creds := credentials.NewTLS(tlsCfg)
		if cfg.Insecure {
			creds = insecure.NewCredentials()
		}
		callOpts := []grpc.CallOption{grpc.MaxCallSendMsgSize(64 * 1024 * 1024)}
		if cfg.Compression == "gzip" {
			if err := assertGzipCodec(); err != nil {
				return nil, err
			}
			if err := pinGzipLevel(c.gzipLevel); err != nil {
				return nil, err
			}
			callOpts = append(callOpts, grpc.UseCompressor(gzipName))
		}
		conn, err := grpc.NewClient(cfg.Endpoint, grpcDialOptions(creds, callOpts)...)
		if err != nil {
			return nil, err
		}
		c.conn = conn
		c.logs = plogotlp.NewGRPCClient(conn)
		c.metrics = pmetricotlp.NewGRPCClient(conn)
		c.traces = ptraceotlp.NewGRPCClient(conn)
		c.protoCodec = encoding.GetCodecV2(protoCodecName)
	case "http":
		base := strings.TrimRight(cfg.Endpoint, "/") // scheme checked by Validate
		c.logsURL = base + "/v1/logs"
		c.metricsURL = base + "/v1/metrics"
		c.tracesURL = base + "/v1/traces"
		c.httpClient = &http.Client{
			Timeout: cfg.Timeout,
			// The ingest receiver forwards concurrently, so the default of two idle
			// connections would re-dial under load.
			Transport: &http.Transport{TLSClientConfig: tlsCfg, MaxIdleConnsPerHost: 16, MaxIdleConns: 16, IdleConnTimeout: 90 * time.Second},
			// Never follow redirects: Go turns a redirected POST into a body-less GET,
			// whose 200 would be a false ack and whose 405 would make the drain drop
			// the backlog. A 3xx surfaces as a transient status error.
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		}
	default:
		return nil, fmt.Errorf("protocol %q (want grpc or http)", cfg.Protocol)
	}
	return c, nil
}

// grpcKeepalive is here for Timeout, not for the pings. grpc-go sets TCP_USER_TIMEOUT
// to Timeout only when keepalive is enabled; without it a connection that dies without
// a FIN or RST (a lost node) takes every export for about 15 minutes, because an RPC
// deadline never resets the transport.
//
// Time is grpc-go's server default EnforcementPolicy.MinTime (5m), so a ping can never
// earn a too_many_pings GOAWAY.
var grpcKeepalive = keepalive.ClientParameters{Time: 5 * time.Minute, Timeout: 20 * time.Second}

// grpcDialOptions is New's gRPC dial configuration, split out for tests.
func grpcDialOptions(creds credentials.TransportCredentials, callOpts []grpc.CallOption) []grpc.DialOption {
	return []grpc.DialOption{
		grpc.WithTransportCredentials(creds),
		grpc.WithDefaultCallOptions(callOpts...),
		grpc.WithKeepaliveParams(grpcKeepalive),
	}
}

// tlsMaterial names the TLS setting a destination carries, or "". InsecureSkipVerify is
// a relaxation, not a control, so it does not count.
func tlsMaterial(cfg Config) string {
	switch {
	case cfg.ClientCertFile != "":
		return "clientCertFile"
	case cfg.CAFile != "":
		return "caFile"
	}
	return ""
}

func buildTLS(cfg Config) (*tls.Config, error) {
	tlsCfg := &tls.Config{InsecureSkipVerify: cfg.InsecureSkipVerify}
	if cfg.CAFile != "" {
		pem, err := os.ReadFile(cfg.CAFile)
		if err != nil {
			return nil, fmt.Errorf("reading CA file: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("no certificates in %s", cfg.CAFile)
		}
		tlsCfg.RootCAs = pool
	}
	if cfg.ClientCertFile != "" || cfg.ClientKeyFile != "" {
		// Validate rejects this first; kept so that no other caller can end up with
		// mTLS silently not presented.
		if cfg.ClientCertFile == "" || cfg.ClientKeyFile == "" {
			return nil, errors.New(msgClientCertPair)
		}
		pair, err := tls.LoadX509KeyPair(cfg.ClientCertFile, cfg.ClientKeyFile)
		if err != nil {
			return nil, fmt.Errorf("loading client certificate: %w", err)
		}
		tlsCfg.Certificates = []tls.Certificate{pair}
	}
	return tlsCfg, nil
}

// Close releases the connection on both protocols: the HTTP arm owns its
// http.Transport, whose idle sockets nothing else could close.
func (c *Client) Close() error {
	if c.httpClient != nil {
		c.httpClient.CloseIdleConnections()
	}
	if c.conn != nil {
		return c.conn.Close()
	}
	return nil
}

// bearer returns the current token. A failed re-read keeps the last good value; with
// nothing cached it is an error.
func (c *Client) bearer() (string, error) {
	if c.token == nil {
		return "", nil
	}
	tok, err := c.token.Token()
	if err != nil {
		return "", fmt.Errorf("reading bearer token: %w", err)
	}
	return tok, nil
}

// ExportLogs sends one logs payload in a single attempt; the tailer retries.
func (c *Client) ExportLogs(ctx context.Context, ld plog.Logs) error {
	return c.exportLogsCounted(ctx, ld)
}

// singleAttemptSends implements the drain's singleAttempt seam (buffered.go).
func (c *Client) singleAttemptSends() (func(context.Context, plog.Logs) error, func(context.Context, pmetric.Metrics) error) {
	return c.exportLogsCounted, c.exportMetricsCounted
}

// exportLogsCounted is the single-attempt send plus its outcome count, shared by
// ExportLogs and the buffered drain.
func (c *Client) exportLogsCounted(ctx context.Context, ld plog.Logs) error {
	started := time.Now()
	err := c.exportLogsOnce(ctx, ld)
	return c.noteSend("logs", err, started)
}

func (c *Client) exportLogsOnce(ctx context.Context, ld plog.Logs) error {
	parts, rep := otlpsplit.LogsWithReport(ld, c.cfg.MaxSendBytes)
	c.noteSplit("logs", len(parts), rep)
	// Deliberately NO cap on len(parts): otlpsplit bounds the parts' total cost to a
	// small multiple of the input, so a cap here could only refuse an honest large
	// batch.
	return sendParts(ctx, parts, c.sendLogsOnce)
}

// sendParts sends a split payload's parts in order and stops at the first failure. The
// caller retries the whole payload, so parts already delivered are duplicated.
func sendParts[T any](ctx context.Context, parts []T, send func(context.Context, T) error) error {
	for i, part := range parts {
		if err := send(ctx, part); err != nil {
			if i > 0 {
				return MarkPartlyDelivered(err)
			}
			return err
		}
	}
	return nil
}

func (c *Client) sendLogsOnce(ctx context.Context, ld plog.Logs) error {
	ctx, cancel := context.WithTimeout(ctx, c.cfg.Timeout)
	defer cancel()
	if c.conn != nil {
		ctx, err := c.grpcAuth(ctx)
		if err != nil {
			return err
		}
		resp, err := c.logs.Export(ctx, plogotlp.NewExportRequestFromLogs(ld))
		if err == nil {
			c.notePartial("logs", resp.PartialSuccess().RejectedLogRecords(), resp.PartialSuccess().ErrorMessage())
		}
		return err
	}
	body, err := plogotlp.NewExportRequestFromLogs(ld).MarshalProto()
	if err != nil {
		return err
	}
	return c.httpExport(ctx, "logs", c.logsURL, body, logsPartialSuccess)
}

// ExportTraces sends one traces payload in a single attempt; the pushing sender
// retries.
func (c *Client) ExportTraces(ctx context.Context, td ptrace.Traces) error {
	started := time.Now()
	err := c.exportTracesOnce(ctx, td)
	return c.noteSend("traces", err, started)
}

func (c *Client) exportTracesOnce(ctx context.Context, td ptrace.Traces) error {
	parts, rep := otlpsplit.TracesWithReport(td, c.cfg.MaxSendBytes)
	c.noteSplit("traces", len(parts), rep)
	return sendParts(ctx, parts, c.sendTracesOnce)
}

func (c *Client) sendTracesOnce(ctx context.Context, td ptrace.Traces) error {
	ctx, cancel := context.WithTimeout(ctx, c.cfg.Timeout)
	defer cancel()
	if c.conn != nil {
		ctx, err := c.grpcAuth(ctx)
		if err != nil {
			return err
		}
		resp, err := c.traces.Export(ctx, ptraceotlp.NewExportRequestFromTraces(td))
		if err == nil {
			c.notePartial("traces", resp.PartialSuccess().RejectedSpans(), resp.PartialSuccess().ErrorMessage())
		}
		return err
	}
	body, err := ptraceotlp.NewExportRequestFromTraces(td).MarshalProto()
	if err != nil {
		return err
	}
	return c.httpExport(ctx, "traces", c.tracesURL, body, tracesPartialSuccess)
}

// noteSplit reports a payload the send cap had to break up. Only the EXTRA parts are
// counted.
//
// The unit is the ATTEMPT, not the payload: retries happen above this client, so an
// oversize count is a rate, never a number of records lost.
//
// Oversize and abandoned parts will be rejected by the collector, so they are also
// logged. Abandoning a split is deliberate: a resource nearly as large as the cap is
// re-copied into every part, which would let a tiny unauthenticated push cost an
// enormous amount of sending.
func (c *Client) noteSplit(signal string, parts int, rep otlpsplit.Report) {
	if parts > 1 {
		obs.ExportSplitParts.WithLabelValues(signal).Add(float64(parts - 1))
	}
	if rep.Oversize > 0 {
		obs.ExportOversizeParts.WithLabelValues(signal, "item").Add(float64(rep.Oversize))
		if allow, _ := c.splitLog.Allow(signal + "/item"); allow {
			slog.Default().Warn("sending an OTLP part larger than the send cap: a single record, span or data "+
				"point exceeds it and nothing can shrink it, so the collector will reject that part; further "+
				"reports are throttled",
				"signal", signal, "parts", rep.Oversize, "maxSendBytes", c.cfg.MaxSendBytes)
		}
	}
	if rep.Abandoned > 0 {
		obs.ExportOversizeParts.WithLabelValues(signal, "framing").Add(float64(rep.Abandoned))
		if allow, _ := c.splitLog.Allow(signal + "/framing"); allow {
			slog.Default().Warn("abandoning an OTLP size split: the resource, scope or metric framing every "+
				"part must re-copy leaves too little room under the send cap, so what shares that framing ships as "+
				"one part over the cap and the collector will reject it; splitting it could cost thousands of "+
				"times its size. The rest of the payload is sent separately. Look for a sender pushing a "+
				"near-cap resource or scope attribute, or metric description; further reports are throttled",
				"signal", signal, "count", rep.Abandoned, "maxSendBytes", c.cfg.MaxSendBytes)
		}
	}
}

// noteSend is the ONE seam every wire send returns through, so no send path can count
// an attempt without reporting it.
//
// The outcome label is the payload's FATE: it lets an alert tell a collector that is
// down (transient) from one refusing what this agent sends (permanent, losing data).
func (c *Client) noteSend(signal string, err error, started time.Time) error {
	obs.Exports.WithLabelValues(signal, Class(err)).Inc()
	// A SLOW collector moves no outcome counter; it shows only here.
	obs.ExportDuration.WithLabelValues(signal).Observe(time.Since(started).Seconds())
	c.health.Note(signal, err)
	return err
}

// Retry runs send up to attempts times, waiting between attempts with a doubling
// backoff capped at backoff.Cap. A PERMANENT rejection returns immediately, and ctx
// cancellation between attempts returns the last error, marked as partly delivered if any
// attempt was.
func Retry(ctx context.Context, attempts int, initial time.Duration, send func() error) error {
	// Always send at least once: attempts <= 0 must not report success for a send that
	// never happened.
	if attempts < 1 {
		attempts = 1
	}
	var err error
	bo := backoff.New(initial)
	for attempt := range attempts {
		if attempt > 0 && !retryWait(bo, ctx) {
			return err
		}
		partly := isPartlyDelivered(err)
		if err = send(); err == nil {
			return nil
		}
		if partly {
			err = MarkPartlyDelivered(err)
		}
		if IsPermanent(err) {
			return err
		}
	}
	return err
}

// retryWait is Retry's wait between attempts; a test seam.
var retryWait = (*backoff.B).Wait

func (c *Client) ExportMetrics(ctx context.Context, md pmetric.Metrics) error {
	return Retry(ctx, c.cfg.RetryAttempts, c.cfg.RetryBackoff, func() error {
		return c.exportMetricsCounted(ctx, md)
	})
}

// exportMetricsCounted is one attempt plus its outcome count.
func (c *Client) exportMetricsCounted(ctx context.Context, md pmetric.Metrics) error {
	started := time.Now()
	err := c.exportMetricsOnce(ctx, md)
	return c.noteSend("metrics", err, started)
}

func (c *Client) exportMetricsOnce(ctx context.Context, md pmetric.Metrics) error {
	parts, rep := otlpsplit.MetricsWithReport(md, c.cfg.MaxSendBytes)
	c.noteSplit("metrics", len(parts), rep)
	return sendParts(ctx, parts, c.sendMetricsOnce)
}

func (c *Client) sendMetricsOnce(ctx context.Context, md pmetric.Metrics) error {
	ctx, cancel := context.WithTimeout(ctx, c.cfg.Timeout)
	defer cancel()
	if c.conn != nil {
		ctx, err := c.grpcAuth(ctx)
		if err != nil {
			return err
		}
		resp, err := c.metrics.Export(ctx, pmetricotlp.NewExportRequestFromMetrics(md))
		if err == nil {
			c.notePartial("metrics", resp.PartialSuccess().RejectedDataPoints(), resp.PartialSuccess().ErrorMessage())
		}
		return err
	}
	body, err := pmetricotlp.NewExportRequestFromMetrics(md).MarshalProto()
	if err != nil {
		return err
	}
	return c.httpExport(ctx, "metrics", c.metricsURL, body, metricsPartialSuccess)
}

// grpcAuth attaches the static headers and the bearer token as outgoing gRPC metadata.
func (c *Client) grpcAuth(ctx context.Context) (context.Context, error) {
	token, err := c.bearer()
	if err != nil {
		return nil, err
	}
	if len(c.headerKV) > 0 {
		ctx = metadata.AppendToOutgoingContext(ctx, c.headerKV...)
	}
	if token == "" {
		return ctx, nil
	}
	return metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+token), nil
}

// httpExport is the OTLP/HTTP send every signal shares, pdata and raw alike: post the
// body, then report the collector's partial_success.
//
// partial extracts the signal's (rejected, message) pair. An undecodable body returns
// (0, ""), never a failure: the payload WAS accepted.
func (c *Client) httpExport(ctx context.Context, signal, url string, body []byte, partial func([]byte) (int64, string)) error {
	raw, err := c.httpPost(ctx, url, body)
	if err != nil {
		return err
	}
	if len(raw) > 0 {
		rejected, msg := partial(raw)
		c.notePartial(signal, rejected, msg)
	}
	return nil
}

// Per-signal partial_success extractors. Package-level funcs, so passing them does not
// allocate.

func logsPartialSuccess(raw []byte) (int64, string) {
	resp := plogotlp.NewExportResponse()
	if resp.UnmarshalProto(raw) != nil {
		return 0, ""
	}
	return resp.PartialSuccess().RejectedLogRecords(), resp.PartialSuccess().ErrorMessage()
}

func metricsPartialSuccess(raw []byte) (int64, string) {
	resp := pmetricotlp.NewExportResponse()
	if resp.UnmarshalProto(raw) != nil {
		return 0, ""
	}
	return resp.PartialSuccess().RejectedDataPoints(), resp.PartialSuccess().ErrorMessage()
}

func tracesPartialSuccess(raw []byte) (int64, string) {
	resp := ptraceotlp.NewExportResponse()
	if resp.UnmarshalProto(raw) != nil {
		return 0, ""
	}
	return resp.PartialSuccess().RejectedSpans(), resp.PartialSuccess().ErrorMessage()
}

// pooledBody hands a pooled buffer to net/http, whose Close must not release it: on a
// redirect net/http closes the body twice, even when CheckRedirect refuses to follow it
// and possibly while the writeLoop still reads it, and the memory would go to another
// export.
//
// The buffer is released only once read to EOF, which proves the writeLoop is done with
// it. A body that never reached EOF is left to the GC.
type pooledBody struct {
	buf      *bufpool.Buffer
	consumed atomic.Bool
}

func (p *pooledBody) Read(b []byte) (int, error) {
	n, err := p.buf.Read(b)
	if err != nil { // io.EOF: nobody will read this buffer again
		p.consumed.Store(true)
	}
	return n, err
}

// Close is called by net/http, possibly twice. It must not release.
func (p *pooledBody) Close() error { return nil }

// release pools the buffer if the transport finished with it. Idempotent.
func (p *pooledBody) release() {
	if p.consumed.CompareAndSwap(true, false) {
		p.buf.Release()
	}
}

// httpPost POSTs one OTLP/HTTP body and returns the 2xx response body, bounded by
// maxExportRespBytes.
func (c *Client) httpPost(ctx context.Context, url string, body []byte) ([]byte, error) {
	token, err := c.bearer()
	if err != nil {
		return nil, err
	}
	var bodyReader io.Reader = bytes.NewReader(body)
	compressed := c.cfg.Compression == "gzip"
	var pb *pooledBody
	if compressed {
		gz, gerr := gzipBody(body, c.gzipLevel)
		if gerr != nil {
			return nil, gerr
		}
		pb = &pooledBody{buf: gz}
		bodyReader = pb
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bodyReader)
	if err != nil {
		if pb != nil {
			pb.buf.Release() // nothing has read it
		}
		return nil, err
	}
	if pb != nil {
		// net/http does not know the pooled type's length; without it the body goes out
		// chunked. Do NOT set req.GetBody: a transport-level replay would read released
		// memory.
		req.ContentLength = int64(pb.buf.Len())
		defer pb.release()
	}
	// Static headers FIRST, so the transport's own values win if a colliding key ever
	// slips past Validate.
	for i := 0; i+1 < len(c.headerKV); i += 2 {
		req.Header.Set(c.headerKV[i], c.headerKV[i+1])
	}
	req.Header.Set("Content-Type", "application/x-protobuf")
	if compressed {
		req.Header.Set("Content-Encoding", "gzip")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		_ = resp.Body.Close()
	}()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 256))
		return nil, &HTTPStatusError{Code: resp.StatusCode, Body: strings.TrimSpace(string(msg))}
	}
	// A 2xx may still carry partial_success, which must be counted: records the
	// collector rejected are lost.
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, maxExportRespBytes))
	return raw, nil
}

// maxExportRespBytes bounds the success body read for partial_success.
const maxExportRespBytes = 16 << 10

// HTTPStatusError is a non-2xx response from the OTLP/HTTP collector, typed so callers
// can classify it.
type HTTPStatusError struct {
	Code int
	Body string
}

func (e *HTTPStatusError) Error() string {
	return fmt.Sprintf("status %d: %s", e.Code, e.Body)
}

// notePartial reports an OTLP partial_success: the collector ACCEPTED the request and
// rejected n records within it.
//
// It must not fail the export: a retry would duplicate what succeeded, and the same
// records would be rejected again. So the loss is counted.
func (c *Client) notePartial(signal string, rejected int64, msg string) {
	if rejected <= 0 && msg == "" {
		return
	}
	if rejected > 0 {
		obs.ExportRejected.WithLabelValues(signal).Add(float64(rejected))
	}
	if allow, _ := c.partialLog.Allow(signal); allow {
		slog.Default().Warn("the collector accepted the payload but rejected records within it (partial_success)",
			"signal", signal, "rejected", rejected, "collectorMessage", msg)
	}
}
