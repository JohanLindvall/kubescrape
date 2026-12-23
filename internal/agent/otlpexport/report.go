// SPDX-License-Identifier: MIT

package otlpexport

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// The destination-health report. Two narratives, and only the first is a state machine:
//
// - the DESTINATION narrative (transition warn, throttled re-warn, recovery info)
//   describes reachability, and only TRANSIENT outcomes move it;
// - a permanently rejected PAYLOAD gets its own throttled line and touches no state.
//   The collector answered and accepts the next batch, so feeding it into the state
//   machine would flap failing/accepting on every export.

// FailureReporter tracks one destination's per-signal send outcomes. Create it with
// NewFailureReporter. Safe for concurrent use.
type FailureReporter struct {
	log *slog.Logger
	// what names the destination in the message; attrs are the key/values every line
	// about it carries.
	what  string
	attrs []any
	every time.Duration

	// failing is how many signals are in the failed state, read WITHOUT the lock so
	// that a successful export, the hot path, takes neither a mutex nor a clock read.
	failing atomic.Int32

	mu sync.Mutex
	// state is the reachability narrative and rejected the rejection throttle, each per
	// signal.
	state    map[string]*failState
	rejected map[string]*rejectState
	now      func() time.Time // injectable for tests
}

type failState struct {
	failures int64
	since    time.Time
	lastLog  time.Time
}

// rejectState throttles the per-payload rejection line. It has no recovered edge: an
// accepted batch says nothing about the refused one.
type rejectState struct {
	// rejections and windowStart accumulate between lines, so a line can say how many
	// payloads were dropped and over how long.
	rejections  int64
	windowStart time.Time
	lastLog     time.Time
}

const failWarnEvery = 5 * time.Minute

// NewFailureReporter reports outcomes for one destination. A nil logger uses the
// process default.
func NewFailureReporter(log *slog.Logger, what string, attrs ...any) *FailureReporter {
	if log == nil {
		log = slog.Default()
	}
	return &FailureReporter{
		log: log, what: what, attrs: attrs, every: failWarnEvery,
		state: map[string]*failState{}, rejected: map[string]*rejectState{}, now: time.Now,
	}
}

// Note records one export outcome for signal and logs it if the destination changed
// state or has been failing long enough to re-warn. A permanent rejection goes to
// noteRejected.
//
// A CANCELLED export is not a failure: shutdown cancels every in-flight send, and an
// ingest sender may give up mid-send, with a healthy collector.
func (r *FailureReporter) Note(signal string, err error) {
	if cancelled(err) {
		return
	}
	if err != nil && IsPermanent(err) {
		r.noteRejected(signal, err)
		return
	}
	if err == nil && r.failing.Load() == 0 {
		return // the steady state takes no lock and no clock
	}
	now := r.now()
	r.mu.Lock()
	st, ok := r.state[signal]
	if !ok {
		st = &failState{}
		r.state[signal] = st
	}
	var (
		recovered bool
		warn      bool
		failures  int64
		since     time.Time
	)
	if err == nil {
		if st.failures > 0 {
			recovered, failures, since = true, st.failures, st.since
			*st = failState{}
			r.failing.Add(-1)
		}
	} else {
		if st.failures == 0 {
			st.since = now
			warn = true
			r.failing.Add(1)
		} else if now.Sub(st.lastLog) >= r.every {
			warn = true
		}
		st.failures++
		if warn {
			st.lastLog = now
		}
		failures, since = st.failures, st.since
	}
	r.mu.Unlock()

	switch {
	case recovered:
		args := append([]any{"signal", signal, "failures", failures, "outage", now.Sub(since).Round(time.Second)}, r.attrs...)
		r.log.Info("exports to "+r.what+" are being accepted again", args...)
	case warn:
		// class is always "transient" here; it stays so that the line reads like the
		// rejection line and the kubescrape_export_requests_total outcome label.
		args := []any{"signal", signal, "class", Class(err), "failures", failures}
		if failures > 1 {
			// On the first line it is 0 by definition.
			args = append(args, "failing", now.Sub(since).Round(time.Second))
		}
		args = append(args, "note", Diagnose(err), "error", err)
		args = append(args, r.attrs...)
		r.log.Warn("exports to "+r.what+" are failing; this telemetry is not reaching its destination", args...)
	}
}

// cancelled reports whether err is a cancelled export, in either spelling: grpc-go's
// codes.Canceled status does not match errors.Is(err, context.Canceled).
func cancelled(err error) bool {
	return err != nil && (errors.Is(err, context.Canceled) || status.Code(err) == codes.Canceled)
}

// noteRejected reports a PERMANENTLY rejected payload: throttled per signal, with the
// count and span since the previous line, and touching no destination state.
func (r *FailureReporter) noteRejected(signal string, err error) {
	now := r.now()
	r.mu.Lock()
	st, ok := r.rejected[signal]
	if !ok {
		st = &rejectState{windowStart: now}
		r.rejected[signal] = st
	}
	st.rejections++
	warn := st.lastLog.IsZero() || now.Sub(st.lastLog) >= r.every
	var (
		count int64
		span  time.Duration
	)
	if warn {
		count, span = st.rejections, now.Sub(st.windowStart)
		st.lastLog, st.windowStart, st.rejections = now, now, 0
	}
	r.mu.Unlock()
	if !warn {
		return
	}
	args := []any{"signal", signal, "class", "permanent", "rejected", count}
	if count > 1 {
		// On the first line the span is 0 by definition.
		args = append(args, "over", span.Round(time.Second))
	}
	args = append(args, "note", Diagnose(err), "error", err)
	args = append(args, r.attrs...)
	r.log.Warn(r.what+" rejected this telemetry outright; it is dropped rather than retried", args...)
}

// note404 is the hint for a 404 on either protocol (see grpcHTTP404).
const note404 = "the endpoint answered 404 (no such path); check the endpoint's base URL, and over gRPC whether an ingress or proxy in front of the collector lacks a route for it (retried, in case a rollout is reprogramming its routes)"

// Diagnose names the likeliest cause of an export failure, for the `note` key. An
// unrecognised error gets no note: a wrong hint costs more than a missing one.
func Diagnose(err error) string {
	if err == nil {
		return ""
	}
	if he, ok := errors.AsType[*HTTPStatusError](err); ok {
		switch {
		case he.Code == 401 || he.Code == 403:
			return "the receiver rejected the credentials; check the bearer token file this destination presents (-otlp-bearer-token-file on the default chain; a route, a per-signal export override and the trace tier's shard hop each name their own) and any static headers. The payload is retried, so fixing the credential recovers it"
		case he.Code == 404:
			return note404
		case he.Code == 413:
			return "the collector's body limit is smaller than what is being sent; lower the agent's -otlp-max-send-bytes or raise the receiver's limit"
		case he.Code == 415:
			return "the collector refused the media type; this client sends application/x-protobuf, so the endpoint is probably not an OTLP/HTTP receiver"
		case he.Code == 429 || he.Code == 503:
			return "the collector is back-pressuring or unavailable; the payload is retried"
		case he.Code == 400:
			return "the collector rejected the payload as malformed; it will not be retried"
		case he.Code >= 300 && he.Code < 400:
			return "the endpoint redirected and this client does not follow redirects (a replayed body could read reused memory); point the endpoint at the final URL — a redirect to https:// means the endpoint should be https://"
		}
		return ""
	}
	if st, ok := status.FromError(err); ok && st.Code() != codes.Unknown {
		switch st.Code() {
		case codes.Unimplemented:
			if grpcHTTP404(err) {
				// Something in front of the collector answered a plain HTTP 404.
				return note404
			}
			return "the collector does not serve this signal on this endpoint; check that the receiver has a pipeline for it"
		case codes.Unauthenticated, codes.PermissionDenied:
			return "the receiver rejected the credentials; check the bearer token file this destination presents (-otlp-bearer-token-file on the default chain; a route, a per-signal export override and the trace tier's shard hop each name their own) and any static headers"
		case codes.ResourceExhausted:
			return "the collector refused the payload for its size or its own back-pressure; lower the agent's -otlp-max-send-bytes if this persists"
		case codes.DeadlineExceeded:
			return "the export did not finish inside -otlp-timeout; the collector is slow, unreachable, or the payload is too large for the link"
		}
	}
	// Below the status layer: the transport never got an answer.
	var dnsErr *net.DNSError
	if errors.As(err, &dnsErr) && dnsErr.IsNotFound {
		return "the endpoint's host does not resolve; check the name and namespace of the collector Service"
	}
	msg := err.Error()
	switch {
	case strings.Contains(msg, "connection refused"):
		return "nothing is listening at the endpoint; check the endpoint host and port and whether the collector is running"
	case strings.Contains(msg, "no such host"):
		return "the endpoint's host does not resolve; check the name and namespace of the collector Service"
	case strings.Contains(msg, "first record does not look like a TLS handshake"),
		strings.Contains(msg, "server gave HTTP response to HTTPS client"):
		return "the endpoint speaks plaintext but this client is using TLS; set -otlp-insecure for gRPC, or an http:// endpoint for OTLP/HTTP"
	// The opposite direction: a PLAINTEXT gRPC client whose first read of the HTTP/2
	// server preface failed.
	case strings.Contains(msg, "error reading server preface") && strings.Contains(msg, "looked like an HTTP/1.1 header"):
		return "the endpoint speaks HTTP/1.1, not gRPC; it is probably an OTLP/HTTP port (4318): use the collector's gRPC port, or protocol http"
	case strings.Contains(msg, "error reading server preface"):
		// A TLS listener aborting a plaintext client looks like this, but so does a
		// gRPC server closing early, hence hedged.
		return "the endpoint did not answer as a plaintext gRPC server; if it serves TLS, set insecure: false on this destination (-otlp-insecure defaults to true, and a route or export override inherits it)"
	case strings.Contains(msg, "x509:"), strings.Contains(msg, "tls:"), strings.Contains(msg, "certificate"):
		return "TLS could not be established; check the CA bundle this destination verifies with (-otlp-tls-ca-file on the default chain, caFile on a route or export override), the certificate's names, or set -otlp-tls-insecure-skip-verify (insecureSkipVerify on a route or override) to confirm that is the cause"
	case strings.Contains(msg, "i/o timeout"), strings.Contains(msg, "context deadline exceeded"):
		return "the endpoint did not answer inside -otlp-timeout; check network policy and that the port is the collector's OTLP port"
	}
	return ""
}
