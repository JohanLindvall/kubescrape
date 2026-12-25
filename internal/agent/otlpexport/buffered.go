// SPDX-License-Identifier: MIT

package otlpexport

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/ptrace"

	"github.com/JohanLindvall/kubescrape/internal/logdedupe"
	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// singleAttempt is the seam through which the drain reaches an exporter's
// SINGLE-ATTEMPT sends. The drain owns retry policy, and ExportMetrics retries
// internally, so without it the attempts multiply.
type singleAttempt interface {
	singleAttemptSends() (logs func(context.Context, plog.Logs) error, metrics func(context.Context, pmetric.Metrics) error)
}

// Exporter exports logs and metrics.
type Exporter interface {
	ExportLogs(ctx context.Context, ld plog.Logs) error
	ExportMetrics(ctx context.Context, md pmetric.Metrics) error
}

// TracesExporter exports traces.
type TracesExporter interface {
	ExportTraces(ctx context.Context, td ptrace.Traces) error
}

// Buffered is a disk-backed write-ahead buffer in front of an exporter, for logs,
// metrics and OWNED traces (see owned.go). Exports return once the batch is persisted,
// so producers can commit their progress; Run drains each queue to the real exporter,
// and a batch is removed only after the collector acknowledges it (at-least-once,
// surviving restarts). A full queue makes Export return diskqueue.ErrFull, which
// back-pressures the tailer.
//
// With no traces spool open an owned payload passes through: the marker asks for
// durability, it does not require it.
type Buffered struct {
	inner   Exporter // direct path for a signal with no buffer
	logs    *sink[plog.Logs]
	metrics *sink[pmetric.Metrics]
	traces  *sink[ptrace.Traces] // nil unless a traces spool was opened
	log     *slog.Logger
	// drainGate holds ONE token, taken for the whole of Run and of FinalDrain: both
	// drive the same queue readers and per-sink bookkeeping, none of it synchronised,
	// and the agent joins Run on a bounded budget, so the two can overlap.
	//
	// A channel, not a Mutex, because FinalDrain must honour its deadline instead of
	// blocking behind a wedged drain. Giving up is safe: whatever is still spooled
	// redelivers on the next start.
	drainGate chan struct{}
}

// NewBuffered wraps inner. Any buffer may be nil to export that signal directly.
// traceBuf is used only for payloads marked Own(ctx).
func NewBuffered(inner Exporter, logBuf, metricBuf, traceBuf *Buffer, backoff time.Duration, log *slog.Logger) *Buffered {
	if backoff <= 0 {
		backoff = time.Second
	}
	if log == nil {
		log = slog.Default()
	}
	b := &Buffered{inner: inner, log: log, drainGate: make(chan struct{}, 1)}
	b.drainGate <- struct{}{} // the token starts free: FinalDrain without a Run must not wait
	// Without single-attempt sends, retries multiply (drain x client = up to 15 wire
	// sends per cycle), so the fallback warns.
	sendLogs, sendMetrics := inner.ExportLogs, inner.ExportMetrics
	if sa, ok := inner.(singleAttempt); ok {
		sendLogs, sendMetrics = sa.singleAttemptSends()
	} else {
		log.Warn("inner exporter exposes no single-attempt sends; the drain's retries will stack on the exporter's own",
			"type", fmt.Sprintf("%T", inner))
	}
	// The raw seam is separate and optional; see rawsend.go.
	var rawLogs, rawMetrics, rawTraces func(context.Context, []byte) error
	var rawMaxBytes int
	if ra, ok := inner.(rawSingleAttempt); ok {
		rawLogs, rawMetrics, rawTraces, rawMaxBytes = ra.rawSingleAttemptSends()
	}
	// What the recovery scan dropped or truncated is data no drain will ever see.
	for kind, buf := range map[string]*Buffer{"logs": logBuf, "metrics": metricBuf, "traces": traceBuf} {
		if buf == nil {
			continue
		}
		buf.kind, buf.log = kind, log
		st := buf.stats()
		if lost := truncatedBytes(st); lost > 0 {
			obs.BufferTruncated.WithLabelValues(kind).Add(float64(lost))
			log.Error("disk buffer lost data to damage discovered at open",
				"signal", kind, "bytesLost", lost)
		}
	}
	if logBuf != nil {
		lm := plog.ProtoMarshaler{}
		lu := plog.ProtoUnmarshaler{}
		b.logs = &sink[plog.Logs]{
			buf: logBuf, backoff: backoff, log: log, kind: "logs",
			enqueueWarns: logdedupe.New(3, bufferWarnEvery),
			marshal:      lm.MarshalLogs,
			unmarshal:    lu.UnmarshalLogs,
			count:        plog.Logs.LogRecordCount,
			send:         sendLogs,
			sendRaw:      rawLogs, maxSendBytes: rawMaxBytes,
		}
	}
	if metricBuf != nil {
		mm := pmetric.ProtoMarshaler{}
		mu := pmetric.ProtoUnmarshaler{}
		b.metrics = &sink[pmetric.Metrics]{
			buf: metricBuf, backoff: backoff, log: log, kind: "metrics",
			enqueueWarns: logdedupe.New(3, bufferWarnEvery),
			marshal:      mm.MarshalMetrics,
			unmarshal:    mu.UnmarshalMetrics,
			count:        pmetric.Metrics.DataPointCount,
			send:         sendMetrics,
			sendRaw:      rawMetrics, maxSendBytes: rawMaxBytes,
		}
	}
	if te, ok := inner.(TracesExporter); ok && traceBuf != nil {
		tm := ptrace.ProtoMarshaler{}
		tu := ptrace.ProtoUnmarshaler{}
		b.traces = &sink[ptrace.Traces]{
			buf: traceBuf, backoff: backoff, log: log, kind: "traces",
			enqueueWarns: logdedupe.New(3, bufferWarnEvery),
			marshal:      tm.MarshalTraces,
			unmarshal:    tu.UnmarshalTraces,
			count:        ptrace.Traces.SpanCount,
			// No counted-unwrap twin, as sendLogs/sendMetrics have: Client.ExportTraces
			// is ALREADY a single counted attempt.
			send:    te.ExportTraces,
			sendRaw: rawTraces, maxSendBytes: rawMaxBytes,
		}
	} else if traceBuf != nil {
		log.Error("a traces disk buffer was opened but the exporter does not support traces; owned trace payloads will be refused")
	}
	return b
}

// ExportTraces spools an OWNED payload (see Own) and passes every other one straight to
// the inner exporter.
func (b *Buffered) ExportTraces(ctx context.Context, td ptrace.Traces) error {
	if b.traces != nil && Owned(ctx) {
		return b.traces.enqueue(td)
	}
	if te, ok := b.inner.(TracesExporter); ok {
		return te.ExportTraces(ctx, td)
	}
	return errors.New("inner exporter does not support traces")
}

// ExportLogs durably enqueues a log batch; with no log spool it exports directly.
func (b *Buffered) ExportLogs(ctx context.Context, ld plog.Logs) error {
	if b.logs == nil {
		return b.inner.ExportLogs(ctx, ld)
	}
	return b.logs.enqueue(ld)
}

// ExportMetrics durably enqueues a metric batch; with no metric spool it exports
// directly.
func (b *Buffered) ExportMetrics(ctx context.Context, md pmetric.Metrics) error {
	if b.metrics == nil {
		return b.inner.ExportMetrics(ctx, md)
	}
	return b.metrics.enqueue(md)
}

// acquireDrain takes the drain token (see drainGate), or reports false when ctx ends
// first.
func (b *Buffered) acquireDrain(ctx context.Context) bool {
	select {
	case <-b.drainGate:
		return true
	case <-ctx.Done():
		return false
	}
}

func (b *Buffered) releaseDrain() { b.drainGate <- struct{}{} }

// Run drains every open spool until ctx is done, and for up to drainSendGrace longer to
// finish a send in flight.
func (b *Buffered) Run(ctx context.Context) {
	if !b.acquireDrain(ctx) {
		return // already cancelled, or another drain pass owns the queues
	}
	defer b.releaseDrain()
	var wg sync.WaitGroup
	for _, run := range []func(context.Context){b.logs.drain, b.metrics.drain, b.traces.drain} {
		wg.Go(func() { run(ctx) })
	}
	wg.Wait()
}

// Stats reports each signal's disk-buffer occupancy.
func (b *Buffered) Stats() map[string]obs.BufferStat {
	out := map[string]obs.BufferStat{}
	for kind, buf := range map[string]*Buffer{"logs": b.logs.bufOf(), "metrics": b.metrics.bufOf(), "traces": b.traces.bufOf()} {
		if buf == nil {
			continue
		}
		st := buf.stats()
		out[kind] = obs.BufferStat{Backlog: st.BacklogBytes, Cap: st.MaxBytes, Segments: st.Segments}
	}
	return out
}

// FinalDrain empties every open spool, returning when they run dry or ctx expires, and
// reports what is then left. Run stops taking batches when its context is cancelled, so
// what is exported during the shutdown would otherwise wait for the next start of this pod
// ON THIS NODE, and be lost if it never comes. Call it with a bounded fresh context after
// the last export, before closing the exporter and spools.
//
// A producer that outlives the shutdown budget can still enqueue afterwards; that stays
// spooled. If a running drain does not release the token within ctx, this drains
// nothing rather than race it.
func (b *Buffered) FinalDrain(ctx context.Context) error {
	if !b.acquireDrain(ctx) {
		return b.left("the background drain did not stop in time")
	}
	defer b.releaseDrain()
	var wg sync.WaitGroup
	for _, run := range []func(context.Context){b.logs.drainUntilEmpty, b.metrics.drainUntilEmpty, b.traces.drainUntilEmpty} {
		wg.Go(func() { run(ctx) })
	}
	wg.Wait()
	return b.left("it could not be delivered in time")
}

// left returns an error that says how much every spool still holds, nil for nothing.
func (b *Buffered) left(why string) error {
	var held []string
	for _, s := range []struct {
		kind string
		buf  *Buffer
	}{{"logs", b.logs.bufOf()}, {"metrics", b.metrics.bufOf()}, {"traces", b.traces.bufOf()}} {
		if s.buf == nil {
			continue
		}
		if st := s.buf.stats(); st.Backlog > 0 {
			held = append(held, fmt.Sprintf("%s: %d batches, %d bytes", s.kind, st.Backlog, st.BacklogBytes))
		}
	}
	if len(held) == 0 {
		return nil
	}
	return fmt.Errorf("telemetry left in the disk buffer, which delivers it on the next start on this node (%s): %s",
		strings.Join(held, "; "), why)
}
