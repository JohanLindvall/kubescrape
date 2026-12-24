// SPDX-License-Identifier: MIT

package otlpexport

// Sending a payload that is ALREADY the wire bytes.
//
// The disk buffer spools ProtoMarshaler output, which is byte-identical to the OTLP
// ExportRequest body (TestSpooledBytesAreTheWireBytes pins it), so the drain can skip
// decoding and re-encoding it. A foreign Exporter cannot promise this equivalence, so
// the seam is unexported.
//
// OWNERSHIP: the bytes must not be the queue reader's buffer. Both transports can still
// reference a request body after a FAILED attempt returns, and the drain's next queue
// operation reuses that buffer. The caller copies once per batch.

import (
	"context"
	"errors"
	"time"

	"go.opentelemetry.io/collector/pdata/plog/plogotlp"
	"go.opentelemetry.io/collector/pdata/pmetric/pmetricotlp"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/encoding"
	"google.golang.org/grpc/mem"
)

// errNoRawCodec refuses a gRPC client with no proto codec to borrow;
// rawSingleAttemptSends already withholds the path then.
var errNoRawCodec = errors.New("no proto codec registered for the raw send path")

// protoCodecName is the codec rawCodec borrows for RESPONSE decoding.
const protoCodecName = "proto"

// rawSingleAttempt is the seam for handing pre-marshaled bytes to the wire. A payload
// over maxBytes must be decoded and split (<= 0 = splitting disabled). All three funcs
// are nil when the client cannot offer the path.
type rawSingleAttempt interface {
	rawSingleAttemptSends() (logs, metrics, traces func(context.Context, []byte) error, maxBytes int)
}

// rawCodec sends one pre-marshaled request body verbatim and delegates the response to
// the registered proto codec, so partial_success is still decoded. One per call: it
// carries that call's payload. Name() is the inner codec's, which keeps the
// content-type header unchanged.
type rawCodec struct {
	payload []byte
	inner   encoding.CodecV2
}

func (c *rawCodec) Marshal(any) (mem.BufferSlice, error) {
	// SliceBuffer's Free is a no-op, so grpc never pools or mutates these bytes. It can
	// still reference them after a failed Invoke (see OWNERSHIP above).
	return mem.BufferSlice{mem.SliceBuffer(c.payload)}, nil
}

func (c *rawCodec) Unmarshal(data mem.BufferSlice, v any) error { return c.inner.Unmarshal(data, v) }

func (c *rawCodec) Name() string { return c.inner.Name() }

// rawCall builds the per-call codec option, or reports false when this client has no
// proto codec to borrow.
func (c *Client) rawCall(data []byte) (grpc.CallOption, bool) {
	if c.protoCodec == nil {
		return nil, false
	}
	return grpc.ForceCodecV2(&rawCodec{payload: data, inner: c.protoCodec}), true
}

func (c *Client) rawSingleAttemptSends() (func(context.Context, []byte) error, func(context.Context, []byte) error, func(context.Context, []byte) error, int) {
	if c.conn != nil && c.protoCodec == nil {
		return nil, nil, nil, 0
	}
	return c.exportRawLogsCounted, c.exportRawMetricsCounted, c.exportRawTracesCounted, c.cfg.MaxSendBytes
}

// The counted wrappers mirror exportLogsCounted and friends: the raw path must feed the
// same outcome counter and health report.

func (c *Client) exportRawLogsCounted(ctx context.Context, data []byte) error {
	started := time.Now()
	err := c.sendRawLogsOnce(ctx, data)
	return c.noteSend("logs", err, started)
}

func (c *Client) exportRawMetricsCounted(ctx context.Context, data []byte) error {
	started := time.Now()
	err := c.sendRawMetricsOnce(ctx, data)
	return c.noteSend("metrics", err, started)
}

func (c *Client) exportRawTracesCounted(ctx context.Context, data []byte) error {
	started := time.Now()
	err := c.sendRawTracesOnce(ctx, data)
	return c.noteSend("traces", err, started)
}

func (c *Client) sendRawLogsOnce(ctx context.Context, data []byte) error {
	ctx, cancel := context.WithTimeout(ctx, c.cfg.Timeout)
	defer cancel()
	if c.conn != nil {
		opt, ok := c.rawCall(data)
		if !ok {
			return errNoRawCodec
		}
		ctx, err := c.grpcAuth(ctx)
		if err != nil {
			return err
		}
		// The request VALUE is ignored: rawCodec marshals the payload instead.
		resp, err := c.logs.Export(ctx, plogotlp.NewExportRequest(), opt)
		if err == nil {
			c.notePartial("logs", resp.PartialSuccess().RejectedLogRecords(), resp.PartialSuccess().ErrorMessage())
		}
		return err
	}
	return c.httpExport(ctx, "logs", c.logsURL, data, logsPartialSuccess)
}

func (c *Client) sendRawMetricsOnce(ctx context.Context, data []byte) error {
	ctx, cancel := context.WithTimeout(ctx, c.cfg.Timeout)
	defer cancel()
	if c.conn != nil {
		opt, ok := c.rawCall(data)
		if !ok {
			return errNoRawCodec
		}
		ctx, err := c.grpcAuth(ctx)
		if err != nil {
			return err
		}
		resp, err := c.metrics.Export(ctx, pmetricotlp.NewExportRequest(), opt)
		if err == nil {
			c.notePartial("metrics", resp.PartialSuccess().RejectedDataPoints(), resp.PartialSuccess().ErrorMessage())
		}
		return err
	}
	return c.httpExport(ctx, "metrics", c.metricsURL, data, metricsPartialSuccess)
}

func (c *Client) sendRawTracesOnce(ctx context.Context, data []byte) error {
	ctx, cancel := context.WithTimeout(ctx, c.cfg.Timeout)
	defer cancel()
	if c.conn != nil {
		opt, ok := c.rawCall(data)
		if !ok {
			return errNoRawCodec
		}
		ctx, err := c.grpcAuth(ctx)
		if err != nil {
			return err
		}
		resp, err := c.traces.Export(ctx, ptraceotlp.NewExportRequest(), opt)
		if err == nil {
			c.notePartial("traces", resp.PartialSuccess().RejectedSpans(), resp.PartialSuccess().ErrorMessage())
		}
		return err
	}
	return c.httpExport(ctx, "traces", c.tracesURL, data, tracesPartialSuccess)
}

// rawSingleAttemptSends resolves each signal to its destination. maxBytes is the
// smallest of theirs, the only value safe for all of them.
func (p *PerSignal) rawSingleAttemptSends() (func(context.Context, []byte) error, func(context.Context, []byte) error, func(context.Context, []byte) error, int) {
	logs, metrics, traces := p.logsClient(), p.metricsClient(), p.tracesClient()
	maxBytes := 0
	for _, c := range []*Client{logs, metrics, traces} {
		if c == nil {
			continue
		}
		if c.conn != nil && c.protoCodec == nil {
			return nil, nil, nil, 0
		}
		if m := c.cfg.MaxSendBytes; m > 0 && (maxBytes == 0 || m < maxBytes) {
			maxBytes = m
		}
	}
	var lf, mf, tf func(context.Context, []byte) error
	if logs != nil {
		lf = logs.exportRawLogsCounted
	}
	if metrics != nil {
		mf = metrics.exportRawMetricsCounted
	}
	if traces != nil {
		tf = traces.exportRawTracesCounted
	}
	return lf, mf, tf, maxBytes
}
