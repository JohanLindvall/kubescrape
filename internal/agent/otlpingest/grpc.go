// SPDX-License-Identifier: MIT

package otlpingest

// The gRPC arm of the ingest receiver; admission is grpcadmit.go's.

import (
	"context"
	"errors"

	"go.opentelemetry.io/collector/pdata/plog/plogotlp"
	"go.opentelemetry.io/collector/pdata/pmetric/pmetricotlp"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
)

// grpcExport is the shared shape of the three Export wrappers. The sender gets a
// status its SDK retries correctly and a fixed text; the detail goes to the log.
func (s *Server) grpcExport(ctx context.Context, signal string, forward func(ctx context.Context) error) error {
	pctx := ctx
	if s.stampPeer {
		pctx = grpcPeerCtx(ctx)
	}
	err := forward(pctx)
	if err == nil {
		return nil
	}
	// The receiver's own refusal keeps its words (receiveRefusal).
	if r, ok := errors.AsType[receiveRefusal](err); ok {
		return GRPCForwardStatus(r.err)
	}
	return redactedForwardStatus(err, s.noteForwardFailure(signal, grpcPeerAddr(ctx), err))
}

type logsGRPC struct {
	plogotlp.UnimplementedGRPCServer
	s *Server
}

func (g *logsGRPC) Export(ctx context.Context, req plogotlp.ExportRequest) (plogotlp.ExportResponse, error) {
	err := g.s.grpcExport(ctx, "logs", func(ctx context.Context) error { return g.s.forwardLogs(ctx, req.Logs()) })
	if err != nil {
		return plogotlp.ExportResponse{}, err
	}
	return plogotlp.NewExportResponse(), nil
}

type metricsGRPC struct {
	pmetricotlp.UnimplementedGRPCServer
	s *Server
}

func (g *metricsGRPC) Export(ctx context.Context, req pmetricotlp.ExportRequest) (pmetricotlp.ExportResponse, error) {
	err := g.s.grpcExport(ctx, "metrics", func(ctx context.Context) error { return g.s.forwardMetrics(ctx, req.Metrics()) })
	if err != nil {
		return pmetricotlp.ExportResponse{}, err
	}
	return pmetricotlp.NewExportResponse(), nil
}

type tracesGRPC struct {
	ptraceotlp.UnimplementedGRPCServer
	s *Server
}

func (g *tracesGRPC) Export(ctx context.Context, req ptraceotlp.ExportRequest) (ptraceotlp.ExportResponse, error) {
	err := g.s.grpcExport(ctx, "traces", func(ctx context.Context) error { return g.s.forwardTraces(ctx, req.Traces()) })
	if err != nil {
		return ptraceotlp.ExportResponse{}, err
	}
	return ptraceotlp.NewExportResponse(), nil
}
