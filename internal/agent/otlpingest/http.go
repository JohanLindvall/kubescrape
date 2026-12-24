// SPDX-License-Identifier: MIT

package otlpingest

// The OTLP/HTTP arm of the ingest receiver; reading the body is httpbody.go's.

import (
	"context"
	"errors"
	"net/http"

	"go.opentelemetry.io/collector/pdata/plog/plogotlp"
	"go.opentelemetry.io/collector/pdata/pmetric/pmetricotlp"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
)

// servePush is the body of the three HTTP push handlers. Its order matters:
//
//  1. The body's byte charge is held until the handler returns, since the body
//     stays alive through enrichment and the forward.
//  2. The in-flight slot is acquired after the read. Held across the upload, 32
//     slow bodies could shed every other sender on the node until ReadTimeout.
//     The byte budget bounds the read itself.
//  3. The estimated decoded size is charged before the unmarshal, so it bounds
//     the peak, not just how long a decoded payload is kept.
//
// Every shed is 429 + Retry-After, because the sender still holds the payload. A
// payload that does not unmarshal is a permanent 400.
func (s *Server) servePush(w http.ResponseWriter, r *http.Request,
	signal string,
	// size estimates what the body decodes into (decodedLogsSize and siblings).
	size func(body []byte) int64,
	decode func(body []byte) error,
	handle func(ctx context.Context) (ProtoMarshaler, error),
) {
	body, charged, err := s.body.Read(r)
	if err != nil {
		// The reader counts and warns its other refusals itself. The byte budget is
		// the receiver protecting itself, so it is reported here.
		if errors.Is(err, errBufferBudget) {
			s.noteShed(shedBuffer, r.RemoteAddr)
		}
		writeBodyError(w, err)
		return
	}
	defer s.body.Release(charged)
	if !s.acquire() {
		s.noteShed(shedInFlight, r.RemoteAddr)
		writeShed(w, errInFlight)
		return
	}
	defer s.release()
	decoded := size(body)
	if !s.chargeDecoded(decoded) {
		s.noteShed(shedDecoded, r.RemoteAddr)
		writeShed(w, errDecodedBudget)
		return
	}
	defer s.decoded.release(decoded)
	if err := decode(body); err != nil {
		s.body.noteMalformed(r, err)
		http.Error(w, "malformed OTLP "+signal+" payload", http.StatusBadRequest)
		return
	}
	ctx := r.Context()
	if s.stampPeer {
		ctx = withPeerIP(ctx, r.RemoteAddr)
	}
	resp, err := handle(ctx)
	if err != nil {
		// The receiver's own refusal keeps its words. A forward failure's text
		// names the collector and tenant destinations, so it goes only to the log
		// (see forwardFailureText).
		if r, ok := errors.AsType[receiveRefusal](err); ok {
			http.Error(w, r.err.Error(), httpForwardStatus(r.err))
			return
		}
		http.Error(w, s.noteForwardFailure(signal, r.RemoteAddr, err), httpForwardStatus(err))
		return
	}
	writeProto(w, resp)
}

func (s *Server) handleHTTPLogs(w http.ResponseWriter, r *http.Request) {
	req := plogotlp.NewExportRequest()
	s.servePush(w, r, "logs", decodedLogsSize, req.UnmarshalProto, func(ctx context.Context) (ProtoMarshaler, error) {
		if err := s.forwardLogs(ctx, req.Logs()); err != nil {
			return nil, err
		}
		return plogotlp.NewExportResponse(), nil
	})
}

func (s *Server) handleHTTPMetrics(w http.ResponseWriter, r *http.Request) {
	req := pmetricotlp.NewExportRequest()
	s.servePush(w, r, "metrics", decodedMetricsSize, req.UnmarshalProto, func(ctx context.Context) (ProtoMarshaler, error) {
		if err := s.forwardMetrics(ctx, req.Metrics()); err != nil {
			return nil, err
		}
		return pmetricotlp.NewExportResponse(), nil
	})
}

func (s *Server) handleHTTPTraces(w http.ResponseWriter, r *http.Request) {
	req := ptraceotlp.NewExportRequest()
	s.servePush(w, r, "traces", decodedTracesSize, req.UnmarshalProto, func(ctx context.Context) (ProtoMarshaler, error) {
		if err := s.forwardTraces(ctx, req.Traces()); err != nil {
			return nil, err
		}
		return ptraceotlp.NewExportResponse(), nil
	})
}
