// SPDX-License-Identifier: MIT

package otlpingest

// What a sender is answered when its push could not be forwarded, on both
// transports.

import (
	"net/http"
	"time"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/JohanLindvall/kubescrape/internal/agent/otlpexport"
	"github.com/JohanLindvall/kubescrape/internal/peerip"
)

// GRPCForwardStatus is grpcForwardStatus for the trace tier's internal receiver.
func GRPCForwardStatus(err error) error { return grpcForwardStatus(err) }

// grpcForwardStatus maps a forwarding failure onto a gRPC status the sender's SDK
// retries correctly. A bare error would surface as codes.Unknown, which is
// non-retryable, so senders would drop batches on transient conditions.
func grpcForwardStatus(err error) error {
	code := grpcForwardCode(err)
	// Already that status: relay it verbatim. Re-wrapping would bury its message
	// and drop its details, RetryInfo included.
	if st, ok := status.FromError(err); ok && st.Code() == code {
		return err
	}
	return status.Error(code, err.Error())
}

// grpcForwardCode is the classification alone, shared by the relaying and the
// redacting arm. IsPermanent must be asked first: an upstream Unauthenticated or
// Internal is transient here, but relayed as is the sender would drop the batch.
func grpcForwardCode(err error) codes.Code {
	if otlpexport.IsPermanent(err) {
		return codes.InvalidArgument
	}
	// A bare ResourceExhausted is not retryable to senders, so it becomes
	// Unavailable below.
	if st, ok := status.FromError(err); ok && otlpexport.RetryableStatus(st) {
		return st.Code()
	}
	return codes.Unavailable
}

// HTTPForwardStatus is the HTTP counterpart of GRPCForwardStatus: 400 for a
// permanent failure, else a retryable 503.
func HTTPForwardStatus(err error) int {
	if otlpexport.IsPermanent(err) {
		return http.StatusBadRequest
	}
	return http.StatusServiceUnavailable
}

// receiveRefusal marks an error the receive-path guard produced
// (ServerConfig.RejectTraces) rather than the forward. Its text is kubescrape's
// own and reaches the unauthenticated sender verbatim, so a guard must never name
// a destination in it. Both transports unwrap it before classifying.
type receiveRefusal struct{ err error }

func (r receiveRefusal) Error() string { return r.err.Error() }

func (r receiveRefusal) Unwrap() error { return r.err }

// forwardFailureText is all an application-facing listener tells a sender about a
// failed forward. The error itself names the collector's address, quotes its
// response and, with routing, lists every tenant destination, which must not reach
// an unauthenticated sender; noteForwardFailure logs it instead.
func forwardFailureText(err error) string {
	if otlpexport.IsPermanent(err) {
		return "the payload was rejected downstream; retrying it will not help"
	}
	return "could not forward the payload; retry"
}

// redactedForwardStatus is grpcForwardStatus with the fixed sender-facing message
// and every upstream status detail dropped except RetryInfo. The other details are
// the destination's own text. RetryInfo must survive, or the sender treats a
// ResourceExhausted as permanent and drops the batch.
func redactedForwardStatus(err error, msg string) error {
	code := grpcForwardCode(err)
	out := status.New(code, msg)
	if st, ok := status.FromError(err); ok && st.Code() == code {
		for _, d := range st.Details() {
			ri, ok := d.(*errdetails.RetryInfo)
			if !ok {
				continue
			}
			if withRetry, err := out.WithDetails(ri); err == nil {
				out = withRetry
			}
		}
	}
	return out.Err()
}

const forwardWarnEvery = time.Minute

// noteForwardFailure logs a failed forward's detail and returns the fixed text the
// sender gets instead.
func (s *Server) noteForwardFailure(signal, peer string, err error) string {
	if allow, _ := s.forwardWarns.Allow(signal); allow {
		s.log.Warn("ingest: forwarding a pushed payload failed; the sender is answered a status and no detail, so the detail is here",
			"signal", signal,
			"peer", peerip.ForLog(peer),
			"outcome", forwardOutcome(err),
			"error", err)
	}
	return forwardFailureText(err)
}

// forwardOutcome labels the failure the way obs.Exports does.
func forwardOutcome(err error) string {
	if otlpexport.IsPermanent(err) {
		return "permanent"
	}
	return "transient"
}
