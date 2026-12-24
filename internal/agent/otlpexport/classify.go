// SPDX-License-Identifier: MIT

package otlpexport

import (
	"errors"
	"slices"
	"strconv"
	"strings"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/JohanLindvall/diskqueue"
)

// errUnmarshalable marks a payload that cannot serialize for the disk buffer.
// Permanent: retrying cannot change it.
var errUnmarshalable = errors.New("payload does not marshal")

// IsPermanent reports whether err is a definitive rejection that retrying cannot fix.
// Everything ambiguous is transient. Deliberately transient although the OTLP spec
// lists them non-retryable: auth failures (401/403, Unauthenticated, PermissionDenied)
// and 404, which a rotating token or a collector rollout produces for a while;
// permanent would drain the whole backlog into drops.
//
// ErrRecordTooLarge comes from the disk buffer, not the collector: a batch larger than
// the buffer cap never fits, and as transient it would wedge the tailer rebuilding the
// same batch. ErrFull is not here, because it drains.
func IsPermanent(err error) bool {
	if errors.Is(err, diskqueue.ErrRecordTooLarge) || errors.Is(err, errUnmarshalable) {
		return true
	}
	if he, ok := errors.AsType[*HTTPStatusError](err); ok {
		switch he.Code {
		// 501 is the HTTP spelling of gRPC Unimplemented, permanent below.
		case 400, 405, 413, 414, 415, 422, 431, 501:
			return true
		}
		return false
	}
	if st, ok := status.FromError(err); ok {
		switch st.Code() {
		case codes.Unimplemented:
			// Unless the collector never said it.
			return !grpcHTTP404(err)
		case codes.InvalidArgument, codes.FailedPrecondition:
			return true
		}
	}
	return false
}

// grpcHTTP404Prefix is how grpc-go words the status it SYNTHESIZES when the peer
// answers with plain HTTP (internal/transport/http2_client.go, operateHeaders), as a
// proxy that is not gRPC-aware does on a route miss.
const grpcHTTP404Prefix = "unexpected HTTP status code received from server: 404"

// grpcHTTP404 reports whether err is, or wraps, grpc-go's translation of an HTTP 404
// from a peer that is not a gRPC server. grpc-go maps it to codes.Unimplemented;
// IsPermanent keeps every 404 transient.
//
// Only the message identifies it (TestGRPC404FromANonGRPCProxyIsTransient pins the
// wording). Known residual: an Envoy-based gateway answers a gRPC route miss with a
// real grpc-status 12, which stays permanent.
//
// The status is read off the wrapped error itself, because status.FromError prepends
// the wrapping text to the message.
func grpcHTTP404(err error) bool {
	var st interface{ GRPCStatus() *status.Status }
	return errors.As(err, &st) && strings.HasPrefix(st.GRPCStatus().Message(), grpcHTTP404Prefix)
}

// JoinErrs combines the per-destination results of one fanned-out export; nil results
// are ignored. The result is permanent only when EVERY failure is: IsPermanent reads
// the first matching leaf, so with errors.Join one destination's 400 would make its
// sender drop what a retry delivers to the others.
func JoinErrs(errs []error) error {
	var failed []error
	for _, err := range errs {
		if err != nil {
			failed = append(failed, err)
		}
	}
	switch len(failed) {
	case 0:
		return nil
	case 1:
		return failed[0]
	}
	if !AnyTransient(failed) {
		return &allPermanent{errs: failed}
	}
	err := error(&partialFailure{errs: failed})
	if slices.ContainsFunc(failed, isPartlyDelivered) {
		return MarkPartlyDelivered(err) // partialFailure hides the mark
	}
	return err
}

// AnyTransient reports whether any of errs is a failure a retry could clear; nil
// results are ignored.
func AnyTransient(errs []error) bool {
	for _, err := range errs {
		if err != nil && !IsPermanent(err) {
			return true
		}
	}
	return false
}

// allPermanent keeps Unwrap so that IsPermanent reads the verdict its leaves
// share.
type allPermanent struct{ errs []error }

func (e *allPermanent) Error() string   { return flattenErrs("all", e.errs) }
func (e *allPermanent) Unwrap() []error { return e.errs }

// partialFailure has no Unwrap, so that no classifier can read one
// destination's permanent rejection as a verdict on the payload.
type partialFailure struct{ errs []error }

func (e *partialFailure) Error() string {
	return flattenErrs(strconv.Itoa(len(e.errs))+" of the payload's", e.errs)
}

// flattenErrs renders a multi-destination failure on one line: the text reaches
// http.Error and status.Error, where a newline is malformed or unreadable.
func flattenErrs(count string, errs []error) string {
	var sb strings.Builder
	sb.WriteString("export failed for ")
	sb.WriteString(count)
	sb.WriteString(" destinations: ")
	for i, err := range errs {
		if i > 0 {
			sb.WriteString("; ")
		}
		sb.WriteString(strings.ReplaceAll(err.Error(), "\n", " "))
	}
	return sb.String()
}

// partlyDelivered marks a failed export of which a destination accepted a part.
// internal/metrics recognizes it by its method, because it cannot import this package.
type partlyDelivered struct{ error }

func (e *partlyDelivered) Unwrap() error    { return e.error }
func (e *partlyDelivered) PartlyDelivered() {}

// MarkPartlyDelivered wraps a failure of an export of which a part was accepted. The
// text and the classification stay the same.
func MarkPartlyDelivered(err error) error {
	if isPartlyDelivered(err) {
		return err
	}
	return &partlyDelivered{err}
}

func isPartlyDelivered(err error) bool {
	_, ok := errors.AsType[*partlyDelivered](err)
	return ok
}

// Class names IsPermanent's verdict: "permanent" means the collector rejected THIS
// payload, "transient" that a retry may deliver it.
func Class(err error) string {
	if err == nil {
		return "ok"
	}
	if IsPermanent(err) {
		return "permanent"
	}
	return "transient"
}

// RetryableStatus reports whether an OTLP sender retries a batch that came back with
// this gRPC status, per the OTLP specification's list. ResourceExhausted counts ONLY
// when it carries RetryInfo: without it both the OTel SDK and the Collector drop the
// batch, and grpc-go's own over-limit refusal is a bare one.
//
// Shared by otlpingest, which relays such a status to its pushing application, and
// respondedError, which treats one as back-pressure rather than poison evidence.
func RetryableStatus(st *status.Status) bool {
	switch st.Code() {
	case codes.Canceled, codes.DeadlineExceeded, codes.Aborted,
		codes.OutOfRange, codes.Unavailable, codes.DataLoss:
		return true
	case codes.ResourceExhausted:
		for _, d := range st.Details() {
			if _, ok := d.(*errdetails.RetryInfo); ok {
				return true
			}
		}
	}
	return false
}
