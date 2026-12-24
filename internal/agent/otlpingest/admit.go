// SPDX-License-Identifier: MIT

package otlpingest

// Admission control for the unauthenticated ingest listeners. Three resources are
// bounded, because no one bound covers another:
//
//   - processing (Server.inFlight, -ingest-max-in-flight): enrichment and the
//     forward, for as long as the collector takes to ack;
//   - buffering (Server.buffer): the raw payload bytes held while reading;
//   - decoded structure (Server.decoded): what those bytes inflate into. A count
//     cannot bound a size, and a legal 16 MiB body can decode to 385 MiB.
//
// The byte budgets are global across both transports, because the heap is. Every
// refusal is retryable, since the sender still holds the payload.
//
// The decoded budget charges structure (every object that is not a copy of wire
// bytes) and not content (copied strings), which is bounded transitively: a copied
// string costs at most ~2x its wire bytes. On HTTP the raw charge is held for the
// same lifetime. On gRPC the message buffer is freed at decode, so the residual is
// bounded only by the in-flight count times the per-message cap (~230 MiB at the
// defaults).
//
// The decoded charge is taken from the wire bytes before the decode, so it bounds
// the peak: by servePush on HTTP, by the codec on gRPC (decodedClaims).

import (
	"errors"
	"io"
	"net/http"
	"strconv"
	"sync/atomic"
	"time"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/internal/peerip"
)

// maxBufferBytes bounds the raw payload bytes both transports may hold at once. It
// must be at least maxIngestBody, or a single legal request could never be
// admitted; NewServer raises it with ServerConfig.MaxRecvBytes for the same
// reason. A buffer grown by doubling can briefly reach ~2x its charge.
const maxBufferBytes = 4 * maxIngestBody

// budgetGranule is the top-up size for an in-progress read: a trickled body
// touches the shared counter once per 64 KiB rather than once per Read.
const budgetGranule = 64 << 10

// decodedBudgetFactor sizes the decoded-structure budget from the raw one. At 2,
// 64 MiB of raw bodies, ~115 MiB of their strings and 128 MiB of structure fit the
// shipped 512Mi memory limit with room for the rest of the agent.
//
// A single push whose structure alone exceeds the budget can never be admitted.
// It is still refused retryably, because the estimate is a model and a permanent
// answer would lose data, and it gets its own warning (chargeDecoded).
const decodedBudgetFactor = 2

var errBufferBudget = errors.New("receiver is holding its maximum buffered payload bytes; retry")

var errDecodedBudget = errors.New("receiver is holding its maximum decoded payload; retry")

var errInFlight = errors.New("too many concurrent pushes; retry")

// byteBudget is a non-blocking counting semaphore over bytes. Concurrent reservers
// can transiently overshoot the limit by what they reserve before backing out.
type byteBudget struct {
	used  atomic.Int64
	limit int64
}

func (b *byteBudget) reserve(n int64) bool {
	if b.used.Add(n) > b.limit {
		b.used.Add(-n)
		return false
	}
	return true
}

// reserveOrAlone is reserve, except that n over the whole limit is admitted while
// nothing else is held: refusing it retryably would refuse it forever.
func (b *byteBudget) reserveOrAlone(n int64) bool {
	return b.reserve(n) || (n > b.limit && b.used.CompareAndSwap(0, n))
}

func (b *byteBudget) release(n int64) {
	if n > 0 {
		b.used.Add(-n)
	}
}

// budgetReader charges the budget for the bytes it reads, refusing mid-upload when
// they no longer fit. A nil budget passes bytes through uncharged: the trace
// tier's internal receiver bounds its uploads by receive slots (hopadmit.go).
type budgetReader struct {
	r    io.Reader
	b    *byteBudget
	held int64 // reserved from the budget so far (the caller releases it)
	used int64 // bytes actually read
}

func (br *budgetReader) Read(p []byte) (int, error) {
	n, err := br.r.Read(p)
	if n > 0 && br.b != nil {
		br.used += int64(n)
		if br.used > br.held {
			want := br.used - br.held
			if rem := want % budgetGranule; rem != 0 {
				want += budgetGranule - rem
			}
			if !br.b.reserve(want) {
				// The bytes already charged stay in held; the caller releases them.
				return n, errBufferBudget
			}
			br.held += want
		}
	}
	return n, err
}

// acquire takes an in-flight slot without waiting: queueing would turn
// back-pressure into latency the sender cannot see.
func (s *Server) acquire() bool {
	select {
	case s.inFlight <- struct{}{}:
		return true
	default:
		obs.IngestRejected.WithLabelValues(shedInFlight).Inc()
		return false
	}
}

func (s *Server) release() { <-s.inFlight }

// chargeDecoded reserves a push's estimated decoded structure, reporting whether
// it fits. A push too big for the whole budget is warned about, because its
// endless retryable refusals otherwise look like ordinary back-pressure.
func (s *Server) chargeDecoded(n int64) bool {
	if n <= 0 || s.decoded.reserve(n) {
		return true
	}
	obs.IngestRejected.WithLabelValues(shedDecoded).Inc()
	if n > s.decoded.limit && s.decodedWarns.Allow(decodedWarnEvery) {
		s.log.Warn("ingest: refused a push whose decoded structure alone exceeds the receiver's whole "+
			"decoded budget; every retry of it will be refused too — the sender must batch smaller",
			"estimatedBytes", n, "budgetBytes", s.decoded.limit)
	}
	return false
}

const decodedWarnEvery = time.Minute

// exhaustedStatus builds the gRPC refusal. It must carry RetryInfo: conformant
// senders treat a bare ResourceExhausted as permanent and drop the batch.
func exhaustedStatus(msg string) error {
	st, err := status.New(codes.ResourceExhausted, msg).
		WithDetails(&errdetails.RetryInfo{RetryDelay: durationpb.New(time.Second)})
	if err != nil {
		return status.Error(codes.ResourceExhausted, msg)
	}
	return st.Err()
}

// writeShed answers an HTTP push refused by an admission bound.
func writeShed(w http.ResponseWriter, err error) {
	w.Header().Set("Retry-After", "1")
	http.Error(w, err.Error(), http.StatusTooManyRequests)
}

// The admission bounds, as throttle keys and as the reason label of
// obs.IngestRejected.
const (
	shedInFlight = "in_flight"
	shedBuffer   = "buffer_bytes"
	shedDecoded  = "decoded_bytes"
)

const shedWarnEvery = time.Minute

// noteShed warns that a push was refused by an admission bound, naming the bound,
// its limit and the sender. A well-behaved SDK just retries, so nothing else tells
// the operator. peer is empty for the gRPC tap, which runs before grpc-go exposes
// the address.
func (s *Server) noteShed(reason, peer string) {
	if allow, _ := s.shedWarns.Allow(reason); !allow {
		return
	}
	args := []any{"reason", reason}
	var limit int64
	switch reason {
	case shedInFlight:
		limit = int64(s.maxInFlight)
		args = append(args, "limit", limit, "flag", "-ingest-max-in-flight")
	case shedBuffer:
		limit = s.buffer.limit
		args = append(args, "limitBytes", limit)
		args = append(args, s.budgetSourceArgs()...)
	case shedDecoded:
		limit = s.decoded.limit
		args = append(args, "limitBytes", limit)
		args = append(args, s.budgetSourceArgs()...)
	}
	if peer != "" {
		args = append(args, "peer", peerip.ForLog(peer))
	}
	s.log.Warn("ingest: shedding pushes at an admission bound; senders are answered retryably and keep their "+
		"payloads, so telemetry arrives late or not at all while this lasts", args...)
}

// budgetSourceArgs says where the byte budget that bound came from. At the default
// receive cap the built-in floor binds and -ingest-grpc-max-recv-bytes changes
// nothing, so naming only the flag would mislead. It reads the resolved budget
// rather than repeating NewServer's formula.
func (s *Server) budgetSourceArgs() []any {
	if s.buffer.limit > int64(maxBufferBytes) {
		return []any{"flag", "-ingest-grpc-max-recv-bytes", "recvBytes", s.grpcMaxRecv}
	}
	return []any{
		"recvBytes", s.grpcMaxRecv,
		"floorBytes", int64(maxBufferBytes),
		"note", "the budget is at its built-in floor; -ingest-grpc-max-recv-bytes raises it only once set above " +
			strconv.Itoa(maxBufferBytes/4) + " bytes, so shrink the senders' batches instead",
	}
}
