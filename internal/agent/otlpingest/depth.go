// SPDX-License-Identifier: MIT

package otlpingest

// Wire-shape admission: how deeply a pushed payload nests, decided before the
// protobuf decoder sees it.
//
// The decoder recurses per level at ~650 B of stack each, so without a bound a
// 1.6 MB body costs 128 MiB of stack. pdata has a limit of its own (100 nested
// value messages); this guard stays in front of it because it refuses before
// anything is decoded or charged, counts the refusal as too_deep, and bounds what
// the scrub has to walk.
//
// The walk is O(len(body)), allocation-free and schema-free. It cannot tell a
// nested message from a string that parses as one, which only makes it stricter.
// Its worst case is 23-31 ms for 15 MiB (BenchmarkNestingWalkFlatBody). It cannot
// move behind the in-flight semaphore: grpc-go decodes before the interceptor runs,
// and BodyReader reads before taking a slot. The raw budget bounds it instead.

import (
	"errors"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/encoding"
	"google.golang.org/grpc/mem"

	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// maxNestingDepth bounds length-delimited nesting in a pushed payload, in wire
// levels: a log body starts 5 levels down, each further map level costs three and
// each array level two, so 100 admits about 31 nested maps or 47 nested arrays. It
// is also the C++ implementation's default recursion limit, so deeper payloads are
// already undecodable elsewhere. Stack cost is linear in it, per concurrent decode,
// and maxBodyScrubDepth is derived from it.
const maxNestingDepth = 100

// errBodyTooDeep is permanent: no retry of the same bytes can be shallower.
var errBodyTooDeep = errors.New("request body nests deeper than the receiver decodes")

func checkNesting(b []byte) error {
	if nestingOver(b, 0, maxNestingDepth) {
		return errBodyTooDeep
	}
	return nil
}

// nestingOver reports whether b, the payload of a message at `depth`, holds a
// length-delimited chain that reaches deeper than limit.
//
// The walk must never stop early on a payload pdata would still decode, or the
// bytes behind the stop are admitted unwalked. So each arm is matched against
// pdata's own wire reader (internal/proto/unmarshal.go), and where the two could
// disagree the walk keeps going. Bytes it cannot parse are a leaf, never an error.
//
// A sub-payload too short to hold the remaining levels at two bytes each is
// skipped, which keeps ordinary log bodies from being re-scanned.
func nestingOver(b []byte, depth, limit int) bool {
	for len(b) > 0 {
		key, n := consumeVarint(b)
		if n == 0 {
			// ConsumeTag fails on the same bytes, so the decoder stops here too.
			return false
		}
		b = b[n:]
		// The field number is not checked: ConsumeTag refuses one <= 0, but not
		// looking only ever keeps the walk going.
		switch key & 7 {
		case 0: // varint
			_, n := consumeVarint(b)
			if n == 0 {
				return false
			}
			b = b[n:]
		case 1: // fixed64
			if len(b) < 8 {
				return false
			}
			b = b[8:]
		case 5: // fixed32
			if len(b) < 4 {
				return false
			}
			b = b[4:]
		case 3, 4: // START_GROUP / END_GROUP
			// pdata does not reject groups: ConsumeUnknown skips one and the field
			// loop goes on, so stopping here would let a four-byte group prefix hide
			// the whole body. Refusing them is not possible either: `{` (0x7b) is a
			// START_GROUP tag, so JSON log bodies would be refused.
		case 2: // length-delimited: a submessage, a string or bytes
			l, n := consumeVarint(b)
			if n == 0 {
				return false
			}
			b = b[n:]
			// int, not uint64: ConsumeLen truncates the same way before it checks
			// the length, which matters on a 32-bit build.
			ln := int(l)
			if ln < 0 || ln > len(b) {
				return false
			}
			sub := b[:ln]
			b = b[ln:]
			if depth+1 > limit {
				return true
			}
			if len(sub) < 2*(limit-depth) {
				continue // too short to hold the levels that would break the bound
			}
			if nestingOver(sub, depth+1, limit) {
				return true
			}
		default: // 6, 7: reserved
			// pdata refuses these wherever they appear, so stopping hides nothing.
			return false
		}
	}
	return false
}

// consumeVarint reads one varint off the front of b, reporting its value and the
// bytes consumed, 0 meaning the decoder fails on these bytes too. Not
// binary.Uvarint, which is stricter than pdata's ConsumeVarint about a 10-byte
// encoding's last byte and would stop the walk early.
func consumeVarint(b []byte) (uint64, int) {
	// Fast path for the walk's inner loop, ~1.6x on the worst shape. It must
	// return exactly what the loop's first iteration does
	// (TestConsumeVarintFastPathMatchesTheLoop).
	if len(b) > 0 && b[0] < 0x80 {
		return uint64(b[0]), 1
	}
	var num uint64
	for shift, i := uint(0), 0; ; shift, i = shift+7, i+1 {
		if shift >= 64 || i >= len(b) {
			return 0, 0
		}
		c := b[i]
		num |= uint64(c&0x7f) << shift
		if c < 0x80 {
			return num, i + 1
		}
	}
}

// The gRPC half. grpc-go decodes a message before any interceptor runs, so the
// codec is the only hook in front of the recursion. This one wraps pdata's
// registered codec and, for an OTLP message, materializes the bytes once, walks
// them and unmarshals from them. Anything else goes to the delegate untouched.
//
// The refusal surfaces as codes.Internal, which senders do not retry: right here,
// since the bytes cannot become shallower.

// otelProtoMessage is pdata's own unexported codec interface, restated
// structurally. Every OTLP request and response implements it.
type otelProtoMessage interface {
	SizeProto() int
	MarshalProto([]byte) int
	UnmarshalProto([]byte) error
}

// codecBufferPool mirrors the tier list of pdata's own codec
// (internal/otelgrpc), which is not importable. grpc's DefaultBufferPool pools
// nothing above 1 MiB.
var codecBufferPool = mem.NewTieredBufferPool(
	256,
	4<<10,   // Go page size
	16<<10,  // max HTTP/2 frame size used by gRPC
	32<<10,  // io.Copy's default
	512<<10, //
	1<<20,   //
	4<<20,   // grpc-go's default MaxRecvMsgSize
	16<<20,  // this receiver's raised cap
)

// depthGuardCodec is the registered proto codec plus the wire-shape check and, on
// the application-facing receiver, the decoded-structure charge.
type depthGuardCodec struct {
	delegate encoding.CodecV2
	// tooDeep reports a refusal; nil reports nothing.
	tooDeep func()
	// admit charges the decoded budget before the decode (see decodedClaims).
	// nil on a receiver without one, the trace tier's internal hop.
	admit decodeAdmission
}

type decodeAdmission interface {
	// claimDecode charges what b decodes into and reports whether v may be
	// decoded; if not, the unary interceptor answers the refusal.
	claimDecode(v any, b []byte) bool
	// abandonDecode returns the claim of a decode that failed.
	abandonDecode(v any)
}

// newDepthGuardCodec wraps the codec registered for "proto": pdata's, whose init
// registers over grpc-go's default.
func newDepthGuardCodec(tooDeep func(), admit decodeAdmission) *depthGuardCodec {
	return &depthGuardCodec{delegate: encoding.GetCodecV2("proto"), tooDeep: tooDeep, admit: admit}
}

// NestingGuardOption puts the shape check on a gRPC receiver this package does not
// build itself; every OTLP listener needs it. onRefused may be nil, which an
// authenticated internal hop wants for the reason NewBodyReader gives.
func NestingGuardOption(onRefused func()) grpc.ServerOption {
	return grpc.ForceServerCodecV2(newDepthGuardCodec(onRefused, nil))
}

func (c *depthGuardCodec) Name() string { return "proto" }

func (c *depthGuardCodec) Marshal(v any) (mem.BufferSlice, error) { return c.delegate.Marshal(v) }

func (c *depthGuardCodec) Unmarshal(data mem.BufferSlice, v any) error {
	m, ok := v.(otelProtoMessage)
	if !ok {
		return c.delegate.Unmarshal(data, v)
	}
	buf := data.MaterializeToBuffer(codecBufferPool)
	defer buf.Free()
	b := buf.ReadOnlyData()
	if err := checkNesting(b); err != nil {
		if c.tooDeep != nil {
			c.tooDeep()
		}
		return err
	}
	if c.admit != nil && !c.admit.claimDecode(v, b) {
		// Not an error: grpc-go would answer it as codes.Internal, which is
		// permanent. The interceptor answers the retryable refusal.
		return nil
	}
	if err := m.UnmarshalProto(b); err != nil {
		if c.admit != nil {
			c.admit.abandonDecode(v)
		}
		return err
	}
	return nil
}

func (s *Server) codecOption() grpc.ServerOption {
	return grpc.ForceServerCodecV2(newDepthGuardCodec(s.noteTooDeep, s))
}

const tooDeepWarnEvery = time.Minute

// noteTooDeep reports a payload refused for its nesting on the gRPC arm;
// BodyReader.noteRejected does it for HTTP.
func (s *Server) noteTooDeep() {
	obs.IngestBodyRejected.WithLabelValues(reasonTooDeep).Inc()
	if s.tooDeepWarns.Allow(tooDeepWarnEvery) {
		s.log.Warn("ingest: refused a gRPC push whose payload nests deeper than the receiver decodes; "+
			"the shape is refused before the decode",
			"maxDepth", maxNestingDepth)
	}
}
