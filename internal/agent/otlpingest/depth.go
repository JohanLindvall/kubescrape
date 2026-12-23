// SPDX-License-Identifier: MIT

package otlpingest

// Wire-SHAPE admission: how deeply a pushed payload nests, decided BEFORE the
// protobuf decoder sees it.
//
// The decoder recurses per level (an AnyValue holding an ArrayValue calls back
// into AnyValue) at ~619-674 B of stack each, so without a bound 1.6 MB of legal
// body, inside every byte cap here, costs 128 MiB of stack for ONE decode, on
// listeners that are unauthenticated by design. maxBodyScrubDepth cannot help: it
// walks an already-decoded value.
//
// pdata (v1.73) has a limit of its own, 100 nested value messages (internal/proto
// RecursionLimit). This guard stays in front of it because it refuses before
// anything is decoded or charged, counts the refusal as too_deep rather than
// malformed, bounds what the scrub has to walk, and does not rest on a
// dependency's unexported constant. It is slightly stricter, since it counts the
// OTLP envelope; the tests use the depths in between to tell the two apart.
//
// The walk is O(len(body)), allocation-free and schema-free. It cannot tell a
// nested message from a string that parses as one, which can only make it
// stricter, and the bound is far above any real payload.
//
// COST: the worst shape has no length-delimited field below the wrappers, so
// nothing is refused or pruned and every field is parsed: 23-31 ms for 15 MiB on
// a 13th-gen i7 (BenchmarkNestingWalkFlatBody; re-measure before quoting). That
// body gzips ~1000:1, so the guard roughly triples the CPU a compressed byte buys.
// It stays bounded: every byte walked is already charged to the raw budget
// (maxBufferBytes). The walk cannot move behind the in-flight semaphore: grpc-go
// decodes before the interceptor runs, and BodyReader deliberately reads before
// taking a slot, so a trickled upload cannot hold one.

import (
	"errors"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/encoding"
	"google.golang.org/grpc/mem"

	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// maxNestingDepth bounds length-delimited nesting in a pushed payload.
//
// It counts WIRE levels, not user-visible ones, and the two are not the same:
// an OTLP logs body sits 5 levels down before a sender's own structure begins
// (request -> resource_logs -> scope_logs -> log_records -> body AnyValue), and
// each further level of a map/array body costs THREE wire levels (AnyValue ->
// KeyValueList -> KeyValue -> AnyValue). So 100 admits roughly 31 levels of
// nested attribute structure — an order of magnitude past what any SDK emits
// (2-3 in practice). maxBodyScrubDepth, where this package stops walking a
// DECODED body, is derived from this bound, so the scrub reaches every leaf a
// body the guard admits can hold; raising this raises it too.
//
// 100 is also protobuf's OWN portability limit: the C++ implementation's
// default recursion limit is 100, so a payload deeper than this is already
// undecodable by a conformant consumer and cannot be something a real sender
// relies on. The cost of the bound is one goroutine stack of at most
// 100 x ~674 B = ~67 KiB per decode, which is the point.
//
// Raising it is a memory decision, not a compatibility one: the stack cost is
// linear in the bound and paid per concurrent decode.
const maxNestingDepth = 100

// errBodyTooDeep is the refusal. It is PERMANENT (400 / the malformed arm's
// status): no retry of the same bytes can be shallower, and the sender must
// change what it emits.
var errBodyTooDeep = errors.New("request body nests deeper than the receiver decodes")

// checkNesting refuses a body whose wire nesting exceeds maxNestingDepth.
func checkNesting(b []byte) error {
	if nestingOver(b, 0, maxNestingDepth) {
		return errBodyTooDeep
	}
	return nil
}

// nestingOver reports whether b — the payload of a message at `depth` — holds a
// length-delimited chain that reaches deeper than max.
//
// THE INVARIANT every arm is written against: THE WALK MUST NEVER STOP EARLY ON A
// PAYLOAD PDATA WOULD STILL DECODE, or the bytes behind the stop are admitted
// unwalked and any prefix producing the stop bypasses the guard. So each arm is
// matched against pdata's own wire reader (internal/proto/unmarshal.go:
// ConsumeTag, ConsumeVarint, ConsumeLen, ConsumeUnknown), and where the two could
// disagree the walk keeps going.
//
// Bytes it cannot parse are a LEAF, never an error: a malformed body is the
// decoder's to reject, and a string that does not look like a message ends its own
// branch.
//
// It stays cheap by aborting at the first chain over the bound, and by skipping a
// sub-payload too SHORT to hold the remaining levels at two bytes (key and length)
// each, which is what keeps ordinary log bodies from being re-scanned.
func nestingOver(b []byte, depth, limit int) bool {
	for len(b) > 0 {
		key, n := consumeVarint(b)
		if n == 0 {
			// Not a parseable field header, and ConsumeTag fails on exactly the
			// same bytes (truncated, or an 11th continuation byte), so the
			// decoder reads nothing past here either.
			return false
		}
		b = b[n:]
		// The field NUMBER is deliberately not checked. ConsumeTag refuses
		// fieldNum <= 0, so a payload carrying one is a decode failure and the
		// walk could stop — but it only ever KEEPS WALKING by not looking, and
		// a zero field number is a common byte inside the strings this walk
		// descends into, where the decoder parses nothing at all.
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
			// PDATA DOES NOT REJECT GROUPS: ConsumeUnknown skips one and RETURNS to
			// the field loop, which decodes every field after it. So the walk scans on;
			// stopping here would let a four-byte group prefix hide the whole body.
			// That visits every position the decoder does, plus the group's own fields.
			//
			// Refusing groups outright is not possible in a schema-free walk that
			// descends into strings: `{` (0x7b) is field 15 START_GROUP, so JSON log
			// bodies would be answered 400.
		case 2: // length-delimited: a submessage, a string or bytes
			l, n := consumeVarint(b)
			if n == 0 {
				return false
			}
			b = b[n:]
			// int, not uint64, because ConsumeLen truncates the same way and
			// then refuses a negative length (ErrInvalidLength) or one running
			// past the buffer (ErrUnexpectedEOF) — so on a hypothetical 32-bit
			// build a length of 2^32+5 must consume the 5 bytes the decoder
			// consumes, not stop the walk on a bound the decoder never applies.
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
			// The only wire types with no decoder path past them:
			// ConsumeUnknown's own default arm is an error, and every generated
			// field decoder checks its wire type before consuming. A payload
			// carrying one is refused by pdata wherever it appears, so stopping
			// here hides nothing.
			return false
		}
	}
	return false
}

// consumeVarint reads one varint off the front of b, reporting its value and
// the bytes consumed — 0 meaning the decoder fails on these bytes too.
//
// encoding/binary.Uvarint is STRICTER than the decoder, which would break
// nestingOver's invariant: Go reports overflow for a 10-byte encoding whose last
// byte is > 1, while pdata's ConsumeVarint bounds only the LENGTH (ten bytes) and
// shifts the excess bits out. An 11th continuation byte and a varint running off
// the buffer fail in both.
func consumeVarint(b []byte) (uint64, int) {
	// The one-byte case is this walk's inner loop, and spelling it out is worth
	// ~1.6x on the worst-case shape. It must return EXACTLY what the loop's first
	// iteration does (TestConsumeVarintFastPathMatchesTheLoop).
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

// --- the gRPC half ---
//
// grpc-go decodes a message BEFORE any interceptor runs (server.go's
// processUnaryRPC calls the codec's Unmarshal and only then the handler chain),
// so the tap and the in-flight semaphore are both on the far side of the
// recursion this guard exists to stop. The only hook on the near side is the
// codec itself, which is why the shape check rides one.
//
// It wraps whatever codec is registered for "proto" — pdata registers its own
// (internal/otelgrpc), whose buffer pooling and OTLP fast path we must not lose
// — and reproduces exactly what that codec does for an OTLP message: ONE
// materialization of the buffer slice, walked and then unmarshalled from the
// same bytes, so the guard costs no extra copy. Anything that is not an OTLP
// message (a health check, a reflection call) goes to the delegate untouched.
//
// The refusal surfaces to the sender as codes.Internal — grpc-go rewrites every
// codec failure that way ("grpc: error unmarshalling request: ...") — which the
// OTLP spec lists as NON-retryable. That is the right answer here and the same
// one the HTTP arm's 400 gives: the bytes cannot become shallower on a retry.

// otelProtoMessage is pdata's own (unexported) codec interface, restated
// structurally. Every OTLP request/response type implements it; matching on it
// is how the delegate tells an OTLP payload from anything else, and this
// wrapper has to make the same distinction to unmarshal from the bytes it
// walked.
type otelProtoMessage interface {
	SizeProto() int
	MarshalProto([]byte) int
	UnmarshalProto([]byte) error
}

// codecBufferPool mirrors the tier list pdata's own codec uses
// (internal/otelgrpc), which is not importable. It matters because this
// wrapper materializes the message ITSELF rather than letting the delegate do
// it — the walk needs contiguous bytes and a second materialization would
// double the copy — and grpc's DefaultBufferPool pools nothing above 1 MiB, so
// borrowing it would turn every multi-MiB push into a fresh allocation that
// pdata's path pooled.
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

// depthGuardCodec is the registered proto codec plus the wire-shape check —
// and, on the application-facing receiver, the decoded-structure charge, which
// has to be taken here for the same reason the shape check does: this is the
// only code on the near side of the decode.
type depthGuardCodec struct {
	delegate encoding.CodecV2
	// tooDeep reports a refusal (counted and warned by the Server). Never nil
	// in production; a nil is tolerated so a bare codec is usable in tests.
	tooDeep func()
	// admit charges the decoded budget from the wire bytes before the decode
	// (the Server; see decodedClaims). nil on a receiver with no such budget —
	// the trace tier's authenticated internal hop.
	admit decodeAdmission
}

// decodeAdmission is the decoded budget's hook into the codec.
type decodeAdmission interface {
	// claimDecode charges what b decodes into and reports whether v may be
	// decoded at all; a refused message is left undecoded and its verdict is
	// answered by the unary interceptor.
	claimDecode(v any, b []byte) bool
	// abandonDecode returns the claim of a decode that failed.
	abandonDecode(v any)
}

// newDepthGuardCodec wraps the codec registered for "proto" — pdata's, since
// its init() registers over grpc-go's default and this package imports pdata.
func newDepthGuardCodec(tooDeep func(), admit decodeAdmission) *depthGuardCodec {
	return &depthGuardCodec{delegate: encoding.GetCodecV2("proto"), tooDeep: tooDeep, admit: admit}
}

// NestingGuardOption is the server option that puts the shape check on a gRPC
// receiver this package does not build itself — the trace tier's internal hop,
// which assembles its own grpc.Server. Every OTLP gRPC listener in this repo
// wants it: the recursion it prevents is pdata's, not this package's, and it
// runs before the decode wherever the decode happens.
//
// onRefused is the observation hook and may be nil, which is what an
// authenticated kubescrape-to-kubescrape hop wants for the same reason
// NewBodyReader turns its counting off there: that series means "an APPLICATION
// push was refused at a listener nothing authenticates".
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
	// MaterializeToBuffer takes a reference rather than a copy when the slice
	// already holds one buffer, which is what pdata's codec relies on too.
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
		// Refused, and deliberately NOT an error: grpc-go would answer any
		// error from here as codes.Internal, i.e. permanently. The message
		// stays undecoded — which is the whole saving — and the interceptor
		// answers the retryable refusal (decodedClaims).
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

// codecOption is the gRPC codec for this receiver: the nesting guard every OTLP
// listener gets (NestingGuardOption) plus the decoded-structure charge, which
// only a receiver with a decoded budget can take.
func (s *Server) codecOption() grpc.ServerOption {
	return grpc.ForceServerCodecV2(newDepthGuardCodec(s.noteTooDeep, s))
}

// tooDeepWarnEvery paces the wire-shape refusal warning: a sender emitting a
// body this deep emits it on every push, and one line names the condition.
const tooDeepWarnEvery = time.Minute

// noteTooDeep reports a payload refused for its nesting on the gRPC arm. It
// counts into the same series as the HTTP door's refusals
// (obs.IngestBodyRejected{reason="too_deep"}) because it is the same event —
// an application push refused at a listener nothing authenticates — reached
// through the other transport; the HTTP arm's own counting happens in
// BodyReader.noteRejected.
func (s *Server) noteTooDeep() {
	obs.IngestBodyRejected.WithLabelValues(reasonTooDeep).Inc()
	if s.tooDeepWarns.Allow(tooDeepWarnEvery) {
		s.log.Warn("ingest: refused a gRPC push whose payload nests deeper than the receiver decodes; "+
			"the shape is refused before the decode",
			"maxDepth", maxNestingDepth)
	}
}
