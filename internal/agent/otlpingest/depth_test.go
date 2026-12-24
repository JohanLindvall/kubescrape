// SPDX-License-Identifier: MIT

package otlpingest

// The wire-shape guard (depth.go) refuses a body that is inside every size cap
// but nests too deep, before the decoder recurses into it. Payloads are hand-built
// protobuf: building nested pdata values that deep would recurse in the test
// itself.

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/plog/plogotlp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/internal/testrace"
)

// protoField appends one length-delimited field.
func protoField(dst []byte, num int, payload []byte) []byte {
	dst = binary.AppendUvarint(dst, uint64(num)<<3|2)
	dst = binary.AppendUvarint(dst, uint64(len(payload)))
	return append(dst, payload...)
}

// anyValueEmptyString is AnyValue{string_value: ""}, so a chain ending in it
// decodes. anyValueTruncatedString claims five bytes it does not carry, so a
// chain ending in it fails only after pdata has descended every level.
var (
	anyValueEmptyString     = []byte{1<<3 | 2, 0}
	anyValueTruncatedString = []byte{1<<3 | 2, 5}
)

// nestedAnyValue nests an AnyValue `levels` array_value levels deep around
// `inner`. Sizes are computed first and bytes written outermost-first, because
// an inside-out build copies the payload once per level.
func nestedAnyValue(levels int, inner []byte) []byte {
	uvarintLen := func(n int) int { return len(binary.AppendUvarint(nil, uint64(n))) }
	// size[i] is the byte length of an AnyValue nesting i levels.
	size := make([]int, levels+1)
	size[0] = len(inner)
	for i := range levels {
		arr := 1 + uvarintLen(size[i]) + size[i] // ArrayValue{values: [v]}
		size[i+1] = 1 + uvarintLen(arr) + arr    // AnyValue{array_value: arr}
	}
	out := make([]byte, 0, size[levels])
	for i := levels; i > 0; i-- {
		arr := 1 + uvarintLen(size[i-1]) + size[i-1]
		out = binary.AppendUvarint(out, 5<<3|2) // AnyValue.array_value
		out = binary.AppendUvarint(out, uint64(arr))
		out = binary.AppendUvarint(out, 1<<3|2) // ArrayValue.values
		out = binary.AppendUvarint(out, uint64(size[i-1]))
	}
	return append(out, inner...)
}

func deepLogsRequest(levels int) []byte {
	return logsRequestAround(nestedAnyValue(levels, anyValueEmptyString))
}

// deepLogsRequestFailingDeep is the same chain with its innermost value
// truncated: pdata descends every level and only then returns an error.
func deepLogsRequestFailingDeep(levels int) []byte {
	return logsRequestAround(nestedAnyValue(levels, anyValueTruncatedString))
}

func logsRequestAround(body []byte) []byte {
	rec := protoField(nil, 5, body) // LogRecord{body}
	sl := protoField(nil, 2, rec)   // ScopeLogs{log_records}
	rl := protoField(nil, 2, sl)    // ResourceLogs{scope_logs}
	return protoField(nil, 1, rl)   // ExportLogsServiceRequest
}

// deepestDecodable is the deepest array chain pdata still decodes: its
// RecursionLimit of 100 holds the body's AnyValue plus two per level. The
// guard refuses from 48 levels (5 + 2x48 wire levels), so this chain separates
// a walk that stopped early from a decoder that refused.
const deepestDecodable = 49

// Pins both edges of that window, so a pdata release that moves its limit
// fails here instead of making the bypass tests vacuous.
func TestDeepestDecodableChainIsPastTheGuardAndInsidePdata(t *testing.T) {
	deep := deepLogsRequest(deepestDecodable)
	if err := checkNesting(deep); err == nil {
		t.Error("the guard admits the chain, so no bypass test built on it can fail")
	}
	if err := plogotlp.NewExportRequest().UnmarshalProto(deep); err != nil {
		t.Errorf("pdata refuses the chain (%v), so no bypass test built on it asserts anything", err)
	}
	if err := plogotlp.NewExportRequest().UnmarshalProto(deepLogsRequest(deepestDecodable + 1)); err == nil {
		t.Error("pdata decodes one level more: its recursion limit moved or is gone; re-derive deepestDecodable " +
			"and depth.go's account of the limit")
	}
}

// The guard must refuse a deep payload that every size cap admits and leave an
// ordinary one alone. The OTLP envelope costs 5 wire levels and each nested
// value 2 or 3 more, so the bound must sit well above both.
func TestDeeplyNestedPayloadIsRefusedBeforeItIsDecoded(t *testing.T) {
	shallow := deepLogsRequest(4) // 13 wire levels: an ordinary structured body
	if err := checkNesting(shallow); err != nil {
		t.Fatalf("an ordinary nested body was refused: %v", err)
	}
	req := plogotlp.NewExportRequest()
	if err := req.UnmarshalProto(shallow); err != nil {
		t.Fatalf("the fixture is not decodable OTLP: %v", err)
	}

	deep := deepLogsRequest(200000)
	if len(deep) > maxIngestBody {
		t.Fatalf("fixture is %d bytes, past the %d body cap: it must be admissible to prove the point",
			len(deep), maxIngestBody)
	}
	if err := checkNesting(deep); err == nil {
		t.Fatalf("a %d-level payload of %d bytes was admitted for decoding; the walk has to refuse "+
			"the shape before the decoder is handed it", 200000, len(deep))
	}
}

// maxNestingDepth counts wire levels.
func TestNestingBoundIsExactlyMaxNestingDepth(t *testing.T) {
	chain := func(levels int) []byte {
		b := protoField(nil, 1, nil)
		for i := 1; i < levels; i++ {
			b = protoField(nil, 1, b)
		}
		return b
	}
	if err := checkNesting(chain(maxNestingDepth)); err != nil {
		t.Errorf("a payload exactly at the bound was refused: %v", err)
	}
	if err := checkNesting(chain(maxNestingDepth + 1)); err == nil {
		t.Errorf("a payload one level past the bound was admitted")
	}
}

// The walk is a shape probe, not a validator: anything it cannot parse is a
// leaf, and the decoder owns the verdict on it.
func TestUnparseableBytesAreALeafNotARefusal(t *testing.T) {
	for name, b := range map[string][]byte{
		"empty":     {},
		"text":      []byte(`{"level":"debug","msg":"hello"}`),
		"truncated": deepLogsRequest(3)[:7],
		// Wire types 3 and 4. The walk scans through them, and two bare group
		// tags carry no nesting.
		"groups": {0x0b, 0x0c},
	} {
		if err := checkNesting(b); err != nil {
			t.Errorf("%s: shape guard refused non-message bytes: %v", name, err)
		}
	}
}

// The refusal happens in bodyReader, which the trace tier's internal hop also
// uses. The push is answered 400 and counted.
func TestHTTPDeepPayloadIsRefusedAtTheDoorAndCounted(t *testing.T) {
	exp := &captureExporter{}
	srv := httpTestServer(t, exp)

	before := obs.IngestBodyRejected.WithLabelValues(reasonTooDeep).Value()
	resp, err := http.Post(srv.URL+"/v1/logs", "application/x-protobuf",
		bytes.NewReader(deepLogsRequest(200000)))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, resp.Body)
	if resp.StatusCode != http.StatusBadRequest {
		t.Errorf("status = %d, want 400 (permanent: the same bytes cannot be shallower on a retry)", resp.StatusCode)
	}
	if len(exp.logs) != 0 {
		t.Errorf("a refused payload was forwarded (%d exports)", len(exp.logs))
	}
	if got := obs.IngestBodyRejected.WithLabelValues(reasonTooDeep).Value() - before; got != 1 {
		t.Errorf("kubescrape_ingest_body_rejected_total{reason=too_deep} moved %v, want 1: a refusal "+
			"nothing counts is indistinguishable from a quiet listener", got)
	}
}

func TestHTTPOrdinaryNestedBodyStillRoundTrips(t *testing.T) {
	exp := &captureExporter{}
	srv := httpTestServer(t, exp)

	ld := plog.NewLogs()
	body := ld.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords().AppendEmpty().Body()
	m := body.SetEmptyMap()
	inner := m.PutEmptyMap("a").PutEmptyMap("b").PutEmptySlice("c").AppendEmpty()
	inner.SetEmptyMap().PutStr("d", "deep enough for any SDK")
	raw, err := plogotlp.NewExportRequestFromLogs(ld).MarshalProto()
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.Post(srv.URL+"/v1/logs", "application/x-protobuf", bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, resp.Body)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	if len(exp.logs) != 1 {
		t.Fatalf("exports = %d, want 1", len(exp.logs))
	}
}

// rawProto carries wire bytes verbatim. It implements the structural interface
// pdata's codec keys on, so the server's codec takes the OTLP path.
type rawProto struct{ b []byte }

func (r *rawProto) SizeProto() int              { return len(r.b) }
func (r *rawProto) MarshalProto(dst []byte) int { return copy(dst, r.b) }
func (r *rawProto) UnmarshalProto(b []byte) error {
	r.b = append([]byte(nil), b...)
	return nil
}

// The gRPC arm decodes before the interceptor, so the guard has to live in the
// codec.
func TestGRPCDeepPayloadIsRefusedInTheCodec(t *testing.T) {
	s := NewServer(ServerConfig{
		Enricher: newEnricher(newMeta(), MetricsAuto),
		Exporter: exporterFunc(func(plog.Logs) error { return nil }),
	})
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	// Only the nesting half of what Run wires: the decoded charge's claims need an
	// interceptor to collect them (decodedsize_test.go).
	srv := grpc.NewServer(grpc.ForceServerCodecV2(newDepthGuardCodec(s.noteTooDeep, nil)))
	plogotlp.RegisterGRPCServer(srv, &logsGRPC{s: s})
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	before := obs.IngestBodyRejected.WithLabelValues(reasonTooDeep).Value()
	// 3.5 MiB, inside grpc-go's 4 MiB message cap, so no size bound refuses it.
	deep := &rawProto{b: deepLogsRequest(400000)}
	if len(deep.b) > maxIngestGRPCMessage {
		t.Fatalf("fixture is %d bytes, past the %d gRPC message cap", len(deep.b), maxIngestGRPCMessage)
	}
	err = conn.Invoke(ctx, "/opentelemetry.proto.collector.logs.v1.LogsService/Export", deep, &rawProto{})
	if err == nil {
		t.Fatal("a 400 000-level payload was decoded")
	}
	if code := status.Code(err); code != codes.Internal {
		t.Errorf("status = %v, want Internal (grpc-go's own rewrite of a codec failure, and NON-retryable "+
			"per the OTLP spec, which is right: the bytes cannot be shallower on a retry)", code)
	}
	if got := obs.IngestBodyRejected.WithLabelValues(reasonTooDeep).Value() - before; got != 1 {
		t.Errorf("kubescrape_ingest_body_rejected_total{reason=too_deep} moved %v, want 1", got)
	}

	// The same server still serves an ordinary push.
	client := plogotlp.NewGRPCClient(conn)
	if _, err := client.Export(ctx, oneLog()); err != nil {
		t.Fatalf("ordinary push through the guarded codec: %v", err)
	}
}

// Each case below is a prefix the decoder skips. A walk that stops on one
// admits the whole remaining buffer unwalked.

func concatBytes(parts ...[]byte) []byte {
	var out []byte
	for _, p := range parts {
		out = append(out, p...)
	}
	return out
}

func wireTag(num, wire uint64) []byte { return binary.AppendUvarint(nil, num<<3|wire) }

// tenByteVarint spells v in a 10-byte non-canonical encoding whose final byte
// is 2: encoding/binary.Uvarint calls it an overflow, while pdata's
// ConsumeVarint bounds only the length and accepts it. v must fit in 63 bits.
func tenByteVarint(v uint64) []byte {
	out := make([]byte, 0, 10)
	for range 9 {
		out = append(out, byte(v&0x7f)|0x80)
		v >>= 7
	}
	return append(out, 0x02)
}

// hostileWrappers are unknown fields pdata skips, in every shape the wire
// format allows.
func hostileWrappers() map[string][]byte {
	return map[string][]byte{
		"empty group":         concatBytes(wireTag(100, 3), wireTag(100, 4)),
		"nested empty groups": concatBytes(wireTag(100, 3), wireTag(101, 3), wireTag(101, 4), wireTag(100, 4)),
		// ConsumeUnknown returns at the end of the group's field, so the parent
		// resumes there and the walk has to land on the same offset.
		"group holding a varint": concatBytes(wireTag(100, 3), wireTag(101, 0), []byte{0x01}),
		"group holding bytes":    concatBytes(wireTag(100, 3), wireTag(101, 2), []byte{0x03, 'a', 'b', 'c'}),
		// The three varint positions, each non-canonically ten bytes long.
		"10-byte tag":           concatBytes(tenByteVarint(100<<3), []byte{0x00}), // field 100, VARINT
		"10-byte varint value":  concatBytes(wireTag(100, 0), tenByteVarint(1)),
		"10-byte length prefix": concatBytes(wireTag(100, 2), tenByteVarint(0)),
		"unknown fixed64":       concatBytes(wireTag(100, 1), make([]byte, 8)),
		"unknown fixed32":       concatBytes(wireTag(100, 5), make([]byte, 4)),
		"unknown bytes":         concatBytes(wireTag(100, 2), []byte{0x02, 'h', 'i'}),
	}
}

// A group prefix in front of a 200 000-level body, inside every size cap. That
// fixture is only walked, since pdata's own limit would refuse it; the deepest
// chain pdata does decode shows it reads past the prefix.
func TestGroupPrefixCannotBypassTheDepthGuard(t *testing.T) {
	prefix := concatBytes(wireTag(100, 3), wireTag(100, 4)) // START_GROUP, END_GROUP

	decodable := concatBytes(prefix, deepLogsRequest(deepestDecodable))
	if err := plogotlp.NewExportRequest().UnmarshalProto(decodable); err != nil {
		t.Fatalf("pdata refuses a group-prefixed payload (%v); if that is now true the walk owes it nothing, "+
			"but this test no longer pins anything and should be rewritten, not deleted", err)
	}

	evil := concatBytes(prefix, deepLogsRequest(200000))
	if len(evil) > maxIngestBody {
		t.Fatalf("fixture is %d bytes, past the %d body cap: it must be admissible to prove the point",
			len(evil), maxIngestBody)
	}
	if err := checkNesting(evil); err == nil {
		t.Fatalf("a %d-byte payload was admitted behind a %d-byte group prefix: the walk abandoned the whole "+
			"remaining buffer at wire type 3, where pdata reads on, so the bound is bypassed "+
			"on the HTTP door, the gRPC codec and the trace tier's internal hop", len(evil), len(prefix))
	}
}

// Varint positions where encoding/binary.Uvarint stops and pdata's
// ConsumeVarint does not, plus group shapes that resume mid-group.
func TestHostileWrappersCannotBypassTheDepthGuard(t *testing.T) {
	deep := deepLogsRequest(deepestDecodable)
	if err := checkNesting(deep); err == nil {
		t.Fatalf("the bare fixture is not deep enough to trip the bound; every case below would pass vacuously")
	}
	for name, w := range hostileWrappers() {
		evil := concatBytes(w, deep)
		if err := plogotlp.NewExportRequest().UnmarshalProto(evil); err != nil {
			t.Errorf("%s: pdata now refuses this shape (%v); the case is vacuous and needs re-deriving from "+
				"pdata's internal/proto/unmarshal.go, not deleting", name, err)
			continue
		}
		if err := checkNesting(evil); err == nil {
			t.Errorf("%s: the walk admitted %d bytes pdata decodes; it stopped on the %d-byte wrapper and "+
				"never looked at the deep chain behind it", name, len(evil), len(w))
		}
	}
}

// maxDecodedDepthUnderTheBound is the deepest decoded value nesting an
// admitted payload can reach. The envelope spends 4 wire levels before a
// LogRecord's body, the body's AnyValue is the 5th, and each further decoded
// level costs at least 2 (AnyValue -> ArrayValue -> AnyValue; a map costs 3).
const maxDecodedDepthUnderTheBound = 1 + (maxNestingDepth-5)/2

// decodedDepth reports the deepest value nesting pdata built out of b: 1 for a
// scalar body, one more per array or map level, 0 if it never reached a log
// record.
//
// The decode error is discarded, because a payload rejected after recursing
// has already spent the stack. A completed sibling survives a later one's
// failure, so a partial descent is measurable.
//
// Blind spot: a chain that fails during its own descent leaves nothing behind.
// TestWrappersCannotHideAChainThatFailsAtItsDeepestPoint covers that shape.
func decodedDepth(b []byte) int {
	req := plogotlp.NewExportRequest()
	_ = req.UnmarshalProto(b)
	best := 0
	rls := req.Logs().ResourceLogs()
	for i := 0; i < rls.Len(); i++ {
		sls := rls.At(i).ScopeLogs()
		for j := 0; j < sls.Len(); j++ {
			recs := sls.At(j).LogRecords()
			for k := 0; k < recs.Len(); k++ {
				if d := valueDepth(recs.At(k).Body()); d > best {
					best = d
				}
			}
		}
	}
	return best
}

func valueDepth(v pcommon.Value) int {
	deepest := 0
	switch v.Type() {
	case pcommon.ValueTypeSlice:
		s := v.Slice()
		for i := 0; i < s.Len(); i++ {
			if d := valueDepth(s.At(i)); d > deepest {
				deepest = d
			}
		}
	case pcommon.ValueTypeMap:
		v.Map().Range(func(_ string, mv pcommon.Value) bool {
			if d := valueDepth(mv); d > deepest {
				deepest = d
			}
			return true
		})
	default:
		return 1
	}
	return 1 + deepest
}

// Anything pdata recurses deeply into, the walk must have refused. The suffix
// and interleaved shapes prove the walk resumes at the decoder's offset. The
// filter is the decoded depth, not the decoder's verdict (see decodedDepth).
func TestNothingPdataRecursesIntoCanEndTheWalkEarly(t *testing.T) {
	deep := deepLogsRequest(deepestDecodable)
	// The measurement has to see the chain, or every case below is skipped.
	if got, want := decodedDepth(deep), deepestDecodable+1; got != want {
		t.Fatalf("decodedDepth of the deepest decodable chain = %d, want %d: the measurement no longer sees the chain "+
			"it filters on, so this test would silently stop asserting anything", got, want)
	}
	// The deepest admitted payload sits exactly at the threshold, so it is not
	// slack enough to skip the corpus.
	edge := deepLogsRequest(maxDecodedDepthUnderTheBound - 1)
	if err := checkNesting(edge); err != nil {
		t.Fatalf("the deepest admissible chain was refused (%v): maxDecodedDepthUnderTheBound is derived from "+
			"maxNestingDepth and one of the two is now wrong", err)
	}
	if got := decodedDepth(edge); got != maxDecodedDepthUnderTheBound {
		t.Fatalf("the deepest admissible chain decodes to %d, not %d: the threshold below would admit a payload "+
			"the guard refuses (or skip one it admits)", got, maxDecodedDepthUnderTheBound)
	}

	wrappers := hostileWrappers()
	deepCases := 0
	for name, w := range wrappers {
		for _, other := range wrappers { // an interleaving of two shapes
			for shape, b := range map[string][]byte{
				"prefix": concatBytes(w, deep),
				"suffix": concatBytes(deep, w),
				"around": concatBytes(w, deep, w),
				"pair":   concatBytes(w, other, deep),
			} {
				if decodedDepth(b) <= maxDecodedDepthUnderTheBound {
					continue // the decoder never got into the chain
				}
				deepCases++
				if err := checkNesting(b); err == nil {
					t.Fatalf("%s/%s: pdata recurses %d levels into this %d-byte payload and the walk admitted "+
						"it — the walk stopped on bytes the decoder reads, which admits everything behind them "+
						"unwalked", name, shape, decodedDepth(b), len(b))
				}
			}
		}
	}
	if deepCases == 0 {
		t.Fatal("no corpus payload reached deep recursion: every case was skipped, so this test asserted nothing")
	}
}

// A chain that fails at its deepest point spends the stack but leaves a
// destination of depth 1, so the property test above skips it. The same
// wrapper in front of a well-formed chain shows whether pdata reads past it,
// and that evidence is applied to the failing chain.
func TestWrappersCannotHideAChainThatFailsAtItsDeepestPoint(t *testing.T) {
	blind := deepLogsRequestFailingDeep(deepestDecodable)
	if err := plogotlp.NewExportRequest().UnmarshalProto(blind); err == nil {
		t.Fatal("the fixture decodes; it has to be the reject-AFTER-recursion shape or it pins nothing")
	}
	if got := decodedDepth(blind); got > maxDecodedDepthUnderTheBound {
		t.Logf("pdata now retains a failed descent (depth %d): the property test above can cover this shape "+
			"directly, and this one is redundant rather than wrong", got)
	}
	if err := checkNesting(blind); err == nil {
		t.Fatalf("a %d-byte chain pdata recurses to the bottom of before rejecting was admitted: the guard is "+
			"there to stop the stack being spent, not to agree with the decoder's verdict", len(blind))
	}
	covered := 0
	for name, w := range hostileWrappers() {
		if decodedDepth(concatBytes(w, deepLogsRequest(deepestDecodable))) <= maxDecodedDepthUnderTheBound {
			continue // pdata does not read past this wrapper
		}
		covered++
		if err := checkNesting(concatBytes(w, blind)); err == nil {
			t.Errorf("%s: the walk admitted a chain behind a %d-byte wrapper pdata reads straight past; the "+
				"decode spends the whole chain's stack and then reports an error nobody counts", name, len(w))
		}
	}
	if covered == 0 {
		t.Error("no wrapper was shown to be one pdata reads past, so the loop above asserted nothing")
	}
}

// FuzzNestingWalkHasNoBypass is the property above over arbitrary bytes around
// the chain, with decodedDepth as the oracle and the failing chain checked on
// the same evidence.
//
// Do not use protowire as a varint oracle: consumeVarint mirrors pdata's
// length-only rule, which protowire's overflow check rejects.
func FuzzNestingWalkHasNoBypass(f *testing.F) {
	for _, w := range hostileWrappers() {
		f.Add(w, []byte(nil))
		f.Add([]byte(nil), w)
		f.Add(w, w)
	}
	deep, blind := deepLogsRequest(deepestDecodable), deepLogsRequestFailingDeep(deepestDecodable)
	f.Fuzz(func(t *testing.T, prefix, suffix []byte) {
		b := concatBytes(prefix, deep, suffix)
		d := decodedDepth(b)
		if d <= maxDecodedDepthUnderTheBound {
			return // the decoder never got into the chain
		}
		if err := checkNesting(b); err == nil {
			t.Fatalf("pdata recurses %d levels into this %d-byte payload (prefix %x, suffix %x) and the walk "+
				"admitted it", d, len(b), prefix, suffix)
		}
		if err := checkNesting(concatBytes(prefix, blind, suffix)); err == nil {
			t.Fatalf("the walk admitted the fail-at-the-bottom twin of a chain pdata recurses %d levels into "+
				"(prefix %x, suffix %x)", d, prefix, suffix)
		}
	})
}

// The walk descends into strings, and `{` is field 15 START_GROUP, so refusing
// groups outright would answer 400 to every JSON log body past the prune
// threshold.
func TestOrdinaryTextBodiesAreStillALeaf(t *testing.T) {
	for name, line := range map[string]string{
		"json":   `{"level":"info","msg":"` + strings.Repeat("a request was served ", 40) + `"}`,
		"logfmt": strings.Repeat("level=info msg=served dur=1.2ms ", 40),
		"plain":  strings.Repeat("2026-08-19T00:00:00Z something happened here ", 20),
	} {
		ld := plog.NewLogs()
		ld.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords().AppendEmpty().Body().SetStr(line)
		raw, err := plogotlp.NewExportRequestFromLogs(ld).MarshalProto()
		if err != nil {
			t.Fatal(err)
		}
		if err := checkNesting(raw); err != nil {
			t.Errorf("%s: a %d-byte ordinary log body was refused for its shape: %v", name, len(line), err)
		}
	}
}

// The walk runs once per push over the whole body, on an unauthenticated
// listener.
func TestNestingWalkIsAllocationFree(t *testing.T) {
	if testrace.Enabled {
		t.Skip("the race detector adds bookkeeping allocations; widening the ceiling would let a real one through")
	}
	ordinary := deepLogsRequest(4)
	evil := concatBytes(wireTag(100, 3), wireTag(100, 4), deepLogsRequest(200))
	if got := testing.AllocsPerRun(100, func() {
		_ = checkNesting(ordinary)
		_ = checkNesting(evil)
	}); got != 0 {
		t.Errorf("checkNesting allocated %v times per run, want 0", got)
	}
}

// The worst-case shape: no length-delimited field below the wrappers, so
// nothing is refused or pruned and every two-byte field is parsed.
func BenchmarkNestingWalkFlatBody(b *testing.B) {
	body := wrapped(maxNestingDepth, flatVarintFields(15<<20))
	if len(body) > maxIngestBody {
		b.Fatalf("fixture is %d bytes, past the %d body cap: the shape only matters while a sender can push it",
			len(body), maxIngestBody)
	}
	// Admitted, which makes it the worst case: a refusal would abort the walk
	// before the filler.
	if err := checkNesting(body); err != nil {
		b.Fatalf("the fixture is refused (%v), so it measures the abort path, not the scan", err)
	}
	b.SetBytes(int64(len(body)))
	for b.Loop() {
		_ = checkNesting(body)
	}
}

// flatVarintFields is n bytes of `field 1, VARINT 0`, two bytes per field,
// which the walk can neither prune nor refuse. Only the tag byte is non-zero.
func flatVarintFields(n int) []byte {
	b := make([]byte, n)
	for i := 0; i+1 < n; i += 2 {
		b[i] = 1 << 3
	}
	return b
}

// wrapped nests payload inside `levels` bare `field 1, LEN` submessages,
// outermost first (an inside-out build would copy the payload once per level).
// The filler sits at the deepest level the guard admits, where only the walk
// still scans it.
func wrapped(levels int, payload []byte) []byte {
	uvarintLen := func(n int) int { return len(binary.AppendUvarint(nil, uint64(n))) }
	size := make([]int, levels+1)
	size[0] = len(payload)
	for i := range levels {
		size[i+1] = 1 + uvarintLen(size[i]) + size[i]
	}
	out := make([]byte, 0, size[levels])
	for i := levels; i > 0; i-- {
		out = binary.AppendUvarint(out, 1<<3|2)
		out = binary.AppendUvarint(out, uint64(size[i-1]))
	}
	return append(out, payload...)
}

// The one-byte fast path has to match the loop it short-circuits: disagreeing
// with pdata about a varint is a bypass of the bound. Covers every short input
// plus the long shapes pdata and encoding/binary disagree about.
func TestConsumeVarintFastPathMatchesTheLoop(t *testing.T) {
	reference := func(b []byte) (uint64, int) {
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
	check := func(b []byte) {
		t.Helper()
		wantV, wantN := reference(b)
		gotV, gotN := consumeVarint(b)
		if gotV != wantV || gotN != wantN {
			t.Fatalf("consumeVarint(%x) = (%d, %d), the loop reads (%d, %d)", b, gotV, gotN, wantV, wantN)
		}
	}
	check(nil)
	for i := range 256 {
		check([]byte{byte(i)})
		for j := range 256 {
			check([]byte{byte(i), byte(j)})
		}
	}
	// Ten-byte non-canonical encodings, an eleventh continuation byte, and a
	// varint running off the end of the buffer.
	check(tenByteVarint(100 << 3))
	check(tenByteVarint(1))
	check(append(tenByteVarint(1), 0x00))
	check(bytes.Repeat([]byte{0x80}, 11))
	check(bytes.Repeat([]byte{0x80}, 3))
}
