// SPDX-License-Identifier: MIT

package otlpingest

// The decoded-structure estimate, read off the wire bytes before the decode, so
// that the decoded budget (admit.go) bounds the peak. It knows the OTLP message
// layouts and charges every repeated sub-message the decode materialises: two wire
// bytes can become a 40-byte KeyValue. Copied content is not charged, for the
// reason admit.go gives.
//
// The walk must never stop earlier than pdata does, or it misses structure that
// even a failing decode allocates first. Stopping later only over-estimates. So the
// field parser shares consumeVarint with nestingOver, and an unrecognised field is
// skipped, never a reason to stop.
//
// It is allocation-free and O(len(body)). Only AnyValue nests without a limit
// of its own, and the nesting guard has already bounded its depth.

import (
	"reflect"

	"go.opentelemetry.io/collector/pdata/plog/plogotlp"
	"go.opentelemetry.io/collector/pdata/pmetric/pmetricotlp"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
)

// What one decoded object costs on the heap, rounded up from measurements
// (TestWireEstimateCoversTheDecodedHeap pins each against a real decode). Elements
// of append-grown slices are charged past their size, because a list just past a
// doubling retains up to twice its length. The resource term is the most generous:
// resources are the cheapest multiplier for a hostile sender.
const (
	decodedResourceBytes = 512
	decodedScopeBytes    = 256
	// A log record, a metric shell, a data point or a span. The shell is charged like
	// an item because point-less metrics are pruned only after they are resident.
	decodedItemBytes = 256
	// A KeyValue (40 B) in a []KeyValue: 41 B measured in a long list, ~70 B just
	// past a doubling. 64 is deliberately between the two, so that an honest 16 MiB
	// push of ten-label points still fits; an attacker gains at most a ~1.2x
	// under-estimate on this term.
	decodedAttrBytes = 64
	// The oneof wrapper an AnyValue allocates for a scalar.
	decodedValueBytes = 16
	// An AnyValue's array or kvlist: the oneof wrapper plus the container it
	// points at. A metric's data oneof (gauge, sum, ...) costs the same.
	decodedNodeBytes = 48
	// One AnyValue (16 B) in an ArrayValue's []AnyValue.
	decodedElemBytes = 32
	// An exemplar (72 B) in a []Exemplar.
	decodedExemplarBytes = 128
	// A span event, a span link, an entity ref: a pointer slot plus the struct.
	decodedEventBytes  = 96
	decodedLinkBytes   = 112
	decodedEntityBytes = 112
	// A summary quantile: a pointer slot plus a 16 B struct.
	decodedQuantileBytes = 32
	// One string header in an entity ref's key list ([]string).
	decodedKeyStrBytes = 32
	// One varint-encoded exponential-histogram bucket count: a uint64 from as
	// little as one wire byte. A classic histogram's fixed64 counts and bounds are
	// not charged, since they do not inflate.
	decodedBucketBytes = 16
)

// decodedSizeSaturated is returned for a chain deeper than the nesting guard
// admits, so an unguarded body would be refused rather than under-counted.
const decodedSizeSaturated = int64(1) << 40

// The request types grpc-go decodes into are in pdata's internal package and cannot
// be named, but each public wrapper holds one and a reflect.Type is comparable.
// TestGRPCRequestTypesAreResolved fails if a pdata upgrade moves them.
var (
	grpcLogsRequest    = wrappedRequestType(reflect.TypeFor[plogotlp.ExportRequest]())
	grpcMetricsRequest = wrappedRequestType(reflect.TypeFor[pmetricotlp.ExportRequest]())
	grpcTracesRequest  = wrappedRequestType(reflect.TypeFor[ptraceotlp.ExportRequest]())
)

// wrappedRequestType is the field of a public ExportRequest wrapper that is itself
// an OTLP message.
func wrappedRequestType(wrapper reflect.Type) reflect.Type {
	msg := reflect.TypeFor[otelProtoMessage]()
	for field := range wrapper.Fields() {
		if t := field.Type; t.Implements(msg) {
			return t
		}
	}
	return nil
}

// decodedSizeOf estimates b for the message v it is about to be decoded into.
func decodedSizeOf(v any, b []byte) int64 {
	switch reflect.TypeOf(v) {
	case grpcLogsRequest:
		return decodedLogsSize(b)
	case grpcMetricsRequest:
		return decodedMetricsSize(b)
	case grpcTracesRequest:
		return decodedTracesSize(b)
	}
	// Unreachable while the three types resolve; otherwise take the largest
	// reading, never none.
	return max(decodedLogsSize(b), decodedMetricsSize(b), decodedTracesSize(b))
}

const (
	wireVarint = 0
	wireI64    = 1
	wireLen    = 2
)

type wireField struct {
	num  int32  // truncated exactly as pdata's ConsumeTag truncates it
	typ  uint32 // not uint64: that grows the struct to 40 bytes and slows the whole walk
	data []byte
}

type wireFields struct{ b []byte }

// next parses the next field, reporting false when no further field can be parsed.
// Every arm matches nestingOver's (depth.go): where this stops, pdata has already
// failed. A group tag carries no payload and the walk scans on, as pdata does.
func (w *wireFields) next() (wireField, bool) {
	b := w.b
	key, n := consumeVarint(b)
	if n == 0 {
		return wireField{}, false
	}
	b = b[n:]
	f := wireField{num: int32(key >> 3), typ: uint32(key & 7)}
	switch f.typ {
	case wireVarint:
		_, n := consumeVarint(b)
		if n == 0 {
			return wireField{}, false
		}
		b = b[n:]
	case wireI64:
		if len(b) < 8 {
			return wireField{}, false
		}
		b = b[8:]
	case 5: // fixed32
		if len(b) < 4 {
			return wireField{}, false
		}
		b = b[4:]
	case 3, 4: // START_GROUP / END_GROUP: no payload of their own
	case wireLen:
		l, n := consumeVarint(b)
		if n == 0 {
			return wireField{}, false
		}
		b = b[n:]
		ln := int(l) // truncated exactly as pdata's ConsumeLen truncates it
		if ln < 0 || ln > len(b) {
			return wireField{}, false
		}
		f.data = b[:ln]
		b = b[ln:]
	default: // 6, 7: refused wherever pdata meets them
		return wireField{}, false
	}
	w.b = b
	return f, true
}

// wireMsg is an OTLP message type. Gauge and Sum share one: the walk reads the same
// field of both.
type wireMsg uint8

const (
	msgNone   wireMsg = iota // nothing to descend into
	msgCounts                // varint bucket counts, packed or not: the edge's typ is ignored
	msgLogsRequest
	msgMetricsRequest
	msgTracesRequest
	msgResourceLogs
	msgResourceMetrics
	msgResourceSpans
	msgScopeLogs
	msgScopeMetrics
	msgScopeSpans
	msgLogRecord
	msgMetric
	msgNumberData // Gauge, Sum
	msgHistogramData
	msgExpHistogramData
	msgSummaryData
	msgNumberPoint
	msgHistogramPoint
	msgExpHistogramPoint
	msgSummaryPoint
	msgBuckets
	msgExemplar
	msgSpan
	msgSpanEvent
	msgSpanLink
	msgResource
	msgEntityRef
	msgScope
	msgKeyValue
	msgAnyValue
	msgArrayValue
	msgKeyValueList
	msgTypes
)

// wireEdge is one field of a message: the bytes charged for each occurrence, the only
// wire type charged (ignored for msgCounts, which pdata accepts in two), and the
// message it holds.
type wireEdge struct {
	cost uint16
	typ  uint8
	msg  wireMsg
}

// Field numbers index the table directly, except 1000: the deprecated spelling of
// scope_logs, scope_metrics and scope_spans, which pdata still decodes.
const (
	fieldDeprecated = 1000
	slotDeprecated  = 14 // past the highest charged field number (TestDeprecatedSlotIsReserved)
	wireSlots       = slotDeprecated + 1
)

// wireSchema holds the charged fields of each message. A field left out costs nothing.
//
// One walk over this table is slower on metrics, and most of all on traces, than a
// function per message type. That is accepted: a field missed here is decoded uncharged
// on an unauthenticated listener, so the layouts must be easy to check against the
// protos.
var wireSchema = [msgTypes][wireSlots]wireEdge{
	msgLogsRequest:    {1: {decodedResourceBytes, wireLen, msgResourceLogs}},
	msgMetricsRequest: {1: {decodedResourceBytes, wireLen, msgResourceMetrics}},
	msgTracesRequest:  {1: {decodedResourceBytes, wireLen, msgResourceSpans}},
	msgResourceLogs: {
		1:              {0, wireLen, msgResource},
		2:              {decodedScopeBytes, wireLen, msgScopeLogs},
		slotDeprecated: {decodedScopeBytes, wireLen, msgScopeLogs},
	},
	msgResourceMetrics: {
		1:              {0, wireLen, msgResource},
		2:              {decodedScopeBytes, wireLen, msgScopeMetrics},
		slotDeprecated: {decodedScopeBytes, wireLen, msgScopeMetrics},
	},
	msgResourceSpans: {
		1:              {0, wireLen, msgResource},
		2:              {decodedScopeBytes, wireLen, msgScopeSpans},
		slotDeprecated: {decodedScopeBytes, wireLen, msgScopeSpans},
	},
	msgScopeLogs: {
		1: {0, wireLen, msgScope},
		2: {decodedItemBytes, wireLen, msgLogRecord},
	},
	msgScopeMetrics: {
		1: {0, wireLen, msgScope},
		2: {decodedItemBytes, wireLen, msgMetric},
	},
	msgScopeSpans: {
		1: {0, wireLen, msgScope},
		2: {decodedItemBytes, wireLen, msgSpan},
	},
	msgLogRecord: {
		5: {0, wireLen, msgAnyValue}, // body
		6: {decodedAttrBytes, wireLen, msgKeyValue},
	},
	msgMetric: {
		5:  {decodedNodeBytes, wireLen, msgNumberData}, // gauge
		7:  {decodedNodeBytes, wireLen, msgNumberData}, // sum
		9:  {decodedNodeBytes, wireLen, msgHistogramData},
		10: {decodedNodeBytes, wireLen, msgExpHistogramData},
		11: {decodedNodeBytes, wireLen, msgSummaryData},
		12: {decodedAttrBytes, wireLen, msgKeyValue}, // metadata
	},
	msgNumberData:       {1: {decodedItemBytes, wireLen, msgNumberPoint}},
	msgHistogramData:    {1: {decodedItemBytes, wireLen, msgHistogramPoint}},
	msgExpHistogramData: {1: {decodedItemBytes, wireLen, msgExpHistogramPoint}},
	msgSummaryData:      {1: {decodedItemBytes, wireLen, msgSummaryPoint}},
	msgNumberPoint: {
		5: {decodedExemplarBytes, wireLen, msgExemplar},
		7: {decodedAttrBytes, wireLen, msgKeyValue},
	},
	msgHistogramPoint: {
		8: {decodedExemplarBytes, wireLen, msgExemplar},
		9: {decodedAttrBytes, wireLen, msgKeyValue},
	},
	msgExpHistogramPoint: {
		1:  {decodedAttrBytes, wireLen, msgKeyValue},
		8:  {0, wireLen, msgBuckets}, // positive
		9:  {0, wireLen, msgBuckets}, // negative
		11: {decodedExemplarBytes, wireLen, msgExemplar},
	},
	msgSummaryPoint: {
		6: {decodedQuantileBytes, wireLen, msgNone}, // quantile_values
		7: {decodedAttrBytes, wireLen, msgKeyValue},
	},
	msgBuckets:  {2: {decodedBucketBytes, wireVarint, msgCounts}},
	msgExemplar: {7: {decodedAttrBytes, wireLen, msgKeyValue}}, // filtered_attributes
	msgSpan: {
		9:  {decodedAttrBytes, wireLen, msgKeyValue},
		11: {decodedEventBytes, wireLen, msgSpanEvent},
		13: {decodedLinkBytes, wireLen, msgSpanLink},
	},
	msgSpanEvent: {3: {decodedAttrBytes, wireLen, msgKeyValue}},
	msgSpanLink:  {4: {decodedAttrBytes, wireLen, msgKeyValue}},
	msgResource: {
		1: {decodedAttrBytes, wireLen, msgKeyValue},
		3: {decodedEntityBytes, wireLen, msgEntityRef},
	},
	msgEntityRef: {
		3: {decodedKeyStrBytes, wireLen, msgNone}, // id_keys
		4: {decodedKeyStrBytes, wireLen, msgNone}, // description_keys
	},
	msgScope:    {3: {decodedAttrBytes, wireLen, msgKeyValue}},
	msgKeyValue: {2: {0, wireLen, msgAnyValue}},
	msgAnyValue: {
		1: {decodedValueBytes, wireLen, msgNone},        // string
		2: {decodedValueBytes, wireVarint, msgNone},     // bool
		3: {decodedValueBytes, wireVarint, msgNone},     // int
		4: {decodedValueBytes, wireI64, msgNone},        // double
		5: {decodedNodeBytes, wireLen, msgArrayValue},   // array
		6: {decodedNodeBytes, wireLen, msgKeyValueList}, // kvlist
		7: {decodedValueBytes, wireLen, msgNone},        // bytes
		8: {decodedValueBytes, wireVarint, msgNone},     // string-table index
	},
	msgArrayValue:   {1: {decodedElemBytes, wireLen, msgAnyValue}},
	msgKeyValueList: {1: {decodedAttrBytes, wireLen, msgKeyValue}},
}

// decodedLogsSize estimates the structural heap an ExportLogsServiceRequest body
// decodes into.
func decodedLogsSize(b []byte) int64 { return wireSize(b, msgLogsRequest, 0) }

func decodedMetricsSize(b []byte) int64 { return wireSize(b, msgMetricsRequest, 0) }

func decodedTracesSize(b []byte) int64 { return wireSize(b, msgTracesRequest, 0) }

// wireSize estimates b, the payload of a msg at wire depth `depth`, without the charge
// for the msg itself. A repeated oneof arm replaces the first, so counting each only
// over-counts.
func wireSize(b []byte, msg wireMsg, depth int) int64 {
	// Every chain past the bound passes through one of these two.
	if depth > maxNestingDepth && (msg == msgKeyValue || msg == msgAnyValue) {
		return decodedSizeSaturated
	}
	var n int64
	edges := &wireSchema[msg]
	it := wireFields{b}
	for f, ok := it.next(); ok; f, ok = it.next() {
		slot := uint32(f.num)
		if slot >= slotDeprecated {
			if slot != fieldDeprecated {
				continue
			}
			slot = slotDeprecated
		}
		e := edges[slot]
		if e.msg == msgCounts {
			n += int64(e.cost) * bucketCounts(f)
			continue
		}
		if f.typ != uint32(e.typ) {
			continue
		}
		n += int64(e.cost)
		if e.msg != msgNone {
			n += wireSize(f.data, e.msg, depth+1)
		}
	}
	return n
}

// bucketCounts is how many exponential-histogram bucket counts f carries. A varint
// ends at the first byte below 0x80, so counting those bytes counts at least as many
// values as the decode appends.
func bucketCounts(f wireField) int64 {
	if f.typ == wireVarint { // one value, unpacked
		return 1
	}
	var n int64
	for _, c := range f.data { // packed; empty for every other wire type
		if c < 0x80 {
			n++
		}
	}
	return n
}
