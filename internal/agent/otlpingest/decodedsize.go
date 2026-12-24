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
// It is allocation-free and O(len(body)), and recurses only through AnyValue, whose
// depth the nesting guard has already bounded.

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
	// A log record, a metric shell, a data point or a span.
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

// is reports whether f is field num carried length-delimited, the only encoding
// pdata accepts for the message fields walked here.
func (f wireField) is(num int32) bool { return f.num == num && f.typ == wireLen }

// decodedLogsSize estimates the structural heap an ExportLogsServiceRequest body
// decodes into.
func decodedLogsSize(b []byte) int64 {
	var n int64
	it := wireFields{b}
	for f, ok := it.next(); ok; f, ok = it.next() {
		if f.is(1) {
			n += resourceLogsSize(f.data)
		}
	}
	return n
}

func resourceLogsSize(b []byte) int64 {
	n := int64(decodedResourceBytes)
	it := wireFields{b}
	for f, ok := it.next(); ok; f, ok = it.next() {
		switch {
		case f.is(1):
			n += resourceSize(f.data, 2)
		case f.is(2), f.is(1000): // scope_logs, and the deprecated spelling pdata still decodes
			n += scopeLogsSize(f.data)
		}
	}
	return n
}

func scopeLogsSize(b []byte) int64 {
	n := int64(decodedScopeBytes)
	it := wireFields{b}
	for f, ok := it.next(); ok; f, ok = it.next() {
		switch {
		case f.is(1):
			n += scopeSize(f.data, 3)
		case f.is(2):
			n += logRecordSize(f.data)
		}
	}
	return n
}

// logRecordSize is one record at wire depth 3 (request -> resource_logs ->
// scope_logs -> log_records): its body and attributes sit at depth 4.
func logRecordSize(b []byte) int64 {
	n := int64(decodedItemBytes)
	it := wireFields{b}
	for f, ok := it.next(); ok; f, ok = it.next() {
		switch {
		case f.is(5):
			n += anyValueSize(f.data, 4)
		case f.is(6):
			n += keyValueSize(f.data, 4)
		}
	}
	return n
}

func decodedMetricsSize(b []byte) int64 {
	var n int64
	it := wireFields{b}
	for f, ok := it.next(); ok; f, ok = it.next() {
		if f.is(1) {
			n += resourceMetricsSize(f.data)
		}
	}
	return n
}

func resourceMetricsSize(b []byte) int64 {
	n := int64(decodedResourceBytes)
	it := wireFields{b}
	for f, ok := it.next(); ok; f, ok = it.next() {
		switch {
		case f.is(1):
			n += resourceSize(f.data, 2)
		case f.is(2), f.is(1000):
			n += scopeMetricsSize(f.data)
		}
	}
	return n
}

func scopeMetricsSize(b []byte) int64 {
	n := int64(decodedScopeBytes)
	it := wireFields{b}
	for f, ok := it.next(); ok; f, ok = it.next() {
		switch {
		case f.is(1):
			n += scopeSize(f.data, 3)
		case f.is(2):
			n += metricSize(f.data)
		}
	}
	return n
}

// metricSize is one metric at wire depth 3. The shell is charged like an item,
// because point-less metrics are pruned only after they are resident.
func metricSize(b []byte) int64 {
	n := int64(decodedItemBytes)
	it := wireFields{b}
	for f, ok := it.next(); ok; f, ok = it.next() {
		switch {
		case f.is(5), f.is(7): // gauge, sum
			n += decodedNodeBytes + dataPointsSize(f.data, numberDataPointSize)
		case f.is(9):
			n += decodedNodeBytes + dataPointsSize(f.data, histogramDataPointSize)
		case f.is(10):
			n += decodedNodeBytes + dataPointsSize(f.data, expHistogramDataPointSize)
		case f.is(11):
			n += decodedNodeBytes + dataPointsSize(f.data, summaryDataPointSize)
		case f.is(12): // metadata
			n += keyValueSize(f.data, 4)
		}
	}
	return n
}

// dataPointsSize walks a metric's data oneof, whose field 1 is its data points (at
// wire depth 5). point must be a top-level function, so passing it allocates
// nothing.
func dataPointsSize(b []byte, point func([]byte) int64) int64 {
	var n int64
	it := wireFields{b}
	for f, ok := it.next(); ok; f, ok = it.next() {
		if f.is(1) {
			n += point(f.data)
		}
	}
	return n
}

func numberDataPointSize(b []byte) int64 {
	n := int64(decodedItemBytes)
	it := wireFields{b}
	for f, ok := it.next(); ok; f, ok = it.next() {
		switch {
		case f.is(7):
			n += keyValueSize(f.data, 6)
		case f.is(5):
			n += exemplarSize(f.data)
		}
	}
	return n
}

func histogramDataPointSize(b []byte) int64 {
	n := int64(decodedItemBytes)
	it := wireFields{b}
	for f, ok := it.next(); ok; f, ok = it.next() {
		switch {
		case f.is(9):
			n += keyValueSize(f.data, 6)
		case f.is(8):
			n += exemplarSize(f.data)
		}
	}
	return n
}

func expHistogramDataPointSize(b []byte) int64 {
	n := int64(decodedItemBytes)
	it := wireFields{b}
	for f, ok := it.next(); ok; f, ok = it.next() {
		switch {
		case f.is(1):
			n += keyValueSize(f.data, 6)
		case f.is(11):
			n += exemplarSize(f.data)
		case f.is(8), f.is(9): // positive, negative
			n += bucketsSize(f.data)
		}
	}
	return n
}

// bucketsSize charges an exponential histogram's bucket counts. A varint ends at
// the first byte below 0x80, so counting those bytes counts at least as many values
// as the decode appends.
func bucketsSize(b []byte) int64 {
	var n int64
	it := wireFields{b}
	for f, ok := it.next(); ok; f, ok = it.next() {
		if f.num != 2 {
			continue
		}
		switch f.typ {
		case wireLen: // packed
			for _, c := range f.data {
				if c < 0x80 {
					n += decodedBucketBytes
				}
			}
		case wireVarint: // one value, unpacked
			n += decodedBucketBytes
		}
	}
	return n
}

func summaryDataPointSize(b []byte) int64 {
	n := int64(decodedItemBytes)
	it := wireFields{b}
	for f, ok := it.next(); ok; f, ok = it.next() {
		switch {
		case f.is(7):
			n += keyValueSize(f.data, 6)
		case f.is(6):
			n += decodedQuantileBytes
		}
	}
	return n
}

// exemplarSize is one exemplar at wire depth 6; its filtered attributes sit at 7.
func exemplarSize(b []byte) int64 {
	n := int64(decodedExemplarBytes)
	it := wireFields{b}
	for f, ok := it.next(); ok; f, ok = it.next() {
		if f.is(7) {
			n += keyValueSize(f.data, 7)
		}
	}
	return n
}

func decodedTracesSize(b []byte) int64 {
	var n int64
	it := wireFields{b}
	for f, ok := it.next(); ok; f, ok = it.next() {
		if f.is(1) {
			n += resourceSpansSize(f.data)
		}
	}
	return n
}

func resourceSpansSize(b []byte) int64 {
	n := int64(decodedResourceBytes)
	it := wireFields{b}
	for f, ok := it.next(); ok; f, ok = it.next() {
		switch {
		case f.is(1):
			n += resourceSize(f.data, 2)
		case f.is(2), f.is(1000):
			n += scopeSpansSize(f.data)
		}
	}
	return n
}

func scopeSpansSize(b []byte) int64 {
	n := int64(decodedScopeBytes)
	it := wireFields{b}
	for f, ok := it.next(); ok; f, ok = it.next() {
		switch {
		case f.is(1):
			n += scopeSize(f.data, 3)
		case f.is(2):
			n += spanSize(f.data)
		}
	}
	return n
}

// spanSize is one span at wire depth 3.
func spanSize(b []byte) int64 {
	n := int64(decodedItemBytes)
	it := wireFields{b}
	for f, ok := it.next(); ok; f, ok = it.next() {
		switch {
		case f.is(9):
			n += keyValueSize(f.data, 4)
		case f.is(11):
			n += eventOrLinkSize(f.data, decodedEventBytes, 3)
		case f.is(13):
			n += eventOrLinkSize(f.data, decodedLinkBytes, 4)
		}
	}
	return n
}

// eventOrLinkSize is a span event (attributes are field 3) or a span link
// (field 4), at wire depth 4.
func eventOrLinkSize(b []byte, base int64, attrs int32) int64 {
	n := base
	it := wireFields{b}
	for f, ok := it.next(); ok; f, ok = it.next() {
		if f.is(attrs) {
			n += keyValueSize(f.data, 5)
		}
	}
	return n
}

// resourceSize is a Resource at wire depth `depth`.
func resourceSize(b []byte, depth int) int64 {
	var n int64
	it := wireFields{b}
	for f, ok := it.next(); ok; f, ok = it.next() {
		switch {
		case f.is(1):
			n += keyValueSize(f.data, depth+1)
		case f.is(3):
			n += entityRefSize(f.data)
		}
	}
	return n
}

func entityRefSize(b []byte) int64 {
	n := int64(decodedEntityBytes)
	it := wireFields{b}
	for f, ok := it.next(); ok; f, ok = it.next() {
		if f.is(3) || f.is(4) { // id_keys, description_keys
			n += decodedKeyStrBytes
		}
	}
	return n
}

// scopeSize is an InstrumentationScope at wire depth `depth`.
func scopeSize(b []byte, depth int) int64 {
	var n int64
	it := wireFields{b}
	for f, ok := it.next(); ok; f, ok = it.next() {
		if f.is(3) {
			n += keyValueSize(f.data, depth+1)
		}
	}
	return n
}

// keyValueSize is one KeyValue whose payload sits at wire depth `depth`.
func keyValueSize(b []byte, depth int) int64 {
	if depth > maxNestingDepth {
		return decodedSizeSaturated
	}
	n := int64(decodedAttrBytes)
	it := wireFields{b}
	for f, ok := it.next(); ok; f, ok = it.next() {
		if f.is(2) {
			n += anyValueSize(f.data, depth+1)
		}
	}
	return n
}

// anyValueSize is one AnyValue at wire depth `depth`. A repeated oneof arm replaces
// the first, so counting each only over-counts.
func anyValueSize(b []byte, depth int) int64 {
	if depth > maxNestingDepth {
		return decodedSizeSaturated
	}
	var n int64
	it := wireFields{b}
	for f, ok := it.next(); ok; f, ok = it.next() {
		switch f.num {
		case 1, 7: // string, bytes
			if f.typ == wireLen {
				n += decodedValueBytes
			}
		case 2, 3, 8: // bool, int, string-table index
			if f.typ == wireVarint {
				n += decodedValueBytes
			}
		case 4: // double
			if f.typ == wireI64 {
				n += decodedValueBytes
			}
		case 5: // array
			if f.typ == wireLen {
				n += decodedNodeBytes + arrayValueSize(f.data, depth+1)
			}
		case 6: // kvlist
			if f.typ == wireLen {
				n += decodedNodeBytes + keyValueListSize(f.data, depth+1)
			}
		}
	}
	return n
}

func arrayValueSize(b []byte, depth int) int64 {
	var n int64
	it := wireFields{b}
	for f, ok := it.next(); ok; f, ok = it.next() {
		if f.is(1) {
			n += decodedElemBytes + anyValueSize(f.data, depth+1)
		}
	}
	return n
}

func keyValueListSize(b []byte, depth int) int64 {
	var n int64
	it := wireFields{b}
	for f, ok := it.next(); ok; f, ok = it.next() {
		if f.is(1) {
			n += keyValueSize(f.data, depth+1)
		}
	}
	return n
}
