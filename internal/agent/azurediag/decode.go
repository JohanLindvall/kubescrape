// SPDX-License-Identifier: MIT

package azurediag

// Each Event Hubs message is a JSON envelope {"records": [...]}. Logs and metrics are told
// apart per record, because a diagnostic setting may send both to one hub.

import (
	"errors"
	"time"

	ljson "github.com/JohanLindvall/lightning/pkg/json"

	"github.com/JohanLindvall/kubescrape/internal/logline"
)

// record is one diagnostic record, decoded just far enough to convert.
type record struct {
	raw []byte // the record's verbatim JSON (aliases the message buffer)

	ts         time.Time
	resourceID string

	// log fields
	category, level, opName           string
	resultType, resultDesc            string
	correlationID, tenantID, location string

	// metric fields
	metricName, timeGrain string
	aggs                  [nAggs]float64
	has                   [nAggs]bool

	metric bool
}

// The five window aggregations an Azure metric record carries.
const (
	aggCount = iota
	aggTotal
	aggMinimum
	aggMaximum
	aggAverage
	nAggs
)

var aggNames = [nAggs]string{"count", "total", "minimum", "maximum", "average"}

// recordPaths is the field set extracted in one pass; the indices below name its slots.
var recordPaths = func() [][]string {
	keys := []string{
		"time", "timeStamp", "resourceId",
		"category", "level", "operationName", "resultType", "resultDescription",
		"correlationId", "tenantId", "location",
		"metricName", "timeGrain", "count", "total", "minimum", "maximum", "average",
	}
	out := make([][]string, len(keys))
	for i, k := range keys {
		out[i] = []string{k}
	}
	return out
}()

const (
	pTime = iota
	pTimeStamp
	pResourceID
	pCategory
	pLevel
	pOperationName
	pResultType
	pResultDescription
	pCorrelationID
	pTenantID
	pLocation
	pMetricName
	pTimeGrain
	pCount
	pTotal
	pMinimum
	pMaximum
	pAverage
)

var errNotJSON = errors.New("message is not a JSON object or array")

// splitEnvelope invokes fn with each raw record of one message: {"records":[...]}, a bare
// array or a bare record. The slices alias msg.
func splitEnvelope(msg []byte, fn func(raw []byte) error) error {
	i := skipWS(msg, 0)
	if i >= len(msg) {
		return errNotJSON
	}
	switch msg[i] {
	case '{':
		obj, emitted := msg[i:], false
		err := ljson.ArrayEach(obj, func(raw []byte) error {
			emitted = true
			return fn(raw)
		}, "records")
		if errors.Is(err, ljson.ErrKeyNotFound) || errors.Is(err, ljson.ErrExpectArray) ||
			(err == nil && !emitted && recordsIsNull(obj)) {
			// No records array: the object is the record, and fn has not run. The null arm
			// is explicit because ArrayEach walks a null as an empty array, which would
			// drop the object uncounted.
			return fn(obj)
		}
		return err
	case '[':
		return ljson.ArrayEach(msg[i:], fn)
	}
	return errNotJSON
}

// recordsIsNull costs a second pass, so call it only after a walk that emitted nothing.
func recordsIsNull(obj []byte) bool {
	v, err := ljson.Lookup(obj, "records")
	return err == nil && ljson.KindOf(v) == ljson.KindNull
}

func skipWS(b []byte, i int) int {
	for i < len(b) && (b[i] == ' ' || b[i] == '\t' || b[i] == '\n' || b[i] == '\r') {
		i++
	}
	return i
}

// decodeRecord extracts the envelope fields of one record. It retains raw, which becomes
// the log body.
func decodeRecord(raw []byte, out [][]byte) (record, [][]byte, error) {
	out, err := ljson.GetPaths(raw, recordPaths, out)
	if err != nil {
		return record{}, out, err
	}
	r := record{raw: raw}
	str := func(i int) string {
		if len(out[i]) == 0 {
			return ""
		}
		s, ok := logline.RawScalarString(out[i])
		if !ok {
			return ""
		}
		return s
	}
	r.resourceID = str(pResourceID)
	r.category = str(pCategory)
	r.level = str(pLevel)
	r.opName = str(pOperationName)
	r.resultType = str(pResultType)
	r.resultDesc = str(pResultDescription)
	r.correlationID = str(pCorrelationID)
	r.tenantID = str(pTenantID)
	r.location = str(pLocation)
	r.metricName = str(pMetricName)
	r.timeGrain = str(pTimeGrain)

	if ts := str(pTime); ts != "" {
		r.ts, _ = time.Parse(time.RFC3339Nano, ts)
	}
	if r.ts.IsZero() {
		if ts := str(pTimeStamp); ts != "" {
			r.ts, _ = time.Parse(time.RFC3339Nano, ts)
		}
	}

	for agg, slot := range [nAggs]int{pCount, pTotal, pMinimum, pMaximum, pAverage} {
		if len(out[slot]) == 0 {
			continue
		}
		if f, err := ljson.ParseFloat(out[slot]); err == nil {
			r.aggs[agg], r.has[agg] = f, true
		}
	}
	// A metric names its metric and carries an aggregation; a log may have a "count" field.
	if r.metricName != "" {
		for _, ok := range r.has {
			if ok {
				r.metric = true
				break
			}
		}
	}
	return r, out, nil
}
