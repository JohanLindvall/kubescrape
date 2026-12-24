// SPDX-License-Identifier: MIT

package azurediag

import (
	"log/slog"
	"testing"
)

func addDecodeSeeds(f *testing.F) {
	f.Add([]byte(metricEnvelope))
	f.Add([]byte(logEnvelope))
	f.Add([]byte(`{"records":[]}`))
	f.Add([]byte(`{"records":[{"category":"c","count":3}]}`))
	f.Add([]byte(`{"records":[{"time":"not a time","metricName":"m","average":"x","total":1e400}]}`))
	f.Add([]byte(`{"records":[{"resourceId":"/SUBSCRIPTIONS/x/RESOURCEGROUPS/","metricName":"m","count":1}]}`))
	f.Add([]byte(`not json`))
	f.Add([]byte(`{"records":[{`))
	f.Add([]byte(`{"records":[{"time":"2026-07-28T10:01:00Z","metricName":"cpu","average":1,"average":2}]}`))
	f.Add([]byte(`{"records":[{"resourceId":"//PROVIDERS//RESOURCEGROUPS","metricName":"M","count":1},{"resourceId":"/subscriptions/s/providers/a/b/c/d/e","category":"x"}]}`))
}

// A hub carries whatever anyone with a producer credential put there, and a panic in
// the decode takes down the cluster singleton, since there is no recover().
func FuzzDecode(f *testing.F) {
	addDecodeSeeds(f)
	f.Fuzz(func(_ *testing.T, msg []byte) {
		var out [][]byte
		_ = splitEnvelope(msg, func(raw []byte) error {
			_, out, _ = decodeRecord(raw, out)
			return nil
		})
	})
}

// FuzzConvert drives the same bytes through the stages after the decode: the ARM id
// parser and both converters. It also asserts conservation: with no rules, one log
// record per decoded log record and one data point per aggregation present.
func FuzzConvert(f *testing.F) {
	addDecodeSeeds(f)
	r := New(Config{Logger: slog.New(slog.DiscardHandler)})
	f.Fuzz(func(t *testing.T, msg []byte) {
		// The id parser sees the raw bytes too, even when the envelope does not
		// decode.
		parseResourceID(string(msg))
		recs := r.decode([][]byte{msg})
		var logs, points int
		for i := range recs {
			parseResourceID(recs[i].resourceID)
			if !recs[i].metric {
				logs++
				continue
			}
			for _, has := range recs[i].has {
				if has {
					points++
				}
			}
		}
		if got := r.convertLogs(recs).LogRecordCount(); got != logs {
			t.Fatalf("convertLogs emitted %d records for %d decoded log records", got, logs)
		}
		if got := r.convertMetrics(recs).DataPointCount(); got != points {
			t.Fatalf("convertMetrics emitted %d data points for %d aggregations present", got, points)
		}
	})
}
