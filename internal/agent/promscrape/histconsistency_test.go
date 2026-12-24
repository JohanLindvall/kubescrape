// SPDX-License-Identifier: MIT

package promscrape

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"
)

// scrapeHistogram runs one exposition through the production text front and
// returns the single histogram point it produced.
func scrapeHistogram(t *testing.T, body string) pmetric.HistogramDataPoint {
	t.Helper()
	exp := &captureExporter{}
	s := New(Config{Node: "n1", Interval: time.Minute, Exporter: exp, StartTime: time.Now()})
	cb := newBatcher(func(pcommon.Resource) {}, time.Now(), time.Now())
	if _, err := s.parseAndExport(context.Background(), strings.NewReader(body), false, false, cb, pipelineTargets, "t"); err != nil {
		t.Fatal(err)
	}
	var found []pmetric.HistogramDataPoint
	for _, b := range exp.batches {
		rms := b.ResourceMetrics()
		for i := 0; i < rms.Len(); i++ {
			sms := rms.At(i).ScopeMetrics()
			for j := 0; j < sms.Len(); j++ {
				ms := sms.At(j).Metrics()
				for k := 0; k < ms.Len(); k++ {
					if m := ms.At(k); m.Type() == pmetric.MetricTypeHistogram {
						for d := 0; d < m.Histogram().DataPoints().Len(); d++ {
							found = append(found, m.Histogram().DataPoints().At(d))
						}
					}
				}
			}
		}
	}
	if len(found) != 1 {
		t.Fatalf("got %d histogram points, want 1", len(found))
	}
	return found[0]
}

// Buckets that contradict themselves or _count must still convert to a VALID OTLP point:
// sum(bucket_counts) == count. Hand-rolled exporters and clients reading count and buckets
// from separate atomics serve both shapes. No bucket may claim more than _count declares,
// and a cumulative count never goes backwards.
func TestInconsistentHistogramStillEmitsAValidPoint(t *testing.T) {
	for _, tc := range []struct {
		name       string
		body       string
		wantBounds []float64
		wantCounts []uint64
		wantCount  uint64
	}{
		{
			// The two le spellings are one bound (labelFloat reads both as 1) and the
			// dedupe keeps the last, so a bucket claims 9 under a _count of 3.
			name: "bucket over the declared count",
			body: "# TYPE h histogram\n" +
				"h_bucket{le=\"1\"} 5\n" +
				"h_bucket{le=\"1.0\"} 9\n" +
				"h_bucket{le=\"+Inf\"} 3\n" +
				"h_count 3\n",
			wantBounds: []float64{1},
			wantCounts: []uint64{3, 0},
			wantCount:  3,
		},
		{
			// The clamp must be taken against what the point has emitted so far, not the
			// exposition's previous value, or the discarded 5 comes back in the overflow.
			name: "decreasing cumulative counts",
			body: "# TYPE h2 histogram\n" +
				"h2_bucket{le=\"1\"} 10\n" +
				"h2_bucket{le=\"2\"} 5\n" +
				"h2_bucket{le=\"+Inf\"} 10\n" +
				"h2_count 10\n" +
				"h2_sum 3\n",
			wantBounds: []float64{1, 2},
			wantCounts: []uint64{10, 0, 0},
			wantCount:  10,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dp := scrapeHistogram(t, tc.body)
			var sum uint64
			for _, c := range dp.BucketCounts().AsRaw() {
				sum += c
			}
			if sum != dp.Count() {
				t.Fatalf("sum(bucket_counts) = %d, count = %d (bounds=%v counts=%v) — OTLP requires them equal",
					sum, dp.Count(), dp.ExplicitBounds().AsRaw(), dp.BucketCounts().AsRaw())
			}
			if got := dp.ExplicitBounds().AsRaw(); !slices.Equal(got, tc.wantBounds) {
				t.Fatalf("bounds = %v, want %v", got, tc.wantBounds)
			}
			if got := dp.BucketCounts().AsRaw(); !slices.Equal(got, tc.wantCounts) {
				t.Fatalf("bucket counts = %v, want %v", got, tc.wantCounts)
			}
			if dp.Count() != tc.wantCount {
				t.Fatalf("count = %d, want %d", dp.Count(), tc.wantCount)
			}
		})
	}
}

// The clamps must not touch a well-formed histogram.
func TestWellFormedHistogramIsUnchangedByTheClamps(t *testing.T) {
	dp := scrapeHistogram(t, "# TYPE d histogram\n"+
		"d_bucket{le=\"0.1\"} 100\n"+
		"d_bucket{le=\"0.5\"} 140\n"+
		"d_bucket{le=\"+Inf\"} 144\n"+
		"d_sum 53.4\n"+
		"d_count 144\n")
	if got := dp.ExplicitBounds().AsRaw(); !slices.Equal(got, []float64{0.1, 0.5}) {
		t.Fatalf("bounds = %v, want [0.1 0.5]", got)
	}
	if got := dp.BucketCounts().AsRaw(); !slices.Equal(got, []uint64{100, 40, 4}) {
		t.Fatalf("bucket counts = %v, want [100 40 4]", got)
	}
	if dp.Count() != 144 || dp.Sum() != 53.4 {
		t.Fatalf("count = %d sum = %v, want 144 and 53.4", dp.Count(), dp.Sum())
	}
}

// With no _count line the total comes from the last cumulative bucket, and the same
// identity has to hold.
func TestHistogramWithoutCountLineIsConsistent(t *testing.T) {
	dp := scrapeHistogram(t, "# TYPE n histogram\n"+
		"n_bucket{le=\"1\"} 7\n"+
		"n_bucket{le=\"2\"} 4\n")
	var sum uint64
	for _, c := range dp.BucketCounts().AsRaw() {
		sum += c
	}
	if sum != dp.Count() {
		t.Fatalf("sum(bucket_counts) = %d, count = %d (counts=%v) — OTLP requires them equal",
			sum, dp.Count(), dp.BucketCounts().AsRaw())
	}
	if dp.Count() != 4 {
		t.Fatalf("count = %d, want 4 (the last cumulative bucket, since no _count was served)", dp.Count())
	}
}

// More than 12 repeated bounds: a sort that reorders equal ones there would mix the two
// occurrences.
func TestRepeatedHistogramKeepsTheLastOccurrence(t *testing.T) {
	const bounds = 20 // and +Inf
	var body strings.Builder
	body.WriteString("# TYPE h histogram\n")
	for _, first := range []int{1, 1001} {
		for i := range bounds {
			fmt.Fprintf(&body, "h_bucket{le=\"%d\"} %d\n", i+1, first+i)
		}
		fmt.Fprintf(&body, "h_bucket{le=\"+Inf\"} %d\nh_sum %d\nh_count %d\n", first+bounds, first, first+bounds)
	}

	dp := scrapeHistogram(t, body.String())
	want := append([]uint64{1001}, slices.Repeat([]uint64{1}, bounds)...)
	if got := dp.BucketCounts().AsRaw(); !slices.Equal(got, want) {
		t.Fatalf("bucket counts = %v, want %v", got, want)
	}
	if dp.Count() != 1021 || dp.Sum() != 1001 || dp.ExplicitBounds().Len() != bounds {
		t.Fatalf("count = %d sum = %v bounds = %d, want 1021, 1001 and %d", dp.Count(), dp.Sum(), dp.ExplicitBounds().Len(), bounds)
	}
}
