// SPDX-License-Identifier: MIT

package promscrape

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"
)

// A point carries the agent's start only when that is earlier than its own time, in every
// batcher and for every cumulative kind.
func TestStartIsOmittedUnlessEarlierThanThePoint(t *testing.T) {
	agentStart, scrape := time.Unix(100, 0), time.Unix(200, 0)
	s := New(Config{
		Node: "node1", Interval: time.Hour, Timeout: time.Second,
		Targets: staticTargets{}, Exporter: &captureExporter{},
		Kubelet: KubeletConfig{Meta: &fakeMetaSource{}}, StartTime: agentStart,
	})
	splitters, err := NewSplitters([]SplitterConfig{{
		Match: SplitterMatch{PodName: "ksm-.+"},
		Rules: []SplitRule{{Metrics: `kube_.+`, GroupBy: map[string]string{"pod": "k8s.pod.name"}}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	target := testTarget("http://ksm:8080/metrics")
	target.Pod.Name = "ksm-abc"

	// Each case is one series per kind, stamped at sec, or unstamped when sec is 0.
	cases := []struct {
		name            string
		sec             int64
		wantStart, want time.Time
	}{
		{"before", 50, time.Time{}, time.Unix(50, 0)},
		{"equal", 100, time.Time{}, time.Unix(100, 0)},
		{"after", 150, agentStart, time.Unix(150, 0)},
		{"unstamped", 0, agentStart, scrape},
	}
	var sums, hists, summaries strings.Builder
	for _, c := range cases {
		stamp := ""
		if c.sec != 0 {
			stamp = fmt.Sprintf(" %d", c.sec*1000)
		}
		fmt.Fprintf(&sums, "kube_c_total{pod=\"p1\",case=%q} 5%s\n", c.name, stamp)
		fmt.Fprintf(&hists, "kube_h_bucket{pod=\"p1\",case=%q,le=\"+Inf\"} 3%s\nkube_h_count{pod=\"p1\",case=%q} 3%s\n", c.name, stamp, c.name, stamp)
		fmt.Fprintf(&summaries, "kube_s{pod=\"p1\",case=%q,quantile=\"0.5\"} 1%s\nkube_s_count{pod=\"p1\",case=%q} 3%s\n", c.name, stamp, c.name, stamp)
	}
	body := "# TYPE kube_c_total counter\n" + sums.String() +
		"# TYPE kube_h histogram\n" + hists.String() +
		"# TYPE kube_s summary\n" + summaries.String()

	for name, b := range map[string]chunker{
		"plain":    newBatcher(func(pcommon.Resource) {}, agentStart, scrape),
		"split":    newSplitBatcher(context.Background(), s, target, splitters[0], scrape),
		"cadvisor": newCadvisorBatcher(context.Background(), s, scrape),
	} {
		t.Run(name, func(t *testing.T) {
			convertBody(t, b, body, false)
			kinds := 3
			if eb, ok := b.(expSink); ok {
				kinds++
				for _, c := range cases {
					eb.addExponential("kube_e", expPoint{
						labels: []Label{{Name: "pod", Value: "p1"}, {Name: "case", Value: c.name}},
						ts:     c.sec * 1000, count: 1, pos: []uint64{1},
					})
				}
			}
			got := pointStamps(b.take())
			if len(got) != kinds*len(cases) {
				t.Fatalf("points = %d, want %d: %v", len(got), kinds*len(cases), got)
			}
			for key, stamps := range got {
				for _, c := range cases {
					if !strings.HasSuffix(key, "/"+c.name) {
						continue
					}
					want := [2]pcommon.Timestamp{0, pcommon.NewTimestampFromTime(c.want)}
					if !c.wantStart.IsZero() {
						want[0] = pcommon.NewTimestampFromTime(c.wantStart)
					}
					if stamps != want {
						t.Errorf("%s: start, time = %v, want %v", key, stamps, want)
					}
				}
			}
		})
	}
}

// pointStamps maps "metric/case label" to each cumulative point's start and time.
func pointStamps(md pmetric.Metrics) map[string][2]pcommon.Timestamp {
	out := map[string][2]pcommon.Timestamp{}
	add := func(name string, dp interface {
		Attributes() pcommon.Map
		StartTimestamp() pcommon.Timestamp
		Timestamp() pcommon.Timestamp
	}) {
		c, _ := dp.Attributes().Get("case")
		out[name+"/"+c.AsString()] = [2]pcommon.Timestamp{dp.StartTimestamp(), dp.Timestamp()}
	}
	for _, rm := range md.ResourceMetrics().All() {
		for _, sm := range rm.ScopeMetrics().All() {
			for _, m := range sm.Metrics().All() {
				switch m.Type() {
				case pmetric.MetricTypeSum:
					for _, dp := range m.Sum().DataPoints().All() {
						add(m.Name(), dp)
					}
				case pmetric.MetricTypeHistogram:
					for _, dp := range m.Histogram().DataPoints().All() {
						add(m.Name(), dp)
					}
				case pmetric.MetricTypeExponentialHistogram:
					for _, dp := range m.ExponentialHistogram().DataPoints().All() {
						add(m.Name(), dp)
					}
				case pmetric.MetricTypeSummary:
					for _, dp := range m.Summary().DataPoints().All() {
						add(m.Name(), dp)
					}
				}
			}
		}
	}
	return out
}
