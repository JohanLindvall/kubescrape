// SPDX-License-Identifier: MIT

package events

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"

	"github.com/JohanLindvall/kubescrape/internal/agent/logchain"
	"github.com/JohanLindvall/kubescrape/internal/agent/logscrub"
	"github.com/JohanLindvall/kubescrape/internal/logline"
	"github.com/JohanLindvall/kubescrape/internal/metrics"
	"github.com/JohanLindvall/kubescrape/internal/obs"
)

type metricCapture struct{ md []pmetric.Metrics }

func (c *metricCapture) ExportMetrics(_ context.Context, md pmetric.Metrics) error {
	cp := pmetric.NewMetrics()
	md.CopyTo(cp)
	c.md = append(c.md, cp)
	return nil
}

func (c *metricCapture) sum(name string) float64 {
	total := 0.0
	for _, md := range c.md {
		rms := md.ResourceMetrics()
		for i := 0; i < rms.Len(); i++ {
			sms := rms.At(i).ScopeMetrics()
			for j := 0; j < sms.Len(); j++ {
				ms := sms.At(j).Metrics()
				for k := 0; k < ms.Len(); k++ {
					m := ms.At(k)
					if m.Name() != name || m.Type() != pmetric.MetricTypeSum {
						continue
					}
					dps := m.Sum().DataPoints()
					// The last point: a counter's first export is preceded by
					// synthetic zero points giving rate() a baseline.
					if dps.Len() > 0 {
						total += dps.At(dps.Len() - 1).DoubleValue()
					}
				}
			}
		}
	}
	return total
}

// redeliverClient answers every Watch with a fresh, already stopped watcher holding the
// same events: what the API server does for a watch at a position the reader never
// committed past.
type redeliverClient struct {
	*fake.Clientset
	events  []*corev1.Event
	watches int
}

func newRedeliverClient(events ...*corev1.Event) *redeliverClient {
	c := &redeliverClient{Clientset: fake.NewSimpleClientset(), events: events}
	c.PrependReactor("list", "events", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, &corev1.EventList{ListMeta: metav1.ListMeta{ResourceVersion: "500"}}, nil
	})
	c.PrependWatchReactor("events", func(k8stesting.Action) (bool, watch.Interface, error) {
		c.watches++
		w := watch.NewFakeWithChanSize(len(c.events), false)
		for _, e := range c.events {
			w.Add(e)
		}
		// The buffered events are still delivered before the consumer sees the
		// close, so one stream carries them all and then ends.
		w.Stop()
		return true, w, nil
	})
	return c
}

// A redelivering restart rebuilds the batch and re-runs the per-record chain. Delivery
// is at-least-once, but observation is once per delivery: these series are cumulative,
// and nothing downstream can undo a double count.
func TestEventsObserveOncePerDeliveryAcrossWatchRestarts(t *testing.T) {
	set, err := metrics.NewDynamicMetricSet([]metrics.Dynamic{{
		Name: "event_lines_total", Type: metrics.CounterType, Value: "1",
	}})
	if err != nil {
		t.Fatal(err)
	}
	rules, err := logline.NewLineFilter([]logline.LineRule{
		{Action: "drop", MatchRegexp: []string{"__line__=noise"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	client := newRedeliverClient(
		event("pulled", "Pulled", "pulled image", "Normal", "20", 1, now),
		event("backoff", "BackOff", "noise back-off", "Warning", "21", 1, now),
	)
	exp := &captureExporter{failN: 1000, err: errors.New("collector down")}
	// BatchSize is above the two events, so nothing flushes inside stream: each lap
	// is one restart plus one export attempt.
	r := New(Config{
		Client: client, Exporter: exp, BatchSize: 100,
		Chain: logchain.Config{LogMetrics: set, Rules: rules}, Meta: fakeMeta{},
	})
	// A committed position is what makes the restart a redelivering one.
	r.committed.ResourceVersion = "5"

	dropped := obs.LogRulesDropped.Value()
	rewinds := obs.LogExportFailures.Value()
	failures := obs.EventsExportFailures.Value()
	ctx := context.Background()
	const laps = 5
	for i := range laps {
		if err := r.stream(ctx); err == nil {
			t.Fatalf("lap %d: the pre-stopped watch must end the stream", i)
		}
		r.tryFlush(ctx)
	}
	if exp.attempts() != laps {
		t.Fatalf("export attempts = %d, want %d (one per lap)", exp.attempts(), laps)
	}
	if client.watches != laps {
		t.Fatalf("watches opened = %d, want %d: each lap must really be a restart, which is what "+
			"makes the batch dropped and rebuilt", client.watches, laps)
	}
	if got := len(exp.records()); got != 0 {
		t.Fatalf("delivered %d records, want 0: the collector is down for the whole test", got)
	}

	mexp := &metricCapture{}
	if err := set.Export(context.Background(), mexp, 0); err != nil {
		t.Fatal(err)
	}
	if got := mexp.sum("event_lines_total"); got != 2 {
		t.Errorf("event_lines_total = %v after %d watch restarts over the same 2 un-acked events, want 2 — "+
			"one observation per event per DELIVERY, not per restart", got, laps)
	}
	if got := obs.LogRulesDropped.Value() - dropped; got != 1 {
		t.Errorf("kubescrape_log_rules_dropped_total delta = %v, want 1: the one dropped event "+
			"was re-counted on every restart", got)
	}
	if got := obs.EventsExportFailures.Value() - failures; got != laps {
		t.Errorf("kubescrape_events_export_failures_total delta = %v, want %d (one per failed attempt)", got, laps)
	}
	// kubescrape_log_export_failures_total counts the tailer's rewound files, and
	// this reader has none.
	if got := obs.LogExportFailures.Value() - rewinds; got != 0 {
		t.Errorf("kubescrape_log_export_failures_total delta = %v, want 0: the events reader must not "+
			"bump the tailer's files-rewound counter", got)
	}

	// Suppressing the counting must not suppress the record.
	exp.mu.Lock()
	exp.failN = 0
	exp.mu.Unlock()
	if err := r.flush(ctx); err != nil {
		t.Fatalf("flush after recovery: %v", err)
	}
	recs := exp.records()
	if len(recs) != 1 || recs[0].Body().Str() != "pulled image" {
		t.Fatalf("delivered %d records, want the one kept event", len(recs))
	}
	mexp = &metricCapture{}
	if err := set.Export(context.Background(), mexp, 0); err != nil {
		t.Fatal(err)
	}
	if got := mexp.sum("event_lines_total"); got != 2 {
		t.Errorf("event_lines_total = %v after the delivery, want 2", got)
	}
	// Settled entries leave the set, or it would grow by a key per event forever.
	if len(r.observed) != 0 {
		t.Errorf("observed set holds %d keys after the batch settled, want 0", len(r.observed))
	}
}

// Scrubbing is counted at ingest, so a redelivering restart would count every buffered
// event again. A scrub-only config, with no metrics or rules, must keep the observed
// set too.
func TestEventsScrubCountsOncePerDeliveryAcrossWatchRestarts(t *testing.T) {
	sc, err := logscrub.New(logscrub.Config{Rules: []logscrub.Rule{{Name: "events-rewind-probe", Regexp: `token=\w+`}}})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	client := newRedeliverClient(
		event("pulled", "Pulled", "pulled with token=abc123", "Normal", "20", 1, now),
		event("backoff", "BackOff", "back-off token=def456", "Warning", "21", 1, now),
	)
	exp := &captureExporter{failN: 1000, err: errors.New("collector down")}
	r := New(Config{Client: client, Exporter: exp, BatchSize: 100, Chain: logchain.Config{Scrub: sc}, Meta: fakeMeta{}})
	r.committed.ResourceVersion = "5" // a REDELIVERING restart (see above)

	counter := obs.LogScrubbed.WithLabelValues("events-rewind-probe")
	before := counter.Value()
	ctx := context.Background()
	const laps = 5
	for i := range laps {
		if err := r.stream(ctx); err == nil {
			t.Fatalf("lap %d: the pre-stopped watch must end the stream", i)
		}
		r.tryFlush(ctx)
	}
	if client.watches != laps {
		t.Fatalf("precondition: watches opened = %d, want %d", client.watches, laps)
	}
	if got := counter.Value() - before; got != 2 {
		t.Errorf("kubescrape_log_scrubbed_total delta = %v after %d watch restarts over the same 2 events, want 2", got, laps)
	}

	exp.mu.Lock()
	exp.failN = 0
	exp.mu.Unlock()
	if err := r.flush(ctx); err != nil {
		t.Fatalf("flush after recovery: %v", err)
	}
	for _, rec := range exp.records() {
		if body := rec.Body().Str(); strings.Contains(body, "abc123") || strings.Contains(body, "def456") {
			t.Fatalf("a re-ingested event shipped unredacted: %q", body)
		}
	}
	if got := len(exp.records()); got != 2 {
		t.Fatalf("delivered %d records, want 2", got)
	}
}

// Enrichment's counters are per record too, and -enrich is on by default, so a default
// config must keep the observed set.
func TestEventsEnrichCountsOncePerDeliveryAcrossWatchRestarts(t *testing.T) {
	now := time.Now()
	client := newRedeliverClient(
		// level=error on a Normal event: enrichment's severity override shows the
		// re-render was still enriched.
		event("pulled", "Pulled", `{"level":"error","msg":"pulled image"}`, "Normal", "20", 1, now),
		event("backoff", "BackOff", `{"level":"warn","msg":"back-off restarting"}`, "Warning", "21", 1, now),
	)
	exp := &captureExporter{failN: 1000, err: errors.New("collector down")}
	r := New(Config{Client: client, Exporter: exp, BatchSize: 100, Chain: logchain.Config{Enrich: true}, Meta: fakeMeta{}})
	r.committed.ResourceVersion = "5" // a REDELIVERING restart (see above)

	enriched := func() float64 {
		var n float64
		for _, f := range []string{"json", "logfmt", "pattern", "none"} {
			n += obs.LogEnriched.WithLabelValues(f).Value()
		}
		return n
	}
	before := enriched()
	ctx := context.Background()
	const laps = 5
	for i := range laps {
		if err := r.stream(ctx); err == nil {
			t.Fatalf("lap %d: the pre-stopped watch must end the stream", i)
		}
		r.tryFlush(ctx)
	}
	if client.watches != laps || exp.attempts() != laps {
		t.Fatalf("precondition: watches=%d attempts=%d, want %d of each", client.watches, exp.attempts(), laps)
	}
	if got := enriched() - before; got != 2 {
		t.Errorf("kubescrape_log_enriched_total delta = %v after %d watch restarts over the same 2 events, want 2 — "+
			"one per record per delivery, not per restart", got, laps)
	}

	exp.mu.Lock()
	exp.failN = 0
	exp.mu.Unlock()
	if err := r.flush(ctx); err != nil {
		t.Fatalf("flush after recovery: %v", err)
	}
	recs := exp.records()
	if len(recs) != 2 {
		t.Fatalf("delivered %d records, want 2", len(recs))
	}
	for _, rec := range recs {
		if name, _ := rec.Attributes().Get("k8s.event.name"); name.Str() == "pulled" &&
			rec.SeverityNumber() != plog.SeverityNumberError {
			t.Fatalf("a re-rendered event lost its enrichment: severity %v %q, want the body's level=error",
				rec.SeverityNumber(), rec.SeverityText())
		}
	}
	if got := enriched() - before; got != 2 {
		t.Errorf("kubescrape_log_enriched_total delta = %v after the delivery, want 2", got)
	}
}

// Suppression keys on the occurrence. Distinct events with the same message are two
// observations, and a repeat re-sent as Modified has a new resourceVersion and is
// another. Suppressing an occurrence that was never counted loses it invisibly, so the
// redelivery is crossed with a genuine repeat.
func TestObservationKeysOnTheOccurrence(t *testing.T) {
	set, err := metrics.NewDynamicMetricSet([]metrics.Dynamic{{
		Name: "event_lines_total", Type: metrics.CounterType, Value: "1",
	}})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	// Two different objects with the same body; the repeat arrives on lap two.
	same := "BackOff pulling image"
	a := event("a", "BackOff", same, "Warning", "10", 1, now)
	b := event("b", "BackOff", same, "Warning", "11", 1, now)
	repeat := event("a", "BackOff", same, "Warning", "12", 2, now)
	client := newRedeliverClient(a, b)
	exp := &captureExporter{failN: 1000, err: errors.New("collector down")}
	r := New(Config{
		Client: client, Exporter: exp, BatchSize: 100, Chain: logchain.Config{LogMetrics: set}, Meta: fakeMeta{},
	})
	r.committed.ResourceVersion = "5" // a redelivering restart

	ctx := context.Background()
	if err := r.stream(ctx); err == nil {
		t.Fatal("the pre-stopped watch must end the stream")
	}
	r.tryFlush(ctx)
	// Both are re-delivered, and object a has been re-sent with a growing count.
	client.events = []*corev1.Event{a, b, repeat}
	if err := r.stream(ctx); err == nil {
		t.Fatal("the pre-stopped watch must end the stream")
	}
	r.tryFlush(ctx)

	mexp := &metricCapture{}
	if err := set.Export(context.Background(), mexp, 0); err != nil {
		t.Fatal(err)
	}
	if got := mexp.sum("event_lines_total"); got != 3 {
		t.Errorf("event_lines_total = %v, want 3: two distinct events and one repeat are three "+
			"occurrences, however alike their bodies and whatever object they name", got)
	}
}

// An event with neither UID nor resourceVersion gives no proof of redelivery, so it
// must be counted again rather than suppressed.
func TestUnidentifiableEventIsNeverClaimedObserved(t *testing.T) {
	r := New(Config{Client: fake.NewSimpleClientset(), Exporter: &captureExporter{}})
	if (obsKey{}).valid() {
		t.Fatal("an empty key must not be valid")
	}
	if r.wasObserved(obsKey{}) {
		t.Fatal("an empty key must never read as observed")
	}
	// Marking it must not add the empty key, which would suppress the next such
	// event.
	r.cfg.Chain.LogMetrics = &metrics.DynamicMetricSet{}
	r.markObserved([]entry{{}, {}})
	if len(r.observed) != 0 {
		t.Fatalf("observed set holds %d keys for unidentifiable entries, want 0", len(r.observed))
	}
}

// A relist lap rebuilds the entire backlog, so it must not observe it again.
//
// The reader is armed as expire leaves it and the collector is down, so every lap
// re-reads the same events. Each lap ends because the list's continue token expires on
// the second page.
func TestRelistLapsObserveTheBacklogOnce(t *testing.T) {
	set, err := metrics.NewDynamicMetricSet([]metrics.Dynamic{{
		Name: "event_lines_total", Type: metrics.CounterType, Value: "1",
	}})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	backlog := []corev1.Event{
		*event("a", "Pulled", "pulled image", "Normal", "20", 1, now),
		*event("b", "BackOff", "back-off restarting", "Warning", "21", 1, now),
		*event("c", "Killing", "stopping container", "Normal", "22", 1, now),
	}
	client := fake.NewSimpleClientset()
	lists := 0
	client.PrependReactor("list", "events", func(k8stesting.Action) (bool, runtime.Object, error) {
		lists++
		if lists%2 == 0 {
			return true, nil, apierrors.NewResourceExpired("continue token expired")
		}
		return true, &corev1.EventList{
			ListMeta: metav1.ListMeta{ResourceVersion: "500", Continue: "page-2"},
			Items:    backlog,
		}, nil
	})
	client.PrependWatchReactor("events", func(k8stesting.Action) (bool, watch.Interface, error) {
		t.Error("a watch was opened: the lap should have ended at the expired continue token")
		w := watch.NewFake()
		w.Stop()
		return true, w, nil
	})

	exp := &captureExporter{failN: 1000, err: errors.New("collector down")}
	// BatchSize 3: the count trigger renders, and observes, the page's three events
	// before the second page is asked for.
	r := New(Config{
		Client: client, Exporter: exp, BatchSize: 3,
		FlushInterval: time.Millisecond, Chain: logchain.Config{LogMetrics: set}, Meta: fakeMeta{},
	})
	// What expire() leaves behind, with a watermark old enough to filter nothing.
	r.relist = true
	r.committed.Watermark = now.Add(-time.Hour)
	clock := now
	r.now = func() time.Time { return clock }

	ctx := context.Background()
	const laps = 3
	for i := range laps {
		if err := r.stream(ctx); err == nil {
			t.Fatalf("lap %d: the pre-stopped watch must end the stream", i)
		}
		clock = clock.Add(time.Millisecond) // past FlushInterval, so the next lap's count trigger is due
	}
	if exp.attempts() != laps {
		t.Fatalf("export attempts = %d, want %d: each lap must render and try the batch once", exp.attempts(), laps)
	}
	if got := len(exp.records()); got != 0 {
		t.Fatalf("delivered %d records, want 0: the collector is down for the whole test", got)
	}
	if !r.relist {
		t.Fatal("the relist must stay armed while nothing commits, or these laps are not relists")
	}

	mexp := &metricCapture{}
	if err := set.Export(context.Background(), mexp, 0); err != nil {
		t.Fatal(err)
	}
	if got := mexp.sum("event_lines_total"); got != 3 {
		t.Errorf("event_lines_total = %v after %d relist laps over the same 3 backlog events, want 3 — "+
			"a replayed backlog is the same delivery, not a new one", got, laps)
	}
}
