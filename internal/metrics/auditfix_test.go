// SPDX-License-Identifier: MIT

package metrics

import (
	"context"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"
)

// finalGen is one retained generation of n FINAL samples (the only kind the
// retention keeps: values the store no longer holds) snapshotted at ts.
func finalGen(ts time.Time, n int) seriesSamples {
	samples := make([]sample, n)
	for i := range samples {
		samples[i].final = true
	}
	return seriesSamples{samples: samples, ts: ts}
}

// The undelivered-chunk eviction must drop what has gone QUIETEST, never what is
// still producing. retryOrder puts fresh resources first and retained-only ones
// last, so popping index 0 would destroy a live resource's sealed windows, which
// are held nowhere else.
func TestRetainEvictsTheStalestResourceNotTheLiveOne(t *testing.T) {
	set := &DynamicMetricSet{}

	t1 := time.Now().Add(-time.Minute)
	t2 := t1.Add(30 * time.Second)

	// One Export past the first failure: "live" carries the retained generation AND
	// a fresh one, "quiet" only the retained one, at the TAIL of the order.
	byResource := map[string][]seriesSamples{
		"live":  {finalGen(t1, 15_000), finalGen(t2, 15_000)},
		"quiet": {finalGen(t1, 30_000)},
	}
	set.retain(byResource, []string{"live", "quiet"})

	if gens := set.retryBy["live"]; len(gens) != 2 {
		t.Errorf("the still-producing resource lost generations: %d left, want both", len(gens))
	}
	if _, ok := set.retryBy["quiet"]; ok {
		t.Error("the resource that had gone quiet survived the eviction")
	}
	if got := set.DroppedUndelivered(); got != 30_000 {
		t.Errorf("dropped-undelivered = %d, want the 30000 samples evicted", got)
	}
	total := 0
	for _, ss := range set.retryBy {
		for _, e := range ss {
			total += len(e.samples)
		}
	}
	if total != set.retainedSamples {
		t.Errorf("accounting drifted: counted %d, actual %d", set.retainedSamples, total)
	}
}

// Past the sample bound the OLDEST GENERATION goes, not the whole resource: a
// single busy resource would otherwise lose every retained point at once.
func TestRetentionEvictsTheOldestGenerationNotTheWholeResource(t *testing.T) {
	set := &DynamicMetricSet{}
	base := time.Now().Add(-time.Hour)
	for i := range 13 { // 13 x 4000 = 52000, one generation over the bound
		set.retain(map[string][]seriesSamples{
			"busy": {finalGen(base.Add(time.Duration(i)*30*time.Second), 4000)},
		}, []string{"busy"})
	}
	gens := set.retryBy["busy"]
	if len(gens) != 12 {
		t.Fatalf("retained generations = %d, want 12: only the oldest may go", len(gens))
	}
	if !gens[0].ts.Equal(base.Add(30 * time.Second)) {
		t.Errorf("oldest surviving generation is at %v, want the second one (%v)", gens[0].ts, base.Add(30*time.Second))
	}
	if set.retainedSamples != 48_000 || set.DroppedUndelivered() != 4000 {
		t.Errorf("retained %d / dropped %d, want 48000 / 4000", set.retainedSamples, set.DroppedUndelivered())
	}
}

// A retained generation that mixes final and live samples (a fresh snapshot)
// keeps only the final ones: the live ones are the store's to re-read.
func TestRetainKeepsOnlyFinalSamples(t *testing.T) {
	set := &DynamicMetricSet{}
	mixed := make([]sample, 4)
	mixed[1].final = true
	mixed[3].final = true
	set.retain(map[string][]seriesSamples{
		"r": {{samples: mixed, ts: time.Now()}},
	}, []string{"r"})
	if set.retainedSamples != 2 || len(set.retryBy["r"]) != 1 || len(set.retryBy["r"][0].samples) != 2 {
		t.Fatalf("retained %d samples, want the 2 final ones", set.retainedSamples)
	}
}

// dupKeyResource builds a resource whose attributes REPEAT a key: legal on the OTLP
// wire but impossible through pdata's Map API, so it uses the JSON unmarshaler.
func dupKeyResource(t *testing.T, key, first, second string) pcommon.Map {
	t.Helper()
	raw := []byte(`{"resourceMetrics":[{"resource":{"attributes":[
		{"key":"` + key + `","value":{"stringValue":"` + first + `"}},
		{"key":"` + key + `","value":{"stringValue":"` + second + `"}}
	]},"scopeMetrics":[{}]}]}`)
	var um pmetric.JSONUnmarshaler
	md, err := um.UnmarshalMetrics(raw)
	if err != nil {
		t.Fatal(err)
	}
	attrs := md.ResourceMetrics().At(0).Resource().Attributes()
	if attrs.Len() != 2 {
		t.Fatal("test premise broken: duplicate keys were deduped at decode")
	}
	return attrs
}

// EmitDirect takes resources that arrived on the wire, which may repeat a key. The
// hash must match the rendered (last-wins) identity, or {k=v,k=v} and {k=v} become
// two byte-identical data points in one Metric.
func TestEmitDirectHashesTheRenderedResourceIdentity(t *testing.T) {
	setTimeForTest(time.Unix(1_800_400_000, 0))
	defer testEpoch.Store(0)

	set, err := newTestSet([]Dynamic{{Name: "emit_total", Type: CounterType, Value: "1"}})
	if err != nil {
		t.Fatal(err)
	}
	dup := dupKeyResource(t, "service.name", "a", "a")
	if err := set.EmitDirect("emit_total", 1, nil, dup); err != nil {
		t.Fatal(err)
	}
	if err := set.EmitDirect("emit_total", 1, nil, res(map[string]string{"service.name": "a"})); err != nil {
		t.Fatal(err)
	}
	if n := len(set.rules[0].series.db); n != 1 {
		t.Fatalf("a resource repeating a key minted %d live samples where its rendered identity is ONE", n)
	}

	exp := &capExporter{}
	if err := set.Export(context.Background(), exp, 0); err != nil {
		t.Fatal(err)
	}
	var real []float64
	_, vals := numberPoints(exp.md, "emit_total")
	for _, v := range vals {
		if v != 0 { // skip the synthetic counter baseline zeros
			real = append(real, v)
		}
	}
	if len(real) != 1 || real[0] != 2 {
		t.Fatalf("want one merged point of value 2, got %v", real)
	}
}

// {k=p,k=q} and {k=q,k=p} are the same multiset but render as different resources.
// The hash must resolve the repeat last-wins, as the render does, or two senders'
// observations merge.
func TestEmitDirectDistinguishesPermutedDuplicateKeys(t *testing.T) {
	setTimeForTest(time.Unix(1_800_500_000, 0))
	defer testEpoch.Store(0)

	set, err := newTestSet([]Dynamic{{Name: "perm_total", Type: CounterType, Value: "1"}})
	if err != nil {
		t.Fatal(err)
	}
	if err := set.EmitDirect("perm_total", 1, nil, dupKeyResource(t, "service.name", "p", "q")); err != nil {
		t.Fatal(err)
	}
	if err := set.EmitDirect("perm_total", 1, nil, dupKeyResource(t, "service.name", "q", "p")); err != nil {
		t.Fatal(err)
	}
	if n := len(set.rules[0].series.db); n != 2 {
		t.Fatalf("two resources rendering as service.name=q and =p folded into %d live samples, want 2", n)
	}
}
