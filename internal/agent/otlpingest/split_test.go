// SPDX-License-Identifier: MIT

package otlpingest

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"go.opentelemetry.io/collector/pdata/pmetric"

	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// Points naming different pods inside one metric must each land in their own
// resource, keeping the metric's identity.
func TestDatapointModeSplitsDifferentPodsInOneMetric(t *testing.T) {
	md := pmetric.NewMetrics()
	rm := md.ResourceMetrics().AppendEmpty()
	g := rm.ScopeMetrics().AppendEmpty().Metrics().AppendEmpty()
	g.SetName("queue.depth")
	dps := g.SetEmptyGauge().DataPoints()
	d1 := dps.AppendEmpty()
	d1.SetIntValue(1)
	d1.Attributes().PutStr("k8s.pod.uid", "pod-uid-2")
	d2 := dps.AppendEmpty()
	d2.SetIntValue(2)
	d2.Attributes().PutStr("container.id", "cafe01")

	out := newEnricher(newMeta(), MetricsDatapoint).EnrichMetrics(context.Background(), md)
	if out.ResourceMetrics().Len() != 2 {
		t.Fatalf("resources = %d; want one per distinct object", out.ResourceMetrics().Len())
	}
	got := map[string]int64{}
	for i := 0; i < out.ResourceMetrics().Len(); i++ {
		r := out.ResourceMetrics().At(i)
		v, _ := r.Resource().Attributes().Get("k8s.pod.name")
		m := r.ScopeMetrics().At(0).Metrics().At(0)
		if m.Name() != "queue.depth" {
			t.Fatalf("metric identity lost: %q", m.Name())
		}
		got[v.Str()] = m.Gauge().DataPoints().At(0).IntValue()
	}
	if got["web-2"] != 1 || got["web-1"] != 2 {
		t.Fatalf("points mis-routed: %v", got)
	}
}

// Each split resource starts as a copy of the sender's, identity attributes
// included. The described object's identity must overwrite them
// (overwriteAttrs), or every split point is attributed to the pushing pod.
func TestSplitResourceUsesDescribedObjectIdentity(t *testing.T) {
	md := pmetric.NewMetrics()
	rm := md.ResourceMetrics().AppendEmpty()
	ra := rm.Resource().Attributes()
	ra.PutStr("service.name", "my-exporter")     // the SENDER's own identity,
	ra.PutStr("k8s.pod.name", "my-exporter-abc") // e.g. from the downward API
	ra.PutStr("k8s.pod.uid", "exporter-uid")
	g := rm.ScopeMetrics().AppendEmpty().Metrics().AppendEmpty()
	g.SetName("kube_pod_status_ready")
	dp := g.SetEmptyGauge().DataPoints().AppendEmpty()
	dp.SetIntValue(1)
	dp.Attributes().PutStr("k8s.pod.uid", "pod-uid-2") // describes a DIFFERENT pod

	out := newEnricher(newMeta(), MetricsDatapoint).EnrichMetrics(context.Background(), md)

	var found bool
	for i := 0; i < out.ResourceMetrics().Len(); i++ {
		a := out.ResourceMetrics().At(i).Resource().Attributes()
		uid, _ := a.Get("k8s.pod.uid")
		if uid.Str() != "pod-uid-2" {
			continue
		}
		found = true
		if v, _ := a.Get("k8s.pod.name"); v.Str() != "web-2" {
			t.Errorf("k8s.pod.name = %q; want web-2 (the described pod), got the sender's own pod", v.Str())
		}
		if v, _ := a.Get("service.name"); v.Str() == "my-exporter" {
			t.Errorf("service.name = %q; the described object's series are attributed to the exporter", v.Str())
		}
	}
	if !found {
		t.Fatal("no resource for the described pod")
	}
}

// The split path resolves ids with the resource path's
// container-id-then-pod-uid fallback; otherwise the same payload is attributed
// differently per metrics mode.

// staleIDMetrics builds points with an unresolvable container id beside a
// resolvable pod uid, as an SDK's resource detector emits before its container
// restarts.
func staleIDMetrics(onDataPoint bool) pmetric.Metrics {
	md := pmetric.NewMetrics()
	rm := md.ResourceMetrics().AppendEmpty()
	rm.Resource().Attributes().PutStr("service.name", "my-app")
	rm.Resource().Attributes().PutStr("deployment.environment", "prod")
	g := rm.ScopeMetrics().AppendEmpty().Metrics().AppendEmpty()
	g.SetName("q")
	dp := g.SetEmptyGauge().DataPoints().AppendEmpty()
	dp.SetIntValue(1)
	target := rm.Resource().Attributes()
	if onDataPoint {
		target = dp.Attributes()
	}
	target.PutStr("container.id", "gone-restarted")
	target.PutStr("k8s.pod.uid", "pod-uid-2")
	return md
}

func podNames(md pmetric.Metrics) []string {
	var out []string
	rms := md.ResourceMetrics()
	for i := 0; i < rms.Len(); i++ {
		v, ok := rms.At(i).Resource().Attributes().Get("k8s.pod.name")
		if !ok {
			out = append(out, "<none>")
			continue
		}
		out = append(out, v.Str())
	}
	return out
}

func TestSplitFallsBackFromStaleContainerIDToPodUID(t *testing.T) {
	for _, tc := range []struct {
		name        string
		mode        MetricsMode
		onDataPoint bool
	}{
		{"resource mode", MetricsResource, false},
		{"split mode, resource-level id", MetricsDatapoint, false},
		{"split mode, datapoint-level id", MetricsDatapoint, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out := newEnricher(newMeta(), tc.mode).
				EnrichMetrics(context.Background(), staleIDMetrics(tc.onDataPoint))
			got := podNames(out)
			if len(got) != 1 || got[0] != "web-2" {
				t.Errorf("pod names = %v, want [web-2]: the pod-uid fallback was lost", got)
			}
		})
	}
}

// The same fallback decides whether auto mode splits: a point whose container
// id is stale but whose pod uid names another pod describes that pod.
func TestStalePointContainerIDIsModeIndependent(t *testing.T) {
	for _, mode := range []MetricsMode{MetricsAuto, MetricsDatapoint} {
		t.Run(string(mode), func(t *testing.T) {
			md := gaugeWith(map[string]string{"container.id": "cafe01", "service.name": "exporter"},
				map[string]string{"container.id": "gone-restarted", "k8s.pod.uid": "pod-uid-2"})
			got := podNames(newEnricher(newMeta(), mode).EnrichMetrics(context.Background(), md))
			if len(got) != 1 || got[0] != "web-2" {
				t.Errorf("pod names = %v, want [web-2]: the point describes that pod, not the sender", got)
			}
		})
	}
}

// kubescrape_ingest_resources_total counts resources, so probing two
// unresolvable ids must not tally two.
func TestUnresolvedCountedOncePerResource(t *testing.T) {
	before := obs.Ingested.WithLabelValues("unresolved").Value()

	md := pmetric.NewMetrics()
	rm := md.ResourceMetrics().AppendEmpty()
	rm.Resource().Attributes().PutStr("container.id", "nope")
	rm.Resource().Attributes().PutStr("k8s.pod.uid", "also-nope")
	g := rm.ScopeMetrics().AppendEmpty().Metrics().AppendEmpty()
	g.SetName("q")
	g.SetEmptyGauge().DataPoints().AppendEmpty().SetIntValue(1)

	newEnricher(newMeta(), MetricsResource).EnrichMetrics(context.Background(), md)

	if got := obs.Ingested.WithLabelValues("unresolved").Value() - before; got != 1 {
		t.Fatalf("unresolved delta = %v, want 1 for one resource", got)
	}
}

// resource() calls sameObject, which caches both tokens, before builtAttrs
// tallies the outcome. The tally must therefore use its own counted marker,
// not whether the token was already cached, or every described object goes
// uncounted.

// The resource names pod A and the point a different, resolvable pod B, so B
// must be tallied as enriched exactly once.
func TestSplitCountsForeignDescribedObject(t *testing.T) {
	enriched := obs.Ingested.WithLabelValues("enriched").Value()
	unresolved := obs.Ingested.WithLabelValues("unresolved").Value()

	// cafe01 -> web-1/pod-uid-1, pod-uid-2 -> web-2.
	md := gaugeWith(
		map[string]string{"container.id": "cafe01"},   // resource = container A / pod A
		map[string]string{"k8s.pod.uid": "pod-uid-2"}, // point = foreign pod B
	)
	out := newEnricher(newMeta(), MetricsDatapoint).EnrichMetrics(context.Background(), md)

	if got := podNames(out); len(got) != 1 || got[0] != "web-2" {
		t.Fatalf("pod names = %v, want [web-2]", got)
	}
	if got := obs.Ingested.WithLabelValues("enriched").Value() - enriched; got != 1 {
		t.Fatalf("enriched delta = %v, want 1 (pre-fix it was 0: the described object was omitted from the counter)", got)
	}
	if got := obs.Ingested.WithLabelValues("unresolved").Value() - unresolved; got != 0 {
		t.Fatalf("unresolved delta = %v, want 0", got)
	}
}

// mergePodMeta resolves container id cafe01 and pod uid pod-uid-1 to the same
// pod, so sameObject is true and resource() takes its merge branch.
func mergePodMeta() *fakeMeta {
	pod := kubemeta.Pod{Name: "web-1", Namespace: "default", UID: "pod-uid-1", NodeName: "node1"}
	return &fakeMeta{
		containers: map[string]*kubemeta.ContainerMetadata{
			"cafe01": {Container: kubemeta.Container{Name: "app", ID: "containerd://cafe01"}, Pod: pod},
		},
		pods: map[string]*kubemeta.Pod{"pod-uid-1": &pod},
	}
}

// On the merge branch sameObject also caches the id first; the object must
// still count exactly once.
func TestSplitCountsSameObjectMergeOnce(t *testing.T) {
	enriched := obs.Ingested.WithLabelValues("enriched").Value()

	md := gaugeWith(
		map[string]string{"container.id": "cafe01"},   // resource = pod-uid-1 via container A
		map[string]string{"k8s.pod.uid": "pod-uid-1"}, // point = the same pod, by uid
	)
	out := newEnricher(mergePodMeta(), MetricsDatapoint).EnrichMetrics(context.Background(), md)

	if n := out.ResourceMetrics().Len(); n != 1 {
		t.Fatalf("resources = %d, want 1 (same object, merged)", n)
	}
	if got := obs.Ingested.WithLabelValues("enriched").Value() - enriched; got != 1 {
		t.Fatalf("enriched delta = %v, want exactly 1 (0 = under-count, 2 = double-count)", got)
	}
}

// Two input resources describing the same foreign object count it once: the
// counted marker belongs to the push-wide reqCache, not to each grouper.
func TestSplitDescribedObjectCountedOncePerRequest(t *testing.T) {
	enriched := obs.Ingested.WithLabelValues("enriched").Value()

	md := pmetric.NewMetrics()
	for range 2 {
		rm := md.ResourceMetrics().AppendEmpty()
		rm.Resource().Attributes().PutStr("container.id", "cafe01") // resource = pod A
		dp := rm.ScopeMetrics().AppendEmpty().Metrics().AppendEmpty().
			SetEmptyGauge().DataPoints().AppendEmpty()
		dp.SetIntValue(1)
		dp.Attributes().PutStr("k8s.pod.uid", "pod-uid-2") // both describe foreign pod B
	}
	newEnricher(newMeta(), MetricsDatapoint).EnrichMetrics(context.Background(), md)

	if got := obs.Ingested.WithLabelValues("enriched").Value() - enriched; got != 1 {
		t.Fatalf("enriched delta = %v, want 1 (one distinct described object across the request)", got)
	}
}

// Resource mode counts per resource, in enrichAttrs rather than builtAttrs.
func TestResourceModeStillCountsOnce(t *testing.T) {
	enriched := obs.Ingested.WithLabelValues("enriched").Value()

	md := gaugeWith(map[string]string{"container.id": "cafe01"}, nil)
	newEnricher(newMeta(), MetricsResource).EnrichMetrics(context.Background(), md)

	if got := obs.Ingested.WithLabelValues("enriched").Value() - enriched; got != 1 {
		t.Fatalf("enriched delta = %v, want 1 for one enriched resource", got)
	}
}

// senderSelfLabelledPush names itself twice: its resource carries its
// container.id, one data point its pod's k8s.pod.uid, and another point
// nothing.
func senderSelfLabelledPush(resAttrs map[string]string, first map[string]string) pmetric.Metrics {
	md := pmetric.NewMetrics()
	rm := md.ResourceMetrics().AppendEmpty()
	for k, v := range resAttrs {
		rm.Resource().Attributes().PutStr(k, v)
	}
	dps := rm.ScopeMetrics().AppendEmpty().Metrics().AppendEmpty().SetEmptyGauge().DataPoints()
	dp := dps.AppendEmpty()
	dp.SetIntValue(1)
	for k, v := range first {
		dp.Attributes().PutStr(k, v)
	}
	dps.AppendEmpty().SetIntValue(2) // names nothing: the resource's id applies
	return md
}

// A point naming the sender's own object at the same or a coarser grain joins
// the sender's group in both modes, and the object counts once. A second,
// pod-grain group would split one object across two values of
// service.instance.id.
func TestSplitFoldsTheSendersOwnPointsIntoOneResource(t *testing.T) {
	for _, mode := range []MetricsMode{MetricsAuto, MetricsDatapoint} {
		t.Run(string(mode), func(t *testing.T) {
			enriched := obs.Ingested.WithLabelValues("enriched").Value()
			md := senderSelfLabelledPush(
				map[string]string{"container.id": "cafe01", "k8s.container.name": "app"},
				map[string]string{"k8s.pod.uid": "pod-uid-1"},
			)
			out := newEnricher(mergePodMeta(), mode).EnrichMetrics(context.Background(), md)
			if n := out.ResourceMetrics().Len(); n != 1 {
				for i := range n {
					t.Logf("resource %d: %v", i, out.ResourceMetrics().At(i).Resource().Attributes().AsRaw())
				}
				t.Fatalf("resources = %d, want 1: one object, named two ways, split across resources", n)
			}
			if got := out.DataPointCount(); got != 2 {
				t.Errorf("data points = %d, want 2", got)
			}
			a := out.ResourceMetrics().At(0).Resource().Attributes()
			if v, _ := a.Get("k8s.container.name"); v.Str() != "app" {
				t.Errorf("k8s.container.name = %q, want the sender's own container", v.Str())
			}
			if got := obs.Ingested.WithLabelValues("enriched").Value() - enriched; got != 1 {
				t.Errorf("enriched delta = %v, want 1 (one object)", got)
			}
		})
	}
}

// The fold goes one way only: a point naming one container of the pod a
// pod-grain resource describes is a finer object and keeps its own group.
func TestSplitKeepsTheContainerGrainOfAPointUnderAPodResource(t *testing.T) {
	md := senderSelfLabelledPush(
		map[string]string{"k8s.pod.uid": "pod-uid-1"},
		map[string]string{"container.id": "cafe01"},
	)
	out := newEnricher(mergePodMeta(), MetricsDatapoint).EnrichMetrics(context.Background(), md)
	if n := out.ResourceMetrics().Len(); n != 2 {
		t.Fatalf("resources = %d, want 2: the container's point and the pod's", n)
	}
	containers := map[string]bool{}
	for i := 0; i < out.ResourceMetrics().Len(); i++ {
		v, _ := out.ResourceMetrics().At(i).Resource().Attributes().Get("k8s.container.name")
		containers[v.Str()] = true
	}
	if !containers["app"] || !containers[""] {
		t.Errorf("container names = %v, want one container-grain and one pod-grain resource", containers)
	}
}

// The routing loops create the output metric only when a point routes, so a
// metric without points (or of MetricTypeEmpty) needs its own handling to keep
// its descriptor, as in resource mode.
func TestSplitPreservesPointlessMetric(t *testing.T) {
	md := pmetric.NewMetrics()
	rm := md.ResourceMetrics().AppendEmpty()
	scope := rm.ScopeMetrics().AppendEmpty().Metrics()

	g := scope.AppendEmpty()
	g.SetName("queue.depth")
	dp := g.SetEmptyGauge().DataPoints().AppendEmpty()
	dp.SetIntValue(1)
	dp.Attributes().PutStr("container.id", "cafe01")

	// A metric with no data points, and a bare MetricTypeEmpty one.
	empty := scope.AppendEmpty()
	empty.SetName("build.info")
	empty.SetEmptySum() // no data points

	bare := scope.AppendEmpty()
	bare.SetName("bare.metric") // MetricTypeEmpty

	out := newEnricher(newMeta(), MetricsDatapoint).EnrichMetrics(context.Background(), md)

	names := map[string]bool{}
	for i := 0; i < out.ResourceMetrics().Len(); i++ {
		r := out.ResourceMetrics().At(i)
		for j := 0; j < r.ScopeMetrics().Len(); j++ {
			ms := r.ScopeMetrics().At(j).Metrics()
			for k := 0; k < ms.Len(); k++ {
				names[ms.At(k).Name()] = true
			}
		}
	}
	for _, want := range []string{"queue.depth", "build.info", "bare.metric"} {
		if !names[want] {
			t.Fatalf("metric %q dropped by the split; present descriptors = %v", want, names)
		}
	}
}

// A foreign point-level ID that does not resolve must not leave the copied
// sender identity on its group: the group keeps only the object's raw ID,
// which can still be resolved downstream.
func TestSplitUnresolvedForeignIDDropsSenderIdentity(t *testing.T) {
	md := pmetric.NewMetrics()
	rm := md.ResourceMetrics().AppendEmpty()
	ra := rm.Resource().Attributes()
	ra.PutStr("service.name", "my-exporter") // the SENDER's own identity
	ra.PutStr("k8s.pod.name", "my-exporter-abc")
	g := rm.ScopeMetrics().AppendEmpty().Metrics().AppendEmpty()
	g.SetName("kube_pod_status_ready")
	dp := g.SetEmptyGauge().DataPoints().AppendEmpty()
	dp.SetIntValue(1)
	dp.Attributes().PutStr("k8s.pod.uid", "no-such-uid") // resolves to nothing

	out := newEnricher(newMeta(), MetricsDatapoint).EnrichMetrics(context.Background(), md)

	var found bool
	for i := 0; i < out.ResourceMetrics().Len(); i++ {
		a := out.ResourceMetrics().At(i).Resource().Attributes()
		uid, ok := a.Get("k8s.pod.uid")
		if !ok || uid.Str() != "no-such-uid" {
			continue
		}
		found = true
		if v, ok := a.Get("service.name"); ok {
			t.Errorf("unresolved foreign group kept the sender's service.name %q", v.Str())
		}
		if v, ok := a.Get("k8s.pod.name"); ok {
			t.Errorf("unresolved foreign group kept the sender's k8s.pod.name %q", v.Str())
		}
	}
	if !found {
		t.Fatal("unresolved foreign group lost its raw ID (must stay re-attributable)")
	}
}

// Over maxSplitGroups objects with no id-less point, so the "" fallback group
// does not exist when the cap binds. resource("") must still create it rather
// than recurse, or any pod could crash the agent.
func TestSplitCapWithoutIdlessPointDoesNotRecurse(t *testing.T) {
	md := pmetric.NewMetrics()
	sm := md.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty()
	const n = maxSplitGroups + 5
	for i := range n {
		m := sm.Metrics().AppendEmpty()
		m.SetName("m")
		dp := m.SetEmptyGauge().DataPoints().AppendEmpty()
		dp.SetIntValue(1)
		dp.Attributes().PutStr("k8s.pod.uid", fmt.Sprintf("uid-%d", i))
	}
	out := NewEnricher(Config{Meta: newMeta(), MetricsMode: MetricsDatapoint}).
		EnrichMetrics(context.Background(), md)

	got := 0
	rms := out.ResourceMetrics()
	for i := 0; i < rms.Len(); i++ {
		sms := rms.At(i).ScopeMetrics()
		for j := 0; j < sms.Len(); j++ {
			ms := sms.At(j).Metrics()
			for k := 0; k < ms.Len(); k++ {
				got += ms.At(k).Gauge().DataPoints().Len()
			}
		}
	}
	if got != n {
		t.Fatalf("forwarded %d points, want all %d (capped remainder folded, none dropped)", got, n)
	}
	if rms.Len() > maxSplitGroups+1 {
		t.Fatalf("group count %d exceeds the cap+fallback bound", rms.Len())
	}
}

// The groups are full copies of the sender's resource, so the split needs a
// group cap per payload and a budget for the copied bytes (maxSplitCopyBytes).
// Past either, points are forwarded unenriched and counted split_capped, never
// refused.

// A cap per input ResourceMetrics would let the payload choose the bound,
// since a body fits very many minimal ones.
func TestSplitGroupCapIsPerPayload(t *testing.T) {
	capped := obs.Ingested.WithLabelValues("split_capped").Value()

	const rmCount = 3
	perRM := maxSplitGroups/rmCount + 100 // over the cap in aggregate, under it per input resource
	md := pmetric.NewMetrics()
	for r := range rmCount {
		dps := md.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty().
			Metrics().AppendEmpty().SetEmptyGauge().DataPoints()
		for i := range perRM {
			dp := dps.AppendEmpty()
			dp.SetIntValue(1)
			dp.Attributes().PutStr("k8s.pod.uid", fmt.Sprintf("u-%d-%d", r, i))
		}
	}

	out := NewEnricher(Config{Meta: &fakeMeta{}, MetricsMode: MetricsDatapoint}).
		EnrichMetrics(context.Background(), md)

	if got := out.DataPointCount(); got != rmCount*perRM {
		t.Fatalf("forwarded %d points, want all %d (capped remainder folded, none dropped)", got, rmCount*perRM)
	}
	if got := out.ResourceMetrics().Len(); got > maxSplitGroups+rmCount {
		t.Fatalf("output resources = %d, want <= %d: the group cap is per payload", got, maxSplitGroups+rmCount)
	}
	if got, want := obs.Ingested.WithLabelValues("split_capped").Value()-capped, float64(rmCount*perRM-maxSplitGroups); got != want {
		t.Errorf("split_capped delta = %v, want %v (one per refused id)", got, want)
	}
}

// Every admitted group copies the sender's resource, so a wide resource with
// many resolvable uids would turn a small push into hundreds of MB. Past
// maxSplitCopyBytes the remaining objects fold into the stripped overflow
// group (overflowID).
func TestSplitOutputBytesAreBounded(t *testing.T) {
	capped := obs.Ingested.WithLabelValues("split_capped").Value()

	const uids = 2048
	meta := &fakeMeta{pods: map[string]*kubemeta.Pod{}}
	for i := range uids {
		uid := fmt.Sprintf("uid-%d", i)
		meta.pods[uid] = &kubemeta.Pod{Name: "pod-" + uid, Namespace: "apps", UID: uid, NodeName: "node1"}
	}

	md := pmetric.NewMetrics()
	rm := md.ResourceMetrics().AppendEmpty()
	pad := strings.Repeat("x", 4<<10)
	for i := range 50 { // ~200 KiB of sender resource attributes
		rm.Resource().Attributes().PutStr(fmt.Sprintf("bulk.attr.%02d", i), pad)
	}
	g := rm.ScopeMetrics().AppendEmpty().Metrics().AppendEmpty()
	g.SetName("kube_pod_info")
	dps := g.SetEmptyGauge().DataPoints()
	for i := range uids {
		dp := dps.AppendEmpty()
		dp.SetIntValue(1)
		dp.Attributes().PutStr("k8s.pod.uid", fmt.Sprintf("uid-%d", i))
	}

	var m pmetric.ProtoMarshaler
	in := m.MetricsSize(md)

	out := NewEnricher(Config{Meta: meta, MetricsMode: MetricsDatapoint}).
		EnrichMetrics(context.Background(), md)

	if got := out.DataPointCount(); got != uids {
		t.Fatalf("forwarded %d points, want all %d", got, uids)
	}
	// The slack is because the estimate charges string payloads, not exact
	// proto framing, and the last admitted group may overshoot by one resource
	// copy.
	bound := maxSplitCopyBytes + maxSplitCopyBytes/2
	if got := m.MetricsSize(out); got > bound {
		t.Fatalf("output serializes to %d bytes for a %d-byte input, want <= %d: the split output is unbounded", got, in, bound)
	}
	if obs.Ingested.WithLabelValues("split_capped").Value() == capped {
		t.Fatal("split_capped did not move: the byte-budget degradation must be counted")
	}
	// Groups admitted before the budget bound are still split out and enriched.
	enriched := 0
	rms := out.ResourceMetrics()
	for i := 0; i < rms.Len(); i++ {
		if _, ok := rms.At(i).Resource().Attributes().Get("k8s.pod.name"); ok {
			enriched++
		}
	}
	if enriched == 0 {
		t.Fatal("no group was enriched: the budget must degrade, not disable")
	}
}

// Each new shell repeats its metric's description, so descriptor copies are
// charged too, and a group admitted under the budget must stop minting shells
// once it binds.
func TestSplitDescriptorCopiesAreBounded(t *testing.T) {
	md := pmetric.NewMetrics()
	sm := md.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty()
	desc := strings.Repeat("d", 256<<10)
	const metrics = 4
	for mi := range metrics {
		g := sm.Metrics().AppendEmpty()
		g.SetName(fmt.Sprintf("m%d", mi))
		g.SetDescription(desc)
		dps := g.SetEmptyGauge().DataPoints()
		for i := range maxSplitGroups {
			dp := dps.AppendEmpty()
			dp.SetIntValue(1)
			dp.Attributes().PutStr("k8s.pod.uid", fmt.Sprintf("uid-%d", i))
		}
	}

	out := NewEnricher(Config{Meta: &fakeMeta{}, MetricsMode: MetricsDatapoint}).
		EnrichMetrics(context.Background(), md)

	if got, want := out.DataPointCount(), metrics*maxSplitGroups; got != want {
		t.Fatalf("forwarded %d points, want all %d", got, want)
	}
	var m pmetric.ProtoMarshaler
	bound := maxSplitCopyBytes + maxSplitCopyBytes/2
	if got := m.MetricsSize(out); got > bound {
		t.Fatalf("output serializes to %d bytes, want <= %d: descriptor copies are not budgeted", got, bound)
	}
}

// maxSplitCopyBytes/maxSplitGroups is 8 KiB of resource estimate, so an
// attribute-rich exporter such as kube-state-metrics reaches the byte budget
// well before the group cap. The overflow path is its ordinary case.

// ksmPush builds a describing exporter's payload: one wide resource naming the
// sender, and `pods` data points naming distinct other pods, all resolvable.
func ksmPush(t *testing.T, pods, padAttrs int) (pmetric.Metrics, *fakeMeta) {
	t.Helper()
	meta := &fakeMeta{pods: map[string]*kubemeta.Pod{
		"ksm-uid": {Name: "ksm-0", Namespace: "monitoring", UID: "ksm-uid", NodeName: "node1"},
	}}
	md := pmetric.NewMetrics()
	rm := md.ResourceMetrics().AppendEmpty()
	a := rm.Resource().Attributes()
	a.PutStr("k8s.pod.uid", "ksm-uid")
	a.PutStr("k8s.pod.name", "ksm-0")
	a.PutStr("service.name", "kube-state-metrics")
	pad := strings.Repeat("x", 2<<10)
	for i := range padAttrs { // the sender's own resource, over the 8 KiB seam
		a.PutStr(fmt.Sprintf("sender.attr.%02d", i), pad)
	}
	g := rm.ScopeMetrics().AppendEmpty().Metrics().AppendEmpty()
	g.SetName("kube_pod_info")
	dps := g.SetEmptyGauge().DataPoints()
	for i := range pods {
		uid := fmt.Sprintf("uid-%d", i)
		meta.pods[uid] = &kubemeta.Pod{Name: "app-" + uid, Namespace: "apps", UID: uid, NodeName: "node1"}
		dp := dps.AppendEmpty()
		dp.SetIntValue(1)
		dp.Attributes().PutStr("k8s.pod.uid", uid)
	}
	return md, meta
}

// A refused object's points must not export under the sender's identity, or
// other pods' series appear under the exporter's job and instance.
func TestByteRefusedGroupDoesNotCarrySenderIdentity(t *testing.T) {
	capped := obs.Ingested.WithLabelValues("split_capped").Value()
	const pods = 400
	md, meta := ksmPush(t, pods, 42) // ~84 KiB of sender resource attributes

	out := NewEnricher(Config{Meta: meta, MetricsMode: MetricsDatapoint}).
		EnrichMetrics(context.Background(), md)

	if got := out.DataPointCount(); got != pods {
		t.Fatalf("forwarded %d points, want all %d", got, pods)
	}
	if obs.Ingested.WithLabelValues("split_capped").Value() == capped {
		t.Fatal("nothing was refused: the payload no longer exercises the byte budget")
	}
	mislabelled := 0
	rms := out.ResourceMetrics()
	for i := 0; i < rms.Len(); i++ {
		rm := rms.At(i)
		v, ok := rm.Resource().Attributes().Get("service.name")
		if !ok || v.Str() != "kube-state-metrics" {
			continue
		}
		sms := rm.ScopeMetrics()
		for j := 0; j < sms.Len(); j++ {
			ms := sms.At(j).Metrics()
			for k := 0; k < ms.Len(); k++ {
				mislabelled += ms.At(k).Gauge().DataPoints().Len()
			}
		}
	}
	if mislabelled != 0 {
		t.Errorf("%d described pods' points carry the exporter's service.name; the sender's identity must be stripped from a refused group", mislabelled)
	}
	// The id stays on the points, so a downstream consumer can still resolve
	// it.
	last := rms.At(rms.Len() - 1)
	dp := last.ScopeMetrics().At(0).Metrics().At(0).Gauge().DataPoints().At(0)
	if _, ok := dp.Attributes().Get("k8s.pod.uid"); !ok {
		t.Error("a refused point lost its own id attribute")
	}
}

// A refused id that is the sender's own keeps the sender's resource, since
// those points describe the exporter itself.
func TestByteRefusedSenderIDKeepsItsOwnIdentity(t *testing.T) {
	md, meta := ksmPush(t, 400, 42)
	// Routed after the budget has bound, with points naming the sender.
	sm := md.ResourceMetrics().At(0).ScopeMetrics().At(0)
	own := sm.Metrics().AppendEmpty()
	own.SetName("kube_state_metrics_build_info")
	for range 4 {
		dp := own.SetEmptyGauge().DataPoints().AppendEmpty()
		dp.SetIntValue(1)
		dp.Attributes().PutStr("k8s.pod.uid", "ksm-uid")
	}

	out := NewEnricher(Config{Meta: meta, MetricsMode: MetricsDatapoint}).
		EnrichMetrics(context.Background(), md)

	found := false
	rms := out.ResourceMetrics()
	for i := 0; i < rms.Len(); i++ {
		rm := rms.At(i)
		ms := rm.ScopeMetrics().At(0).Metrics()
		for j := 0; j < ms.Len(); j++ {
			if ms.At(j).Name() != "kube_state_metrics_build_info" {
				continue
			}
			found = true
			if v, ok := rm.Resource().Attributes().Get("service.name"); !ok || v.Str() != "kube-state-metrics" {
				t.Errorf("the sender's own points lost its service.name (got %q, present=%v)", v.Str(), ok)
			}
		}
	}
	if !found {
		t.Fatal("the sender's own metric was not forwarded")
	}
}

// The peer-IP outcome belongs to a push that named nothing. Counting refused
// ids there would add false unresolved tallies for a fully attributed
// exporter.
func TestByteRefusedGroupDoesNotCountUnresolved(t *testing.T) {
	unresolved := obs.Ingested.WithLabelValues("unresolved").Value()
	md, meta := ksmPush(t, 400, 42)

	NewEnricher(Config{Meta: meta, MetricsMode: MetricsDatapoint}).
		EnrichMetrics(context.Background(), md)

	if got := obs.Ingested.WithLabelValues("unresolved").Value() - unresolved; got != 0 {
		t.Fatalf("unresolved delta = %v, want 0: every id in this push resolved", got)
	}
}

// Once the byte budget binds, new shells are refused even for ids that already
// have an enriched group. Those points fold into the overflow resource, so the
// object's series fork, and split_capped must count it once per object.
func TestByteRefusedShellOfAnEnrichedGroupIsCounted(t *testing.T) {
	capped := obs.Ingested.WithLabelValues("split_capped").Value()

	const objects = 8
	meta := &fakeMeta{pods: map[string]*kubemeta.Pod{}}
	md := pmetric.NewMetrics()
	sm := md.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty()
	for _, desc := range []string{"", strings.Repeat("d", 4<<20)} {
		// Metric 1 admits every object cheaply; metric 2's large descriptor
		// exceeds the budget partway through the same ids.
		g := sm.Metrics().AppendEmpty()
		g.SetName(fmt.Sprintf("m%d", len(desc)))
		g.SetDescription(desc)
		dps := g.SetEmptyGauge().DataPoints()
		for i := range objects {
			uid := fmt.Sprintf("uid-%d", i)
			meta.pods[uid] = &kubemeta.Pod{Name: "app-" + uid, Namespace: "apps", UID: uid, NodeName: "node1"}
			dp := dps.AppendEmpty()
			dp.SetIntValue(1)
			dp.Attributes().PutStr("k8s.pod.uid", uid)
		}
	}

	out := NewEnricher(Config{Meta: meta, MetricsMode: MetricsDatapoint}).
		EnrichMetrics(context.Background(), md)

	if got := out.DataPointCount(); got != 2*objects {
		t.Fatalf("forwarded %d points, want all %d", got, 2*objects)
	}
	// Metric 2's points split between shells admitted before the budget bound
	// (on enriched groups) and the overflow fallback.
	enriched := 0
	forked := map[string]struct{}{} // uids whose metric 2 points landed on overflow
	rms := out.ResourceMetrics()
	for i := 0; i < rms.Len(); i++ {
		rm := rms.At(i)
		_, isEnriched := rm.Resource().Attributes().Get("k8s.pod.name")
		if isEnriched {
			enriched++
		}
		sms := rm.ScopeMetrics()
		for j := 0; j < sms.Len(); j++ {
			ms := sms.At(j).Metrics()
			for k := 0; k < ms.Len(); k++ {
				m := ms.At(k)
				if isEnriched || len(m.Description()) == 0 {
					continue
				}
				dps := m.Gauge().DataPoints()
				for l := 0; l < dps.Len(); l++ {
					if v, ok := dps.At(l).Attributes().Get("k8s.pod.uid"); ok {
						forked[v.Str()] = struct{}{}
					}
				}
			}
		}
	}
	if enriched != objects {
		t.Fatalf("enriched groups = %d, want %d: the payload no longer admits every object first", enriched, objects)
	}
	if len(forked) == 0 {
		t.Fatal("no fat-metric point landed on the overflow fallback: the payload no longer exercises the mid-push byte bind")
	}
	if got := obs.Ingested.WithLabelValues("split_capped").Value() - capped; got != float64(len(forked)) {
		t.Errorf("split_capped delta = %v, want %d: each grouped object whose refused shell folded to overflow must count exactly once", got, len(forked))
	}
}

// The budget refuses the new shell a later metric needs in an existing group,
// so that point folds into the stripped overflow resource, while the group's
// existing shells keep taking points.

func TestMidPushByteBudgetOnGroupedIDCountsAndFoldsToOverflow(t *testing.T) {
	capped := obs.Ingested.WithLabelValues("split_capped").Value()
	meta := &fakeMeta{pods: map[string]*kubemeta.Pod{
		"ksm-uid": {Name: "ksm-0", Namespace: "monitoring", UID: "ksm-uid", NodeName: "node1"},
		"uid-1":   {Name: "app-1", Namespace: "apps", UID: "uid-1", NodeName: "node1"},
	}}
	md := pmetric.NewMetrics()
	rm := md.ResourceMetrics().AppendEmpty()
	a := rm.Resource().Attributes()
	a.PutStr("k8s.pod.uid", "ksm-uid")
	a.PutStr("service.name", "kube-state-metrics")
	// One resource copy exceeds the whole budget, so it binds right after the
	// first group is admitted. CopyTo shares string bytes, so the big value is
	// cheap.
	a.PutStr("pad", strings.Repeat("x", maxSplitCopyBytes+1))
	sm := rm.ScopeMetrics().AppendEmpty()
	first := sm.Metrics().AppendEmpty()
	first.SetName("kube_pod_info")
	dps := first.SetEmptyGauge().DataPoints()
	for range 2 {
		dp := dps.AppendEmpty()
		dp.SetIntValue(1)
		dp.Attributes().PutStr("k8s.pod.uid", "uid-1")
	}
	// A second metric for the same object, routed after the budget has bound:
	// its point needs a new shell in uid-1's group, which is refused.
	second := sm.Metrics().AppendEmpty()
	second.SetName("kube_pod_status_ready")
	dp := second.SetEmptyGauge().DataPoints().AppendEmpty()
	dp.SetIntValue(1)
	dp.Attributes().PutStr("k8s.pod.uid", "uid-1")

	out := NewEnricher(Config{Meta: meta, MetricsMode: MetricsDatapoint}).
		EnrichMetrics(context.Background(), md)

	if got := out.DataPointCount(); got != 3 {
		t.Fatalf("forwarded %d points, want all 3 (a refused shell folds, it must not drop)", got)
	}

	var groupPoints, overflowPoints int
	rms := out.ResourceMetrics()
	for i := 0; i < rms.Len(); i++ {
		orm := rms.At(i)
		ra := orm.Resource().Attributes()
		enriched := false
		if v, ok := ra.Get("k8s.pod.name"); ok && v.Str() == "app-1" {
			enriched = true
		}
		sms := orm.ScopeMetrics()
		for j := 0; j < sms.Len(); j++ {
			ms := sms.At(j).Metrics()
			for k := 0; k < ms.Len(); k++ {
				m := ms.At(k)
				n := m.Gauge().DataPoints().Len()
				switch m.Name() {
				case "kube_pod_info":
					// The group's existing shell keeps taking points.
					if !enriched {
						t.Errorf("kube_pod_info points landed on an unenriched resource; the existing group must keep taking them")
					}
					groupPoints += n
				case "kube_pod_status_ready":
					// The refused shell's point folds into overflow: unenriched,
					// sender identity removed, its own id kept.
					if enriched {
						t.Errorf("kube_pod_status_ready landed on the described object's group; the byte budget should have refused its shell")
					}
					if v, ok := ra.Get("service.name"); ok {
						t.Errorf("the overflow resource carries the sender's service.name=%q; it must be stripped", v.Str())
					}
					if _, ok := m.Gauge().DataPoints().At(0).Attributes().Get("k8s.pod.uid"); !ok {
						t.Error("the folded point lost its own id attribute")
					}
					overflowPoints += n
				}
			}
		}
	}
	if groupPoints != 2 || overflowPoints != 1 {
		t.Fatalf("placement: %d points on the enriched group (want 2), %d on the overflow fallback (want 1)", groupPoints, overflowPoints)
	}
	// uid-1 counts split_capped once although it has its own group, because its
	// series forked.
	if got := obs.Ingested.WithLabelValues("split_capped").Value() - capped; got != 1 {
		t.Fatalf("split_capped delta = %v, want 1 (the grouped id's refused shell must be counted once)", got)
	}
}
