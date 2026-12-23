// SPDX-License-Identifier: MIT

package otlpingest

// Allocation budgets for the ingest request path, enforced here because a
// benchmark cannot fail a build.

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strconv"
	"testing"

	"github.com/klauspost/compress/gzip"

	"github.com/JohanLindvall/kubescrape/internal/agent/attrs"
	"github.com/JohanLindvall/kubescrape/internal/testrace"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"
)

// autoDecisionPush has one resource naming itself and N data points naming the
// same object by a different id kind, so every point is visited and none is
// foreign.
func autoDecisionPush(points int) pmetric.Metrics {
	md := pmetric.NewMetrics()
	rm := md.ResourceMetrics().AppendEmpty()
	rm.Resource().Attributes().PutStr("container.id", "cafe01")
	dps := rm.ScopeMetrics().AppendEmpty().Metrics().AppendEmpty().
		SetEmptyGauge().DataPoints()
	for i := range points {
		dp := dps.AppendEmpty()
		dp.SetIntValue(1)
		dp.Attributes().PutStr("k8s.pod.uid", "pod-uid-1")
		dp.Attributes().PutStr("le", strconv.Itoa(i))
	}
	return md
}

// The decision walks every data point of a push, so it may allocate per
// distinct id but not per point.
func TestAutoDecisionWalkAllocationBudget(t *testing.T) {
	if testrace.Enabled {
		t.Skip("the race detector's bookkeeping allocations make the ceiling meaningless")
	}
	const points = 2000
	e := NewEnricher(Config{Meta: newMeta(), MetricsMode: MetricsAuto})
	md := autoDecisionPush(points)
	ctx := context.Background()

	got := testing.AllocsPerRun(20, func() {
		cache := newReqCache()
		if !e.resourceModeSuffices(ctx, cache, md) {
			t.Fatal("this payload must take the resource branch; the budget below measures the wrong walk")
		}
	})
	if want := 20.0; got > want {
		t.Errorf("decision over %d data points allocates %.0f times, want <= %.0f (it was one per point)", points, got, want)
	}
}

// The peer-IP fallback is off by default, so its not-applicable answer must
// cost nothing: every id-less resource of every push asks.
func TestPeerFallbackNotApplicableIsAllocationFree(t *testing.T) {
	if testrace.Enabled {
		t.Skip("the race detector's bookkeeping allocations make the ceiling meaningless")
	}
	e := NewEnricher(Config{Meta: newMeta()}) // PeerIPFallback off: the default
	ctx := context.Background()
	cache := newReqCache()

	got := testing.AllocsPerRun(100, func() {
		if _, resolved, rejected := e.peerAttrs(ctx, cache); resolved || rejected {
			t.Fatal("the fallback is disabled; it must resolve nothing")
		}
	})
	if got != 0 {
		t.Errorf("peerAttrs allocates %.1f times per id-less resource, want 0", got)
	}
}

var builtSink pcommon.Map

// A built map is read-only by contract (emptyAttrs), so buildFor returns the
// resource's own map and may cost no more than the build.
func TestBuildForDoesNotCopyTheMapItBuilt(t *testing.T) {
	if testrace.Enabled {
		t.Skip("the race detector's bookkeeping allocations make the ceiling meaningless")
	}
	e := NewEnricher(Config{Meta: newMeta()})
	pod := &kubemeta.Pod{
		Name: "web-1", Namespace: "default", UID: "pod-uid-1", NodeName: "node1",
		Labels: map[string]string{"app": "web", "tier": "front"},
		Owners: []kubemeta.Owner{
			{Kind: "ReplicaSet", Name: "web-7d9f", Controller: true},
			{Kind: "Deployment", Name: "web", Controller: true},
		},
	}
	container := &kubemeta.Container{Name: "app", ID: "containerd://cafe01"}

	if v, ok := e.buildFor(pod, container).Get("k8s.pod.name"); !ok || v.Str() != "web-1" {
		t.Fatalf("buildFor rendered no k8s.pod.name: the measurement below would be of nothing")
	}
	build := testing.AllocsPerRun(50, func() {
		r := pcommon.NewResource()
		e.cfg.Attrs.Build(r, attrs.Context{Pod: pod, Container: container})
		builtSink = r.Attributes()
	})
	got := testing.AllocsPerRun(50, func() { builtSink = e.buildFor(pod, container) })
	if got > build {
		t.Errorf("buildFor allocates %.0f times against the build's own %.0f: it is copying what it just built", got, build)
	}
}

// The HTTP arm decompresses through the pooled codec readers. A fresh gzip
// reader per request would cost ~37 kB, so a gzipped read may cost only a
// small per-message wrapper more than an identity read.
func TestGzipBodyReadUsesThePooledDecompressor(t *testing.T) {
	if testrace.Enabled {
		t.Skip("the race detector's bookkeeping allocations make the ceiling meaningless")
	}
	// Small, so the destination buffer is one allocation on both arms and what
	// remains of the difference is the decompressor.
	raw, err := oneLog().MarshalProto()
	if err != nil {
		t.Fatal(err)
	}
	var zb bytes.Buffer
	zw := gzip.NewWriter(&zb)
	if _, err := zw.Write(raw); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	br := NewBodyReader(maxIngestBody)
	read := func(body []byte, encoding string) {
		r := httptest.NewRequest(http.MethodPost, "/v1/logs", bytes.NewReader(body))
		r.Header.Set("Content-Type", "application/x-protobuf")
		if encoding != "" {
			r.Header.Set("Content-Encoding", encoding)
		}
		got, _, err := br.Read(r)
		if err != nil || !bytes.Equal(got, raw) {
			t.Fatalf("read %d bytes, err %v; want the %d-byte payload", len(got), err, len(raw))
		}
	}
	perRead := func(body []byte, encoding string) float64 {
		read(body, encoding) // the first read may construct the pooled reader
		const n = 200
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		for range n {
			read(body, encoding)
		}
		runtime.ReadMemStats(&after)
		return float64(after.TotalAlloc-before.TotalAlloc) / n
	}
	identity := perRead(raw, "")
	gzipped := perRead(zb.Bytes(), "gzip")
	if overhead, max := gzipped-identity, 16.0*1024; overhead > max {
		t.Errorf("a gzipped read costs %.0f bytes more than an identity read of the same %d-byte payload, want <= %.0f "+
			"(a fresh decompressor per push is ~37 kB)", overhead, len(raw), max)
	}
}

var reqCacheSink *reqCache

// Most pushes write to only one of the request cache's maps; the others are
// filled on their own paths, so allocate them lazily.
func TestNewReqCacheDoesNotPreallocateUnusedMaps(t *testing.T) {
	if testrace.Enabled {
		t.Skip("the race detector's bookkeeping allocations make the ceiling meaningless")
	}
	got := testing.AllocsPerRun(100, func() { reqCacheSink = newReqCache() })
	if want := 2.0; got > want {
		t.Errorf("newReqCache allocates %.0f times, want <= %.0f (the struct and the ids memo)", got, want)
	}
}

// idLessPush is a plain SDK's push: a resource with no container id or pod
// uid, and points with only application labels.
func idLessPush(points int) pmetric.Metrics {
	md := pmetric.NewMetrics()
	rm := md.ResourceMetrics().AppendEmpty()
	rm.Resource().Attributes().PutStr("service.name", "checkout")
	dps := rm.ScopeMetrics().AppendEmpty().Metrics().AppendEmpty().
		SetEmptyGauge().DataPoints()
	for i := range points {
		dp := dps.AppendEmpty()
		dp.SetIntValue(1)
		dp.Attributes().PutStr("http.route", "/cart")
		dp.Attributes().PutStr("le", strconv.Itoa(i))
	}
	return md
}

// An id-less push whose points name no object gets the same answer from the
// resource branch as from the splitter, which would copy every point. Auto
// mode must keep it on the resource branch.
func TestAutoModeKeepsAnIDLessPushOnTheResourceBranch(t *testing.T) {
	if testrace.Enabled {
		t.Skip("the race detector's bookkeeping allocations make the ceiling meaningless")
	}
	const points = 10_000
	e := NewEnricher(Config{Meta: newMeta(), MetricsMode: MetricsAuto})
	md := idLessPush(points)
	ctx := context.Background()
	if !e.resourceModeSuffices(ctx, newReqCache(), md) {
		t.Fatal("an id-less resource whose points carry no id either must not demote the push")
	}
	got := testing.AllocsPerRun(5, func() {
		if out := e.EnrichMetrics(ctx, md); out.DataPointCount() != points {
			t.Fatalf("forwarded %d points, want %d", out.DataPointCount(), points)
		}
	})
	if want := 10.0; got > want {
		t.Errorf("auto mode allocates %.0f times on an id-less %d-point push, want <= %.0f (the resource "+
			"branch; it was ~5 per point on the splitter)", got, points, want)
	}

	// An id-less resource with a point naming an object has to split.
	md.ResourceMetrics().At(0).ScopeMetrics().At(0).Metrics().At(0).Gauge().DataPoints().At(points-1).
		Attributes().PutStr("k8s.pod.uid", "pod-uid-2")
	if e.resourceModeSuffices(ctx, newReqCache(), md) {
		t.Error("an id-less resource whose point names an object must still take the split path")
	}
}

// idPerPointPush has one resource naming itself, and every point naming the
// same object by both id kinds, so resolvableToken builds a candidate token
// per kind.
func idPerPointPush(points int) pmetric.Metrics {
	md := pmetric.NewMetrics()
	rm := md.ResourceMetrics().AppendEmpty()
	rm.Resource().Attributes().PutStr("container.id", "cafe01")
	dps := rm.ScopeMetrics().AppendEmpty().Metrics().AppendEmpty().
		SetEmptyGauge().DataPoints()
	for i := range points {
		dp := dps.AppendEmpty()
		dp.SetIntValue(1)
		dp.Attributes().PutStr("container.id", "cafe01")
		dp.Attributes().PutStr("k8s.pod.uid", "pod-uid-1")
		dp.Attributes().PutStr("le", strconv.Itoa(i))
	}
	return md
}

// Id tokens are interned per request (reqCache.token), so each distinct id is
// built once per push and a point costs only its output slot.
func TestSplitTokenIsBuiltOncePerIDNotPerPoint(t *testing.T) {
	if testrace.Enabled {
		t.Skip("the race detector's bookkeeping allocations make the ceiling meaningless")
	}
	const points = 10_000
	e := NewEnricher(Config{Meta: newMeta(), MetricsMode: MetricsDatapoint})
	md := idPerPointPush(points)
	ctx := context.Background()

	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	out := e.EnrichMetrics(ctx, md)
	runtime.ReadMemStats(&after)

	if out.ResourceMetrics().Len() != 1 || out.DataPointCount() != points {
		t.Fatalf("forwarded %d resources and %d points, want 1 and %d: the sender's own points must share one group",
			out.ResourceMetrics().Len(), out.DataPointCount(), points)
	}
	if v, _ := out.ResourceMetrics().At(0).Resource().Attributes().Get("k8s.pod.name"); v.Str() != "web-1" {
		t.Fatalf("the group was not enriched (k8s.pod.name=%q): the measurement below would be of a different path", v.Str())
	}
	perPoint := float64(after.Mallocs-before.Mallocs) / points
	if want := 2.0; perPoint > want {
		t.Errorf("the split allocates %.2f times per id-carrying point, want <= %.0f (a token per point per id kind "+
			"put it past the id-less ceiling)", perPoint, want)
	}
}

// The splitter moves each point: a copy would be a second, uncharged instance
// of every point beside the decoded input. What is left per point is the slot
// pdata's AppendEmpty allocates.
func TestSplitMovesPointsRatherThanCopyingThem(t *testing.T) {
	if testrace.Enabled {
		t.Skip("the race detector's bookkeeping allocations make the ceiling meaningless")
	}
	const points = 10_000
	e := NewEnricher(Config{Meta: newMeta(), MetricsMode: MetricsDatapoint})
	md := idLessPush(points)
	ctx := context.Background()

	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	out := e.EnrichMetrics(ctx, md)
	runtime.ReadMemStats(&after)

	if out.DataPointCount() != points {
		t.Fatalf("forwarded %d points, want %d", out.DataPointCount(), points)
	}
	dp := out.ResourceMetrics().At(0).ScopeMetrics().At(0).Metrics().At(0).Gauge().DataPoints().At(points - 1)
	if v, _ := dp.Attributes().Get("le"); v.Str() != strconv.Itoa(points-1) || dp.IntValue() != 1 {
		t.Fatalf("the moved point lost its content: le=%q value=%d", v.Str(), dp.IntValue())
	}
	perPoint := float64(after.Mallocs-before.Mallocs) / points
	if want := 2.0; perPoint > want {
		t.Errorf("the split allocates %.2f times per point, want <= %.0f (it was ~5 when every point, its "+
			"attributes and their values were copied)", perPoint, want)
	}
}
