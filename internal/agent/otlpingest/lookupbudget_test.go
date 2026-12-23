// SPDX-License-Identifier: MIT

package otlpingest

// maxLookupsPerRequest bounds the serial metadata lookups one push may
// trigger, and resolvability probes never carry the configured wait: a waited
// lookup parks in the metadata service's waiter map, so invented ids would
// hold a slot in both processes.

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"

	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

type recordingMeta struct {
	*fakeMeta
	mu    sync.Mutex
	calls int
	waits map[string][]time.Duration
}

func (r *recordingMeta) Container(ctx context.Context, id string, wait time.Duration) (*kubemeta.ContainerMetadata, error) {
	r.mu.Lock()
	r.calls++
	if r.waits == nil {
		r.waits = map[string][]time.Duration{}
	}
	r.waits[id] = append(r.waits[id], wait)
	r.mu.Unlock()
	return r.fakeMeta.Container(ctx, id, wait)
}

func (r *recordingMeta) PodByUID(ctx context.Context, uid string) (*kubemeta.Pod, error) {
	r.mu.Lock()
	r.calls++
	r.mu.Unlock()
	return r.fakeMeta.PodByUID(ctx, uid)
}

// An unresolvable point id does not stop auto mode's walk, and metaclient
// never caches a 404, so without the bound each invented id costs a live GET.
func TestAutoModeProbeLookupsAreBoundedAndWaitFree(t *testing.T) {
	meta := &recordingMeta{fakeMeta: newMeta()}
	e := NewEnricher(Config{Meta: meta, MetricsMode: MetricsAuto, Wait: 3 * time.Second})

	md := pmetric.NewMetrics()
	rm := md.ResourceMetrics().AppendEmpty()
	rm.Resource().Attributes().PutStr("container.id", "cafe01")
	dps := rm.ScopeMetrics().AppendEmpty().Metrics().AppendEmpty().
		SetEmptyGauge().DataPoints()
	ids := maxLookupsPerRequest + 100
	for i := range ids {
		dp := dps.AppendEmpty()
		dp.SetIntValue(1)
		dp.Attributes().PutStr("container.id", fmt.Sprintf("bogus-%d", i))
	}

	e.EnrichMetrics(context.Background(), md)

	if meta.calls > maxLookupsPerRequest {
		t.Errorf("lookups = %d, want <= %d: distinct-id lookups must be bounded per push", meta.calls, maxLookupsPerRequest)
	}
	for id, waits := range meta.waits {
		if id == "cafe01" {
			continue // the sender's own attribution may carry the wait
		}
		for _, w := range waits {
			if w != 0 {
				t.Fatalf("probe for %s carried wait %v; a probe must never be parked in the service's waiter map", id, w)
			}
		}
	}
}

// Choosing between a point's two id kinds spends attribution lookups, so
// invented pairs can exhaust the budget. No resource of the push may lose its
// own attribution to that.
func TestInventedPointIDPairsDoNotCostTheSendersTheirAttribution(t *testing.T) {
	meta := &recordingMeta{fakeMeta: newMeta()}
	e := NewEnricher(Config{Meta: meta, MetricsMode: MetricsAuto})

	md := pmetric.NewMetrics()
	first := md.ResourceMetrics().AppendEmpty()
	first.Resource().Attributes().PutStr("container.id", "cafe01")
	dps := first.ScopeMetrics().AppendEmpty().Metrics().AppendEmpty().SetEmptyGauge().DataPoints()
	for i := range maxLookupsPerRequest + 100 {
		a := dps.AppendEmpty().Attributes()
		a.PutStr("container.id", fmt.Sprintf("c-%d", i))
		a.PutStr("k8s.pod.uid", fmt.Sprintf("u-%d", i))
	}
	second := md.ResourceMetrics().AppendEmpty()
	second.Resource().Attributes().PutStr("k8s.pod.uid", "pod-uid-2")

	got := podNames(e.EnrichMetrics(context.Background(), md))
	if len(got) != 2 || got[0] != "web-1" || got[1] != "web-2" {
		t.Errorf("pod names = %v, want [web-1 web-2]: invented point ids spent the senders' lookups", got)
	}
	if meta.calls > maxLookupsPerRequest {
		t.Errorf("lookups = %d, want <= %d", meta.calls, maxLookupsPerRequest)
	}
}

// With both id kinds on every point, resolvableToken looks up each distinct
// container id before the group cap applies, and the admitted groups are then
// built. All of it must draw on the one request budget.
func TestSplitModeLookupsAreBoundedPerPush(t *testing.T) {
	meta := &recordingMeta{fakeMeta: &fakeMeta{}}
	e := NewEnricher(Config{Meta: meta, MetricsMode: MetricsDatapoint})

	md := pmetric.NewMetrics()
	dps := md.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty().
		Metrics().AppendEmpty().SetEmptyGauge().DataPoints()
	// Probes alone stay under the budget; probes plus builds do not.
	points := maxLookupsPerRequest - maxSplitGroups + 1000
	for i := range points {
		dp := dps.AppendEmpty()
		dp.SetIntValue(1)
		dp.Attributes().PutStr("container.id", fmt.Sprintf("c-%d", i))
		dp.Attributes().PutStr("k8s.pod.uid", fmt.Sprintf("u-%d", i))
	}

	out := e.EnrichMetrics(context.Background(), md)

	if got := out.DataPointCount(); got != points {
		t.Fatalf("forwarded %d points, want all %d", got, points)
	}
	if meta.calls > maxLookupsPerRequest {
		t.Errorf("lookups = %d, want <= %d", meta.calls, maxLookupsPerRequest)
	}
	for id, waits := range meta.waits {
		for _, w := range waits {
			if w != 0 {
				t.Fatalf("split-path lookup for %s carried wait %v with no -ingest-metadata-wait configured, want 0", id, w)
			}
		}
	}
}

// An id has no length bound on the wire, and a lookup would put it in a URL
// that the metadata service refuses and the failure log repeats. An over-long
// id is therefore unresolvable without a lookup: the resource is forwarded
// unenriched and counted.
func TestOverlongLookupIDIssuesNoMetadataRequest(t *testing.T) {
	meta := &recordingMeta{fakeMeta: newMeta()}
	log, logged := capturedLogger()
	e := NewEnricher(Config{Meta: meta, MetricsMode: MetricsAuto, Logger: log})

	huge := strings.Repeat("a", 2<<20)
	ld := plog.NewLogs()
	ld.ResourceLogs().AppendEmpty().Resource().Attributes().PutStr("container.id", huge)
	pod := ld.ResourceLogs().AppendEmpty()
	pod.Resource().Attributes().PutStr("k8s.pod.uid", huge)
	// The bound refuses the one id, not the whole push.
	ld.ResourceLogs().AppendEmpty().Resource().Attributes().PutStr("container.id", "cafe01")
	before := obs.Ingested.WithLabelValues("unresolved").Value()

	e.EnrichLogs(context.Background(), ld)

	if meta.calls != 1 {
		t.Errorf("metadata lookups = %d, want 1 (only the ordinary id)", meta.calls)
	}
	if got := obs.Ingested.WithLabelValues("unresolved").Value() - before; got != 2 {
		t.Errorf("unresolved moved %v, want 2", got)
	}
	if v, _ := ld.ResourceLogs().At(2).Resource().Attributes().Get("k8s.pod.name"); v.Str() != "web-1" {
		t.Errorf("the ordinary id in the same push did not resolve: k8s.pod.name = %q", v.Str())
	}
	if n := len(logged()); n > 64<<10 {
		t.Errorf("the refusal logged %d bytes", n)
	}
}
