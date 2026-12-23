// SPDX-License-Identifier: MIT

package route

// The router is in every export chain twice (the self-metrics fork and the
// producers), so even a payload with no routing configured is scanned by two of
// them. These measure that scan at the resource counts real payloads carry.

import (
	"context"
	"fmt"
	"testing"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"
)

// nopExporter stands in for the default chain, so only the router is measured.
type nopExporter struct{}

func (nopExporter) ExportLogs(context.Context, plog.Logs) error          { return nil }
func (nopExporter) ExportMetrics(context.Context, pmetric.Metrics) error { return nil }

// enrichedResource has the attributes attrs.Build stamps, with
// k8s.namespace.name in the middle: the marker and namespace probes are linear
// scans over them.
func enrichedResource(a pcommon.Map, i int) {
	a.PutStr("k8s.node.name", "node1")
	a.PutStr("k8s.namespace.name", fmt.Sprintf("team-%d", i%16))
	a.PutStr("k8s.pod.name", fmt.Sprintf("checkout-%d-7f9c4b8d5-abcde", i))
	a.PutStr("k8s.pod.uid", fmt.Sprintf("pod-uid-%d", i))
	a.PutStr("k8s.container.name", "app")
	a.PutStr("container.id", fmt.Sprintf("%064x", i))
	a.PutStr("container.image.name", "registry.example.com/acme/checkout")
	a.PutStr("k8s.deployment.name", "checkout")
	a.PutStr("k8s.replicaset.name", "checkout-7f9c4b8d5")
	a.PutStr("service.name", "checkout")
	a.PutStr("service.namespace", fmt.Sprintf("team-%d", i%16))
	a.PutStr("service.instance.id", fmt.Sprintf("pod-uid-%d/app", i))
	a.PutStr("k8s.cluster.name", "eu-west-1-prod")
	a.PutStr("cloud.provider", "aws")
	a.PutStr("cloud.region", "eu-west-1")
	a.PutStr("host.name", "node1")
	a.PutStr("k8s.pod.ip", "10.1.2.3")
	a.PutStr("telemetry.distro.name", "kubescrape")
}

func routedMetrics(resources int) pmetric.Metrics {
	md := pmetric.NewMetrics()
	for i := range resources {
		rm := md.ResourceMetrics().AppendEmpty()
		enrichedResource(rm.Resource().Attributes(), i)
		dp := rm.ScopeMetrics().AppendEmpty().Metrics().AppendEmpty().SetEmptyGauge().DataPoints().AppendEmpty()
		dp.SetIntValue(1)
	}
	return md
}

// The default deployment: no routing section, so every export takes the
// uncopied fast path.
func BenchmarkRouterNoDestinations(b *testing.B) {
	ctx := context.Background()
	for _, n := range []int{1, 100, 4000} {
		md := routedMetrics(n)
		b.Run(fmt.Sprintf("resources=%d", n), func(b *testing.B) {
			r := New(nopExporter{}, nil)
			b.ReportAllocs()
			for b.Loop() {
				if err := r.ExportMetrics(ctx, md); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// Routes that nothing matches, at the route counts a tenant-per-route config
// reaches: every namespace is resolved and falls to the default.
func BenchmarkRouterNoMatch(b *testing.B) {
	ctx := context.Background()
	for _, routes := range []int{1, 16, 64} {
		dests := make([]Destination, routes)
		for i := range dests {
			dests[i] = Destination{Name: fmt.Sprintf("tenant-%d", i),
				Namespaces: []string{fmt.Sprintf("other-%d-*", i), fmt.Sprintf("prod-%d", i)}, Exporter: nopExporter{}}
		}
		for _, n := range []int{100, 4000} {
			md := routedMetrics(n)
			b.Run(fmt.Sprintf("routes=%d/resources=%d", routes, n), func(b *testing.B) {
				r := New(nopExporter{}, dests)
				b.ReportAllocs()
				for b.Loop() {
					if err := r.ExportMetrics(ctx, md); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}

// Every resource goes to one route, so the payload is forwarded uncopied.
func BenchmarkRouterSingleDestination(b *testing.B) {
	ctx := context.Background()
	dests := []Destination{{Name: "tenant-a", Namespaces: []string{"team-*"}, Exporter: nopExporter{}}}
	md := routedMetrics(100)
	r := New(nopExporter{}, dests)
	b.ReportAllocs()
	for b.Loop() {
		if err := r.ExportMetrics(ctx, md); err != nil {
			b.Fatal(err)
		}
	}
}

// A payload spanning the default chain and a route, so every resource is copied
// into its destination's part.
func BenchmarkRouterSplit(b *testing.B) {
	ctx := context.Background()
	// team-1 and team-10..team-15 of routedMetrics' sixteen namespaces.
	dests := []Destination{{Name: "tenant-a", Namespaces: []string{"team-1*"}, Exporter: nopExporter{}}}
	md := routedMetrics(100)
	r := New(nopExporter{}, dests)
	b.ReportAllocs()
	for b.Loop() {
		if err := r.ExportMetrics(ctx, md); err != nil {
			b.Fatal(err)
		}
	}
}
