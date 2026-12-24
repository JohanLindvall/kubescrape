// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"log/slog"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic/dynamicinformer"
	dynamicfake "k8s.io/client-go/dynamic/fake"

	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/internal/servicemonitors"
)

// A resync re-delivers every object unchanged. Ignored fields are reported per
// change, or the WARN repeats and the counter's rate becomes the resync period.
func TestIgnoredFieldsAreReportedPerChangeNotPerResync(t *testing.T) {
	synctest.Test(t, ignoredFieldsAreReportedPerChangeNotPerResync)
}

func ignoredFieldsAreReportedPerChangeNotPerResync(t *testing.T) {
	// client-go clamps a resync below one second, so this is the shortest real
	// period. Deliveries are counted, since "nothing moved" would also pass if no
	// resync arrived.
	const resync = time.Second

	gvr := servicemonitors.GVR
	scheme := runtime.NewScheme()
	client := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme,
		map[schema.GroupVersionResource]string{gvr: "ServiceMonitorList"},
		monitorWithIgnoredFields("1"))

	ctx, cancel := context.WithCancel(t.Context())
	factory := dynamicinformer.NewFilteredDynamicSharedInformerFactory(client, resync, "", nil)
	index := servicemonitors.NewIndex()
	upsert, deliveries := deliveryCounter(index.UpsertChanged)
	synced, err := monitorInformer(factory, gvr, "servicemonitor", nil, slog.New(slog.DiscardHandler),
		upsert, index.Delete)
	if err != nil {
		t.Fatal(err)
	}
	before := obs.MonitorFieldsIgnored.WithLabelValues("servicemonitor").Value()
	defer shutdownInformers(cancel, factory)
	factory.Start(ctx.Done())
	factory.WaitForCacheSync(ctx.Done())

	deadline := time.Now().Add(10 * time.Second)
	for !synced() {
		if time.Now().After(deadline) {
			t.Fatal("the monitor informer never synced")
		}
		time.Sleep(time.Millisecond)
	}
	for obs.MonitorFieldsIgnored.WithLabelValues("servicemonitor").Value() == before {
		if time.Now().After(deadline) {
			t.Fatal("the monitor's uninterpreted fields were never reported at all: this test can no longer " +
				"tell a resync-driven repeat from silence")
		}
		time.Sleep(time.Millisecond)
	}
	afterFirst := obs.MonitorFieldsIgnored.WithLabelValues("servicemonitor").Value()

	awaitResyncs(t, deliveries, 2)
	if got := obs.MonitorFieldsIgnored.WithLabelValues("servicemonitor").Value(); got != afterFirst {
		t.Errorf("kubescrape_monitor_fields_ignored_total moved by %v across resync deliveries with no "+
			"monitor edited: the counter climbs with the resync period instead of with events, so its rate "+
			"is a standing alarm and the WARN beside it repeats for every such monitor forever",
			got-afterFirst)
	}

	edited := monitorWithIgnoredFields("2")
	if _, err := client.Resource(gvr).Namespace("monitoring").Update(ctx, edited, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	deadline = time.Now().Add(10 * time.Second)
	for obs.MonitorFieldsIgnored.WithLabelValues("servicemonitor").Value() == afterFirst {
		if time.Now().After(deadline) {
			t.Fatal("an edited monitor's uninterpreted fields were not reported: gating the report on a real " +
				"change has silenced the change itself")
		}
		time.Sleep(time.Millisecond)
	}
}

// shutdownInformers stops the factory and joins its goroutines, because a
// synctest bubble does not end while one is running.
func shutdownInformers(cancel context.CancelFunc, factory dynamicinformer.DynamicSharedInformerFactory) {
	cancel()
	factory.Shutdown()
}

// deliveryCounter counts the deliveries reaching the handler under test, resyncs
// included. A second handler would only prove that the informer resynced.
func deliveryCounter(upsert monitorUpsert) (monitorUpsert, *atomic.Int32) {
	var calls atomic.Int32
	return func(u *unstructured.Unstructured) ([]servicemonitors.Endpoint, bool, error) {
		defer calls.Add(1)
		return upsert(u)
	}, &calls
}

// awaitResyncs waits until the first delivery and n resyncs have reached the
// upsert. Deliveries run one at a time, so all earlier ones have then run the
// whole handler, including the report after the upsert.
func awaitResyncs(t *testing.T, deliveries *atomic.Int32, n int32) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for deliveries.Load() < 1+n {
		if time.Now().After(deadline) {
			t.Fatalf("only %d deliveries reached the monitor handler, want the initial one plus %d resyncs: "+
				"with no resync arriving, the assertion that nothing moved would pass on anything",
				deliveries.Load(), n)
		}
		time.Sleep(time.Millisecond)
	}
}

// monitorWithIgnoredFields is a ServiceMonitor at resourceVersion rv using a
// field kubescrape parses but does not interpret (relabelings).
func monitorWithIgnoredFields(rv string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "monitoring.coreos.com/v1",
		"kind":       "ServiceMonitor",
		"metadata": map[string]any{
			"name":            "web",
			"namespace":       "monitoring",
			"resourceVersion": rv,
		},
		"spec": map[string]any{
			"selector": map[string]any{"matchLabels": map[string]any{"app": "web"}},
			"endpoints": []any{map[string]any{
				"port": "metrics",
				"relabelings": []any{map[string]any{
					"action": "replace", "targetLabel": "env", "replacement": "prod",
				}},
			}},
		},
	}}
}

// A refused monitor never enters the index, so the handler keeps its own record
// of what it reported. A delete must clear it, or a monitor re-created unchanged
// would never be reported again.
func TestNamespaceRefusalIsReportedPerChangeNotPerResync(t *testing.T) {
	synctest.Test(t, namespaceRefusalIsReportedPerChangeNotPerResync)
}

func namespaceRefusalIsReportedPerChangeNotPerResync(t *testing.T) {
	const resync = time.Second // client-go's floor

	// A refused monitor never reaches the upsert, so an allowed sibling makes the
	// deliveries countable: once its second resync has passed, the refused monitor's
	// first has run the whole handler.
	allowed := monitorInNamespace("monitoring", "1")
	allowed.SetName("allowed")
	if err := unstructured.SetNestedSlice(allowed.Object, []any{map[string]any{"port": "metrics"}},
		"spec", "endpoints"); err != nil {
		t.Fatal(err)
	}

	gvr := servicemonitors.GVR
	client := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{gvr: "ServiceMonitorList"},
		monitorInNamespace("team-a", "1"), allowed)

	ctx, cancel := context.WithCancel(t.Context())
	factory := dynamicinformer.NewFilteredDynamicSharedInformerFactory(client, resync, "", nil)
	index := servicemonitors.NewIndex()
	upsert, deliveries := deliveryCounter(index.UpsertChanged)
	synced, err := monitorInformer(factory, gvr, "servicemonitor", map[string]bool{"monitoring": true},
		slog.New(slog.DiscardHandler), upsert, index.Delete)
	if err != nil {
		t.Fatal(err)
	}
	refusals := func() float64 { return obs.MonitorNamespaceRefused.WithLabelValues("servicemonitor").Value() }
	awaitMove := func(from float64, why string) float64 {
		t.Helper()
		deadline := time.Now().Add(10 * time.Second)
		for refusals() == from {
			if time.Now().After(deadline) {
				t.Fatal(why)
			}
			time.Sleep(time.Millisecond)
		}
		if got := refusals(); got != from+1 {
			t.Fatalf("the refusal counter moved by %v for one event, want 1", got-from)
		}
		return refusals()
	}

	before := refusals()
	defer shutdownInformers(cancel, factory)
	factory.Start(ctx.Done())
	deadline := time.Now().Add(10 * time.Second)
	for !synced() {
		if time.Now().After(deadline) {
			t.Fatal("the monitor informer never synced")
		}
		time.Sleep(time.Millisecond)
	}
	counted := awaitMove(before, "the refused monitor was never reported at all: this test can no longer "+
		"tell a resync-driven repeat from silence")

	awaitResyncs(t, deliveries, 2)
	if got := refusals(); got != counted {
		t.Errorf("kubescrape_monitor_namespace_refused_total moved by %v across resync deliveries with no "+
			"monitor edited: it counts deliveries, so its rate is the resync period", got-counted)
	}

	res := client.Resource(gvr).Namespace("team-a")
	if _, err := res.Update(ctx, monitorInNamespace("team-a", "2"), metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	counted = awaitMove(counted, "an edited refused monitor was not reported: gating on a real change has "+
		"silenced the change itself")

	// Re-created with the same resourceVersion, it is still a new monitor.
	if err := res.Delete(ctx, "web", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := res.Create(ctx, monitorInNamespace("team-a", "2"), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	awaitMove(counted, "a refused monitor deleted and re-created was not reported: the delete arm left its "+
		"record behind, which also grows by one entry per refused monitor ever seen")

	for _, m := range index.All() {
		if m.Namespace == "team-a" {
			t.Fatalf("the refused monitor reached the index (%d endpoints)", len(m.Endpoints))
		}
	}
}

// The record is bounded by the refused monitors that still exist.
func TestMonitorRefusalRecordIsPerMonitorVersion(t *testing.T) {
	r := newMonitorRefusals()
	for _, step := range []struct {
		do   string // "see" or "forget"
		rv   string
		news bool
	}{
		{"see", "1", true},    // first delivery
		{"see", "1", false},   // resync / relist of the same object
		{"see", "2", true},    // edit
		{"see", "2", false},   // its re-delivery
		{"forget", "", false}, // deleted
		{"see", "2", true},    // re-created
		{"see", "", true},     // a versionless object cannot be told from a change
		{"see", "", true},
	} {
		if step.do == "forget" {
			r.forget("team-a", "web")
			if n := r.size(); n != 0 {
				t.Fatalf("%d records left after the only refused monitor was deleted", n)
			}
			continue
		}
		if got := r.news(monitorInNamespace("team-a", step.rv)); got != step.news {
			t.Fatalf("news(rv=%q) = %v, want %v", step.rv, got, step.news)
		}
	}
}

func (r *monitorRefusals) size() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.seen)
}

func monitorInNamespace(ns, rv string) *unstructured.Unstructured {
	u := monitorWithIgnoredFields(rv)
	u.SetNamespace(ns)
	return u
}
