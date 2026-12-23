// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"log/slog"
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

// A parse error is reported once per change and not per resync, or the counter's
// rate would be the resync period. The first sighting must report although such a
// monitor never enters the index, and a new mistake must report again.
func TestParseErrorsAreReportedPerChangeNotPerResync(t *testing.T) {
	synctest.Test(t, parseErrorsAreReportedPerChangeNotPerResync)
}

func parseErrorsAreReportedPerChangeNotPerResync(t *testing.T) {
	// client-go clamps a resync below one second, so this is the shortest real
	// period. Deliveries are counted, not slept through.
	const resync = time.Second

	gvr := servicemonitors.GVR
	scheme := runtime.NewScheme()
	client := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme,
		map[schema.GroupVersionResource]string{gvr: "ServiceMonitorList"},
		unparseableMonitor("1"))

	ctx, cancel := context.WithCancel(t.Context())
	factory := dynamicinformer.NewFilteredDynamicSharedInformerFactory(client, resync, "", nil)
	index := servicemonitors.NewIndex()
	upsert, deliveries := deliveryCounter(index.UpsertChanged)
	synced, err := monitorInformer(factory, gvr, "servicemonitor", nil, slog.New(slog.DiscardHandler),
		upsert, index.Delete)
	if err != nil {
		t.Fatal(err)
	}
	count := func() float64 { return obs.MonitorParseErrors.WithLabelValues("servicemonitor").Value() }
	before := count()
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
	for count() == before {
		if time.Now().After(deadline) {
			t.Fatal("a monitor that does not parse was never reported at all: an applied manifest is being " +
				"dropped in silence, and this test can no longer tell a resync-driven repeat from that")
		}
		time.Sleep(time.Millisecond)
	}
	afterFirst := count()

	awaitResyncs(t, deliveries, 2)
	if got := count(); got != afterFirst {
		t.Errorf("kubescrape_monitor_parse_errors_total moved by %v across resync deliveries with nothing "+
			"edited: the counter climbs with the resync period instead of with events, so its rate is a "+
			"standing alarm and the WARN beside it repeats forever for one broken monitor",
			got-afterFirst)
	}

	if _, err := client.Resource(gvr).Namespace("monitoring").
		Update(ctx, unparseableMonitor("2"), metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	deadline = time.Now().Add(10 * time.Second)
	for count() == afterFirst {
		if time.Now().After(deadline) {
			t.Fatal("an edited monitor that still does not parse was not reported: gating the report on a " +
				"real change has silenced the change itself")
		}
		time.Sleep(time.Millisecond)
	}
}

// unparseableMonitor is a ServiceMonitor at resourceVersion rv whose selector is
// a string: valid to the API machinery, but not to servicemonitors.Parse.
func unparseableMonitor(rv string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "monitoring.coreos.com/v1",
		"kind":       "ServiceMonitor",
		"metadata": map[string]any{
			"name":            "broken",
			"namespace":       "monitoring",
			"resourceVersion": rv,
		},
		"spec": map[string]any{
			"selector":  "not-a-selector",
			"endpoints": []any{map[string]any{"port": "metrics"}},
		},
	}}
}
