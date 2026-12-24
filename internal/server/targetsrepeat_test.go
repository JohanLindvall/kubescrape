// SPDX-License-Identifier: MIT

package server

// These pin how often the targets route evaluates selectors, resolves owners
// and snapshots indexes, not durations: a wall-clock ceiling passes at any
// fixture size where the repeated work happens to be cheap.

import (
	"fmt"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"

	"github.com/JohanLindvall/kubescrape/internal/servicemonitors"
	"github.com/JohanLindvall/kubescrape/internal/services"
	"github.com/JohanLindvall/kubescrape/internal/store"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// A per-pod walk of a namespace's Services scales with their product, even
// when, as here, nothing opts into anything.
func TestServiceScanDoesNotScaleWithPodsTimesServices(t *testing.T) {
	const services = 2000
	evalsAt := func(pods int) int64 {
		s := scanShapeServer(t, pods, services)
		before := s.svcSelectorEvals.Load()
		targets, _ := s.nodeTargets("node1")
		if len(targets) != 0 {
			t.Fatalf("fixture opts nothing in; got %d targets", len(targets))
		}
		return s.svcSelectorEvals.Load() - before
	}
	one, many := evalsAt(1), evalsAt(110)
	// The pre-filter leaves only Services that can opt a pod in: here, none.
	if one != 0 || many != 0 {
		t.Errorf("selector evaluations = %d at 1 pod and %d at 110 pods, want 0 and 0: "+
			"the per-pod walk must see only opt-in Services, and this namespace has none of %d",
			one, many, services)
	}
}

// The pre-filter must keep the Services that do opt in.
func TestOptInServiceIsStillWalkedPerPod(t *testing.T) {
	const pods, services = 5, 2000
	s := scanShapeServer(t, pods, services)
	// Annotate one of the plain Services already indexed.
	s.services.Upsert(&corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name: "svc-7", Namespace: "prod", UID: types.UID("svc-uid-7"),
			Annotations: map[string]string{"prometheus.io/scrape": "true"},
		},
		Spec: corev1.ServiceSpec{
			Selector: map[string]string{"app": "web"},
			Ports:    []corev1.ServicePort{{Name: "http", Port: 80, TargetPort: intstr.FromString("metrics")}},
		},
	})
	before := s.svcSelectorEvals.Load()
	targets, _ := s.nodeTargets("node1")
	if got := s.svcSelectorEvals.Load() - before; got != pods {
		t.Errorf("selector evaluations = %d, want %d (one opt-in Service per pod)", got, pods)
	}
	if len(targets) != pods {
		t.Errorf("targets = %d, want %d: the opt-in Service must still produce them", len(targets), pods)
	}
}

// countingResolver counts what the targets path asks of the owner and namespace
// caches; each real answer copies metadata for every object in the chain.
type countingResolver struct {
	stubResolver
	resolves   atomic.Int64
	namespaces atomic.Int64
}

func (c *countingResolver) Resolve(namespace string, refs []metav1.OwnerReference) ([]kubemeta.Owner, int) {
	c.resolves.Add(1)
	return c.stubResolver.Resolve(namespace, refs)
}

func (c *countingResolver) Namespace(name string) *kubemeta.ObjectMeta {
	c.namespaces.Add(1)
	return c.stubResolver.Namespace(name)
}

// A node's pods share few owners and namespaces, and the answer cannot differ
// within one request.
func TestOwnerAndNamespaceAreResolvedPerDistinctChain(t *testing.T) {
	const pods, replicaSets = 110, 8
	res := &countingResolver{}
	s := repeatFixture(t, pods, replicaSets, res)

	targets, _ := s.nodeTargets("node1")
	if len(targets) != pods {
		t.Fatalf("targets = %d, want %d", len(targets), pods)
	}
	if got := res.resolves.Load(); got != replicaSets {
		t.Errorf("owner-chain resolutions = %d, want %d (one per distinct chain, not one per pod)", got, replicaSets)
	}
	if got := res.namespaces.Load(); got != 1 {
		t.Errorf("namespace resolutions = %d, want 1 (every pod is in one namespace)", got)
	}

	// The memo is per request, so an edited Deployment or namespace label
	// reaches the next response.
	res.resolves.Store(0)
	res.namespaces.Store(0)
	s.nodeTargets("node1")
	if got := res.resolves.Load(); got != replicaSets {
		t.Errorf("owner-chain resolutions on the second request = %d, want %d: the memo must not outlive a request", got, replicaSets)
	}
	if got := res.namespaces.Load(); got != 1 {
		t.Errorf("namespace resolutions on the second request = %d, want 1", got)
	}
}

// The memo must key on every field the resolver reads: the controller UID alone
// would give one workload's labels to another's pods.
func TestEnrichMemoKeysOnTheWholeOwnerReference(t *testing.T) {
	for _, tc := range []struct {
		name string
		a, b metav1.OwnerReference
	}{
		{"name", ref("apps/v1", "ReplicaSet", "web-a", "uid"), ref("apps/v1", "ReplicaSet", "web-b", "uid")},
		{"kind", ref("apps/v1", "ReplicaSet", "web", "uid"), ref("apps/v1", "StatefulSet", "web", "uid")},
		{"apiVersion", ref("apps/v1", "ReplicaSet", "web", "uid"), ref("apps/v1beta1", "ReplicaSet", "web", "uid")},
		{"uid", ref("apps/v1", "ReplicaSet", "web", "uid-a"), ref("apps/v1", "ReplicaSet", "web", "uid-b")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var c enrichCache
			s := New(Config{Resolver: stubResolver{}, Ready: closedChan()})
			pa := kubemeta.Pod{Namespace: "prod", Name: "a"}
			pb := kubemeta.Pod{Namespace: "prod", Name: "b"}
			s.enrichCached(&c, &pa, []metav1.OwnerReference{tc.a})
			s.enrichCached(&c, &pb, []metav1.OwnerReference{tc.b})
			if len(pa.Owners) != 1 || len(pb.Owners) != 1 {
				t.Fatalf("owners = %v / %v", pa.Owners, pb.Owners)
			}
			if fmt.Sprint(pa.Owners[0]) == fmt.Sprint(pb.Owners[0]) {
				t.Errorf("both pods resolved to %+v: refs differing in %s must not share a memo entry",
					pa.Owners[0], tc.name)
			}
		})
	}
	// The namespace half is keyed on the namespace.
	var c enrichCache
	s := New(Config{Resolver: stubResolver{}, Ready: closedChan()})
	pa := kubemeta.Pod{Namespace: "prod"}
	pb := kubemeta.Pod{Namespace: "staging"}
	s.enrichCached(&c, &pa, nil)
	s.enrichCached(&c, &pb, nil)
	if pa.NamespaceMetadata == nil || pb.NamespaceMetadata == nil || pa.NamespaceMetadata == pb.NamespaceMetadata {
		t.Errorf("namespace metadata %v / %v: two namespaces must not share a memo entry",
			pa.NamespaceMetadata, pb.NamespaceMetadata)
	}
}

func ref(apiVersion, kind, name, uid string) metav1.OwnerReference {
	return metav1.OwnerReference{APIVersion: apiVersion, Kind: kind, Name: name, UID: types.UID(uid)}
}

// The PodMonitor list is the same for every node until a monitor changes, so it
// is rendered once per change.
func TestPodMonitorSnapshotIsRenderedPerMonitorChange(t *testing.T) {
	s := repeatFixture(t, 1, 1, stubResolver{})
	for i := range 5 {
		if err := s.monitors.UpsertPodMonitor(podMonitorObj(strconv.Itoa(i))); err != nil {
			t.Fatal(err)
		}
	}
	for range 10 {
		s.nodeTargets("node1")
	}
	if got := s.pmBuilds.Load(); got != 1 {
		t.Errorf("PodMonitor snapshots after ten requests = %d, want 1", got)
	}
	if err := s.monitors.UpsertPodMonitor(podMonitorObj("new")); err != nil {
		t.Fatal(err)
	}
	s.nodeTargets("node1")
	if got := s.pmBuilds.Load(); got != 2 {
		t.Errorf("PodMonitor snapshots after a monitor change = %d, want 2", got)
	}
	if got := len(s.allPodMonitors()); got != 6 {
		t.Errorf("PodMonitors = %d, want 6: the re-render must see the new monitor", got)
	}
}

// One Service snapshot per run of monitors sharing a namespace set, not one per
// monitor.
func TestMonitorCrossProductSnapshotsPerNamespaceSet(t *testing.T) {
	const monitors = 50
	s := repeatFixture(t, 1, 1, stubResolver{})
	for i := range monitors {
		if err := s.monitors.Upsert(clusterWideMonitor(fmt.Sprintf("sm-%02d", i))); err != nil {
			t.Fatal(err)
		}
	}
	before := s.services.Reads()
	if got := len(s.monitoredServices()); got == 0 {
		t.Fatal("the fixture's monitors select its Service")
	}
	if got := s.services.Reads() - before; got != 1 {
		t.Errorf("Service index reads for one rebuild = %d, want 1: %d cluster-wide monitors share one namespace set",
			got, monitors)
	}
}

// A monitor with a different namespace set needs its own snapshot, or it is
// matched against the wrong Services.
func TestMonitorCrossProductDoesNotShareASnapshotAcrossNamespaceSets(t *testing.T) {
	st := store.New(time.Minute)
	svcs := services.NewIndex()
	for _, ns := range []string{"alpha", "beta"} {
		svcs.Upsert(&corev1.Service{
			ObjectMeta: metav1.ObjectMeta{
				Name: "svc", Namespace: ns, UID: types.UID("svc-" + ns),
				Labels:      map[string]string{"team": "obs"},
				Annotations: map[string]string{},
			},
			Spec: corev1.ServiceSpec{
				Selector: map[string]string{"app": "web"},
				Ports:    []corev1.ServicePort{{Name: "http", Port: 80, TargetPort: intstr.FromString("metrics")}},
			},
		})
	}
	mons := servicemonitors.NewIndex()
	// Sorted by (namespace, name) the namespace set changes at every step, so a
	// run cache that did not compare keys would fail.
	for _, ns := range []string{"alpha", "beta"} {
		if err := mons.Upsert(ownNamespaceMonitor(ns, "m-own")); err != nil {
			t.Fatal(err)
		}
		if err := mons.Upsert(clusterWideMonitorIn(ns, "n-any")); err != nil {
			t.Fatal(err)
		}
	}
	s := New(Config{Store: st, Services: svcs, Monitors: mons, Resolver: stubResolver{}, Ready: closedChan()})

	got := s.monitoredServices()
	// Each Service is selected by its namespace's m-own and both cluster-wide
	// monitors.
	for _, want := range []struct {
		uid      string
		monitors []string
	}{
		{"svc-alpha", []string{"alpha/m-own", "alpha/n-any", "beta/n-any"}},
		{"svc-beta", []string{"alpha/n-any", "beta/m-own", "beta/n-any"}},
	} {
		var names []string
		for _, me := range got[want.uid] {
			names = append(names, me.monitor)
		}
		if fmt.Sprint(names) != fmt.Sprint(want.monitors) {
			t.Errorf("%s is monitored by %v, want %v", want.uid, names, want.monitors)
		}
	}
}

// scanShapeServer builds pods that opt into nothing, in a namespace with many
// Services that select them.
func scanShapeServer(t testing.TB, pods, svcCount int) *Server {
	t.Helper()
	st := store.New(time.Minute)
	for i := range pods {
		st.UpsertPod(scanPod(i))
	}
	svcs := services.NewIndex()
	for i := range svcCount {
		svcs.Upsert(&corev1.Service{
			ObjectMeta: metav1.ObjectMeta{
				Name: fmt.Sprintf("svc-%d", i), Namespace: "prod", UID: types.UID(fmt.Sprintf("svc-uid-%d", i)),
			},
			Spec: corev1.ServiceSpec{
				// Every Service selects the pods, so only narrowing by opt-in
				// can pass.
				Selector: map[string]string{"app": "web"},
				Ports:    []corev1.ServicePort{{Name: "http", Port: 80, TargetPort: intstr.FromString("metrics")}},
			},
		})
	}
	return New(Config{
		Store: st, Services: svcs, Monitors: servicemonitors.NewIndex(), Resolver: stubResolver{},
		MaxWait: time.Second, Ready: closedChan(),
	})
}

func scanPod(i int) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: fmt.Sprintf("web-%d", i), Namespace: "prod",
			UID: types.UID(fmt.Sprintf("pod-uid-%d", i)), ResourceVersion: "1",
			Labels: map[string]string{"app": "web"},
		},
		Spec: corev1.PodSpec{NodeName: "node1", Containers: []corev1.Container{{
			Name: "app", Image: "img",
			Ports: []corev1.ContainerPort{{Name: "metrics", ContainerPort: 9090}},
		}}},
		Status: corev1.PodStatus{Phase: corev1.PodRunning, PodIP: fmt.Sprintf("10.1.%d.%d", i/256, i%256)},
	}
}

// repeatFixture is a node of annotated pods spread over replicaSets owners in
// one namespace, plus one Service a monitor can select.
func repeatFixture(t testing.TB, pods, replicaSets int, res MetadataResolver) *Server {
	t.Helper()
	st := store.New(time.Minute)
	for i := range pods {
		p := scanPod(i)
		p.Annotations = map[string]string{"prometheus.io/scrape": "true", "prometheus.io/port": "9090"}
		p.OwnerReferences = []metav1.OwnerReference{{
			APIVersion: "apps/v1", Kind: "ReplicaSet",
			Name: fmt.Sprintf("web-%d", i%replicaSets), UID: types.UID(fmt.Sprintf("rs-%d", i%replicaSets)),
		}}
		st.UpsertPod(p)
	}
	svcs := services.NewIndex()
	svcs.Upsert(&corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name: "svc", Namespace: "prod", UID: "svc-uid", Labels: map[string]string{"team": "obs"},
		},
		Spec: corev1.ServiceSpec{
			Selector: map[string]string{"app": "web"},
			Ports:    []corev1.ServicePort{{Name: "http", Port: 80, TargetPort: intstr.FromString("metrics")}},
		},
	})
	return New(Config{
		Store: st, Services: svcs, Monitors: servicemonitors.NewIndex(), Resolver: res,
		MaxWait: time.Second, Ready: closedChan(),
	})
}

func clusterWideMonitor(name string) *unstructured.Unstructured {
	return clusterWideMonitorIn("monitoring", name)
}

func clusterWideMonitorIn(namespace, name string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"metadata": map[string]any{"name": name, "namespace": namespace},
		"spec": map[string]any{
			"selector":          map[string]any{"matchLabels": map[string]any{"team": "obs"}},
			"namespaceSelector": map[string]any{"any": true},
			"endpoints":         []any{map[string]any{"port": "http"}},
		},
	}}
}

func ownNamespaceMonitor(namespace, name string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"metadata": map[string]any{"name": name, "namespace": namespace},
		"spec": map[string]any{
			"selector":  map[string]any{"matchLabels": map[string]any{"team": "obs"}},
			"endpoints": []any{map[string]any{"port": "http"}},
		},
	}}
}

func podMonitorObj(name string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"metadata": map[string]any{"name": "pm-" + name, "namespace": "monitoring"},
		"spec": map[string]any{
			"selector":            map[string]any{"matchLabels": map[string]any{"app": "nothing"}},
			"namespaceSelector":   map[string]any{"any": true},
			"podMetricsEndpoints": []any{map[string]any{"port": "metrics"}},
		},
	}}
}
