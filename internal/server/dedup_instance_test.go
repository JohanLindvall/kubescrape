// SPDX-License-Identifier: MIT

package server

// Two paths on one host:port are two URLs but one exported identity. Both are
// served, and the collision is reported; scrape/instance.go says why.

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"

	"github.com/JohanLindvall/kubescrape/internal/scrape"
	"github.com/JohanLindvall/kubescrape/internal/services"
	"github.com/JohanLindvall/kubescrape/internal/store"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

type recordingHandler struct {
	mu    sync.Mutex
	lines []string
}

func (h *recordingHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h *recordingHandler) Handle(_ context.Context, r slog.Record) error {
	var b strings.Builder
	b.WriteString(r.Message)
	r.Attrs(func(a slog.Attr) bool {
		b.WriteString(" " + a.Key + "=" + a.Value.String())
		return true
	})
	h.mu.Lock()
	defer h.mu.Unlock()
	h.lines = append(h.lines, b.String())
	return nil
}

func (h *recordingHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *recordingHandler) WithGroup(string) slog.Handler      { return h }

func (h *recordingHandler) matching(substr string) []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	var out []string
	for _, l := range h.lines {
		if strings.Contains(l, substr) {
			out = append(out, l)
		}
	}
	return out
}

// twoPathsOnOnePort annotates a pod for /metrics on 9090 and a Service
// selecting it for another path on the same container port. No monitors are
// involved, so any cluster can reach this shape.
func twoPathsOnOnePort(t *testing.T, log *slog.Logger) *Server {
	t.Helper()
	st := store.New(time.Minute)
	st.UpsertPod(&corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "web-1", Namespace: "default",
			UID: types.UID("pod-uid"), ResourceVersion: "1",
			Labels: map[string]string{"app": "web"},
			Annotations: map[string]string{
				"prometheus.io/scrape": "true",
				"prometheus.io/port":   "9090",
			},
		},
		Spec: corev1.PodSpec{
			NodeName: "node1",
			Containers: []corev1.Container{{
				Name: "app", Image: "img",
				Ports: []corev1.ContainerPort{{Name: "metrics", ContainerPort: 9090}},
			}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning, PodIP: "10.9.9.9"},
	})
	svcs := services.NewIndex()
	svcs.Upsert(&corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name: "web", Namespace: "default", UID: types.UID("svc-uid"),
			Annotations: map[string]string{
				"prometheus.io/scrape": "true",
				"prometheus.io/path":   "/actuator/prometheus",
			},
		},
		Spec: corev1.ServiceSpec{
			Selector: map[string]string{"app": "web"},
			Ports:    []corev1.ServicePort{{Name: "http", Port: 80, TargetPort: intstr.FromString("metrics")}},
		},
	})
	return New(Config{
		Store: st, Services: svcs, Log: log,
		Resolver: stubResolver{}, MaxWait: 500 * time.Millisecond, Ready: closedChan(),
	})
}

// Dropping either target would be silent data loss: both were declared on
// purpose. So do not dedup by host:port.
func TestCollidingTargetsAreBothServed(t *testing.T) {
	h := &recordingHandler{}
	srv := httptest.NewServer(twoPathsOnOnePort(t, slog.New(h)).Handler())
	t.Cleanup(srv.Close)

	var out struct {
		Targets []struct {
			URL     string `json:"url"`
			Address string `json:"address"`
		} `json:"targets"`
	}
	getJSON(t, srv.URL+"/v1/nodes/node1/targets", http.StatusOK, &out)
	if len(out.Targets) != 2 {
		t.Fatalf("targets = %+v, want both paths served", out.Targets)
	}
	if out.Targets[0].Address != out.Targets[1].Address {
		t.Fatalf("fixture no longer collides: addresses %q and %q",
			out.Targets[0].Address, out.Targets[1].Address)
	}
}

// The collision must be named: its other symptoms, such as `up` alternating at
// one timestamp, name neither the pod nor the paths.
func TestCollidingTargetsAreWarnedAbout(t *testing.T) {
	h := &recordingHandler{}
	srv := httptest.NewServer(twoPathsOnOnePort(t, slog.New(h)).Handler())
	t.Cleanup(srv.Close)

	getJSON(t, srv.URL+"/v1/nodes/node1/targets", http.StatusOK, &struct{}{})

	lines := h.matching("export the same series identity")
	if len(lines) != 1 {
		t.Fatalf("logged %d collision warnings, want exactly 1: %v", len(lines), h.lines)
	}
	for _, want := range []string{
		"job=default/web-1", // no workload owner in this fixture: service.name is the pod's
		"instance=10.9.9.9:9090",
		"http://10.9.9.9:9090/metrics",
		"http://10.9.9.9:9090/actuator/prometheus",
		"on default/web-1", // every member names its pod
	} {
		if !strings.Contains(lines[0], want) {
			t.Errorf("warning does not name %q, so it cannot be acted on: %s", want, lines[0])
		}
	}
}

// The collision is re-derived on every request for every node holding the pod,
// so the line must be throttled.
func TestCollisionWarningIsThrottledAcrossRequests(t *testing.T) {
	h := &recordingHandler{}
	s := twoPathsOnOnePort(t, slog.New(h))
	for range 8 {
		if _, built := s.nodeTargets("node1"); !built {
			t.Fatal("no targets built")
		}
	}
	if n := len(h.matching("export the same series identity")); n != 1 {
		t.Errorf("logged %d warnings over 8 target derivations, want 1", n)
	}
}

// Two container ports are two exported instances.
func TestTwoPortsAreNotWarnedAbout(t *testing.T) {
	h := &recordingHandler{}
	st := store.New(time.Minute)
	st.UpsertPod(&corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "web-1", Namespace: "default",
			UID: types.UID("pod-uid"), ResourceVersion: "1",
			Annotations: map[string]string{
				"prometheus.io/scrape": "true",
				"prometheus.io/port":   "8080,9100",
			},
		},
		Spec: corev1.PodSpec{
			NodeName: "node1",
			Containers: []corev1.Container{{
				Name: "app", Image: "img",
				Ports: []corev1.ContainerPort{{ContainerPort: 8080}, {ContainerPort: 9100}},
			}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning, PodIP: "10.9.9.9"},
	})
	s := New(Config{
		Store: st, Services: services.NewIndex(), Log: slog.New(h),
		Resolver: stubResolver{}, MaxWait: 500 * time.Millisecond, Ready: closedChan(),
	})
	targets, _ := s.nodeTargets("node1")
	if len(targets) != 2 {
		t.Fatalf("fixture built %d targets, want 2", len(targets))
	}
	if n := len(h.matching("export the same series identity")); n != 0 {
		t.Errorf("warned %d times about two DISTINCT ports: %v", n, h.lines)
	}
}

func TestExplainNamesTheCollidingTargets(t *testing.T) {
	srv := httptest.NewServer(twoPathsOnOnePort(t, slog.New(slog.DiscardHandler)).Handler())
	t.Cleanup(srv.Close)

	var doc struct {
		Targets []struct {
			URL          string   `json:"url"`
			CollidesWith []string `json:"collidesWith"`
		} `json:"targets"`
	}
	getJSON(t, srv.URL+"/v1/explain/default/web-1", http.StatusOK, &doc)
	if len(doc.Targets) != 2 {
		t.Fatalf("explain listed %d targets, want 2: %+v", len(doc.Targets), doc.Targets)
	}
	for _, tg := range doc.Targets {
		if len(tg.CollidesWith) != 1 {
			t.Fatalf("target %s reports collidesWith=%v, want the one other target", tg.URL, tg.CollidesWith)
		}
		if tg.CollidesWith[0] == tg.URL {
			t.Errorf("target %s reports colliding with itself", tg.URL)
		}
	}
	if doc.Targets[0].CollidesWith[0] != doc.Targets[1].URL ||
		doc.Targets[1].CollidesWith[0] != doc.Targets[0].URL {
		t.Errorf("the two targets do not name each other: %+v", doc.Targets)
	}
}

// Explain must report the collisions of the served list.
func TestExplainCollisionsMatchTheServedList(t *testing.T) {
	s := twoPathsOnOnePort(t, slog.New(slog.DiscardHandler))
	doc, _ := s.explainPod("default", "web-1")
	served, _ := s.nodeTargets("node1")

	var scan scrape.InstanceScan
	want := map[string][]string{}
	for _, c := range scan.Collisions(served) {
		for _, ct := range c.Targets {
			for _, other := range c.Targets {
				if other.URL != ct.URL {
					want[ct.URL] = append(want[ct.URL], other.URL)
				}
			}
		}
	}
	if len(want) != 2 {
		t.Fatalf("the served list holds %d colliding targets, want 2: %+v", len(want), want)
	}
	for _, tg := range doc.Targets {
		if !slices.Equal(tg.CollidesWith, want[tg.URL]) {
			t.Errorf("explain says %s collides with %v, the served list says %v",
				tg.URL, tg.CollidesWith, want[tg.URL])
		}
	}
}

func TestExplainOmitsCollidesWithWhenNothingCollides(t *testing.T) {
	st := store.New(time.Minute)
	st.UpsertPod(&corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "web-1", Namespace: "default",
			UID: types.UID("pod-uid"), ResourceVersion: "1",
			Annotations: map[string]string{"prometheus.io/scrape": "true", "prometheus.io/port": "9090"},
		},
		Spec: corev1.PodSpec{
			NodeName:   "node1",
			Containers: []corev1.Container{{Name: "app", Image: "img", Ports: []corev1.ContainerPort{{ContainerPort: 9090}}}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning, PodIP: "10.9.9.9"},
	})
	srv := httptest.NewServer(New(Config{
		Store: st, Services: services.NewIndex(),
		Resolver: stubResolver{}, MaxWait: 500 * time.Millisecond, Ready: closedChan(),
	}).Handler())
	t.Cleanup(srv.Close)

	resp, err := http.Get(srv.URL + "/v1/explain/default/web-1")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	buf := make([]byte, 8192)
	n, _ := resp.Body.Read(buf)
	if body := string(buf[:n]); strings.Contains(body, "collidesWith") {
		t.Errorf("a non-colliding pod's document carries collidesWith: %s", body)
	}
}

// A pod-annotation target that wins over a service-annotation one for the same
// URL must keep its Service, or every sample loses k8s.service.name and
// k8s.service.uid.
func TestPodAnnotationWinnerKeepsTheServiceMetadata(t *testing.T) {
	st := store.New(time.Minute)
	st.UpsertPod(&corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "web-1", Namespace: "default",
			UID: types.UID("pod-uid"), ResourceVersion: "1",
			Labels: map[string]string{"app": "web"},
			Annotations: map[string]string{
				"prometheus.io/scrape": "true",
				"prometheus.io/port":   "9090",
			},
		},
		Spec: corev1.PodSpec{
			NodeName: "node1",
			Containers: []corev1.Container{{
				Name: "app", Image: "img",
				Ports: []corev1.ContainerPort{{Name: "metrics", ContainerPort: 9090}},
			}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning, PodIP: "10.9.9.9"},
	})
	svcs := services.NewIndex()
	svcs.Upsert(&corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name: "web", Namespace: "default", UID: types.UID("svc-uid"),
			Annotations: map[string]string{"prometheus.io/scrape": "true"},
		},
		Spec: corev1.ServiceSpec{
			Selector: map[string]string{"app": "web"},
			Ports:    []corev1.ServicePort{{Name: "http", Port: 80, TargetPort: intstr.FromString("metrics")}},
		},
	})
	srv := httptest.NewServer(New(Config{
		Store: st, Services: svcs,
		Resolver: stubResolver{}, MaxWait: 500 * time.Millisecond, Ready: closedChan(),
	}).Handler())
	t.Cleanup(srv.Close)

	var out struct {
		Targets []struct {
			URL     string `json:"url"`
			Source  string `json:"source"`
			Service *struct {
				Name string `json:"name"`
				UID  string `json:"uid"`
			} `json:"service"`
		} `json:"targets"`
	}
	getJSON(t, srv.URL+"/v1/nodes/node1/targets", http.StatusOK, &out)
	if len(out.Targets) != 1 {
		t.Fatalf("want one deduped target, got %+v", out.Targets)
	}
	got := out.Targets[0]
	if got.Source != "pod" {
		t.Fatalf("the pod-annotation target did not win the dedup: %+v", got)
	}
	if got.Service == nil || got.Service.Name != "web" || got.Service.UID != "svc-uid" {
		t.Errorf("the surviving target lost the Service the service-annotation target carried: %+v", got.Service)
	}
}

// deploymentResolver resolves a ReplicaSet to [ReplicaSet, Deployment], as
// owners.Resolver does. That gives every replica of a workload one job;
// stubResolver would give each its own.
type deploymentResolver struct{ stubResolver }

func (r deploymentResolver) Resolve(ns string, refs []metav1.OwnerReference) ([]kubemeta.Owner, int) {
	out, omitted := r.stubResolver.Resolve(ns, refs)
	for i := range out {
		if out[i].Kind != "ReplicaSet" {
			continue
		}
		return append(out, kubemeta.Owner{
			APIVersion: "apps/v1", Kind: "Deployment",
			Name: strings.TrimSuffix(out[i].Name, "-abc"), UID: "deploy-uid",
		}), omitted
	}
	return out, omitted
}

// replicaPod is one replica of the "web" Deployment, annotated for scraping on
// port. With hostNetwork, ip is the node's address, shared by its replicas.
func replicaPod(name, ip, port string, hostNetwork bool) *corev1.Pod {
	ctrl := true
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: "default",
			UID: types.UID("uid-" + name), ResourceVersion: "1",
			Labels: map[string]string{"app": "web"},
			Annotations: map[string]string{
				"prometheus.io/scrape": "true",
				"prometheus.io/port":   port,
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "apps/v1", Kind: "ReplicaSet", Name: "web-abc", UID: "rs-uid", Controller: &ctrl,
			}},
		},
		Spec: corev1.PodSpec{
			NodeName:    "node1",
			HostNetwork: hostNetwork,
			Containers: []corev1.Container{{
				Name: "app", Image: "img",
				Ports: []corev1.ContainerPort{{Name: "metrics", ContainerPort: 9090}},
			}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning, PodIP: ip},
	}
}

// Two hostNetwork replicas of one workload share the node's address, the job
// and even the URL. The URL dedup is per pod, so both are served and scraped,
// and `up` arrives twice per cycle for one (job, instance).
func TestTwoHostNetworkReplicasOfOneWorkloadAreWarnedAbout(t *testing.T) {
	h := &recordingHandler{}
	st := store.New(time.Minute)
	st.UpsertPod(replicaPod("web-abc-1", "10.0.0.5", "9100", true))
	st.UpsertPod(replicaPod("web-abc-2", "10.0.0.5", "9100", true))
	s := New(Config{
		Store: st, Services: services.NewIndex(), Log: slog.New(h),
		Resolver: deploymentResolver{}, MaxWait: 500 * time.Millisecond, Ready: closedChan(),
	})

	targets, _ := s.nodeTargets("node1")
	if len(targets) != 2 {
		t.Fatalf("served %d targets, want both replicas': %+v", len(targets), targets)
	}
	if targets[0].URL != targets[1].URL {
		t.Fatalf("fixture no longer collides: %q vs %q", targets[0].URL, targets[1].URL)
	}
	lines := h.matching("export the same series identity")
	if len(lines) != 1 {
		t.Fatalf("logged %d collision warnings, want exactly 1: %v", len(lines), h.lines)
	}
	for _, want := range []string{
		"job=default/web", // the Deployment, shared by both replicas
		"instance=10.0.0.5:9100",
		"on default/web-abc-1",
		"on default/web-abc-2",
	} {
		if !strings.Contains(lines[0], want) {
			t.Errorf("warning does not name %q, so the pair cannot be found: %s", want, lines[0])
		}
	}
}

// Two different workloads on one address have different jobs, so their series
// stay distinct and a warning would be false.
func TestTwoHostNetworkWorkloadsSharingAnAddressAreNotWarnedAbout(t *testing.T) {
	h := &recordingHandler{}
	st := store.New(time.Minute)
	st.UpsertPod(replicaPod("web-abc-1", "10.0.0.5", "9100", true))
	other := replicaPod("other-def-1", "10.0.0.5", "9100", true)
	other.OwnerReferences[0].Name = "other-abc"
	other.OwnerReferences[0].UID = "rs2-uid"
	st.UpsertPod(other)
	s := New(Config{
		Store: st, Services: services.NewIndex(), Log: slog.New(h),
		Resolver: deploymentResolver{}, MaxWait: 500 * time.Millisecond, Ready: closedChan(),
	})

	targets, _ := s.nodeTargets("node1")
	if len(targets) != 2 || targets[0].URL != targets[1].URL {
		t.Fatalf("fixture must serve two targets on one URL: %+v", targets)
	}
	if n := len(h.matching("export the same series identity")); n != 0 {
		t.Errorf("warned %d times about two workloads whose jobs differ: %v", n, h.lines)
	}
}

// misconfiguredWorkload is n replicas of one Deployment, each with two paths on
// one container port: 2n targets and n collisions from one mistake.
func misconfiguredWorkload(t *testing.T, log *slog.Logger, n int, gen string) *Server {
	t.Helper()
	st := store.New(time.Minute)
	for i := range n {
		st.UpsertPod(replicaPod("web-"+gen+"-"+strconv.Itoa(i), "10.244."+gen+"."+strconv.Itoa(i), "9090", false))
	}
	svcs := services.NewIndex()
	svcs.Upsert(&corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name: "web", Namespace: "default", UID: types.UID("svc-uid"),
			Annotations: map[string]string{
				"prometheus.io/scrape": "true",
				"prometheus.io/path":   "/actuator/prometheus",
			},
		},
		Spec: corev1.ServiceSpec{
			Selector: map[string]string{"app": "web"},
			Ports:    []corev1.ServicePort{{Name: "http", Port: 80, TargetPort: intstr.FromString("metrics")}},
		},
	})
	return New(Config{
		Store: st, Services: svcs, Log: log,
		Resolver: deploymentResolver{}, MaxWait: 500 * time.Millisecond, Ready: closedChan(),
	})
}

// One mistake is one line, whatever the replica count and however often pods
// are replaced. The throttle must key on the workload, not the pod or its
// address, or every rollout repeats the flood.
func TestOneMisconfiguredWorkloadIsOneWarningAcrossReplicasAndRollouts(t *testing.T) {
	h := &recordingHandler{}
	s := misconfiguredWorkload(t, slog.New(h), 20, "1")

	targets, _ := s.nodeTargets("node1")
	if len(targets) != 40 {
		t.Fatalf("served %d targets, want 40 (20 replicas x 2 paths)", len(targets))
	}
	// All twenty must be detected; only the reporting is throttled.
	var scan scrape.InstanceScan
	if n := len(scan.Collisions(targets)); n != 20 {
		t.Fatalf("found %d collisions in the served list, want 20 — the throttle assertion below would be vacuous", n)
	}
	if n := len(h.matching("export the same series identity")); n != 1 {
		t.Errorf("logged %d warnings for 20 replicas of one misconfigured Deployment, want 1", n)
	}
	if n := s.warnCollide.Len(); n != 1 {
		t.Errorf("throttle table holds %d keys for one mistake, want 1", n)
	}

	// A rollout: new pod names and IPs, the same annotations.
	rolled := misconfiguredWorkload(t, slog.New(h), 20, "2")
	rolled.warnCollide = s.warnCollide // the same process, the same table
	if _, built := rolled.nodeTargets("node1"); !built {
		t.Fatal("no targets built after the rollout")
	}
	if n := len(h.matching("export the same series identity")); n != 1 {
		t.Errorf("logged %d warnings in total after a rollout, want the original 1", n)
	}
	if n := s.warnCollide.Len(); n != 1 {
		t.Errorf("throttle table holds %d keys after a rollout, want 1", n)
	}
}

// A different port under the same job is a different mistake, with its own
// line.
func TestASecondCollidingPortIsItsOwnWarning(t *testing.T) {
	h := &recordingHandler{}
	st := store.New(time.Minute)
	// Each of the two ports also carries a Service path: two collisions on one
	// pod.
	p := replicaPod("web-abc-1", "10.244.1.1", "9090,9100", false)
	p.Spec.Containers[0].Ports = append(p.Spec.Containers[0].Ports,
		corev1.ContainerPort{Name: "second", ContainerPort: 9100})
	st.UpsertPod(p)
	svcs := services.NewIndex()
	for _, port := range []struct{ name, target string }{{"a", "metrics"}, {"b", "second"}} {
		svcs.Upsert(&corev1.Service{
			ObjectMeta: metav1.ObjectMeta{
				Name: "web-" + port.name, Namespace: "default", UID: types.UID("svc-" + port.name),
				Annotations: map[string]string{
					"prometheus.io/scrape": "true",
					"prometheus.io/path":   "/actuator/prometheus",
				},
			},
			Spec: corev1.ServiceSpec{
				Selector: map[string]string{"app": "web"},
				Ports:    []corev1.ServicePort{{Name: "http", Port: 80, TargetPort: intstr.FromString(port.target)}},
			},
		})
	}
	s := New(Config{
		Store: st, Services: svcs, Log: slog.New(h),
		Resolver: deploymentResolver{}, MaxWait: 500 * time.Millisecond, Ready: closedChan(),
	})
	if _, built := s.nodeTargets("node1"); !built {
		t.Fatal("no targets built")
	}
	if n := len(h.matching("export the same series identity")); n != 2 {
		t.Errorf("logged %d warnings for two colliding ports, want 2: %v", n, h.lines)
	}
}

// Two endpoints on one container port collide without annotations too, as in
// TestNodeTargetsFromServiceMonitor.
func TestTwoMonitorEndpointsOnOnePortCollide(t *testing.T) {
	var scan scrape.InstanceScan
	p := kubemeta.Pod{Namespace: "default", Name: "mon-web-1"}
	got := scan.Collisions([]kubemeta.ScrapeTarget{
		{URL: "http://10.1.2.5:9090/stats", Address: "10.1.2.5:9090", Source: "servicemonitor", Monitor: "monitoring/web", Pod: p},
		{URL: "http://10.1.2.5:9090/metrics", Address: "10.1.2.5:9090", Source: "servicemonitor", Monitor: "monitoring/web-direct", Pod: p},
	})
	if len(got) != 1 || len(got[0].Targets) != 2 {
		t.Fatalf("collisions = %+v, want the two monitors' endpoints as one group", got)
	}
	if got[0].Targets[0].Monitor != "monitoring/web" || got[0].Targets[1].Monitor != "monitoring/web-direct" {
		t.Errorf("group does not name both monitors: %+v", got[0].Targets)
	}
}
