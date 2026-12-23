// SPDX-License-Identifier: MIT

package server

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"

	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/internal/scrape"
	"github.com/JohanLindvall/kubescrape/internal/servicemonitors"
	"github.com/JohanLindvall/kubescrape/internal/services"
	"github.com/JohanLindvall/kubescrape/internal/store"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// relabelBombFixture puts pods on one node behind a Service that a cluster-wide
// ServiceMonitor selects. Anyone with edit rights in one namespace can create
// such a monitor; -monitor-namespaces, which would prevent it, is unset by
// default.
func relabelBombFixture(t *testing.T, pods int) (*store.Store, *services.Index) {
	t.Helper()
	st := store.New(time.Minute)
	for i := range pods {
		name := "web-" + strconv.Itoa(i)
		st.UpsertPod(&corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name: name, Namespace: "default",
				UID: types.UID("pod-" + name), ResourceVersion: "1",
				Labels: map[string]string{"app": "web"},
			},
			Spec: corev1.PodSpec{
				NodeName: "node1",
				Containers: []corev1.Container{{
					Name: "app", Image: "img",
					Ports: []corev1.ContainerPort{{Name: "metrics", ContainerPort: 9090}},
				}},
			},
			Status: corev1.PodStatus{Phase: corev1.PodRunning, PodIP: "10.9.9." + strconv.Itoa(i+1)},
		})
	}
	svcs := services.NewIndex()
	svcs.Upsert(&corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name: "web", Namespace: "default", UID: types.UID("svc-uid"),
			Labels: map[string]string{"team": "obs"},
		},
		Spec: corev1.ServiceSpec{
			Selector: map[string]string{"app": "web"},
			Ports:    []corev1.ServicePort{{Name: "http", Port: 80, TargetPort: intstr.FromString("metrics")}},
		},
	})
	return st, svcs
}

func relabelRules(n, bytes int) []any {
	out := make([]any, 0, n)
	for i := range n {
		out = append(out, map[string]any{
			"action":       "drop",
			"sourceLabels": []any{"__name__"},
			"regex":        strconv.Itoa(i) + strings.Repeat("x", bytes),
		})
	}
	return out
}

func fetchTargets(t *testing.T, st *store.Store, svcs *services.Index, monitors *servicemonitors.Index) ([]byte, []kubemeta.ScrapeTarget) {
	t.Helper()
	srv := httptest.NewServer(New(Config{
		Store: st, Services: svcs, Monitors: monitors, Resolver: stubResolver{},
		MaxWait: 500 * time.Millisecond, CacheTTL: 10 * time.Second, Ready: closedChan(),
	}).Handler())
	t.Cleanup(srv.Close)
	resp, err := http.Get(srv.URL + "/v1/nodes/node1/targets")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	var out struct {
		Targets []kubemeta.ScrapeTarget `json:"targets"`
	}
	if err := json.Unmarshal(body, &out); err != nil {
		t.Fatal(err)
	}
	return body, out.Targets
}

// A monitor's relabel chain is copied into every target it resolves to, and a
// CR has room for thousands of rules, so one CR must not inflate the node
// document. MaxPortsPerPod bounds only the number of targets.
func TestOneMonitorsRelabelChainCannotInflateTheNodeTargetsDocument(t *testing.T) {
	const (
		pods  = 10
		rules = 20000
	)
	st, svcs := relabelBombFixture(t, pods)
	monitors := servicemonitors.NewIndex()
	if err := monitors.Upsert(&unstructured.Unstructured{Object: map[string]any{
		"metadata": map[string]any{"name": "sm-bomb", "namespace": "default"},
		"spec": map[string]any{
			"selector": map[string]any{"matchLabels": map[string]any{"team": "obs"}},
			"endpoints": []any{map[string]any{
				"port":              "http",
				"metricRelabelings": relabelRules(rules, 40),
			}},
		},
	}}); err != nil {
		t.Fatal(err)
	}

	body, targets := fetchTargets(t, st, svcs, monitors)
	t.Logf("%d rules x %d pods -> %d targets, %.2f MiB response", rules, pods, len(targets), float64(len(body))/(1<<20))
	if len(targets) != pods {
		t.Fatalf("got %d targets, want one per pod (%d)", len(targets), pods)
	}
	for _, tgt := range targets {
		if n := len(tgt.MetricRelabelings); n > scrape.MaxRelabelChainRules {
			t.Errorf("served target carries %d relabel rules; the per-target ceiling is %d",
				n, scrape.MaxRelabelChainRules)
		}
	}
	// One pod document is ~1 KiB, so anything under this is a bounded chain.
	if len(body) > 512<<10 {
		t.Errorf("node targets document is %.2f MiB for %d pods; a tenant-supplied relabel chain must not "+
			"multiply into it", float64(len(body))/(1<<20), pods)
	}
	// A refused rule means series the operator asked to drop keep arriving, so
	// it must be reported.
	ignored := strings.Join(servicemonitors.IgnoredFields(monitors.Endpoints("default", "sm-bomb")), ",")
	if !strings.Contains(ignored, "metricRelabelings") {
		t.Errorf("the refused rules are not reported: ignored fields = %q", ignored)
	}
}

// Monitors resolving to one URL are served as one target whose chains
// concatenate, and a tenant may create any number of them, so the per-endpoint
// bound is not enough.
func TestCollidingMonitorsCannotConcatenateAnUnboundedRelabelChain(t *testing.T) {
	const (
		monitorCount    = 24
		rulesPerMonitor = 60
	)
	st, svcs := relabelBombFixture(t, 1)
	monitors := servicemonitors.NewIndex()
	for i := range monitorCount {
		// Distinct regexes, or the chains would merge as one identical
		// declaration.
		rules := relabelRules(rulesPerMonitor, 60)
		for _, r := range rules {
			m := r.(map[string]any)
			m["regex"] = "m" + strconv.Itoa(i) + m["regex"].(string)
		}
		if err := monitors.Upsert(&unstructured.Unstructured{Object: map[string]any{
			"metadata": map[string]any{"name": "sm-" + strconv.Itoa(i), "namespace": "default"},
			"spec": map[string]any{
				"selector":  map[string]any{"matchLabels": map[string]any{"team": "obs"}},
				"endpoints": []any{map[string]any{"port": "http", "metricRelabelings": rules}},
			},
		}}); err != nil {
			t.Fatal(err)
		}
	}

	before := obs.MonitorRelabelChainCapped.WithLabelValues("servicemonitor").Value()
	body, targets := fetchTargets(t, st, svcs, monitors)
	if len(targets) != 1 {
		t.Fatalf("got %d targets, want 1 (every monitor resolves to the same URL)", len(targets))
	}
	chain := targets[0].MetricRelabelings
	bytes := 0
	for _, r := range chain {
		bytes += len(r.Regex)
		for _, l := range r.SourceLabels {
			bytes += len(l)
		}
	}
	t.Logf("%d monitors x %d rules -> merged chain %d rules / %d bytes, %d byte response",
		monitorCount, rulesPerMonitor, len(chain), bytes, len(body))
	if len(chain) > scrape.MaxRelabelChainRules {
		t.Errorf("merged chain has %d rules; the per-target ceiling is %d", len(chain), scrape.MaxRelabelChainRules)
	}
	if bytes > scrape.MaxRelabelChainBytes {
		t.Errorf("merged chain is %d bytes; the per-target ceiling is %d", bytes, scrape.MaxRelabelChainBytes)
	}
	if got := obs.MonitorRelabelChainCapped.WithLabelValues("servicemonitor").Value() - before; got == 0 {
		t.Error("the merged chain was capped without moving kubescrape_monitor_relabel_chain_capped_total")
	}
	srv := httptest.NewServer(New(Config{
		Store: st, Services: svcs, Monitors: monitors, Resolver: stubResolver{},
		MaxWait: 500 * time.Millisecond, CacheTTL: 10 * time.Second, Ready: closedChan(),
	}).Handler())
	t.Cleanup(srv.Close)
	resp, err := http.Get(srv.URL + "/v1/explain/default/web-0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	doc, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(doc), "per-target ceiling") {
		t.Errorf("/v1/explain does not report the capped relabel chain: %s", doc)
	}
}
