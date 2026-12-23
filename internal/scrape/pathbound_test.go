// SPDX-License-Identifier: MIT

package scrape

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/JohanLindvall/kubescrape/internal/servicemonitors"
	"github.com/JohanLindvall/kubescrape/internal/services"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// bombMonitor goes through the real parser, so the tests see what an object
// from the API server would produce.
func bombMonitor(t *testing.T, ep map[string]any) servicemonitors.Endpoint {
	t.Helper()
	m, err := servicemonitors.Parse(&unstructured.Unstructured{Object: map[string]any{
		"metadata": map[string]any{"name": "bomb", "namespace": "tenant"},
		"spec": map[string]any{
			"selector":          map[string]any{},
			"namespaceSelector": map[string]any{"any": true},
			"endpoints":         []any{ep},
		},
	}})
	if err != nil {
		t.Fatal(err)
	}
	return m.Endpoints[0]
}

func bombService() *services.Service {
	return &services.Service{
		Name: "svc", Namespace: "default", UID: "svc-uid",
		Ports: []services.Port{{Name: "http", Port: 9090, TargetPortNum: 9090}},
	}
}

// A path is copied into every target's URL and Path, so an oversized one in a
// single cluster-wide monitor would be multiplied by every matched pod on every
// agent poll.
func TestOversizeMonitorPathYieldsNoTarget(t *testing.T) {
	ep := bombMonitor(t, map[string]any{"port": "http", "path": "/" + strings.Repeat("a", 1<<20)})
	svc := bombService()
	if ts := MonitorTargets(basePod(), svc, "tenant/bomb", ep); len(ts) != 0 {
		b, _ := json.Marshal(ts)
		t.Fatalf("a 1 MiB path produced %d target(s), %d bytes", len(ts), len(b))
	}
	if _, ok := MonitorTargetURL(basePod(), svc, ep); ok {
		t.Errorf("the identity half still resolves the endpoint: the dedup would hold a URL for a target nobody serves")
	}
	// Explain names the refused field, never its value.
	note := MonitorEndpointNote(basePod(), svc, ep)
	if !strings.Contains(note, "path") || !strings.Contains(note, "REFUSED") {
		t.Errorf("explain does not name the refusal: %q", note)
	}
	if strings.Contains(note, strings.Repeat("a", 64)) {
		t.Errorf("explain echoes the tenant's value back")
	}
}

// A PodMonitor resolves through a different function, podMonitorEndpoint.
func TestOversizePodMonitorPathYieldsNoTarget(t *testing.T) {
	ep := bombMonitor(t, map[string]any{"port": "metrics", "path": "/" + strings.Repeat("a", 1<<20)})
	if ts := PodMonitorTargets(basePod(), "tenant/bomb", ep); len(ts) != 0 {
		t.Fatalf("a 1 MiB path produced %d PodMonitor target(s)", len(ts))
	}
	if _, ok := PodMonitorTargetURL(basePod(), ep); ok {
		t.Errorf("the identity half still resolves the endpoint")
	}
	if note := PodMonitorEndpointNote(basePod(), ep); !strings.Contains(note, "REFUSED") {
		t.Errorf("explain does not name the refusal: %q", note)
	}
}

// A refused endpoint carries no credential, so /v1/scrape-auth cannot serve one
// for a target that does not exist.
func TestRefusedEndpointCarriesNoAuthMaterial(t *testing.T) {
	ep := bombMonitor(t, map[string]any{
		"port": "http", "path": "/" + strings.Repeat("a", 1<<20),
		"bearerTokenSecret": map[string]any{"name": "tok", "key": "token"},
	})
	if ep.AuthSecret != "" {
		t.Errorf("a refused endpoint still names a secret: %q", ep.AuthSecret)
	}
}

// Anyone who can annotate a pod or Service controls prometheus.io/path, which
// the API server bounds only by the 256 KiB annotations limit.
func TestOversizePathAnnotationYieldsNoTarget(t *testing.T) {
	long := "/" + strings.Repeat("a", MaxTargetPathBytes)
	pod := basePod()
	pod.Annotations[AnnotationPath] = long
	if ts := PodTargets(pod); len(ts) != 0 {
		b, _ := json.Marshal(ts)
		t.Fatalf("pod door produced %d target(s), %d bytes", len(ts), len(b))
	}
	// Explain must refuse it too, or it reports the port as scraped.
	verdicts, annotated := ExplainPodPorts(pod)
	if !annotated || len(verdicts) != 1 || len(verdicts[0].Ports) != 0 ||
		!strings.Contains(verdicts[0].Note, "over the ceiling") {
		t.Fatalf("explain does not mirror the pod-door refusal: %+v", verdicts)
	}

	svc := bombService()
	svc.Annotations = map[string]string{AnnotationScrape: "true", AnnotationPath: long}
	if ts := ServiceTargets(basePod(), svc); len(ts) != 0 {
		t.Fatalf("service door produced %d target(s)", len(ts))
	}
	sv, _ := ExplainServicePorts(basePod(), svc)
	if len(sv) != 1 || len(sv[0].Ports) != 0 || !strings.Contains(sv[0].Note, "over the ceiling") {
		t.Fatalf("explain does not mirror the service-door refusal: %+v", sv)
	}
}

// Ordinary paths are untouched, up to and including the ceiling.
func TestOrdinaryPathsAreUnaffectedAtEveryDoor(t *testing.T) {
	pod := basePod()
	pod.Annotations[AnnotationPath] = "/" + strings.Repeat("a", MaxTargetPathBytes-1)
	if ts := PodTargets(pod); len(ts) != 2 {
		t.Errorf("a path exactly at the ceiling was refused: %d targets", len(ts))
	}
	pod.Annotations[AnnotationPath] = "/actuator/prometheus"
	if ts := PodTargets(pod); len(ts) != 2 || !strings.HasSuffix(ts[0].URL, "/actuator/prometheus") {
		t.Errorf("ordinary annotation path mangled: %+v", ts)
	}
	ep := bombMonitor(t, map[string]any{"port": "http", "path": "/actuator/prometheus"})
	ts := MonitorTargets(basePod(), bombService(), "tenant/ok", ep)
	if len(ts) != 1 || ts[0].Path != "/actuator/prometheus" {
		t.Errorf("ordinary monitor path mangled: %+v", ts)
	}
}

// A path the monitor parser admits must be one this package serves.
func TestMonitorPathDoorIsNoLooserThanTheAnnotationDoor(t *testing.T) {
	ep := bombMonitor(t, map[string]any{"port": "http", "path": "/" + strings.Repeat("a", MaxTargetPathBytes*2)})
	if ep.Refused == "" {
		t.Fatalf("servicemonitors admitted a path longer than scrape.MaxTargetPathBytes (%d): the two ceilings have drifted", MaxTargetPathBytes)
	}
}
