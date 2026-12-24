// SPDX-License-Identifier: MIT

package server

import (
	"encoding/json"
	"strconv"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"

	"github.com/JohanLindvall/kubescrape/internal/scrape"
	"github.com/JohanLindvall/kubescrape/internal/servicemonitors"
	"github.com/JohanLindvall/kubescrape/internal/services"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// A merge copies no pod document, but it grows the held target by relabel rules
// and contributor names, so it must be charged to the pod's byte budget. The
// charge never refuses the merge, which would change what is exported; it makes
// the next new URL be measured against what is really served.
func TestMergedChainsAreChargedAgainstThePerPodByteBudget(t *testing.T) {
	// Fat enough that the byte ceiling binds before the count ceiling.
	const podBulk = 16 << 10
	st, svcs := fatPodFixture(t, 1, podBulk, 1)

	// Each new URL is followed at once by an endpoint that merges into it: a
	// charge only refuses a later new URL, so adding every URL first would
	// prove nothing.
	endpoints := make([]any, 0, 2*scrape.MaxPortsPerPod)
	for i := range scrape.MaxPortsPerPod {
		path := "/m" + strconv.Itoa(i)
		endpoints = append(endpoints, map[string]any{"port": "http", "path": path})
		endpoints = append(endpoints, map[string]any{
			"port": "http", "path": path,
			// Just under the per-endpoint parse bound, so the whole chain
			// merges.
			"metricRelabelings": relabelRules(60, 200),
		})
	}
	idx := servicemonitors.NewIndex()
	if err := idx.Upsert(&unstructured.Unstructured{Object: map[string]any{
		"metadata": map[string]any{"name": "sm-merge", "namespace": "default"},
		"spec": map[string]any{
			"selector":  map[string]any{"matchLabels": map[string]any{"team": "obs"}},
			"endpoints": endpoints,
		},
	}}); err != nil {
		t.Fatal(err)
	}

	body, targets := fetchTargets(t, st, svcs, idx)
	t.Logf("%d endpoint pairs on a %d KiB pod -> %d targets, %d byte response",
		scrape.MaxPortsPerPod, podBulk>>10, len(targets), len(body))

	// The budget plus the pod's unconditional first target, with a pod document
	// of slack for framing.
	if want := scrape.MaxTargetBytesPerPod + 2*podBulk; len(body) > want {
		t.Errorf("node targets document is %d bytes for ONE pod (budget %d + the unconditional first target "+
			"= %d); merged relabel chains must be charged against the pod's budget",
			len(body), scrape.MaxTargetBytesPerPod, want)
	}
	if len(targets) == 0 {
		t.Error("the charge refused every target; it must spend the budget, never bound the workload")
	}
}

// A monitor target displacing an annotation target on the same URL brings a
// relabel chain, auth references and a Service view, all of which must be
// charged. As with a merge, the configuration is never refused; later new URLs
// are measured against the truth.
func TestUpgradedTargetsAreChargedAgainstThePerPodByteBudget(t *testing.T) {
	// A small pod document, so only the swapped-in material can spend the
	// budget.
	const (
		podBulk  = 1 << 10
		upgrades = 11 // x ~24 KiB of swapped-in material: just over the budget
		extra    = 5  // and 11+5 = MaxPortsPerPod, so the COUNT ceiling cannot bind
	)
	st, svcs := fatPodFixture(t, 1, podBulk, upgrades)
	// Every monitor target copies this Service's annotations into its view.
	fattenService(t, svcs, kubemeta.MaxAnnotationBytes)

	endpoints := make([]any, 0, upgrades+extra)
	for i := range upgrades {
		// targetPort resolves to the URL the pod annotation holds, so each of
		// these is an upgrade.
		endpoints = append(endpoints, map[string]any{
			"targetPort":        9000 + i,
			"metricRelabelings": relabelRules(60, 130),
		})
	}
	for i := range extra {
		// Distinct paths: new URLs, offered after the upgrades have spent the
		// budget.
		endpoints = append(endpoints, map[string]any{"port": "http", "path": "/late" + strconv.Itoa(i)})
	}
	idx := servicemonitors.NewIndex()
	if err := idx.Upsert(&unstructured.Unstructured{Object: map[string]any{
		"metadata": map[string]any{"name": "sm-upgrade", "namespace": "default"},
		"spec": map[string]any{
			"selector":  map[string]any{"matchLabels": map[string]any{"team": "obs"}},
			"endpoints": endpoints,
		},
	}}); err != nil {
		t.Fatal(err)
	}

	body, targets := fetchTargets(t, st, svcs, idx)
	t.Logf("%d upgraded + %d later urls -> %d targets, %d byte response", upgrades, extra, len(targets), len(body))

	// The upgrades must have happened, or the rest is vacuous.
	upgraded := 0
	for i := range targets {
		if targets[i].Monitor != "" && targets[i].Path == "/metrics" {
			upgraded++
		}
	}
	if upgraded == 0 {
		t.Fatalf("no annotation target was upgraded by a monitor endpoint; the fixture no longer "+
			"reaches add's upgrade arm (%d targets)", len(targets))
	}
	if len(targets) == upgrades+extra {
		t.Errorf("all %d targets were served: the upgrade arm swapped in ~%d KiB per target without "+
			"charging it, so the %d later urls were measured against a budget that understates what "+
			"is being served", len(targets), (kubemeta.MaxAnnotationBytes>>10)+8, extra)
	}
	if len(targets) == 0 {
		t.Error("the charge refused every target; it must spend the budget, never bound the workload")
	}
	// The refusal must read as a size refusal: 11 targets is far below
	// MaxPortsPerPod, and the count wording would mislead.
	var parsed explainDoc
	doc := fetchExplain(t, st, svcs, idx, "default", "web-0")
	if err := json.Unmarshal([]byte(doc), &parsed); err != nil {
		t.Fatal(err)
	}
	if parsed.CappedTargetsBySize == 0 {
		t.Errorf("/v1/explain reports %d capped targets but none by SIZE: %s",
			parsed.CappedTargets, truncateDoc(doc))
	}

	// The body is not asserted to fit the budget: upgrade configuration is
	// charged but never refused, so it can exceed it by at most MaxPortsPerPod
	// merged chains and contributor lists. An oversized Service view is
	// refused; see TestAFatServiceViewCannotRideTheSwapArmsPastTheByteBudget.
	t.Logf("served body %d bytes against a %d byte budget: the upgrades themselves are charged, "+
		"not refused", len(body), scrape.MaxTargetBytesPerPod)
}

// When a pod-annotation target keeps its URL, the losing Service target donates
// its Service view (carryForward), which must be charged too. Each view here
// fits on its own, so only the charge, not boundSwapView, can limit the later
// URLs.
func TestCarriedForwardServiceViewIsChargedAgainstThePerPodByteBudget(t *testing.T) {
	const (
		podBulk = 1 << 10
		carried = 11 // pod-annotated urls, each re-offered by the Service
		extra   = 5  // and 11+5 = MaxPortsPerPod, so the COUNT ceiling cannot bind
	)
	st, svcs := fatPodFixture(t, 1, podBulk, carried)

	// The Service's port annotation selects ports whose targetPorts are the pod
	// annotation's, so each of its targets loses to a URL the pod door holds.
	labels := map[string]string{"team": "obs"}
	for i := range 250 {
		labels["bulk.example.com/svc-"+strconv.Itoa(10000+i)] = strings.Repeat("z", 63)
	}
	portList := make([]string, 0, carried)
	ports := []corev1.ServicePort{{Name: "http", Port: 80, TargetPort: intstr.FromString("metrics")}}
	for i := range carried {
		n := 9000 + i
		portList = append(portList, strconv.Itoa(n))
		ports = append(ports, corev1.ServicePort{
			Name: "p" + strconv.Itoa(n), Port: int32(n), TargetPort: intstr.FromInt32(int32(n)),
		})
	}
	svcs.Upsert(&corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name: "web", Namespace: "default", UID: types.UID("svc-uid"), Labels: labels,
			Annotations: map[string]string{
				scrape.AnnotationScrape: "true",
				scrape.AnnotationPort:   strings.Join(portList, ","),
			},
		},
		Spec: corev1.ServiceSpec{Selector: map[string]string{"app": "web"}, Ports: ports},
	})

	// Distinct paths: new URLs, offered after the views have spent the budget.
	endpoints := make([]any, 0, extra)
	for i := range extra {
		endpoints = append(endpoints, map[string]any{"port": "http", "path": "/late" + strconv.Itoa(i)})
	}
	idx := servicemonitors.NewIndex()
	if err := idx.Upsert(&unstructured.Unstructured{Object: map[string]any{
		"metadata": map[string]any{"name": "sm-late", "namespace": "default"},
		"spec": map[string]any{
			"selector":  map[string]any{"matchLabels": map[string]any{"team": "obs"}},
			"endpoints": endpoints,
		},
	}}); err != nil {
		t.Fatal(err)
	}

	body, targets := fetchTargets(t, st, svcs, idx)
	t.Logf("%d carried-forward + %d later urls -> %d targets, %d byte response", carried, extra, len(targets), len(body))

	// The arm must have been taken, or the rest is vacuous: a pod-door target
	// now carries the Service.
	withView := 0
	for i := range targets {
		if targets[i].Source == "pod" && targets[i].Service != nil && targets[i].Service.Name == "web" {
			withView++
		}
	}
	if withView == 0 {
		t.Fatalf("no pod-annotation target carries the Service view; the fixture no longer reaches "+
			"add's holder-keeps arm (%d targets)", len(targets))
	}
	if len(targets) == carried+extra {
		t.Errorf("all %d targets were served (%d-byte body): the holder-keeps arm carried a Service view "+
			"forward onto %d targets without charging it, so the %d later urls were measured against a "+
			"budget that understates what is being served", len(targets), len(body), withView, extra)
	}
	if len(targets) == 0 {
		t.Error("the charge refused every target; it must spend the budget, never bound the workload")
	}
	// The refusal reads as a size refusal, not the count ceiling's.
	var parsed explainDoc
	doc := fetchExplain(t, st, svcs, idx, "default", "web-0")
	if err := json.Unmarshal([]byte(doc), &parsed); err != nil {
		t.Fatal(err)
	}
	if parsed.CappedTargetsBySize == 0 {
		t.Errorf("/v1/explain reports %d capped targets but none by SIZE: %s",
			parsed.CappedTargets, truncateDoc(doc))
	}
}

// fattenService gives the fixture's Service `bulk` bytes of annotations.
func fattenService(t *testing.T, svcs *services.Index, bulk int) {
	t.Helper()
	const perAnnotation = 24 + 128 + 6
	ann := map[string]string{}
	for i := range bulk / perAnnotation {
		ann["bulk.example.com/svc-"+strconv.Itoa(10000+i)] = strings.Repeat("y", 128)
	}
	svcs.Upsert(&corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name: "web", Namespace: "default", UID: types.UID("svc-uid"),
			Labels: map[string]string{"team": "obs"}, Annotations: ann,
		},
		Spec: corev1.ServiceSpec{
			Selector: map[string]string{"app": "web"},
			Ports:    []corev1.ServicePort{{Name: "http", Port: 80, TargetPort: intstr.FromString("metrics")}},
		},
	})
}
