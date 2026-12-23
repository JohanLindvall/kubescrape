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

// fatPodFixture builds `pods` pods whose documents are about bulkBytes, each
// listing `ports` numeric ports. The bulk is in labels: annotations are bounded
// at the source by kubemeta.MaxAnnotationBytes, but labels are selection input,
// so refusing one could change what is scraped.
func fatPodFixture(t *testing.T, pods, bulkBytes, ports int) (*store.Store, *services.Index) {
	t.Helper()
	var portList strings.Builder
	for p := range ports {
		if p > 0 {
			portList.WriteByte(',')
		}
		portList.WriteString(strconv.Itoa(9000 + p))
	}
	// A 21-byte key, a 63-byte value (the API server's maximum) and JSON
	// framing.
	const perLabel = 21 + 63 + 6
	labels := map[string]string{"app": "web"}
	for i := range bulkBytes / perLabel {
		labels["bulk.example.com/"+strconv.Itoa(10000+i)] = strings.Repeat("x", 63)
	}
	st := store.New(time.Minute)
	for i := range pods {
		name := "web-" + strconv.Itoa(i)
		st.UpsertPod(&corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name: name, Namespace: "default",
				UID: types.UID("pod-" + name), ResourceVersion: "1",
				Labels: labels,
				Annotations: map[string]string{
					scrape.AnnotationScrape: "true",
					scrape.AnnotationPort:   portList.String(),
				},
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

// Every target embeds the whole pod document, so a fat pod with many ports
// multiplies into the response, which is rebuilt whenever anything it reads
// changes. MaxPortsPerPod bounds only the count. A tenant with edit rights in
// one namespace can create this pod.
func TestFatPodAnnotationCannotMultiplyIntoTheNodeTargetsDocument(t *testing.T) {
	const bulk = 200 << 10
	st, svcs := fatPodFixture(t, 1, bulk, scrape.MaxPortsPerPod)

	before := obs.ScrapeTargetsCapped.Value()
	body, targets := fetchTargets(t, st, svcs, servicemonitors.NewIndex())
	t.Logf("%d KiB of pod metadata, %d ports -> %d targets, %d byte response (unbounded: %d targets, ~%d bytes)",
		bulk>>10, scrape.MaxPortsPerPod, len(targets), len(body),
		scrape.MaxPortsPerPod, scrape.MaxPortsPerPod*len(body))

	// At least one: the ceiling bounds the multiplier, never the workload.
	if len(targets) == 0 {
		t.Fatal("a pod with large but honest annotations was refused every target; the byte ceiling must " +
			"bound the multiplier, not stop scraping a workload that did nothing wrong")
	}
	// The budget plus one unconditional first target; two pod documents of
	// slack cover that and the framing.
	if want := scrape.MaxTargetBytesPerPod + 2*bulk; len(body) > want {
		t.Errorf("node targets document is %d bytes for ONE pod (ceiling %d + the unconditional first target "+
			"= %d); a fat pod document must not multiply by the pod's port count", len(body), scrape.MaxTargetBytesPerPod, want)
	}
	// A refused target looks like one never configured, so it must be counted.
	if got := obs.ScrapeTargetsCapped.Value() - before; got == 0 {
		t.Error("targets were refused without moving kubescrape_scrape_targets_capped_total")
	}
	doc := fetchExplain(t, st, svcs, servicemonitors.NewIndex(), "default", "web-0")
	var parsed explainDoc
	if err := json.Unmarshal([]byte(doc), &parsed); err != nil {
		t.Fatal(err)
	}
	// Explain must say it was refused for size: the count wording would send an
	// operator looking for ports that do not exist.
	if parsed.CappedTargetsBySize == 0 {
		t.Errorf("/v1/explain reports %d capped targets but none by SIZE: %s", parsed.CappedTargets, truncateDoc(doc))
	}
	if parsed.PodDocumentBytes < bulk {
		t.Errorf("/v1/explain reports podDocumentBytes=%d for a pod carrying %d bytes of metadata; the measured "+
			"size is what explains the refusal", parsed.PodDocumentBytes, bulk)
	}
	if !strings.Contains(doc, "per-pod ceiling of "+strconv.Itoa(scrape.MaxTargetBytesPerPod)+" bytes") {
		t.Errorf("/v1/explain does not carry the size-ceiling wording: %s", truncateDoc(doc))
	}
	// Explain is unauthenticated and walks the same accumulator, so it must
	// stay small; it carries no pod document.
	if len(doc) > 64<<10 {
		t.Errorf("/v1/explain document is %d bytes for one fat pod; it echoes clipped annotations only", len(doc))
	}
}

// A pod's first target is unconditional, even when its document alone exceeds
// the budget: the ceiling must not stop scraping a verbose workload.
func TestAPodOverTheWholeByteBudgetStillGetsOneTarget(t *testing.T) {
	// Larger than the whole budget, so only the unconditional arm can serve
	// this pod.
	st, svcs := fatPodFixture(t, 1, scrape.MaxTargetBytesPerPod+(64<<10), 4)
	_, targets := fetchTargets(t, st, svcs, servicemonitors.NewIndex())
	if len(targets) != 1 {
		t.Fatalf("got %d targets for a pod whose document alone is over the budget; want exactly 1 (the "+
			"unconditional first target)", len(targets))
	}
}

// An ordinary pod must reach MaxPortsPerPod.
func TestOrdinaryPodIsUnaffectedByTheByteCeiling(t *testing.T) {
	st, svcs := fatPodFixture(t, 1, 512, scrape.MaxPortsPerPod)
	_, targets := fetchTargets(t, st, svcs, servicemonitors.NewIndex())
	if len(targets) != scrape.MaxPortsPerPod {
		t.Fatalf("an ordinary pod got %d targets; the byte ceiling must not bind below the count one (%d)",
			len(targets), scrape.MaxPortsPerPod)
	}
	doc := fetchExplain(t, st, svcs, servicemonitors.NewIndex(), "default", "web-0")
	var parsed explainDoc
	if err := json.Unmarshal([]byte(doc), &parsed); err != nil {
		t.Fatal(err)
	}
	if parsed.CappedTargetsBySize != 0 || parsed.PodDocumentBytes != 0 {
		t.Errorf("/v1/explain reports a size refusal for an ordinary pod: %+v", parsed)
	}
}

// The count ceiling must read as one, with nothing on the size fields: the two
// have different remedies.
func TestCountCeilingIsNotReportedAsASizeCeiling(t *testing.T) {
	// A small document, so only the count ceiling binds. The pod annotation
	// caps itself at MaxPortsPerPod, so monitors are needed to overfill the
	// accumulator.
	st, svcs := fatPodFixture(t, 1, 512, scrape.MaxPortsPerPod)
	idx := servicemonitors.NewIndex()
	for i := range 4 {
		if err := idx.Upsert(&unstructured.Unstructured{Object: map[string]any{
			"metadata": map[string]any{"name": "sm-" + strconv.Itoa(1000+i), "namespace": "default"},
			"spec": map[string]any{
				"selector":  map[string]any{"matchLabels": map[string]any{"team": "obs"}},
				"endpoints": []any{map[string]any{"port": "http", "path": "/m" + strconv.Itoa(i)}},
			},
		}}); err != nil {
			t.Fatal(err)
		}
	}
	doc := fetchExplain(t, st, svcs, idx, "default", "web-0")
	var parsed explainDoc
	if err := json.Unmarshal([]byte(doc), &parsed); err != nil {
		t.Fatal(err)
	}
	if parsed.CappedTargets == 0 {
		t.Fatalf("expected the count ceiling to refuse targets: %s", truncateDoc(doc))
	}
	if parsed.CappedTargetsBySize != 0 {
		t.Errorf("count-ceiling refusals were reported as size refusals: %+v", parsed)
	}
	if !strings.Contains(doc, "over the per-pod ceiling of "+strconv.Itoa(scrape.MaxPortsPerPod)+" targets") {
		t.Errorf("/v1/explain lost the count-ceiling wording: %s", truncateDoc(doc))
	}
	if strings.Contains(doc, "bytes and it is") {
		t.Errorf("/v1/explain reports a byte refusal for a pod that hit the count ceiling: %s", truncateDoc(doc))
	}
}

// The body is hashed into the ETag, so what the byte ceiling refuses must not
// depend on indexing order.
func TestByteCeilingKeepsTheBodyStableAcrossUpsertOrder(t *testing.T) {
	const monitors = 24
	fetch := func(reverse bool) (string, string, int) {
		st, svcs := fatPodFixture(t, 1, 40<<10, 1)
		idx := servicemonitors.NewIndex()
		order := make([]int, 0, monitors)
		for i := range monitors {
			order = append(order, i)
		}
		if reverse {
			for l, r := 0, len(order)-1; l < r; l, r = l+1, r-1 {
				order[l], order[r] = order[r], order[l]
			}
		}
		for _, i := range order {
			// Distinct paths, so each monitor makes its own target instead of
			// merging.
			if err := idx.Upsert(&unstructured.Unstructured{Object: map[string]any{
				"metadata": map[string]any{"name": "sm-" + strconv.Itoa(1000+i), "namespace": "default"},
				"spec": map[string]any{
					"selector":  map[string]any{"matchLabels": map[string]any{"team": "obs"}},
					"endpoints": []any{map[string]any{"port": "http", "path": "/m" + strconv.Itoa(i)}},
				},
			}}); err != nil {
				t.Fatal(err)
			}
		}
		srv := httptest.NewServer(New(Config{
			Store: st, Services: svcs, Monitors: idx, Resolver: stubResolver{},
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
		return string(body), resp.Header.Get("ETag"), len(out.Targets)
	}

	fwdBody, fwdETag, fwdN := fetch(false)
	revBody, revETag, revN := fetch(true)
	// The byte ceiling must bind, not the count ceiling, or the stability
	// assertion is vacuous.
	if fwdN >= scrape.MaxPortsPerPod {
		t.Fatalf("the byte ceiling did not bind: %d targets served from %d monitors, which is the count "+
			"ceiling (%d) doing the work", fwdN, monitors, scrape.MaxPortsPerPod)
	}
	if fwdBody != revBody || fwdETag != revETag {
		t.Errorf("the byte ceiling makes the body depend on upsert order; the body and its ETag must not\nforward %s (%d targets)\nreverse %s (%d targets)",
			fwdETag, fwdN, revETag, revN)
	}
}

// The budget charges the whole target, not only the pod in it, so per-target
// strings that are each legal still cannot multiply unbounded.
func TestPerTargetStringsAreChargedNotJustThePodDocument(t *testing.T) {
	const monitors = 24
	serve := func(fat bool) int {
		st, svcs := fatPodFixture(t, 1, 20<<10, 1)
		idx := servicemonitors.NewIndex()
		for i := range monitors {
			ep := map[string]any{"port": "http", "path": "/m" + strconv.Itoa(i)}
			if fat {
				// Both stay under their own ceilings.
				ep["path"] = "/m" + strconv.Itoa(i) + "/" + strings.Repeat("p", 1900)
				ep["metricRelabelings"] = relabelRules(28, 240)
			}
			if err := idx.Upsert(&unstructured.Unstructured{Object: map[string]any{
				"metadata": map[string]any{"name": "sm-" + strconv.Itoa(1000+i), "namespace": "default"},
				"spec": map[string]any{
					"selector":  map[string]any{"matchLabels": map[string]any{"team": "obs"}},
					"endpoints": []any{ep},
				},
			}}); err != nil {
				t.Fatal(err)
			}
		}
		_, targets := fetchTargets(t, st, svcs, idx)
		return len(targets)
	}
	bare, fat := serve(false), serve(true)
	t.Logf("same pod document, %d monitors: %d targets bare, %d with a 2 KiB path and a 7 KiB chain each",
		monitors, bare, fat)
	if bare >= scrape.MaxPortsPerPod || fat < 1 {
		t.Fatalf("the byte ceiling is not the binding one (bare=%d fat=%d, count ceiling %d)",
			bare, fat, scrape.MaxPortsPerPod)
	}
	if fat >= bare {
		t.Errorf("targets carrying %d bytes of their own fields cost the same as bare ones (%d vs %d): the "+
			"budget charges only the embedded pod, so any per-target string nobody has bounded is free",
			2000+28*240, fat, bare)
	}
}
