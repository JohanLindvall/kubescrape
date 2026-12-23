// SPDX-License-Identifier: MIT

package server

import (
	"encoding/json"
	"strconv"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"

	"github.com/JohanLindvall/kubescrape/internal/scrape"
	"github.com/JohanLindvall/kubescrape/internal/services"
	"github.com/JohanLindvall/kubescrape/internal/store"
)

// maxExplainBytes is not a bound in the code, which bounds entries; it checks
// the size those bounds imply. It leaves ~3x headroom, so an added field passes
// and a lost bound does not.
const maxExplainBytes = 64 << 10

// /v1/explain is unauthenticated by design and derived per request without a
// cache, and tenants control the length of every list in it. So each list must
// be bounded, including where the server serves no target at all.
func TestExplainDocumentIsBoundedUnderTenantSuppliedInput(t *testing.T) {
	t.Run("colliding monitors", func(t *testing.T) {
		const monitors = 2000
		st, svcs := relabelBombFixture(t, 1)
		idx := contributorBombMonitors(t, monitors, forwardOrder(monitors))
		body := fetchExplain(t, st, svcs, idx, "default", "web-0")
		doc := decodeExplain(t, body)
		t.Logf("%d colliding monitors -> /v1/explain %d bytes", monitors, len(body))
		assertExplainBounded(t, body, doc)

		if len(doc.Services) != 1 {
			t.Fatalf("services = %+v", doc.Services)
		}
		es := doc.Services[0]
		// Listed plus not shown must equal what exists: a short list must not
		// look complete.
		if got := len(es.Monitors) + es.MonitorsNotShown; got != monitors {
			t.Errorf("%d listed + %d notShown = %d monitor endpoints, want %d",
				len(es.Monitors), es.MonitorsNotShown, got, monitors)
		}
		if len(es.Monitors) != maxExplainMonitors {
			t.Errorf("listed %d monitor endpoints, want the ceiling %d", len(es.Monitors), maxExplainMonitors)
		}
		// The ceiling is explained once per URL, not per refused endpoint.
		if len(doc.MergeCeilings) != 1 {
			t.Fatalf("mergeCeilings = %+v, want one entry for the one URL", doc.MergeCeilings)
		}
		mc := doc.MergeCeilings[0]
		if want := monitors - scrape.MaxContributorsPerTarget; mc.ContributorsCapped != want {
			t.Errorf("mergeCeilings[0].contributorsCapped = %d, want %d", mc.ContributorsCapped, want)
		}
		if !strings.Contains(mc.Note, "per-target ceiling of") || !strings.Contains(mc.Note, "contributors") {
			t.Errorf("the per-URL ceiling note does not name the ceiling: %q", mc.Note)
		}
		if n := strings.Count(body, "per-target ceiling of"); n != 1 {
			t.Errorf("the contributor-ceiling wording appears %d times, want exactly 1", n)
		}
	})

	t.Run("matching services", func(t *testing.T) {
		const svcCount, ports = 200, 50
		st, _ := relabelBombFixture(t, 1)
		idx := services.NewIndex()
		for i := range svcCount {
			svcPorts := make([]corev1.ServicePort, 0, ports)
			for p := range ports {
				svcPorts = append(svcPorts, corev1.ServicePort{
					Name: "p" + strconv.Itoa(p), Port: int32(8000 + p),
					TargetPort: intstr.FromInt32(int32(8000 + p)),
				})
			}
			idx.Upsert(&corev1.Service{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "svc-" + strconv.Itoa(i) + "-" + strings.Repeat("a", 40),
					Namespace: "default", UID: types.UID("svc-" + strconv.Itoa(i)),
				},
				Spec: corev1.ServiceSpec{Selector: map[string]string{"app": "web"}, Ports: svcPorts},
			})
		}
		body := fetchExplain(t, st, idx, nil, "default", "web-0")
		doc := decodeExplain(t, body)
		t.Logf("%d matching services x %d ports -> /v1/explain %d bytes", svcCount, ports, len(body))
		assertExplainBounded(t, body, doc)

		if len(doc.Services) != maxExplainServices {
			t.Errorf("listed %d services, want the ceiling %d", len(doc.Services), maxExplainServices)
		}
		if got := len(doc.Services) + doc.ServicesNotShown; got != svcCount {
			t.Errorf("%d listed + %d notShown = %d services, want %d",
				len(doc.Services), doc.ServicesNotShown, got, svcCount)
		}
		// Port verdicts are bounded across the document as well as per list.
		listed := 0
		for _, es := range doc.Services {
			listed += len(es.PortEntries)
			if len(es.PortEntries) > maxExplainPortEntries {
				t.Errorf("service %s lists %d port verdicts, want at most %d",
					es.Name, len(es.PortEntries), maxExplainPortEntries)
			}
		}
		if listed > maxExplainPortEntriesPerDoc {
			t.Errorf("document lists %d port verdicts, want at most %d", listed, maxExplainPortEntriesPerDoc)
		}
	})

	t.Run("port annotation", func(t *testing.T) {
		// Just under kubemeta.MaxAnnotationValueBytes: a longer annotation is
		// refused at the source and would never reach this bound.
		const entries = 1365
		list := make([]string, 0, entries)
		for i := range entries {
			list = append(list, strconv.Itoa(9000+i%50000))
		}
		st := store.New(time.Minute)
		st.UpsertPod(&corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name: "web-0", Namespace: "default", UID: types.UID("p"), ResourceVersion: "1",
				Labels: map[string]string{"app": "web"},
				Annotations: map[string]string{
					"prometheus.io/scrape": "true",
					"prometheus.io/port":   strings.Join(list, ","),
				},
			},
			Spec: corev1.PodSpec{NodeName: "node1", Containers: []corev1.Container{{
				Name: "app", Image: "img",
				Ports: []corev1.ContainerPort{{Name: "metrics", ContainerPort: 9090}},
			}}},
			Status: corev1.PodStatus{Phase: corev1.PodRunning, PodIP: "10.9.9.1"},
		})
		body := fetchExplain(t, st, services.NewIndex(), nil, "default", "web-0")
		doc := decodeExplain(t, body)
		t.Logf("%d port-annotation entries -> /v1/explain %d bytes", entries, len(body))
		assertExplainBounded(t, body, doc)

		if got := len(doc.PortEntries) + doc.PortEntriesNotShown; got != entries {
			t.Errorf("%d listed + %d notShown = %d port verdicts, want %d",
				len(doc.PortEntries), doc.PortEntriesNotShown, got, entries)
		}
		// The echoed annotation value must be clipped too.
		if len(doc.PortAnnotation) > maxExplainValueBytes+len("…(truncated)") {
			t.Errorf("the echoed port annotation is %d bytes; it must be clipped", len(doc.PortAnnotation))
		}
	})
}

// assertExplainBounded checks that the document stays within its size and says
// that it is short.
func assertExplainBounded(t *testing.T, body string, doc explainDoc) {
	t.Helper()
	if len(body) > maxExplainBytes {
		t.Errorf("/v1/explain returned %d bytes for one pod; the per-pod document must be bounded "+
			"(any pod in the cluster can issue this ~100-byte GET in a loop, unauthenticated)", len(body))
	}
	if doc.NotShown == 0 {
		t.Error("the document truncated nothing, or truncated it silently: notShown must account for " +
			"every entry the bounds refused")
	}
}

func decodeExplain(t *testing.T, body string) explainDoc {
	t.Helper()
	var doc explainDoc
	if err := json.Unmarshal([]byte(body), &doc); err != nil {
		t.Fatalf("decoding the explain document: %v", err)
	}
	return doc
}
