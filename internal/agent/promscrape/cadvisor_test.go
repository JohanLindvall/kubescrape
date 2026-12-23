// SPDX-License-Identifier: MIT

package promscrape

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/bearer"
	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/internal/testrace"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
	"github.com/JohanLindvall/kubescrape/pkg/metaclient"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"
)

// TestMemoCadvisorChunkingStable pins that the per-scrape cgroupMemo (which
// deliberately survives take()/reset()) produces identical series whether the
// scrape is exported as one chunk or as many.
func TestMemoCadvisorChunkingStable(t *testing.T) {
	srv := serveBody(t, string(cadvisorBody))

	run := func(batchPoints int) []string {
		exp := &captureExporter{}
		s := newKubeletScraper(t, srv.URL, &fakeMetaSource{}, exp, false)
		s.cfg.BatchPoints = batchPoints
		if _, err := s.scrapeCadvisor(context.Background()); err != nil {
			t.Fatal(err)
		}
		return identitySeries(exp.batches)
	}

	whole := run(10000)
	chunked := run(1) // export after every single point
	if len(whole) == 0 {
		t.Fatal("no series")
	}
	if strings.Join(whole, "\n") != strings.Join(chunked, "\n") {
		t.Fatalf("chunked scrape differs from whole scrape:\nwhole:\n%s\n\nchunked:\n%s",
			strings.Join(whole, "\n"), strings.Join(chunked, "\n"))
	}
}

// TestMemoCadvisorSandboxOrderIndependent feeds a sandbox (container="POD") row
// and a container row that share one cgroup id — the adversarial case for a memo
// keyed on the raw id value — in both orders. The memo must hold only the parse
// result, never the sandbox-adjusted identity, so the outcome must not depend on
// which row was seen first.
func TestMemoCadvisorSandboxOrderIndependent(t *testing.T) {
	id := "/kubepods/burstable/pod" + uid1 + "/" + appCID
	sandboxRow := fmt.Sprintf("container_cpu_usage_seconds_total{namespace=%q,pod=%q,container=\"POD\",id=%q} 0.1\n", "ns1", "pod1", id)
	containerRow := fmt.Sprintf("container_cpu_usage_seconds_total{namespace=%q,pod=%q,container=%q,id=%q,image=\"img:1\"} 12.5\n", "ns1", "pod1", "app", id)
	head := "# TYPE container_cpu_usage_seconds_total counter\n"

	run := func(body string) []string {
		srv := serveBody(t, body)
		exp := &captureExporter{}
		s := newKubeletScraper(t, srv.URL, &fakeMetaSource{}, exp, false)
		if _, err := s.scrapeCadvisor(context.Background()); err != nil {
			t.Fatal(err)
		}
		return identitySeries(exp.batches)
	}

	a := run(head + sandboxRow + containerRow)
	b := run(head + containerRow + sandboxRow)
	if strings.Join(a, "\n") != strings.Join(b, "\n") {
		t.Fatalf("identity depends on row order:\nsandbox-first:\n%s\n\ncontainer-first:\n%s",
			strings.Join(a, "\n"), strings.Join(b, "\n"))
	}
	// Sanity: the sandbox row must NOT carry container.id / image on its resource.
	if strings.Count(strings.Join(a, "\n"), appCID) == 0 {
		t.Fatalf("container row lost its container id: %s", strings.Join(a, "\n"))
	}
}

// TestMemoCadvisorLargeBodyNoAliasing is the memo-key-lifetime attack: the
// cgroupMemo retains the raw "id" label value across the whole scrape, so if the
// parser ever handed out a string aliasing its reused read buffer the memo would
// misattribute series. It forces every dangerous condition at once — a body far
// larger than the 64 KiB read buffer (ReadSlice recycles it), ids longer than
// the value-intern length cap (128) so they are never interned, and more
// distinct label values than MaxInternedValues (8192) so the intern table fills
// and later values are fresh allocations. Each sample's VALUE encodes the index
// of its own container, so any misattribution shows up as a resource whose
// container.id does not match its data point's value.
func TestMemoCadvisorLargeBodyNoAliasing(t *testing.T) {
	const n = 3000
	uid := func(i int) string { return fmt.Sprintf("%08x-1111-2222-3333-%012x", i, i) }
	cid := func(i int) string { return fmt.Sprintf("%064x", i) }
	// systemd layout: > 128 chars, so the value is never interned.
	id := func(i int) string {
		return "/kubepods.slice/kubepods-burstable.slice/kubepods-burstable-pod" +
			strings.ReplaceAll(uid(i), "-", "_") + ".slice/cri-containerd-" + cid(i) + ".scope"
	}
	var sb strings.Builder
	for _, fam := range []string{"container_cpu_usage_seconds_total", "container_memory_usage_bytes"} {
		fmt.Fprintf(&sb, "# TYPE %s gauge\n", fam)
		for i := range n {
			fmt.Fprintf(&sb, "%s{namespace=\"ns%d\",pod=\"pod-%d\",container=\"app-%d\",id=%q} %d\n",
				fam, i, i, i, id(i), i)
		}
	}
	if sb.Len() < 64*1024 {
		t.Fatalf("body too small to exercise the read buffer: %d", sb.Len())
	}
	srv := serveBody(t, sb.String())
	exp := &captureExporter{}
	s := newKubeletScraper(t, srv.URL, &fakeMetaSource{}, exp, false)
	s.cfg.BatchPoints = 777 // force many chunk flushes mid-scrape
	if _, err := s.scrapeCadvisor(context.Background()); err != nil {
		t.Fatal(err)
	}
	points := 0
	for _, md := range exp.batches {
		rms := md.ResourceMetrics()
		for i := 0; i < rms.Len(); i++ {
			rm := rms.At(i)
			gotCID := attrStr(rm.Resource(), "container.id")
			gotUID := attrStr(rm.Resource(), "k8s.pod.uid")
			gotName := attrStr(rm.Resource(), "k8s.container.name")
			sms := rm.ScopeMetrics()
			for j := 0; j < sms.Len(); j++ {
				ms := sms.At(j).Metrics()
				for k := 0; k < ms.Len(); k++ {
					dps := ms.At(k).Gauge().DataPoints()
					for d := 0; d < dps.Len(); d++ {
						idx := int(dps.At(d).DoubleValue())
						points++
						if gotCID != cid(idx) || gotUID != uid(idx) || gotName != fmt.Sprintf("app-%d", idx) {
							t.Fatalf("sample %d landed on resource uid=%s cid=%s name=%s (want uid=%s cid=%s)",
								idx, gotUID, gotCID, gotName, uid(idx), cid(idx))
						}
					}
				}
			}
		}
	}
	if points != 2*n {
		t.Fatalf("got %d points, want %d", points, 2*n)
	}
}

// Standalone (non-k8s) containers — a parseable container ID in the cgroup path
// but no namespace/pod/container labels — must each get their OWN resource
// carrying container.id: merging them into one anonymous resource would emit
// indistinguishable, conflicting series (their id/name/image labels are elided
// from pod-scoped rows).
func TestCadvisorStandaloneContainersStayDistinct(t *testing.T) {
	cidA := strings.Repeat("a", 64)
	cidB := strings.Repeat("b", 64)
	body := `# TYPE container_cpu_usage_seconds_total counter
container_cpu_usage_seconds_total{id="/system.slice/docker-` + cidA + `.scope"} 1
container_cpu_usage_seconds_total{id="/system.slice/docker-` + cidB + `.scope"} 2
`
	srv := serveBody(t, body)

	exp := &captureExporter{}
	s := newKubeletScraper(t, srv.URL, &fakeMetaSource{}, exp, false)
	if _, err := s.scrapeCadvisor(context.Background()); err != nil {
		t.Fatal(err)
	}

	vals := map[string]float64{} // container.id -> cpu value
	rms := exp.batches[0].ResourceMetrics()
	for i := 0; i < rms.Len(); i++ {
		rm := rms.At(i)
		cid := attrStr(rm.Resource(), "container.id")
		ms := rm.ScopeMetrics().At(0).Metrics()
		for j := 0; j < ms.Len(); j++ {
			dps := ms.At(j).Sum().DataPoints()
			for k := 0; k < dps.Len(); k++ {
				vals[cid] += dps.At(k).DoubleValue()
			}
		}
	}
	if vals[cidA] != 1 || vals[cidB] != 2 {
		t.Fatalf("standalone containers merged/mislabeled: per-container.id values = %v", vals)
	}
}

const (
	uid1     = "0a1b2c3d-1111-2222-3333-444455556666"
	ghostUID = "9f8e7d6c-9999-8888-7777-666655554444"
	appCID   = "d4f00c1e8a2b4c5d6e7f80912a3b4c5d6e7f80912a3b4c5d6e7f80912a3b4c5d"
	pauseCID = "eeeeffff00001111222233334444555566667777888899990000aaaabbbbcccc"
	ghostCID = "1234123412341234123412341234123412341234123412341234123412341234"
)

var pod1Meta = kubemeta.Pod{
	Name: "pod1", Namespace: "ns1", UID: uid1, NodeName: "node1",
	Owners: []kubemeta.Owner{{Kind: "Deployment", Name: "dep1", UID: "d1"}},
	Containers: []kubemeta.Container{
		{Name: "app", ID: appCID, Image: "img:1"},
	},
}

type fakeMetaSource struct {
	podCalls       atomic.Int64
	containerCalls atomic.Int64
}

func (f *fakeMetaSource) PodByName(_ context.Context, namespace, name string) (*kubemeta.Pod, error) {
	f.podCalls.Add(1)
	if namespace == "ns1" && name == "pod1" {
		p := pod1Meta
		return &p, nil
	}
	return nil, notFound()
}

func (f *fakeMetaSource) Container(_ context.Context, id string, _ time.Duration) (*kubemeta.ContainerMetadata, error) {
	f.containerCalls.Add(1)
	if id == appCID {
		p := pod1Meta
		return &kubemeta.ContainerMetadata{ContainerID: id, Container: p.Containers[0], Pod: p}, nil
	}
	return nil, notFound()
}

// notFound is the error a real metaclient returns for an object the metadata
// service does not know, and the TYPE is load-bearing rather than decorative:
// containerMeta classifies a miss by it (metaclient.IsNotFound), and the cgroup
// sampler's whole retry policy turns on that classification. A fake returning a
// bare errors.New would report every miss as "the service could not answer",
// which is the opposite verdict — and would do it silently, in the fake, where
// no production code could be blamed for it.
func notFound() error {
	return &metaclient.StatusError{Code: http.StatusNotFound, Body: "no such object"}
}

var cadvisorBody = strings.NewReplacer(
	"UID1", uid1, "GHOSTUID", ghostUID,
	"APPCID", appCID, "PAUSECID", pauseCID, "GHOSTCID", ghostCID,
).Replace(`# TYPE container_cpu_usage_seconds_total counter
container_cpu_usage_seconds_total{namespace="ns1",pod="pod1",container="app",id="/kubepods/burstable/podUID1/APPCID",image="img:1"} 12.5
container_cpu_usage_seconds_total{namespace="ns1",pod="pod1",container="POD",id="/kubepods/burstable/podUID1/PAUSECID"} 0.1
container_cpu_usage_seconds_total{namespace="ns1",pod="ghost",container="app",id="/kubepods/besteffort/podGHOSTUID/GHOSTCID",image="ghostimg:2",name="ghost-app"} 1
container_cpu_usage_seconds_total{id="/kubepods"} 100
container_cpu_usage_seconds_total{id="/"} 200
# TYPE container_network_receive_bytes_total counter
container_network_receive_bytes_total{namespace="ns1",pod="pod1",id="/kubepods/burstable/podUID1",interface="eth0"} 5000
# TYPE machine_cpu_cores gauge
machine_cpu_cores 8
`)

func newKubeletScraper(t *testing.T, url string, meta MetaSource, exp MetricExporter, disableRollups bool) *Scraper {
	t.Helper()
	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte("tok123\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return New(Config{
		Node: "node1", Interval: time.Hour, Timeout: 5 * time.Second,
		Targets: staticTargets{}, Exporter: exp, StartTime: time.Now(),
		Kubelet: KubeletConfig{
			Endpoint:       url,
			Cadvisor:       true,
			NodeMetrics:    true,
			DisableRollups: disableRollups,
			TokenFile:      tokenFile,
			Meta:           meta,
		},
	})
}

func attrStr(res pcommon.Resource, key string) string {
	if v, ok := res.Attributes().Get(key); ok {
		return v.Str()
	}
	return ""
}

// resourcesByIdentity keys each resource by pod uid + container id/name.
func resourcesByIdentity(md pmetric.Metrics) map[string]pmetric.ResourceMetrics {
	out := map[string]pmetric.ResourceMetrics{}
	rms := md.ResourceMetrics()
	for i := 0; i < rms.Len(); i++ {
		res := rms.At(i).Resource()
		key := attrStr(res, "k8s.pod.uid") + "/" + attrStr(res, "container.id") + "/" + attrStr(res, "k8s.container.name")
		out[key] = rms.At(i)
	}
	return out
}

func metricNames(rm pmetric.ResourceMetrics) []string {
	var names []string
	ms := rm.ScopeMetrics().At(0).Metrics()
	for i := 0; i < ms.Len(); i++ {
		names = append(names, ms.At(i).Name())
	}
	return names
}

func TestScrapeCadvisor(t *testing.T) {
	var gotAuth, gotPath string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		gotPath = r.URL.Path
		_, _ = w.Write([]byte(cadvisorBody))
	}))
	defer srv.Close()

	meta := &fakeMetaSource{}
	exp := &captureExporter{}
	s := newKubeletScraper(t, srv.URL, meta, exp, false)
	if _, err := s.scrapeCadvisor(context.Background()); err != nil {
		t.Fatal(err)
	}
	if gotAuth != "Bearer tok123" || gotPath != "/metrics/cadvisor" {
		t.Fatalf("auth=%q path=%q", gotAuth, gotPath)
	}

	byID := resourcesByIdentity(exp.batches[0])
	if len(byID) != 4 {
		t.Fatalf("got %d resources: %v", len(byID), byID)
	}

	// Container-level: resolved via the cgroup container ID — exact
	// incarnation, full metadata.
	rm, ok := byID[uid1+"/"+appCID+"/app"]
	if !ok {
		t.Fatalf("missing container-level resource; have %v", keys(byID))
	}
	res := rm.Resource()
	if attrStr(res, "k8s.deployment.name") != "dep1" || attrStr(res, "k8s.node.name") != "node1" {
		t.Fatalf("container resource attrs = %v", res.Attributes().AsRaw())
	}
	// id/image/name duplicate the resolved resource identity — elided from
	// pod/container-row data points (cmb-alloy parity).
	cpuDP := rm.ScopeMetrics().At(0).Metrics().At(0).Sum().DataPoints().At(0)
	for _, k := range []string{"id", "image", "name"} {
		if _, ok := cpuDP.Attributes().Get(k); ok {
			t.Fatalf("redundant %q label on container data point: %v", k, cpuDP.Attributes().AsRaw())
		}
	}

	// Pod-level: the sandbox ("POD") row and the network series (no
	// container label, pod cgroup id) share one pod resource — the pause
	// container ID must not leak into it.
	rm, ok = byID[uid1+"//"]
	if !ok {
		t.Fatalf("missing pod-level resource; have %v", keys(byID))
	}
	res = rm.Resource()
	if attrStr(res, "k8s.pod.name") != "pod1" || attrStr(res, "k8s.deployment.name") != "dep1" {
		t.Fatalf("pod resource attrs = %v", res.Attributes().AsRaw())
	}
	names := metricNames(rm)
	if len(names) != 2 || names[0] != "container_cpu_usage_seconds_total" || names[1] != "container_network_receive_bytes_total" {
		t.Fatalf("pod-level metrics = %v", names)
	}
	// Network point keeps its non-identity labels.
	netDP := rm.ScopeMetrics().At(0).Metrics().At(1).Sum().DataPoints().At(0)
	if v, _ := netDP.Attributes().Get("interface"); v.Str() != "eth0" {
		t.Fatalf("network dp attrs = %v", netDP.Attributes().AsRaw())
	}

	// Unknown pod/container: identity from labels and cgroup path; the image
	// label (elided from the data points) becomes the resource's image.
	rm, ok = byID[ghostUID+"/"+ghostCID+"/app"]
	if !ok {
		t.Fatalf("missing ghost resource; have %v", keys(byID))
	}
	if attrStr(rm.Resource(), "k8s.pod.name") != "ghost" ||
		attrStr(rm.Resource(), "container.image.name") != "ghostimg:2" {
		t.Fatalf("ghost resource attrs = %v", rm.Resource().Attributes().AsRaw())
	}

	// Node-level: hierarchy rollups and machine_* under the node resource.
	rm, ok = byID["//"]
	if !ok {
		t.Fatalf("missing node-level resource; have %v", keys(byID))
	}
	names = metricNames(rm)
	if len(names) != 2 { // container_cpu (rollups) + machine_cpu_cores
		t.Fatalf("node-level metrics = %v", names)
	}
	// Rollup rows share the node resource; there the cgroup path in "id" is
	// the only distinguisher and must STAY on the data points.
	rollupDPs := rm.ScopeMetrics().At(0).Metrics().At(0).Sum().DataPoints()
	ids := map[string]bool{}
	for i := 0; i < rollupDPs.Len(); i++ {
		if v, ok := rollupDPs.At(i).Attributes().Get("id"); ok {
			ids[v.Str()] = true
		}
	}
	if !ids["/kubepods"] || !ids["/"] {
		t.Fatalf("rollup data points must keep their id label, got %v", ids)
	}

	// Second scrape: metadata comes from the cache.
	pc, cc := meta.podCalls.Load(), meta.containerCalls.Load()
	if _, err := s.scrapeCadvisor(context.Background()); err != nil {
		t.Fatal(err)
	}
	if meta.podCalls.Load() != pc || meta.containerCalls.Load() != cc {
		t.Fatal("metadata lookups not cached across scrapes")
	}
}

func TestScrapeCadvisorRollupsDisabled(t *testing.T) {
	srv := serveBody(t, cadvisorBody)

	exp := &captureExporter{}
	s := newKubeletScraper(t, srv.URL, &fakeMetaSource{}, exp, true)
	if _, err := s.scrapeCadvisor(context.Background()); err != nil {
		t.Fatal(err)
	}

	byID := resourcesByIdentity(exp.batches[0])
	// Container-level series and genuinely pod-scoped families (network)
	// survive; the /kubepods and / hierarchy rows AND the pod-level rows of
	// container-scoped families (the sandbox cpu row) are gone.
	if _, ok := byID[uid1+"/"+appCID+"/app"]; !ok {
		t.Fatalf("container-level series must survive the rollup filter: %v", keys(byID))
	}
	rm, ok := byID[uid1+"//"]
	if !ok {
		t.Fatalf("pod-scoped network series must survive the rollup filter: %v", keys(byID))
	}
	if names := metricNames(rm); len(names) != 1 || names[0] != "container_network_receive_bytes_total" {
		t.Fatalf("pod-level metrics with rollups disabled = %v (container-scoped rollups must be dropped)", names)
	}
	rm, ok = byID["//"]
	if !ok {
		t.Fatal("machine_* must survive the rollup filter")
	}
	if names := metricNames(rm); len(names) != 1 || names[0] != "machine_cpu_cores" {
		t.Fatalf("node-level metrics with rollups disabled = %v", names)
	}
}

func keys[V any](m map[string]V) []string {
	var out []string
	for k := range m {
		out = append(out, k)
	}
	return out
}

func TestScrapeNodeMetrics(t *testing.T) {
	var gotPath string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		_, _ = w.Write([]byte("# TYPE kubelet_running_pods gauge\nkubelet_running_pods 7\n"))
	}))
	defer srv.Close()

	exp := &captureExporter{}
	s := newKubeletScraper(t, srv.URL, &fakeMetaSource{}, exp, false)
	if _, err := s.scrapeNodeMetrics(context.Background()); err != nil {
		t.Fatal(err)
	}
	if gotPath != "/metrics" {
		t.Fatalf("path = %q", gotPath)
	}
	rm := exp.batches[0].ResourceMetrics().At(0)
	res := rm.Resource()
	if attrStr(res, "k8s.node.name") != "node1" || attrStr(res, "service.name") != "kubelet" {
		t.Fatalf("node resource attrs = %v", res.Attributes().AsRaw())
	}
	m := rm.ScopeMetrics().At(0).Metrics().At(0)
	if m.Name() != "kubelet_running_pods" || m.Gauge().DataPoints().At(0).DoubleValue() != 7 {
		t.Fatalf("metric = %s", m.Name())
	}
}

func TestScrapeCadvisorAuthError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "forbidden", http.StatusForbidden)
	}))
	defer srv.Close()

	exp := &captureExporter{}
	s := newKubeletScraper(t, srv.URL, &fakeMetaSource{}, exp, false)
	if _, err := s.scrapeCadvisor(context.Background()); err == nil {
		t.Fatal("expected error for 403")
	}
	if len(exp.batches) != 0 {
		t.Fatalf("batches = %d", len(exp.batches))
	}
}

// Histogram and summary families route through the cadvisor batcher with the
// pod/container resource attribution and their shape intact.
func TestScrapeCadvisorHistogramSummary(t *testing.T) {
	body := strings.NewReplacer("UID1", uid1, "APPCID", appCID).Replace(`# TYPE container_lat_seconds histogram
container_lat_seconds_bucket{namespace="ns1",pod="pod1",container="app",id="/kubepods/burstable/podUID1/APPCID",le="0.1"} 2
container_lat_seconds_bucket{namespace="ns1",pod="pod1",container="app",id="/kubepods/burstable/podUID1/APPCID",le="+Inf"} 5
container_lat_seconds_sum{namespace="ns1",pod="pod1",container="app",id="/kubepods/burstable/podUID1/APPCID"} 1.5
container_lat_seconds_count{namespace="ns1",pod="pod1",container="app",id="/kubepods/burstable/podUID1/APPCID"} 5
# TYPE container_size_bytes summary
container_size_bytes{namespace="ns1",pod="pod1",container="app",id="/kubepods/burstable/podUID1/APPCID",quantile="0.9"} 42
container_size_bytes_sum{namespace="ns1",pod="pod1",container="app",id="/kubepods/burstable/podUID1/APPCID"} 100
container_size_bytes_count{namespace="ns1",pod="pod1",container="app",id="/kubepods/burstable/podUID1/APPCID"} 3
`)
	srv := serveBody(t, body)

	exp := &captureExporter{}
	s := newKubeletScraper(t, srv.URL, &fakeMetaSource{}, exp, false)
	if _, err := s.scrapeCadvisor(context.Background()); err != nil {
		t.Fatal(err)
	}

	rm, ok := resourcesByIdentity(exp.batches[0])[uid1+"/"+appCID+"/app"]
	if !ok {
		t.Fatal("container resource missing")
	}
	var hist, summ pmetric.Metric
	ms := rm.ScopeMetrics().At(0).Metrics()
	for i := 0; i < ms.Len(); i++ {
		switch ms.At(i).Name() {
		case "container_lat_seconds":
			hist = ms.At(i)
		case "container_size_bytes":
			summ = ms.At(i)
		}
	}
	if hist.Type() != pmetric.MetricTypeHistogram {
		t.Fatalf("histogram type = %v", hist.Type())
	}
	hdp := hist.Histogram().DataPoints().At(0)
	if hdp.Count() != 5 || hdp.Sum() != 1.5 || hdp.ExplicitBounds().Len() != 1 {
		t.Fatalf("histogram dp = count %d sum %v bounds %d", hdp.Count(), hdp.Sum(), hdp.ExplicitBounds().Len())
	}
	// Identity labels are elided from histogram data points too.
	if _, leaked := hdp.Attributes().Get("id"); leaked {
		t.Fatalf("id label leaked: %v", hdp.Attributes().AsRaw())
	}
	if summ.Type() != pmetric.MetricTypeSummary {
		t.Fatalf("summary type = %v", summ.Type())
	}
	sdp := summ.Summary().DataPoints().At(0)
	if sdp.Count() != 3 || sdp.Sum() != 100 || sdp.QuantileValues().Len() != 1 {
		t.Fatalf("summary dp = count %d sum %v quantiles %d", sdp.Count(), sdp.Sum(), sdp.QuantileValues().Len())
	}
}

// THE DRIFT internal/bearer resolves, from the kubelet side of it: this path
// had no cache at all and did an os.ReadFile on EVERY kubelet request, so the
// brief window in which kubelet replaces a projected ServiceAccount token —
// the very rotation the "read per scrape" was written for — failed the scrape
// outright. The agent's own token cache and the metadata service's accept set
// both survived that window; two of the five copies did not.
func TestKubeletTokenSurvivesAFailedReread(t *testing.T) {
	var gotAuth atomic.Value
	gotAuth.Store("")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth.Store(r.Header.Get("Authorization"))
		w.Header().Set("Content-Type", "text/plain")
		_, _ = w.Write([]byte("# TYPE up gauge\nup 1\n"))
	}))
	defer srv.Close()

	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte("tok123\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	s := New(Config{
		Node: "node1", Interval: time.Hour, Timeout: 5 * time.Second,
		Targets: staticTargets{}, Exporter: &captureExporter{}, StartTime: time.Now(),
		Kubelet: KubeletConfig{Endpoint: srv.URL, NodeMetrics: true, TokenFile: tokenFile},
	})
	// Re-read on every request so the swap window below is reached without
	// waiting out the production interval.
	s.kubeletToken = bearer.NewFile(tokenFile, nil, bearer.WithInterval(time.Nanosecond))

	resp, err := s.kubeletGet(context.Background(), srv.URL+"/metrics", acceptExposition)
	if err != nil {
		t.Fatal(err)
	}
	drainClose(resp.Body)
	if got := gotAuth.Load().(string); got != "Bearer tok123" {
		t.Fatalf("Authorization = %q, want Bearer tok123", got)
	}

	// The rotation window: the projection is briefly absent.
	if err := os.Remove(tokenFile); err != nil {
		t.Fatal(err)
	}
	gotAuth.Store("")
	resp, err = s.kubeletGet(context.Background(), srv.URL+"/metrics", acceptExposition)
	if err != nil {
		t.Fatalf("kubelet scrape failed during a token rotation window: %v; the last good token must be presented instead", err)
	}
	drainClose(resp.Body)
	if got := gotAuth.Load().(string); got != "Bearer tok123" {
		t.Fatalf("Authorization = %q, want the last good Bearer tok123", got)
	}

	// With nothing ever read, the scrape still fails: an unauthenticated
	// kubelet request would 401 anyway, and the error names the real cause.
	s.kubeletToken = bearer.NewFile(filepath.Join(t.TempDir(), "never-existed"), nil)
	if _, err := s.kubeletGet(context.Background(), srv.URL+"/metrics", acceptExposition); err == nil {
		t.Fatal("an unreadable token file with nothing cached must fail the scrape")
	}
}

// A pod whose exposition carries BOTH the pod-cgroup row and the sandbox
// (container="POD") row of the SAME family produced two data points with
// identical attribute sets in one metric — which is one series downstream, so
// the two values (the pod total and the pause container's) collide.
//
// The two identities are byte-identical by construction: appendKey's podUID
// branch omits namespace/pod, and the sandbox's containerID and image are
// deliberately cleared so the pause row folds into the pod's resource. That
// fold is intended; what was missing is anything left on the DATA POINT to tell
// the two apart, because the redundant-label elision removed `id` from both.
func TestCadvisorSandboxRowIsDistinctFromThePodCgroupRow(t *testing.T) {
	body := strings.NewReplacer("UID1", uid1, "PAUSECID", pauseCID).Replace(
		`# TYPE container_memory_working_set_bytes gauge
container_memory_working_set_bytes{namespace="ns1",pod="pod1",container="",id="/kubepods/burstable/podUID1"} 5.0e+07
container_memory_working_set_bytes{namespace="ns1",pod="pod1",container="POD",id="/kubepods/burstable/podUID1/PAUSECID"} 5.0e+05
`)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/cadvisor") {
			_, _ = w.Write([]byte(body))
			return
		}
		_, _ = w.Write([]byte(""))
	}))
	defer srv.Close()

	exp := &captureExporter{}
	s := newKubeletScraper(t, srv.URL, &fakeMetaSource{}, exp, false)
	s.cycle(context.Background())

	var points []map[string]any
	for _, md := range exp.batches {
		rms := md.ResourceMetrics()
		for i := range rms.Len() {
			ms := rms.At(i).ScopeMetrics().At(0).Metrics()
			for j := range ms.Len() {
				m := ms.At(j)
				if m.Name() != "container_memory_working_set_bytes" {
					continue
				}
				dps := m.Gauge().DataPoints()
				for k := range dps.Len() {
					points = append(points, dps.At(k).Attributes().AsRaw())
				}
			}
		}
	}
	if len(points) != 2 {
		t.Fatalf("want the pod-cgroup point and the sandbox point, got %d: %v", len(points), points)
	}
	if fmt.Sprint(points[0]) == fmt.Sprint(points[1]) {
		t.Errorf("the two points carry identical attributes %v — they are one series downstream, "+
			"so the pod total and the pause container's value collide", points[0])
	}
}

// rejectingExporter stands in for a collector rejecting the chunk.
type rejectingExporter struct{}

func (rejectingExporter) ExportMetrics(context.Context, pmetric.Metrics) error {
	return errors.New("collector rejected the chunk")
}

// The malformed accounting must survive a failing finish or export. Returning
// on the export error before reporting it made a target serving partly-garbage
// exposition to an unhealthy collector move
// kubescrape_scrapes_total{outcome="error"} while
// kubescrape_scrape_malformed_total — the metric naming the CAUSE — stayed
// flat, and the protobuf front (which reports from a defer) disagreed with the
// text front on identical input.
func TestMalformedReportedWhenTheExportFails(t *testing.T) {
	body := "# TYPE rpc summary\n" + // the summary sample has no quantile: converter-malformed
		"rpc 5\n" +
		"bad{ 1\n" + // parser-malformed
		"ok_metric 1\n" // something to export, so the failing export is reached
	s := New(Config{Node: "n1", Interval: time.Minute, Exporter: rejectingExporter{}, StartTime: time.Now()})

	before := obs.ScrapeMalformed.WithLabelValues(pipelineTargets).Value()
	cb := newBatcher(func(pcommon.Resource) {}, time.Now(), time.Now())
	if _, err := s.parseAndExport(context.Background(), strings.NewReader(body), false, false, cb, pipelineTargets, "t"); err == nil {
		t.Fatal("want the export error")
	}
	if got := obs.ScrapeMalformed.WithLabelValues(pipelineTargets).Value() - before; got != 2 {
		t.Fatalf("malformed counted = %v, want 2 (one parser line, one converter sample)", got)
	}
}

// A broken exemplar suffix costs the sample nothing, so it must not move the
// data-loss signal — and it must move SOMETHING, or a target emitting invalid
// exemplars is indistinguishable from one emitting none. Requesting exemplars
// is also what decides whether anything is looked at: with the flag off the
// suffix is not parsed and neither counter moves.
func TestMalformedExemplarsCountedApartFromMalformedSamples(t *testing.T) {
	// OpenMetrics, since exemplars are only parsed there.
	body := "ok_metric 1 # {trace_id=\"abc\"} 0.5\n" +
		"broken_metric 2 # {trace_id=\"abc\"} notafloat\n" +
		"# EOF\n"

	for _, withExemplars := range []bool{true, false} {
		exp := &captureExporter{}
		s := New(Config{Node: "n1", Interval: time.Minute, Exporter: exp, StartTime: time.Now()})
		beforeEx := obs.ScrapeExemplarsMalformed.WithLabelValues(pipelineTargets).Value()
		beforeMalformed := obs.ScrapeMalformed.WithLabelValues(pipelineTargets).Value()

		cb := newBatcher(func(pcommon.Resource) {}, time.Now(), time.Now())
		samples, err := s.parseAndExport(context.Background(), strings.NewReader(body), true, withExemplars, cb, pipelineTargets, "t")
		if err != nil {
			t.Fatalf("exemplars=%v: %v", withExemplars, err)
		}
		if samples != 2 || exp.points() != 2 {
			t.Fatalf("exemplars=%v: parsed %d samples, exported %d points, want 2 and 2 — the sample must survive its exemplar",
				withExemplars, samples, exp.points())
		}
		if got := obs.ScrapeMalformed.WithLabelValues(pipelineTargets).Value() - beforeMalformed; got != 0 {
			t.Fatalf("exemplars=%v: malformed samples counted = %v, want 0 — nothing was dropped", withExemplars, got)
		}
		want := float64(1)
		if !withExemplars {
			want = 0
		}
		if got := obs.ScrapeExemplarsMalformed.WithLabelValues(pipelineTargets).Value() - beforeEx; got != want {
			t.Fatalf("exemplars=%v: malformed exemplars counted = %v, want %v", withExemplars, got, want)
		}
	}
}

// The metadata cache's expiry sweep can never bound it: a splitter enriching a
// 12k-pod cluster inserts every entry inside one TTL window, so above the cap
// each insert re-swept a growing map, deleted nothing, and did it while holding
// the mutex the concurrent scrape goroutines share. The cap must be real (a
// low-water trim) and the sweep must be on a cadence rather than per insert.
func TestPodCacheIsBoundedAndSweptOnACadence(t *testing.T) {
	s := New(Config{Node: "n1", Interval: time.Minute, Exporter: &captureExporter{}, StartTime: time.Now()})
	fresh := time.Now()

	// Every entry fetched inside the TTL window: nothing is expired, so only a
	// size trim can bound the map.
	for i := range podCacheMaxEntries + 4000 {
		s.objects.cachePut(fmt.Sprintf("n\x00ns/pod-%d", i), podCacheEntry{fetched: fresh})
	}
	s.objects.cacheMu.Lock()
	n := len(s.objects.cache)
	s.objects.cacheMu.Unlock()
	if n > podCacheMaxEntries {
		t.Fatalf("cache holds %d entries with a cap of %d: expiry alone is not a bound", n, podCacheMaxEntries)
	}

	// An expired entry survives an insert inside the sweep cadence...
	s.objects.cachePut("stale", podCacheEntry{fetched: fresh.Add(-2 * podMetaCacheTTL)})
	s.objects.cacheMu.Lock()
	s.objects.cacheSwept = time.Now()
	s.objects.cacheMu.Unlock()
	s.objects.cachePut("n\x00ns/probe-1", podCacheEntry{fetched: fresh})
	s.objects.cacheMu.Lock()
	_, held := s.objects.cache["stale"]
	s.objects.cacheMu.Unlock()
	if !held {
		t.Fatal("an insert inside the sweep cadence swept the whole map: the O(n) pass is not amortized")
	}

	// ...and is gone once the cadence has elapsed.
	s.objects.cacheMu.Lock()
	s.objects.cacheSwept = time.Now().Add(-2 * podCacheSweepEvery)
	s.objects.cacheMu.Unlock()
	s.objects.cachePut("n\x00ns/probe-2", podCacheEntry{fetched: fresh})
	s.objects.cacheMu.Lock()
	_, held = s.objects.cache["stale"]
	s.objects.cacheMu.Unlock()
	if held {
		t.Fatal("the periodic sweep never ran: expired entries are retained until the cap is crossed")
	}
}

// A target's broken exposition does not change between cycles, so the per-scrape
// complaints must log once and let the counters carry the ongoing signal —
// otherwise one target warns on every scrape for the process' life. Deduped by
// the CONFIGURATION that produced the target (warnTarget), so a pod restart
// neither re-fires them nor leaks a dedupe-table entry.
func TestPerScrapeComplaintsAreDedupedPerTarget(t *testing.T) {
	h := &countingHandler{}
	s := New(Config{Node: "n1", Interval: time.Minute, Exporter: &captureExporter{}, StartTime: time.Now(), Logger: slog.New(h)})
	tgt := testTarget("http://10.4.0.1:9090/metrics")
	tgt.Source, tgt.Monitor = "servicemonitor", "monitoring/api"

	beforeEx := obs.ScrapeExemplarsMalformed.WithLabelValues(pipelineTargets).Value()
	beforeMalformed := obs.ScrapeMalformed.WithLabelValues(pipelineTargets).Value()
	const cycles = 5
	for i := range cycles {
		// One session per scrape, and a new pod IP every time: only the monitor
		// endpoint is stable, which is exactly what the operator would edit.
		url := fmt.Sprintf("http://10.4.0.%d:9090/metrics", i)
		cb := newBatcher(func(pcommon.Resource) {}, time.Now(), time.Now())
		ss := s.newScrapeSession(context.Background(), cb, pipelineTargets, url, warnTarget(tgt), nil, false)
		ss.reportBadExemplars(2)
		ss.reportMalformed("scrape had malformed lines", 3, nil)
	}
	if h.n != 2 {
		t.Fatalf("logged %d warnings over %d scrapes of one target, want 2 (one per distinct complaint)", h.n, cycles)
	}
	if s.warned == nil || s.warned.Len() != 2 {
		t.Errorf("dedupe table holds %d keys, want 2: it grows per scrape", s.warned.Len())
	}
	if got := obs.ScrapeExemplarsMalformed.WithLabelValues(pipelineTargets).Value() - beforeEx; got != 2*cycles {
		t.Errorf("malformed exemplars counted = %v, want %v: the counter is the ongoing signal", got, 2*cycles)
	}
	if got := obs.ScrapeMalformed.WithLabelValues(pipelineTargets).Value() - beforeMalformed; got != 3*cycles {
		t.Errorf("malformed samples counted = %v, want %v: the counter is the ongoing signal", got, 3*cycles)
	}
}

// recreatedPodSource answers for web-0 under whichever uid it currently holds:
// a StatefulSet pod deleted and recreated under its old name.
type recreatedPodSource struct {
	fakeMetaSource
	uid atomic.Value // string
}

func (r *recreatedPodSource) PodByName(_ context.Context, namespace, name string) (*kubemeta.Pod, error) {
	r.podCalls.Add(1)
	if namespace != "ns1" || name != "web-0" {
		return nil, notFound()
	}
	p := pod1Meta
	p.Name, p.UID = "web-0", r.uid.Load().(string)
	p.Owners = []kubemeta.Owner{{Kind: "StatefulSet", Name: "web"}}
	return &p, nil
}

// The by-name pod cache was keyed by namespace/name alone. After a same-name
// recreation the still-fresh entry for the PREDECESSOR was served, refused by
// podAnswersFor, and the new incarnation went out unresolved — service.name
// "web-0" rather than "web" — for up to podMetaCacheTTL, without the metadata
// service (which would have placed it) ever being asked.
func TestRecreatedPodIsAskedAboutAgainNotRefusedFromTheCache(t *testing.T) {
	const uidA, uidB = "aaaaaaaa-0000-0000-0000-000000000001", "aaaaaaaa-0000-0000-0000-000000000002"
	src := &recreatedPodSource{}
	src.uid.Store(uidA)
	s := New(Config{
		Node: "node1", Interval: time.Hour, Timeout: time.Second,
		Targets: staticTargets{}, Exporter: &captureExporter{},
		Kubelet: KubeletConfig{Meta: src},
	})
	ctx := context.Background()
	if actx, resolved, _ := s.objects.resolveContext(ctx, "", "ns1", "web-0", uidA, ""); !resolved || actx.Pod.UID != uidA {
		t.Fatalf("the first incarnation did not resolve (resolved=%v)", resolved)
	}

	src.uid.Store(uidB) // deleted and recreated under the same name
	actx, resolved, _ := s.objects.resolveContext(ctx, "", "ns1", "web-0", uidB, "")
	if !resolved || actx.Pod == nil || actx.Pod.UID != uidB {
		t.Fatalf("the new incarnation did not resolve (resolved=%v): it was refused from its predecessor's cache entry", resolved)
	}
	if got := src.podCalls.Load(); got != 2 {
		t.Errorf("PodByName calls = %d, want 2 (one per incarnation)", got)
	}
	// Each incarnation is still cached: asking again issues nothing.
	s.objects.resolveContext(ctx, "", "ns1", "web-0", uidB, "")
	if got := src.podCalls.Load(); got != 2 {
		t.Errorf("PodByName calls = %d after a repeat, want 2 (the answer is cached per uid)", got)
	}
}

// A containerMeta cache HIT serves the cached pod and container themselves, as
// podMeta serves its cached pod. It used to copy both into a fresh
// ContainerMetadata only for resolveContext to take the two fields' addresses
// again: two allocations per container resource per chunk, and per container
// per cgroupstats export, defending nothing — a Pod's maps and slices were
// shared by the copy anyway, and nothing writes through either pointer.
func TestContainerMetaHitServesTheCachedValues(t *testing.T) {
	src := &fakeMetaSource{}
	s := newKubeletScraper(t, "http://unused", src, &captureExporter{}, false)
	ctx := context.Background()
	pod, ctr, answered := s.objects.containerMeta(ctx, appCID, nil)
	if pod == nil || ctr == nil || !answered {
		t.Fatalf("the container did not resolve (pod=%v container=%v answered=%v)", pod, ctr, answered)
	}
	pod2, ctr2, _ := s.objects.containerMeta(ctx, appCID, nil)
	if got := src.containerCalls.Load(); got != 1 {
		t.Fatalf("Container calls = %d, want 1: the second lookup was not a cache hit", got)
	}
	if pod2 != pod || ctr2 != ctr {
		t.Error("a cache hit returned a copy of the cached pod/container instead of the cached values")
	}
	if testrace.Enabled {
		return // -race perturbs allocation counts; the identity check above still ran
	}
	// The one allocation left is the cache key's concatenation.
	if got := testing.AllocsPerRun(200, func() { s.objects.containerMeta(ctx, appCID, nil) }); got > 1 {
		t.Errorf("a containerMeta cache hit costs %v allocs, want at most 1 (the key)", got)
	}
}

// cycle() runs the kubelet scrapes concurrently (cadvisor, /metrics and
// /stats/summary, spawned back to back on one schedule) over an HTTP/1.1
// transport, so each needs its own connection. A pool of ONE idle connection
// closed the others after every cycle and re-dialled them — a fresh TCP+TLS
// handshake per extra scrape per interval against the kubelet (21 connections
// over 10 cycles of 3, measured, where 3 is the steady state).
func TestKubeletTransportKeepsAnIdleConnectionPerConcurrentScrape(t *testing.T) {
	c := newKubeletHTTPClient(KubeletConfig{InsecureTLS: true}, time.Second)
	tr, ok := c.Transport.(*http.Transport)
	if !ok {
		t.Fatalf("the kubelet client's transport is a %T", c.Transport)
	}
	if tr.MaxIdleConnsPerHost < len(kubeletDueKeys) {
		t.Fatalf("MaxIdleConnsPerHost = %d, want at least %d (one per kubelet scrape a cycle may run at once)", tr.MaxIdleConnsPerHost, len(kubeletDueKeys))
	}
}

// TestSplitBatcherRoutingIsAllocationFree's sibling: a cadvisor exposition is
// family-major too, so consecutive rows describe different containers and the
// path that runs is a last-seen miss and a map hit. Parsing the row's identity
// off its labels is part of it, once per sample.
func TestCadvisorBatcherRoutingIsAllocationFree(t *testing.T) {
	if testrace.Enabled {
		t.Skip("-race perturbs allocation counts")
	}
	s := newKubeletScraper(t, "http://unused", &fakeMetaSource{}, &captureExporter{}, false)
	cb := newCadvisorBatcher(context.Background(), s, time.Unix(2, 0))
	rows := [2][]Label{}
	for i := range rows {
		cid := fmt.Sprintf("%064x", i+1)
		rows[i] = []Label{
			{Name: "container", Value: "app"},
			{Name: "id", Value: "/kubepods.slice/kubepods-burstable.slice/kubepods-burstable-pod0a1b2c3d_1111_2222_3333_444455556666.slice/cri-containerd-" + cid + ".scope"},
			{Name: "image", Value: "registry.example.com/payments/api:v1"},
			{Name: "name", Value: cid},
			{Name: "namespace", Value: "prod-payments"},
			{Name: "pod", Value: "payments-6f7b9c"},
		}
	}
	monotonic := true
	route := func(i int) {
		cb.metric(cb.identityOf(rows[i%2]), "container_cpu_usage_seconds_total", metricMeta{},
			func(m pmetric.Metric) { shapeNumber(m, monotonic) })
	}
	route(0)
	route(1)
	if len(cb.scopes) != 2 {
		t.Fatalf("the two rows made %d resources, want 2: the fixture does not alternate", len(cb.scopes))
	}
	i := 0
	if allocs := testing.AllocsPerRun(200, func() { route(i); i++ }); allocs != 0 {
		t.Fatalf("routing an already-known container allocates %v times, want 0: the resource or metric key is being materialized per row, or metric() lets its per-point shape closure escape", allocs)
	}
}
