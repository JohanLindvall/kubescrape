// SPDX-License-Identifier: MIT

package scrape

import (
	"math/rand/v2"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/JohanLindvall/kubescrape/internal/cli"
	"github.com/JohanLindvall/kubescrape/internal/servicemonitors"
	"github.com/JohanLindvall/kubescrape/internal/services"
	"github.com/JohanLindvall/kubescrape/internal/testrace"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// strconvParsePort defines the entries parsePort must accept.
func strconvParsePort(entry string) (int32, bool) {
	n, err := strconv.ParseInt(entry, 10, 32)
	if err != nil || n < 1 || n > 65535 {
		return 0, false
	}
	return int32(n), true
}

// parsePortEdgeCases are where a hand-written reader is likeliest to differ
// from strconv.
var parsePortEdgeCases = []string{
	"", "+", "-", "++80", "+-80", "-+80", "80", "+80", "-80", "-0", "+0", "0",
	"00", "000080", "+000080", "1", "65535", "65536", "065535", "99999",
	"2147483647", "2147483648", "-2147483648", "99999999999999999999",
	"0x50", "0X50", "0o120", "0b1010000", "8_0", "80 ", " 80", "8 0", "80\t",
	"８０", "٨٠", "metrics", "http-metrics", "80a", "a80", "1e3", "80.0",
	strings.Repeat("0", 4096) + "80", strings.Repeat("9", 4096),
}

// parsePort is hand-written so a rejected entry does not allocate. The accepted
// set must stay strconv's: "+80" and "000080" are valid ports.
func TestParsePortAgreesWithStrconv(t *testing.T) {
	for _, in := range parsePortEdgeCases {
		gotN, gotOK := parsePort(in)
		wantN, wantOK := strconvParsePort(in)
		if gotN != wantN || gotOK != wantOK {
			t.Errorf("parsePort(%q) = (%d, %v), strconv says (%d, %v)", clipForLog(in), gotN, gotOK, wantN, wantOK)
		}
	}
	for n := -2; n <= 70000; n++ {
		in := strconv.Itoa(n)
		if gotN, gotOK := parsePort(in); gotOK != (n >= 1 && n <= 65535) || (gotOK && gotN != int32(n)) {
			t.Fatalf("parsePort(%q) = (%d, %v)", in, gotN, gotOK)
		}
	}
}

func FuzzParsePortAgreesWithStrconv(f *testing.F) {
	for _, in := range parsePortEdgeCases {
		f.Add(in)
	}
	f.Fuzz(func(t *testing.T, in string) {
		gotN, gotOK := parsePort(in)
		wantN, wantOK := strconvParsePort(in)
		if gotN != wantN || gotOK != wantOK {
			t.Fatalf("parsePort(%q) = (%d, %v), strconv says (%d, %v)", in, gotN, gotOK, wantN, wantOK)
		}
	})
}

// A rejected entry is the common case (every named entry is one), so it must
// not allocate. The sinks keep the results live, so the calls are not
// eliminated.
var (
	portSink   int32
	portOKSink bool
)

func TestParsePortRejectionIsAllocationFree(t *testing.T) {
	if testrace.Enabled {
		t.Skip("allocation counts are meaningless under -race")
	}
	for _, in := range []string{"metrics", "x", "80a", "99999999", "-80", "80"} {
		if n := testing.AllocsPerRun(100, func() { portSink, portOKSink = parsePort(in) }); n != 0 {
			t.Errorf("parsePort(%q) allocates %.0f times, want 0", in, n)
		}
	}
}

func clipForLog(s string) string {
	if len(s) > 32 {
		return s[:32] + "..."
	}
	return s
}

// The derivation reads lazily with listEntries, explain uses cli.SplitList;
// they must yield the same entries.
func TestListEntriesMatchesSplitList(t *testing.T) {
	for _, in := range []string{
		"", ",", " , ,", "a", "a,b", " a , b ", "a,,b", ",a,", "a, ,b", "\ta\t,\nb\n",
		"8," + strings.Repeat("8,", 100), "metrics, 9090 ,http",
	} {
		got := slices.Collect(listEntries(in))
		want := cli.SplitList(in)
		if len(got) != len(want) || (len(got) > 0 && !reflect.DeepEqual(got, want)) {
			t.Errorf("listEntries(%q) = %q, cli.SplitList = %q", in, got, want)
		}
	}
	// The derivation stops early at its ceiling.
	n := 0
	for range listEntries("a,b,c,d") {
		if n++; n == 2 {
			break
		}
	}
	if n != 2 {
		t.Errorf("listEntries kept yielding after the consumer stopped: %d", n)
	}
}

// nestedLoopSelection is the reference selection: every (entry, port) match in
// entry order, repeats included. selectServicePorts must equal it with each
// port's repeats removed, first occurrence kept.
func nestedLoopSelection(svc *services.Service) []int {
	var out []int
	for _, entry := range cli.SplitList(svc.Annotations[AnnotationPort]) {
		n, numeric := strconvParsePort(entry)
		for i, sp := range svc.Ports {
			if sp.Name == entry || (numeric && sp.Port == n) {
				out = append(out, i)
			}
		}
	}
	return out
}

// nestedLoopServiceTargets is the reference for ServiceTargets, order included.
func nestedLoopServiceTargets(pod kubemeta.Pod, svc *services.Service) []kubemeta.ScrapeTarget {
	if svc.Annotations[AnnotationScrape] != "true" || !Scrapeable(pod) {
		return nil
	}
	scheme, path, refused := annotationDoor(svc.Annotations)
	if refused != 0 {
		return nil
	}
	selection := svc.Ports
	if ann := svc.Annotations[AnnotationPort]; strings.TrimSpace(ann) != "" {
		selection = nil
		for _, i := range nestedLoopSelection(svc) {
			selection = append(selection, svc.Ports[i])
		}
	}
	info := serviceInfo(svc)
	var targets []kubemeta.ScrapeTarget
	seen := map[int32]struct{}{}
	for _, sp := range selection {
		if len(targets) >= MaxPortsPerPod {
			break
		}
		port, ok := targetPodPort(pod, sp)
		if !ok {
			continue
		}
		if _, dup := seen[port]; dup {
			continue
		}
		seen[port] = struct{}{}
		t := makeTarget(pod, scheme, path, port)
		t.Source = "service"
		t.Service = info
		targets = append(targets, t)
	}
	return targets
}

// randomSelectionCase draws from a small alphabet so names and numbers collide
// often, with port counts on both sides of indexServicePortsOver so the scan
// and the index both run.
func randomSelectionCase(r *rand.Rand) (kubemeta.Pod, *services.Service) {
	names := []string{"", "a", "b", "http", "metrics", "80", "0x50"}
	numbers := []int32{1, 80, 443, 8080, 9090, 65535}
	containerNames := []string{"metrics", "http", "a", "zz"}

	pod := basePod()
	pod.Containers = []kubemeta.Container{{Name: "app"}}
	for range r.IntN(6) {
		pod.Containers[0].Ports = append(pod.Containers[0].Ports, kubemeta.ContainerPort{
			Name: containerNames[r.IntN(len(containerNames))], Port: numbers[r.IntN(len(numbers))],
		})
	}

	svc := baseService()
	svc.Ports = nil
	nports := r.IntN(3 * indexServicePortsOver)
	for range nports {
		sp := services.Port{Name: names[r.IntN(len(names))], Port: numbers[r.IntN(len(numbers))]}
		switch r.IntN(3) {
		case 0:
			sp.TargetPortName = containerNames[r.IntN(len(containerNames))]
		case 1:
			sp.TargetPortNum = numbers[r.IntN(len(numbers))]
		}
		svc.Ports = append(svc.Ports, sp)
	}
	entries := []string{"a", "b", "http", "metrics", "80", "+80", "080", "-80", "443", "9090", "x", " ", ""}
	var ann []string
	for range r.IntN(40) {
		ann = append(ann, entries[r.IntN(len(entries))])
	}
	if r.IntN(8) != 0 {
		svc.Annotations[AnnotationPort] = strings.Join(ann, ",")
	}
	return pod, svc
}

// The indexed, deduplicated selection must give the reference's answer, through
// both ServiceTargets and the memoised ServiceDoor the server uses.
func TestServicePortSelectionMatchesTheNestedLoop(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	for i := range 20000 {
		pod, svc := randomSelectionCase(r)

		if ann := svc.Annotations[AnnotationPort]; strings.TrimSpace(ann) != "" {
			var want []services.Port
			picked := map[int]bool{}
			for _, j := range nestedLoopSelection(svc) {
				if !picked[j] {
					picked[j] = true
					want = append(want, svc.Ports[j])
				}
			}
			if got := selectServicePorts(svc, nil); !reflect.DeepEqual(got, want) {
				t.Fatalf("case %d: annotation %q over ports %+v:\n selection %+v\n nested loop (deduped) %+v",
					i, ann, svc.Ports, got, want)
			}
		}

		want := nestedLoopServiceTargets(pod, svc)
		if got := ServiceTargets(pod, svc); !reflect.DeepEqual(got, want) {
			t.Fatalf("case %d: annotation %q over ports %+v:\n ServiceTargets %+v\n nested loop %+v",
				i, svc.Annotations[AnnotationPort], svc.Ports, got, want)
		}
		door := NewServiceDoor(svc)
		if got := door.Targets(pod); !reflect.DeepEqual(got, want) {
			t.Fatalf("case %d: a memoised ServiceDoor serves %+v, ServiceTargets %+v", i, got, want)
		}
	}
}

// hostilePortList is a prometheus.io/port value of about n bytes repeating one
// entry.
func hostilePortList(entry string, n int) string {
	var b strings.Builder
	for b.Len()+len(entry)+1 <= n {
		if b.Len() > 0 {
			b.WriteByte(',')
		}
		b.WriteString(entry)
	}
	return b.String()
}

// The port list is tenant-authored, up to kubemeta.MaxAnnotationValueBytes, and
// walked per (pod, Service) on every derivation. Its cost must follow the
// Service's ports, not the list's entries.
func TestServiceTargetsCostIsBoundedByPortsNotEntries(t *testing.T) {
	if testrace.Enabled {
		t.Skip("allocation counts are meaningless under -race")
	}
	pod := basePod()
	delete(pod.Annotations, AnnotationScrape)
	svcWith := func(ann string) *services.Service {
		svc := baseService()
		svc.Ports = []services.Port{
			{Name: "a", Port: 8, TargetPortNum: 9090},
			{Name: "b", Port: 8, TargetPortNum: 9090},
			{Name: "c", Port: 8, TargetPortNum: 9090},
		}
		svc.Annotations[AnnotationPort] = ann
		return svc
	}
	allocs := func(ann string) float64 {
		svc := svcWith(ann)
		return testing.AllocsPerRun(20, func() { ServiceTargets(pod, svc) })
	}
	baseline := allocs("8")
	if got := len(ServiceTargets(pod, svcWith("8"))); got != 1 {
		t.Fatalf("baseline fixture serves %d targets, want 1", got)
	}
	for _, entry := range []string{"8", "x", "metrics", "99999"} {
		ann := hostilePortList(entry, kubemeta.MaxAnnotationValueBytes)
		if got := allocs(ann); got > baseline {
			t.Errorf("an %d-byte %q list costs %.0f allocs per ServiceTargets call against %.0f for one entry: "+
				"the cost must be bounded by the Service's ports, not the annotation's entries",
				len(ann), entry+","+entry+",...", got, baseline)
		}
	}
	// The pod-annotation door walks the same kind of list.
	podAnn := basePod()
	podAnn.Annotations[AnnotationPort] = "9090"
	one := testing.AllocsPerRun(20, func() { PodTargets(podAnn) })
	for _, entry := range []string{"9090", "x"} {
		p := basePod()
		p.Annotations[AnnotationPort] = hostilePortList(entry, kubemeta.MaxAnnotationValueBytes)
		if got := testing.AllocsPerRun(20, func() { PodTargets(p) }); got > one {
			t.Errorf("a %q pod port list costs %.0f allocs per PodTargets call against %.0f for one entry", entry, got, one)
		}
	}
}

// Explain gives one verdict per distinct entry: one per repeat would let an
// unauthenticated request materialise thousands from a tenant's list.
func TestExplainFoldsRepeatedPortEntries(t *testing.T) {
	pod := basePod()
	pod.Annotations[AnnotationPort] = "9090, metrics,9090,9090,web"
	verdicts, _ := ExplainPodPorts(pod)
	if len(verdicts) != 3 {
		t.Fatalf("pod: %d verdicts for 3 distinct entries: %+v", len(verdicts), verdicts)
	}
	if !strings.Contains(verdicts[0].Note, "repeated 2 more time") {
		t.Errorf("pod: the repeated entry does not say it was folded: %+v", verdicts[0])
	}
	if len(verdicts[0].Ports) != 1 || verdicts[0].Ports[0] != 9090 {
		t.Errorf("pod: folding changed the first verdict's resolution: %+v", verdicts[0])
	}

	svc := baseService()
	svc.Annotations[AnnotationPort] = hostilePortList("metrics", kubemeta.MaxAnnotationValueBytes) + ",web"
	sv, _ := ExplainServicePorts(pod, svc)
	if len(sv) != 2 {
		t.Fatalf("service: %d verdicts for 2 distinct entries: %+v", len(sv), sv)
	}
	if !strings.Contains(sv[0].Note, "a repeat adds no target") || len(sv[0].Ports) == 0 {
		t.Errorf("service: the repeated entry lost its resolution or its fold note: %+v", sv[0])
	}
	if got, want := resolvedPorts(sv), len(ServiceTargets(pod, svc)); got != want {
		t.Errorf("service: explain claims %d resolving ports, the derivation serves %d", got, want)
	}
}

// prometheus-operator admits HTTPS as well as https. Without folding, `scheme:
// HTTPS` would be scraped as plaintext, sending any credential in the clear.
// The annotation door stays case-sensitive.
func TestMonitorSchemeIsCaseInsensitive(t *testing.T) {
	pod := basePod()
	svc := monitorService()
	for _, tc := range []struct{ scheme, want string }{
		{"HTTPS", "https"}, {"Https", "https"}, {"https", "https"},
		{"HTTP", "http"}, {"http", "http"}, {"", "http"}, {"gopher", "http"}, {"HTTPSX", "http"},
	} {
		ep := servicemonitors.Endpoint{Port: "metrics", Scheme: tc.scheme}
		ts := MonitorTargets(pod, svc, "m", ep)
		if len(ts) != 1 || ts[0].Scheme != tc.want || !strings.HasPrefix(ts[0].URL, tc.want+"://") {
			t.Errorf("ServiceMonitor scheme %q: targets %+v, want %s://", tc.scheme, ts, tc.want)
		}
		if url, ok := MonitorTargetURL(pod, svc, ep); !ok || !strings.HasPrefix(url, tc.want+"://") {
			t.Errorf("ServiceMonitor scheme %q: MonitorTargetURL = %q, want %s://", tc.scheme, url, tc.want)
		}
		pts := PodMonitorTargets(pod, "pm", ep)
		if len(pts) != 1 || pts[0].Scheme != tc.want || !strings.HasPrefix(pts[0].URL, tc.want+"://") {
			t.Errorf("PodMonitor scheme %q: targets %+v, want %s://", tc.scheme, pts, tc.want)
		}
		if url, ok := PodMonitorTargetURL(pod, ep); !ok || !strings.HasPrefix(url, tc.want+"://") {
			t.Errorf("PodMonitor scheme %q: PodMonitorTargetURL = %q, want %s://", tc.scheme, url, tc.want)
		}
	}
	p := basePod()
	p.Annotations[AnnotationScheme] = "HTTPS"
	if ts := PodTargets(p); len(ts) == 0 || ts[0].Scheme != "http" {
		t.Errorf("the annotation door changed: prometheus.io/scheme=HTTPS gave %+v", ts)
	}
}

// BenchmarkSelectServicePortsWide matches no entry of a ~4,000-entry list
// against a 1,000-port Service, so nothing cuts the walk short.
func BenchmarkSelectServicePortsWide(b *testing.B) {
	svc := baseService()
	svc.Ports = nil
	for i := range 1000 {
		svc.Ports = append(svc.Ports, services.Port{Name: "p" + strconv.Itoa(i), Port: int32(10000 + i)})
	}
	svc.Annotations[AnnotationPort] = hostilePortList("x", kubemeta.MaxAnnotationValueBytes)
	b.ReportAllocs()
	for b.Loop() {
		selectServicePorts(svc, nil)
	}
}
