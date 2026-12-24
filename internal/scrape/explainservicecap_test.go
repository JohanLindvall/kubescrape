// SPDX-License-Identifier: MIT

package scrape

import (
	"strconv"
	"strings"
	"testing"

	"github.com/JohanLindvall/kubescrape/internal/services"
)

// Explain must stop resolving where ServiceTargets stops, at MaxPortsPerPod, or
// it affirms targets the derivation refused.
func TestExplainServicePortsStopsWhereServiceTargetsStops(t *testing.T) {
	const ports = 20 // comfortably past MaxPortsPerPod

	pod := basePod()
	delete(pod.Annotations, AnnotationScrape) // the Service door alone
	svc := baseService()
	svc.Ports = nil
	for i := range ports {
		n := int32(9000 + i)
		svc.Ports = append(svc.Ports, services.Port{
			Name: "p" + strconv.Itoa(int(n)), Port: n, TargetPortNum: n,
		})
	}

	targets := ServiceTargets(pod, svc)
	if len(targets) != MaxPortsPerPod {
		t.Fatalf("derivation served %d targets from %d service ports; want the ceiling %d",
			len(targets), ports, MaxPortsPerPod)
	}
	verdicts, _ := ExplainServicePorts(pod, svc)
	if len(verdicts) != ports {
		t.Fatalf("want one verdict per service port, got %d", len(verdicts))
	}
	if got := resolvedPorts(verdicts); got != len(targets) {
		t.Errorf("explain claims %d resolving ports, the derivation serves %d: %+v", got, len(targets), verdicts)
	}
	for i := MaxPortsPerPod; i < ports; i++ {
		if !strings.Contains(verdicts[i].Note, "over the per-pod ceiling") {
			t.Errorf("verdict %d (past the ceiling) = %+v, want the ceiling note", i, verdicts[i])
		}
		if strings.Contains(verdicts[i].Note, "still served") {
			t.Errorf("verdict %d claims a refused target is still served: %+v", i, verdicts[i])
		}
	}

	// The derivation stops before resolving, so an entry past the ceiling gets
	// the ceiling's note even if its name would not resolve.
	svc.Ports = append(svc.Ports, services.Port{Name: "late", Port: 9999, TargetPortName: "nosuchport"})
	verdicts, _ = ExplainServicePorts(pod, svc)
	last := verdicts[len(verdicts)-1]
	if !strings.Contains(last.Note, "over the per-pod ceiling") {
		t.Errorf("unresolvable entry past the ceiling = %+v, want the ceiling verdict", last)
	}
}

// Both doors must use the same wording: an operator greps one string.
func TestEveryDoorSpellsACeilingRefusalTheSameWay(t *testing.T) {
	pod := basePod()
	pod.Containers[0].Ports = nil
	var b strings.Builder
	for p := 9000; p < 9000+MaxPortsPerPod+2; p++ {
		if b.Len() > 0 {
			b.WriteByte(',')
		}
		b.WriteString(strconv.Itoa(p))
	}
	pod.Annotations[AnnotationPort] = b.String()
	verdicts, _ := ExplainPodPorts(pod)
	last := verdicts[len(verdicts)-1]
	if want := CeilingNote("port " + strconv.Itoa(9000+MaxPortsPerPod+1)); last.Note != want {
		t.Errorf("pod-annotation ceiling note = %q, want %q", last.Note, want)
	}
	if !strings.Contains(CeilingNote("this endpoint"), "is NOT scraped") {
		t.Errorf("CeilingNote must say the target is not scraped: %q", CeilingNote("this endpoint"))
	}
}

// Both doors must call a port that is already served a duplicate, also past the
// ceiling: raising it would add nothing.
func TestDuplicatePastTheCeilingIsNotCalledCapped(t *testing.T) {
	pod := basePod()
	pod.Containers[0].Ports = nil
	svc := baseService()
	svc.Ports = nil
	var entries []string
	for i := range MaxPortsPerPod + 1 {
		n := int32(9000 + i%MaxPortsPerPod) // the last repeats the first
		svc.Ports = append(svc.Ports, services.Port{Name: "p" + strconv.Itoa(i), Port: int32(80 + i), TargetPortNum: n})
		entries = append(entries, strconv.Itoa(int(n)))
	}
	entries[MaxPortsPerPod] = "+9000" // a repeated entry would be folded into the first
	pod.Annotations[AnnotationPort] = strings.Join(entries, ",")

	podVerdicts, _ := ExplainPodPorts(pod)
	svcVerdicts, _ := ExplainServicePorts(pod, svc)
	for door, verdicts := range map[string][]PortVerdict{"pod": podVerdicts, "service": svcVerdicts} {
		last := verdicts[len(verdicts)-1]
		if strings.Contains(last.Note, "ceiling") || !strings.Contains(last.Note, "already") {
			t.Errorf("%s door: duplicate past the ceiling = %+v, want the duplicate note", door, last)
		}
	}
}
