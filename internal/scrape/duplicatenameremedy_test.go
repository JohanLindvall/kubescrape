// SPDX-License-Identifier: MIT

package scrape

// The duplicate-name remedy differs by path. A pod annotation can name the
// other declaration by number; for a Service's named targetPort that edit
// changes nothing, since pod-annotation ports are a separate discovery path.

import (
	"strings"
	"testing"
)

func containsNote(note, want string) bool { return strings.Contains(note, want) }

func TestDuplicateNameRemedyFitsThePathThatResolvedIt(t *testing.T) {
	pod := dupPortNamePod()
	svc := dupPortNameService()

	podVerdicts, _ := ExplainPodPorts(pod)
	if len(podVerdicts) != 1 {
		t.Fatalf("pod verdicts = %+v, want one", podVerdicts)
	}
	if want := "Name the ports by number in prometheus.io/port"; !containsNote(podVerdicts[0].Note, want) {
		t.Errorf("pod-annotation note = %q, want the remedy %q", podVerdicts[0].Note, want)
	}

	svcVerdicts, _ := ExplainServicePorts(pod, svc)
	if len(svcVerdicts) != 1 {
		t.Fatalf("service verdicts = %+v, want one", svcVerdicts)
	}
	note := svcVerdicts[0].Note
	if want := "second port whose targetPort is another declaration's NUMBER"; !containsNote(note, want) {
		t.Errorf("service-port note = %q, want the Service-side remedy %q", note, want)
	}
	// No spelling of the pod annotation makes this Service port reach a second
	// declaration.
	if containsNote(note, "prometheus.io/port") {
		t.Errorf("service-port note = %q, want no pod-annotation remedy: it cannot reach a second declaration through this Service", note)
	}
	for _, v := range []string{podVerdicts[0].Note, note} {
		if !containsNote(v, `2 containers declare a port named "dup"`) {
			t.Errorf("note = %q, want it to say the name is declared twice", v)
		}
	}
}

// Whatever the note says, both paths resolve the port the derivation serves.
func TestRemedyDoesNotChangeTheVerdict(t *testing.T) {
	pod := dupPortNamePod()
	svc := dupPortNameService()
	podVerdicts, _ := ExplainPodPorts(pod)
	svcVerdicts, _ := ExplainServicePorts(pod, svc)
	if got, want := resolvedPorts(podVerdicts), len(PodTargets(pod)); got != want {
		t.Errorf("explain resolves %d pod ports, the derivation serves %d targets", got, want)
	}
	if got, want := resolvedPorts(svcVerdicts), len(ServiceTargets(pod, svc)); got != want {
		t.Errorf("explain resolves %d service ports, the derivation serves %d targets", got, want)
	}
}
