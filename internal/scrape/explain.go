// SPDX-License-Identifier: MIT

package scrape

// The wording of the target derivation's decisions, for /v1/explain. Nothing here
// decides anything: these functions render the codes targets.go returns or
// records (portTrace, doorRefusal, endpointRefusal, unscrapeable). A second copy
// of a rule here could explain decisions the server does not make.

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/JohanLindvall/kubescrape/internal/servicemonitors"
	"github.com/JohanLindvall/kubescrape/internal/services"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// PortVerdict explains one port entry (an annotation entry, a declared container
// port or a Service port) and the pod ports it resolves to. An empty Ports means
// it yields no target; Note says why, or carries a caveat.
type PortVerdict struct {
	Entry string  `json:"entry"`
	Ports []int32 `json:"ports,omitempty"`
	Note  string  `json:"note,omitempty"`
}

// CeilingNote words an entry or endpoint the per-pod target ceiling refuses. It
// is exported because only the server's accumulator knows which ones.
func CeilingNote(subject string) string {
	return fmt.Sprintf("%s is over the per-pod ceiling of %d targets and is NOT scraped", subject, MaxPortsPerPod)
}

// SizeCeilingNote words a refusal by MaxTargetBytesPerPod, whose remedy differs
// from CeilingNote's. podBytes is the pod document's measured size; no pod
// content may appear in the note.
func SizeCeilingNote(subject string, podBytes int) string {
	return fmt.Sprintf("%s resolves, but this pod's targets are over the per-pod ceiling of %d bytes and it is "+
		"NOT scraped: every target carries a copy of the pod document, which measures %d bytes here (its labels "+
		"and annotations dominate). The first target of a pod is always served — this ceiling bounds the "+
		"MULTIPLIER, so shrinking the pod's annotations, or splitting its ports across workloads, restores the rest",
		subject, MaxTargetBytesPerPod, podBytes)
}

// MergedRelabelCeilingNote is a suffix to the merge note, for an endpoint whose
// metricRelabelings were only partly folded in.
func MergedRelabelCeilingNote() string {
	return fmt.Sprintf("; its metricRelabelings are only PARTLY applied — the merged chain for this URL is at "+
		"the per-target ceiling of %d rules / %d bytes / %d cost units, and the refused rules filter nothing",
		MaxRelabelChainRules, MaxRelabelChainBytes, MaxRelabelChainCost)
}

// MergedContributorCeilingNote is a suffix to the merge note, for an endpoint
// whose monitor could not be added to the target's contributor list.
func MergedContributorCeilingNote() string {
	return fmt.Sprintf("; its configuration merged, but the monitor is NOT listed among this target's "+
		"contributors — the list is at the per-target ceiling of %d monitors (attribution only; the "+
		"scrape is unaffected)", MaxContributorsPerTarget)
}

// pathRefusedNote words a door whose prometheus.io/path is over
// MaxTargetPathBytes.
func pathRefusedNote(n int) string {
	return fmt.Sprintf("the %s annotation is %d bytes, over the ceiling of %d, so NO target is served from this door — "+
		"a scrape path is copied into the URL of every target the door produces and into the node-targets document on "+
		"every agent poll. It is refused rather than truncated or defaulted: both of those would silently scrape a "+
		"URL the annotation does not name", AnnotationPath, n, MaxTargetPathBytes)
}

// MonitorEndpointNote says why a ServiceMonitor endpoint resolves to no target on
// a pod, or returns "" when it resolves. Reasons come in the order to fix them:
// a refused field, then a port or path that resolves on no pod, then the pod
// being excluded.
func MonitorEndpointNote(pod kubemeta.Pod, svc *services.Service, ep servicemonitors.Endpoint) string {
	return endpointNote(monitorEndpoint(pod, svc, ep).refused, ep,
		"endpoint resolves to no pod port (port must name a Service port, targetPort a number or declared container-port name; an endpoint naming neither resolves to nothing)")
}

// PodMonitorEndpointNote is MonitorEndpointNote for a PodMonitor endpoint, whose
// port names a container port.
func PodMonitorEndpointNote(pod kubemeta.Pod, ep servicemonitors.Endpoint) string {
	return endpointNote(podMonitorEndpoint(pod, ep).refused, ep,
		"endpoint resolves to no pod port (port must name a declared container port; targetPort a number or declared name)")
}

func endpointNote(refused endpointRefusal, ep servicemonitors.Endpoint, portWording string) string {
	var why string
	switch {
	case refused&endpointFieldsRefused != 0:
		return refusedEndpointNote(ep)
	case refused&endpointNoPort != 0:
		why = portWording
	case refused&endpointPathTooLong != 0:
		// servicemonitors already refuses a longer path at parse time.
		why = fmt.Sprintf("endpoint path is %d bytes, over the ceiling of %d, so it yields NO target", len(ep.Path), MaxTargetPathBytes)
	}
	switch {
	case refused&endpointPodExcluded == 0:
		return why
	case why == "":
		return notScrapeableNote("this endpoint")
	}
	return why + "; the pod is also excluded from scraping (see notScrapeableWhy)"
}

// notOptedInNote words an entry that would resolve through a door that is not
// opted in: a user who set prometheus.io/port but forgot prometheus.io/scrape
// still sees what it would resolve to. door names the door.
func notOptedInNote(subject, door string) string {
	return fmt.Sprintf("%s would resolve, but %s carries no %s=\"true\" annotation, so this door yields NO target; "+
		"a ServiceMonitor or PodMonitor selecting the pod is the other way in", subject, door, AnnotationScrape)
}

// repeatNote adds the count of repeated annotation entries to their first
// verdict. One verdict per repeat would let a tenant-authored list grow the
// document of an unauthenticated route.
func repeatNote(note string, repeats int) string {
	suffix := fmt.Sprintf("the entry is repeated %d more time(s) in the annotation; a repeat adds no target", repeats)
	if note == "" {
		return suffix
	}
	return note + "; " + suffix
}

// notScrapeableNote words an entry or endpoint that resolves but yields no target
// because the pod is excluded.
func notScrapeableNote(subject string) string {
	return fmt.Sprintf("%s resolves, but the pod itself is excluded from scraping, so it yields NO target; "+
		"see notScrapeableWhy", subject)
}

// retractRefusedDoor applies the whole-door gates (the pod not scrapeable, the
// door not opted in) to a door's verdicts. The pod-level reason wins when both
// apply. door names the door.
func retractRefusedDoor(pod kubemeta.Pod, refused doorRefusal, door string, verdicts []PortVerdict) {
	switch {
	case !Scrapeable(pod):
		retractPorts(verdicts, notScrapeableNote)
	case refused&doorNotOptedIn != 0:
		retractPorts(verdicts, func(subject string) string { return notOptedInNote(subject, door) })
	}
}

// retractPorts removes the ports of every resolving entry, since listed ports
// read as scraped, and says why through note. An entry that resolves to nothing
// keeps its own, sharper note.
func retractPorts(verdicts []PortVerdict, note func(subject string) string) {
	for i := range verdicts {
		v := &verdicts[i]
		if len(v.Ports) == 0 {
			continue
		}
		ports := make([]string, 0, len(v.Ports))
		for _, p := range v.Ports {
			ports = append(ports, strconv.Itoa(int(p)))
		}
		v.Ports = nil // omitempty: an empty array reads as "resolves, to nothing"
		v.Note = note("port " + strings.Join(ports, ", "))
	}
}

// refusedEndpointNote explains a refused endpoint by field and reason, never by
// value: values are tenant-sized and, for credential refs, name secrets.
func refusedEndpointNote(ep servicemonitors.Endpoint) string {
	why := strings.Join(ep.RefusalReasons(), ", ")
	if why == "" {
		why = ep.Refused
	}
	return fmt.Sprintf("endpoint field(s) %s cannot be served as the monitor declares them, so this endpoint is "+
		"REFUSED and yields NO target: an oversize string would be copied into every target the endpoint resolves "+
		"to, and a metricRelabelings chain with an invalid regex or a filter that depends on a rule kubescrape does "+
		"not apply would filter differently than it says. It is refused rather than truncated or approximated — a "+
		"shortened path, serverName or credential reference would scrape a different URL, verify a different name or "+
		"present a different credential than the monitor declares", why)
}

// ScrapeableReasons returns one reason per failed condition of Scrapeable, empty
// when the pod is scrapeable.
func ScrapeableReasons(pod kubemeta.Pod) []string {
	u := unscrapeableReasons(&pod)
	if u == 0 {
		return nil
	}
	var reasons []string
	if u&unscrapeableNoIP != 0 {
		reasons = append(reasons, "pod has no IP (not scheduled/started yet, or hostNetwork without a reported address)")
	}
	if u&unscrapeableDeleted != 0 {
		reasons = append(reasons, "pod is deleted (resolvable via its tombstone, but never a target)")
	}
	if u&unscrapeableTerminating != 0 {
		reasons = append(reasons, "pod is terminating (deletionTimestamp set; it stays phase Running for its whole grace period, but scraping it is up=0 churn)")
	}
	if u&unscrapeableFinished != 0 {
		reasons = append(reasons, fmt.Sprintf("pod phase %s is finished", pod.Phase))
	}
	return reasons
}

// DeclaredPort is one containerPort declaration, for the explain response.
type DeclaredPort struct {
	Container string `json:"container"`
	Name      string `json:"name,omitempty"`
	Port      int32  `json:"port"`
	Protocol  string `json:"protocol,omitempty"`
}

func DeclaredPorts(pod kubemeta.Pod) []DeclaredPort {
	var out []DeclaredPort
	for _, c := range pod.Containers {
		for _, p := range c.Ports {
			out = append(out, DeclaredPort{Container: c.Name, Name: p.Name, Port: p.Port, Protocol: p.Protocol})
		}
	}
	return out
}

// ExplainPodPorts explains what PodTargets does with this pod's ports: one
// verdict per distinct annotation entry or, without an annotation, per declared
// container port. annotated reports which applied.
func ExplainPodPorts(pod kubemeta.Pod) (verdicts []PortVerdict, annotated bool) {
	_, _, refused := annotationDoor(pod.Annotations)
	if refused&doorPathTooLong != 0 {
		return pathRefusedVerdicts(pod.Annotations), true
	}
	ann, annotated := portAnnotation(pod.Annotations)
	var tr portTrace
	podPorts(nil, pod, &tr)
	if annotated && len(tr.steps) == 0 {
		return []PortVerdict{{
			Entry: ann,
			Note:  "annotation is present but contains no entries (commas and whitespace only); a present annotation never falls back to the declared container ports, so it resolves to nothing",
		}}, true
	}
	for _, st := range tr.steps {
		verdicts = append(verdicts, podPortVerdict(pod, st))
	}
	retractRefusedDoor(pod, refused, "the pod", verdicts)
	return verdicts, annotated
}

func pathRefusedVerdicts(annotations map[string]string) []PortVerdict {
	return []PortVerdict{{Entry: AnnotationPath, Note: pathRefusedNote(len(annotations[AnnotationPath]))}}
}

// podPortVerdict words one step of podPorts.
func podPortVerdict(pod kubemeta.Pod, st portStep) PortVerdict {
	v := PortVerdict{Entry: entryLabel(st.entry, st.portName, st.port)}
	switch st.outcome {
	case portServed:
		v.Ports = []int32{st.port}
		v.Note = servedPortNote(pod, st.portName, st.port, podAnnotationRemedy)
		if st.entry == "" {
			v.Note = "declared container port (no prometheus.io/port annotation; every declared TCP port is a target)"
		}
	case portUnresolved:
		if allDigits(st.entry) {
			v.Note = "not a valid port number (1-65535), and an all-digit string can never name a declared port; the entry resolves to nothing"
		} else {
			v.Note = fmt.Sprintf("no container declares a port named %q; the entry resolves to nothing", st.entry)
		}
	case portNotTCP:
		v.Note = fmt.Sprintf("port %d is declared as %s, and a scrape needs TCP, so it is not scraped by default; name it in %s to scrape it anyway", st.port, st.protocol, AnnotationPort)
	case portOutOfRange:
		v.Note = fmt.Sprintf("port %d is outside 1-65535 and resolves to nothing", st.port)
	case portDuplicate:
		v.Note = fmt.Sprintf("port %d already resolved through an earlier entry or declaration; this one adds no target", st.port)
	case portCapped:
		v.Note = CeilingNote("port " + strconv.Itoa(int(st.port)))
	}
	return foldRepeats(v, st)
}

// entryLabel names a port in a verdict: the annotation entry or, without one, the
// declaration's name or number.
func entryLabel(entry, name string, port int32) string {
	if entry == "" {
		entry = name
	}
	if entry == "" {
		entry = strconv.Itoa(int(port))
	}
	return entry
}

// servedPortNote is the caveat for a served port, resolved through a container port name
// or (name == "") by number.
func servedPortNote(pod kubemeta.Pod, name string, port int32, remedy nameRemedy) string {
	switch {
	case name != "":
		return namedPortNote(pod, name, port, remedy)
	case containerDeclaresNumber(pod, port):
		return notTCPNote(pod, port)
	}
	return fmt.Sprintf("no container declares port %d — the target is still served (containerPort declarations are optional), but if nothing listens there the scrape will fail", port)
}

func foldRepeats(v PortVerdict, st portStep) PortVerdict {
	if st.repeats > 0 {
		v.Note = repeatNote(v.Note, st.repeats)
	}
	return v
}

// ExplainServicePorts explains what ServiceTargets does with this pod behind this
// service. annotated reports whether a port annotation narrowed the selection.
func ExplainServicePorts(pod kubemeta.Pod, svc *services.Service) (verdicts []PortVerdict, annotated bool) {
	_, _, refused := annotationDoor(svc.Annotations)
	if refused&doorPathTooLong != 0 {
		return pathRefusedVerdicts(svc.Annotations), true
	}
	ann, annotated := portAnnotation(svc.Annotations)
	var tr portTrace
	// Built even for a door that is not opted in: what it would resolve to is
	// worth listing (notOptedInNote).
	door := closedServiceDoor(svc, &tr)
	door.podPorts(nil, pod, &tr)
	if annotated && len(tr.steps) == 0 {
		return []PortVerdict{{
			Entry: ann,
			Note:  "annotation is present but contains no entries (commas and whitespace only); a present annotation never falls back to the declared service ports, so it selects nothing",
		}}, true
	}
	for _, st := range tr.steps {
		verdicts = append(verdicts, servicePortVerdict(pod, st, &tr))
	}
	retractRefusedDoor(pod, refused, "this Service", verdicts)
	return verdicts, annotated
}

func servicePortVerdict(pod kubemeta.Pod, st portStep, tr *portTrace) PortVerdict {
	sp := st.svcPort
	v := PortVerdict{Entry: entryLabel(st.entry, sp.Name, sp.Port)}
	switch st.outcome {
	case portServed:
		v.Ports = []int32{st.port}
		v.Note = servedPortNote(pod, sp.TargetPortName, st.port, servicePortRemedy)
	case portUnselected:
		v.Note = "no service port has this name or number; the entry resolves to nothing"
	case portReselected:
		v.Note = fmt.Sprintf("names service port %d, already selected by an earlier entry; this entry adds no target", sp.Port)
	case portUnresolved:
		v.Note = fmt.Sprintf("service port %d targets container port name %q, which no container of this pod declares; it resolves to nothing", sp.Port, sp.TargetPortName)
	case portNotTCP:
		what := fmt.Sprintf("service port %d is declared as %s", sp.Port, sp.Protocol)
		if isTCP(sp.Protocol) {
			what = fmt.Sprintf("service port %d targets container port name %q, which no container of this pod declares as TCP", sp.Port, sp.TargetPortName)
		}
		v.Note = fmt.Sprintf("%s, and a scrape needs TCP, so it is not scraped by default; name the service port in this Service's %s to scrape it anyway", what, AnnotationPort)
	case portDuplicate:
		v.Note = fmt.Sprintf("resolves to pod port %d, already claimed by service port %d; this entry adds no target", st.port, tr.servedBy(st.port).svcPort.Port)
	case portCapped:
		v.Note = CeilingNote("this entry")
	}
	return foldRepeats(v, st)
}

// nameRemedy is the path a duplicated port name was resolved through, which
// decides how the other declarations can be reached.
type nameRemedy int

const (
	// podAnnotationRemedy: the pod's prometheus.io/port named the port.
	podAnnotationRemedy nameRemedy = iota
	// servicePortRemedy: a Service port's named targetPort did. The fix belongs
	// in the Service: the pod annotation is a different discovery path.
	servicePortRemedy
)

// namedPortNote is the caveat for a port that resolved by name, empty when the
// name is declared once and as TCP.
func namedPortNote(pod kubemeta.Pod, name string, resolved int32, remedy nameRemedy) string {
	total, tcp := containerPortDeclarations(pod, name)
	if total < 2 {
		return notTCPNote(pod, resolved)
	}
	fix := "Name the ports by number in prometheus.io/port to scrape the others"
	if remedy == servicePortRemedy {
		fix = "A named targetPort can only ever reach this one declaration; give the Service a second port whose targetPort is another declaration's NUMBER to scrape it"
	}
	if tcp < 2 {
		fix = "There is nothing else to scrape under this name: the other declarations are not TCP"
	}
	// Whether Kubernetes' podutil.FindPort gives a TCP Service port the same
	// answer; see namedPort.
	d, _ := namedPort(pod, name)
	var agrees string
	switch {
	case !d.tcp:
		agrees = "; no container declares it as TCP, so a TCP Service port targeting this name has no endpoint in Kubernetes, and a scrape will fail unless something listens on TCP there"
	case d.regular:
		agrees = ", which is what a Service's named targetPort, a monitor endpoint and the EndpointSlice controller all resolve to"
	default:
		agrees = "; no REGULAR container declares this name as TCP, and Kubernetes then resolves a named targetPort only to a native sidecar (since v1.32), never to an ordinary init or ephemeral container"
	}
	return fmt.Sprintf("%d containers declare a port named %q; port %d resolves — the resolver prefers a TCP declaration, then a REGULAR container's declaration over an init/sidecar or ephemeral one, and then takes the first%s. %s", total, name, resolved, agrees, fix)
}

// containerPortDeclarations counts how many containers declare a port under this
// name, and how many of them as TCP.
func containerPortDeclarations(pod kubemeta.Pod, name string) (total, tcp int) {
	for _, c := range pod.Containers {
		for _, p := range c.Ports {
			if p.Name != name {
				continue
			}
			total++
			if isTCP(p.Protocol) {
				tcp++
			}
		}
	}
	return total, tcp
}

// notTCPNote is the caveat for a port that containers declare, but not as TCP. It
// is served because it was asked for explicitly, or by a TCP Service port's number.
func notTCPNote(pod kubemeta.Pod, n int32) string {
	for _, c := range pod.Containers {
		for _, p := range c.Ports {
			if p.Port == n && isTCP(p.Protocol) {
				return ""
			}
		}
	}
	return fmt.Sprintf("port %d is declared, but no container declares it as TCP — the target is still served, but the scrape will fail unless something listens on TCP there", n)
}

// containerDeclaresNumber reports whether any container declares this port
// number. Informational: numeric resolution never requires it.
func containerDeclaresNumber(pod kubemeta.Pod, n int32) bool {
	for _, c := range pod.Containers {
		for _, p := range c.Ports {
			if p.Port == n {
				return true
			}
		}
	}
	return false
}

func allDigits(s string) bool {
	for _, r := range s {
		if r < '0' || r > '9' {
			return false
		}
	}
	return len(s) > 0
}
