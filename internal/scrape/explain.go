// SPDX-License-Identifier: MIT

package scrape

// The explain half of the package: the WORDING of the target derivation's
// decisions, for the GET /v1/explain/{ns}/{pod} endpoint. Nothing here decides
// anything. targets.go runs the one derivation and reports why it refused what
// it refused — portTrace for an annotation door's ports, doorRefusal for the
// door, endpointRefusal for a monitor endpoint, unscrapeable for the pod — and
// these functions render those codes. A second copy of a rule here, however
// carefully kept in step, is what used to explain decisions the server does not
// make.

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/JohanLindvall/kubescrape/internal/servicemonitors"
	"github.com/JohanLindvall/kubescrape/internal/services"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// PortVerdict explains one port entry — an entry of a prometheus.io/port
// annotation, a declared container port standing in for a missing annotation,
// or a Service port — and what pod ports it resolves to. An empty Ports means
// the entry yields no target; Note says why (or carries a caveat on a
// resolving entry).
type PortVerdict struct {
	Entry string  `json:"entry"`
	Ports []int32 `json:"ports,omitempty"`
	Note  string  `json:"note,omitempty"`
}

// CeilingNote is the ONE wording for an entry or endpoint the per-pod target
// ceiling refuses, so every door reports a refusal the same way and an operator
// can grep for one string across the whole document.
//
// It is EXPORTED because the ceiling that finally decides binds where targets
// ACCUMULATE (server.targetDedup.add), not at any single door: with a 10-entry
// pod annotation beside a 10-port Service each door is individually under the
// ceiling and the accumulator still refuses four targets, so only the server
// knows which ones. The wording lives here anyway — a second spelling over
// there is exactly the drift this file exists to prevent.
func CeilingNote(subject string) string {
	return fmt.Sprintf("%s is over the per-pod ceiling of %d targets and is NOT scraped", subject, MaxPortsPerPod)
}

// SizeCeilingNote is CeilingNote's sibling for the other per-pod ceiling: the
// entry or endpoint resolved, and the accumulator refused it because this pod's
// targets have reached MaxTargetBytesPerPod rather than MaxPortsPerPod.
//
// The two are spelled apart on purpose. An operator reading "over the per-pod
// ceiling of 16 targets" against a pod serving TWO targets would be sent to
// look for thirteen missing ports that do not exist; the remedy is different
// too (shrink the pod's annotations, or split the workload — not "declare fewer
// ports"). podBytes is the measured size of this pod's document, which is the
// number that explains the refusal, and it is the only pod-derived value on the
// line: a size, never any of the bytes it measures.
func SizeCeilingNote(subject string, podBytes int) string {
	return fmt.Sprintf("%s resolves, but this pod's targets are over the per-pod ceiling of %d bytes and it is "+
		"NOT scraped: every target carries a copy of the pod document, which measures %d bytes here (its labels "+
		"and annotations dominate). The first target of a pod is always served — this ceiling bounds the "+
		"MULTIPLIER, so shrinking the pod's annotations, or splitting its ports across workloads, restores the rest",
		subject, MaxTargetBytesPerPod, podBytes)
}

// MergedRelabelCeilingNote is the ONE wording — a SUFFIX, appended to the merge
// note — for a merged endpoint whose metricRelabelings were only partly folded
// in. It exists for the same reason
// CeilingNote is: the refusal is invisible in the data (a drop rule that was
// not applied fails nothing — the series simply arrive), so the explanation
// has to name it, and it must read identically wherever it is reported.
func MergedRelabelCeilingNote() string {
	return fmt.Sprintf("; its metricRelabelings are only PARTLY applied — the merged chain for this URL is at "+
		"the per-target ceiling of %d rules / %d bytes / %d cost units, and the refused rules filter nothing",
		MaxRelabelChainRules, MaxRelabelChainBytes, MaxRelabelChainCost)
}

// MergedContributorCeilingNote is the ONE wording — a SUFFIX, appended to the
// merge note like MergedRelabelCeilingNote — for a merged endpoint whose
// monitor could not be added to the target's contributor list. Nothing about
// the SCRAPE changed (the endpoint's rules, cadence and auth merged), so this
// is the only place an operator can find out why a monitor that is plainly
// honoured is missing from the `monitors` list of the target it contributed to.
func MergedContributorCeilingNote() string {
	return fmt.Sprintf("; its configuration merged, but the monitor is NOT listed among this target's "+
		"contributors — the list is at the per-target ceiling of %d monitors (attribution only; the "+
		"scrape is unaffected)", MaxContributorsPerTarget)
}

// pathRefusedNote is the ONE wording for a door whose prometheus.io/path is
// over MaxTargetPathBytes. It is a whole-door verdict rather than a per-entry
// one — the path is not per port, so every entry of that door resolves to
// nothing — and it exists because the refusal is otherwise invisible: the pod
// is annotated, its ports are declared, and no target appears.
func pathRefusedNote(n int) string {
	return fmt.Sprintf("the %s annotation is %d bytes, over the ceiling of %d, so NO target is served from this door — "+
		"a scrape path is copied into the URL of every target the door produces and into the node-targets document on "+
		"every agent poll. It is refused rather than truncated or defaulted: both of those would silently scrape a "+
		"URL the annotation does not name", AnnotationPath, n, MaxTargetPathBytes)
}

// MonitorEndpointNote is the ONE wording for a ServiceMonitor endpoint that
// resolves to no target on a pod, and it lives here rather than in the handler
// for the reason the whole file exists: every REASON an endpoint resolves to
// nothing is decided in this package, and a note spelled over there could name
// only the ones the handler happened to know about — which it did, twice.
//
// The reasons are monitorEndpoint's own (endpointRefusal), in the order an
// operator should fix them: a refused field, which blanks everything after it;
// then whatever keeps the endpoint from resolving on ANY pod, the port before
// the path; and only for an endpoint that would resolve, the pod being excluded.
// Empty when the endpoint resolves.
func MonitorEndpointNote(pod kubemeta.Pod, svc *services.Service, ep servicemonitors.Endpoint) string {
	return endpointNote(monitorEndpoint(pod, svc, ep).refused, ep,
		"endpoint resolves to no pod port (port must name a Service port, targetPort a number or declared container-port name; an endpoint naming neither resolves to nothing)")
}

// PodMonitorEndpointNote is MonitorEndpointNote's PodMonitor half: same reasons
// in the same order, different port semantics (a PodMonitor's port names a
// CONTAINER port).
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
		// servicemonitors refuses a longer path at parse time, so this is
		// belt and braces.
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

// notOptedInNote is the ONE wording for an entry that resolves perfectly well
// through a door that is NOT opted in: the pod or the Service carries no
// prometheus.io/scrape="true", and PodTargets/ServiceTargets refuse that door
// before they resolve a single port. door names which one ("the pod", "this
// Service").
//
// The entries of such a door are still worth listing (a user who set
// prometheus.io/port and forgot prometheus.io/scrape needs to see what it WOULD
// resolve to); they must just not claim a target.
func notOptedInNote(subject, door string) string {
	return fmt.Sprintf("%s would resolve, but %s carries no %s=\"true\" annotation, so this door yields NO target; "+
		"a ServiceMonitor or PodMonitor selecting the pod is the other way in", subject, door, AnnotationScrape)
}

// repeatNote is the suffix a folded REPEATED annotation entry adds to its first
// verdict. The derivation resolves a repeat to nothing new — the port it names
// was claimed by its first occurrence — so explain lists one verdict per
// DISTINCT entry and counts the rest here, rather than materialising one
// verdict (and one formatted note) per repeat of a tenant-authored list of up
// to ~4,000 entries on an unauthenticated route.
func repeatNote(note string, repeats int) string {
	suffix := fmt.Sprintf("the entry is repeated %d more time(s) in the annotation; a repeat adds no target", repeats)
	if note == "" {
		return suffix
	}
	return note + "; " + suffix
}

// notScrapeableNote is the ONE wording for an entry or endpoint that resolves
// perfectly well and yields no target anyway, because the POD is excluded.
//
// It names notScrapeableWhy rather than repeating the reasons: those are
// ScrapeableReasons' and they are already at the head, per pod, once.
func notScrapeableNote(subject string) string {
	return fmt.Sprintf("%s resolves, but the pod itself is excluded from scraping, so it yields NO target; "+
		"see notScrapeableWhy", subject)
}

// retractRefusedDoor applies the derivation's whole-door gates to a door's
// verdicts: PodTargets and ServiceTargets resolve no port at all through a door
// that is not opted in, or for a pod that is not Scrapeable, so every entry that
// would resolve loses its `ports` and says why. The pod-level reason wins when
// both apply. door names the door ("the pod", "this Service").
func retractRefusedDoor(pod kubemeta.Pod, refused doorRefusal, door string, verdicts []PortVerdict) {
	switch {
	case !Scrapeable(pod):
		retractPorts(verdicts, notScrapeableNote)
	case refused&doorNotOptedIn != 0:
		retractPorts(verdicts, func(subject string) string { return notOptedInNote(subject, door) })
	}
}

// retractPorts is what both whole-door gates do to a door's verdicts: every
// RESOLVING entry loses its `ports` (listing them is what reads as "this port
// is scraped", exactly as for a ceiling-refused entry) and says why through
// note, and an entry resolving to nothing is left alone — its own note is
// still true and is the sharper answer.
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

// refusedEndpointNote explains a refused endpoint, naming the fields and WHY
// each refused it (servicemonitors.Endpoint.RefusalReasons: a size ceiling, an
// uncompilable relabel regex, or a keep/drop depending on an unapplied mutating
// rule) — never their VALUES, which are the tenant's megabyte and, for the
// credential refs, secret-bearing names.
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

// ScrapeableReasons returns why a pod cannot yield scrape targets — one
// reason per failed condition of Scrapeable, empty when it is scrapeable. It
// renders unscrapeableReasons, the one definition of those conditions, so it
// cannot disagree with Scrapeable.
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
}

// DeclaredPorts lists every containerPort the pod's containers declare.
func DeclaredPorts(pod kubemeta.Pod) []DeclaredPort {
	var out []DeclaredPort
	for _, c := range pod.Containers {
		for _, p := range c.Ports {
			out = append(out, DeclaredPort{Container: c.Name, Name: p.Name, Port: p.Port})
		}
	}
	return out
}

// ExplainPodPorts explains what PodTargets does with this pod's ports: one
// verdict per distinct annotation entry, or — with no (non-blank) annotation —
// one per declared container port. annotated reports which of the two shapes
// applied. The ports it claims are exactly the ones PodTargets serves.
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

// podPortVerdict words one step of podPorts, including the caveat the user
// cannot see from the target list alone: a NUMERIC entry resolves whether or not
// any container declares the port.
func podPortVerdict(pod kubemeta.Pod, st portStep) PortVerdict {
	v := PortVerdict{Entry: st.entry}
	declared := st.entry == ""
	if declared {
		v.Entry = st.portName
		if v.Entry == "" {
			v.Entry = strconv.Itoa(int(st.port))
		}
	}
	switch st.outcome {
	case portServed:
		v.Ports = []int32{st.port}
		switch {
		case declared:
			v.Note = "declared container port (no prometheus.io/port annotation; every declared port is a target)"
		case st.portName != "":
			v.Note = duplicateNameNote(pod, st.portName, st.port, podAnnotationRemedy)
		case !containerDeclaresNumber(pod, st.port):
			v.Note = fmt.Sprintf("no container declares port %d — the target is still served (containerPort declarations are optional), but if nothing listens there the scrape will fail", st.port)
		}
	case portUnresolved:
		if allDigits(st.entry) {
			v.Note = "not a valid port number (1-65535), and an all-digit string can never name a declared port; the entry resolves to nothing"
		} else {
			v.Note = fmt.Sprintf("no container declares a port named %q; the entry resolves to nothing", st.entry)
		}
	case portOutOfRange:
		v.Note = fmt.Sprintf("port %d is outside 1-65535 and resolves to nothing", st.port)
	case portDuplicate:
		v.Note = fmt.Sprintf("port %d already resolved through an earlier entry or declaration; this one adds no target", st.port)
	case portCapped:
		v.Note = CeilingNote("port " + strconv.Itoa(int(st.port)))
	}
	return foldRepeats(v, st)
}

// foldRepeats counts the entries folded into st on its verdict (repeatNote).
func foldRepeats(v PortVerdict, st portStep) PortVerdict {
	if st.repeats > 0 {
		v.Note = repeatNote(v.Note, st.repeats)
	}
	return v
}

// ExplainServicePorts explains what ServiceTargets does with this pod behind
// this service: which service ports its annotation selects and what pod port
// each translates to. annotated reports whether a port annotation narrowed
// the selection. The ports it claims are exactly the ones ServiceTargets serves.
func ExplainServicePorts(pod kubemeta.Pod, svc *services.Service) (verdicts []PortVerdict, annotated bool) {
	_, _, refused := annotationDoor(svc.Annotations)
	if refused&doorPathTooLong != 0 {
		return pathRefusedVerdicts(svc.Annotations), true
	}
	ann, annotated := portAnnotation(svc.Annotations)
	var tr portTrace
	// The door as it would be if it were opted in: what a refused one WOULD
	// resolve to is still worth listing (notOptedInNote).
	door := ServiceDoor{ports: selectServicePorts(svc, &tr)}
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

// servicePortVerdict words one step of the Service door's walk.
func servicePortVerdict(pod kubemeta.Pod, st portStep, tr *portTrace) PortVerdict {
	sp := st.svcPort
	v := PortVerdict{Entry: st.entry}
	if v.Entry == "" {
		v.Entry = sp.Name
		if v.Entry == "" {
			v.Entry = strconv.Itoa(int(sp.Port))
		}
	}
	switch st.outcome {
	case portServed:
		v.Ports = []int32{st.port}
		switch {
		case sp.TargetPortName != "":
			v.Note = duplicateNameNote(pod, sp.TargetPortName, st.port, servicePortRemedy)
		case !containerDeclaresNumber(pod, st.port):
			v.Note = fmt.Sprintf("no container declares port %d — the target is still served, but if nothing listens there the scrape will fail", st.port)
		}
	case portUnselected:
		v.Note = "no service port has this name or number; the entry resolves to nothing"
	case portReselected:
		v.Note = fmt.Sprintf("names service port %d, already selected by an earlier entry; this entry adds no target", sp.Port)
	case portUnresolved:
		v.Note = fmt.Sprintf("service port %d targets container port name %q, which no container of this pod declares; it resolves to nothing", sp.Port, sp.TargetPortName)
	case portDuplicate:
		v.Note = fmt.Sprintf("resolves to pod port %d, already claimed by service port %d; this entry adds no target", st.port, tr.servedBy(st.port).svcPort.Port)
	case portCapped:
		v.Note = CeilingNote("this entry")
	}
	return foldRepeats(v, st)
}

// nameRemedy identifies the path a duplicate-name note is attached to, which
// is what decides the REMEDY: the other declarations are reached differently
// depending on who resolved the name, and a note offering the wrong one sends
// an operator to edit a field that cannot change the outcome.
type nameRemedy int

const (
	// podAnnotationRemedy: the pod's own prometheus.io/port named the port, so
	// the pod's annotation can name the others by number.
	podAnnotationRemedy nameRemedy = iota
	// servicePortRemedy: a SERVICE port's named targetPort resolved the name.
	// Numbers in the pod annotation are a different discovery path entirely
	// (source "pod", not "service"), and they cannot reach a second declaration
	// THROUGH this Service — the fix belongs in the Service.
	servicePortRemedy
)

// duplicateNameNote is the caveat a duplicated container-port name earns on
// every path that resolves one: containerPortByName resolves ONE declaration,
// the target list shows one port, and nothing in it says the pod declares the
// name twice. Empty when the name is declared once, which is the normal case.
func duplicateNameNote(pod kubemeta.Pod, name string, resolved int32, remedy nameRemedy) string {
	n := containerPortDeclarations(pod, name)
	if n < 2 {
		return ""
	}
	fix := "Name the ports by number in prometheus.io/port to scrape the others"
	if remedy == servicePortRemedy {
		// Not "name them by number in the pod annotation": that would be a
		// second, pod-source target rather than this Service's, and it does not
		// exist unless the pod is itself scrape-annotated.
		fix = "A named targetPort can only ever reach this one declaration; give the Service a second port whose targetPort is another declaration's NUMBER to scrape it"
	}
	// Not "the FIRST declaration": the resolver prefers a REGULAR container's
	// over an init/sidecar or ephemeral one, so on the shape this note exists
	// for — a native sidecar declaring the app's port name — the winner is not
	// the first one the pod document lists.
	// The EndpointSlice-controller comparison holds only while a REGULAR
	// container declares the name: podutil.FindPort walks spec.Containers and
	// has no answer at all for a name only an init/sidecar or ephemeral
	// container declares, which is the case this resolver deliberately still
	// answers (see containerPortByName). Claiming the comparison there would be
	// telling an operator their sidecar port is what Kubernetes routes to.
	_, regularHasIt := portByName(pod, name, true)
	var agrees string
	if regularHasIt {
		agrees = ", which is what a Service's named targetPort, a monitor endpoint and the EndpointSlice controller all resolve to"
	} else {
		agrees = "; no REGULAR container declares this name, so Kubernetes' own named-targetPort resolution has no answer for it and this target exists only because kubescrape falls back to the sidecar's declaration"
	}
	return fmt.Sprintf("%d containers declare a port named %q; port %d resolves — the resolver prefers a REGULAR container's declaration over an init/sidecar or ephemeral one and then takes the first%s. %s", n, name, resolved, agrees, fix)
}

// containerDeclaresNumber reports whether any container declares this port
// number. Purely informational: numeric resolution never requires it.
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
