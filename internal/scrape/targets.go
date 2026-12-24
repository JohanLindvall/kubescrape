// SPDX-License-Identifier: MIT

// Package scrape derives Prometheus scrape targets from pod and Service metadata:
// prometheus.io/* annotations, ServiceMonitor and PodMonitor endpoints, the merge
// of monitors sharing a URL, and the wording of those decisions for /v1/explain.
// It is pure functions over its inputs (no store, no locks, no logging), so that
// /v1/explain can replay the derivation exactly.
//
// The per-pod ceilings are defined and measured here but enforced where targets
// are accumulated, in internal/server's targetDedup.
package scrape

import (
	"iter"
	"slices"
	"strconv"
	"strings"

	"github.com/JohanLindvall/kubescrape/internal/servicemonitors"
	"github.com/JohanLindvall/kubescrape/internal/services"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
	"k8s.io/apimachinery/pkg/util/intstr"
)

// Conventional annotations, as used by the classic Prometheus kubernetes_sd
// relabeling configuration. The port annotation accepts a comma-separated list.
const (
	AnnotationScrape = "prometheus.io/scrape"
	AnnotationPath   = "prometheus.io/path"
	AnnotationPort   = "prometheus.io/port"
	AnnotationScheme = "prometheus.io/scheme"
)

// OptedIn reports whether a pod's or a Service's annotations opt it into
// scraping: prometheus.io/scrape="true", exactly.
func OptedIn(annotations map[string]string) bool {
	return annotations[AnnotationScrape] == "true"
}

// portAnnotation reads a door's prometheus.io/port annotation and whether it is
// explicit: present and not blank. Otherwise the door falls back to every
// declared TCP port. An explicit one never falls back, even if it has no entries
// (","): it selects nothing.
func portAnnotation(annotations map[string]string) (raw string, explicit bool) {
	raw, ok := annotations[AnnotationPort]
	return raw, ok && strings.TrimSpace(raw) != ""
}

// MaxPortsPerPod bounds how many scrape targets one pod may produce across every
// door. Every target embeds the whole pod document, so without it a tenant who
// can annotate a pod or author a ServiceMonitor could make this singleton marshal
// an O(N²) response and run out of memory.
//
// It is enforced where targets accumulate (server.targetDedup.add): the
// annotation doors below also stop at it, but monitor endpoints bypass them. A
// refused target is not scraped, so it is counted (obs.ScrapeTargetsCapped) and
// named by /v1/explain. MaxTargetBytesPerPod bounds the bytes.
const MaxPortsPerPod = 16

// PodTargets returns the scrape targets derived from a pod's own annotations, or
// nil if the pod is not annotated for scraping or not scrapeable.
//
// Each entry of the port annotation is a port number or a declared container
// port's name (containerPortByName). Without one, every container port declared
// as TCP becomes a target.
func PodTargets(pod kubemeta.Pod) []kubemeta.ScrapeTarget {
	scheme, path, refused := annotationDoor(pod.Annotations)
	if refused != 0 || !Scrapeable(pod) {
		return nil
	}
	var buf [MaxPortsPerPod]int32
	ports := podPorts(buf[:0], pod, nil)
	if len(ports) == 0 {
		return nil
	}
	targets := make([]kubemeta.ScrapeTarget, 0, len(ports))
	for _, port := range ports {
		t := makeTarget(pod, scheme, path, port)
		t.Source = "pod"
		targets = append(targets, t)
	}
	return targets
}

// ServiceTargets returns the scrape targets for a pod derived from the
// annotations of a Service that selects it, or nil if the Service is not
// annotated for scraping or the pod is not scrapeable.
//
// Each entry of the port annotation is a service port number or name; without
// one every TCP service port is used. Service ports are translated to pod ports
// via their targetPort.
func ServiceTargets(pod kubemeta.Pod, svc *services.Service) []kubemeta.ScrapeTarget {
	if svc == nil || !Scrapeable(pod) {
		return nil
	}
	door := NewServiceDoor(svc)
	return door.Targets(pod)
}

// ServiceDoor is the pod-independent half of ServiceTargets, so that a caller can
// resolve it once for all pods behind a Service: the port annotation is
// tenant-authored and can hold thousands of entries.
//
// It is immutable once built: every target it produces shares its Service view.
type ServiceDoor struct {
	open   bool
	scheme string
	path   string
	ports  []services.Port
	// tcpOnly holds when no annotation names the ports (targetsTCP).
	tcpOnly bool
	info    *kubemeta.Service
}

// NewServiceDoor resolves a Service's annotation door. A Service that is not
// opted in, or whose path is over MaxTargetPathBytes, yields a door that produces
// nothing.
func NewServiceDoor(svc *services.Service) ServiceDoor {
	if svc == nil {
		return ServiceDoor{}
	}
	scheme, path, refused := annotationDoor(svc.Annotations)
	if refused != 0 {
		return ServiceDoor{}
	}
	d := closedServiceDoor(svc, nil)
	d.open, d.scheme, d.path, d.info = true, scheme, path, serviceInfo(svc)
	return d
}

// closedServiceDoor resolves which ports a Service's door selects, whether or not the
// Service is opted in. tr is as for selectServicePorts.
func closedServiceDoor(svc *services.Service, tr *portTrace) ServiceDoor {
	_, explicit := portAnnotation(svc.Annotations)
	return ServiceDoor{ports: selectServicePorts(svc, tr), tcpOnly: !explicit}
}

// Targets derives the door's targets on one pod.
func (d *ServiceDoor) Targets(pod kubemeta.Pod) []kubemeta.ScrapeTarget {
	if !d.open || !Scrapeable(pod) {
		return nil
	}
	var buf [MaxPortsPerPod]int32
	ports := d.podPorts(buf[:0], pod, nil)
	if len(ports) == 0 {
		return nil
	}
	targets := make([]kubemeta.ScrapeTarget, 0, len(ports))
	for _, port := range ports {
		t := makeTarget(pod, d.scheme, d.path, port)
		t.Source = "service"
		t.Service = d.info
		targets = append(targets, t)
	}
	return targets
}

// podPorts appends to dst the pod ports the door's selected Service ports
// translate to on one pod, each once, up to MaxPortsPerPod. tr, when not nil, is
// told what became of each selected port, those past the ceiling included.
func (d *ServiceDoor) podPorts(dst []int32, pod kubemeta.Pod, tr *portTrace) []int32 {
	for _, sp := range d.ports {
		if tr == nil && len(dst) >= MaxPortsPerPod {
			break
		}
		port, ok := targetPodPort(pod, sp)
		switch {
		case d.tcpOnly && !targetsTCP(pod, sp):
			tr.settle(portNotTCP, 0)
		case ok && slices.Contains(dst, port): // at most MaxPortsPerPod long
			tr.settle(portDuplicate, port)
		case len(dst) >= MaxPortsPerPod:
			tr.settle(portCapped, 0)
		case !ok:
			tr.settle(portUnresolved, 0)
		default:
			dst = append(dst, port)
			tr.settle(portServed, port)
		}
	}
	return dst
}

// MonitorTargets returns the scrape targets for a pod derived from one
// ServiceMonitor endpoint of a Service selecting it. The endpoint's port names a
// Service port; targetPort (a number or container-port name) is used only when
// port is empty.
func MonitorTargets(pod kubemeta.Pod, svc *services.Service, monitor string, ep servicemonitors.Endpoint) []kubemeta.ScrapeTarget {
	r := monitorEndpoint(pod, svc, ep)
	if r.refused != 0 {
		return nil
	}
	t := makeTarget(pod, r.scheme, r.path, r.port)
	t.Source = "servicemonitor"
	t.Service = serviceInfo(svc)
	t.Monitor = monitor
	stampEndpoint(&t, ep)
	return []kubemeta.ScrapeTarget{t}
}

// MonitorTargetURL is the URL MonitorTargets would give the endpoint's target on
// this pod, or false when it resolves to nothing. It lets a caller dedup before
// building a target, which embeds the whole pod document.
func MonitorTargetURL(pod kubemeta.Pod, svc *services.Service, ep servicemonitors.Endpoint) (string, bool) {
	r := monitorEndpoint(pod, svc, ep)
	if r.refused != 0 {
		return "", false
	}
	return targetURL(pod, r.scheme, r.path, r.port), true
}

// endpointRefusal is the set of reasons a monitor endpoint yields no target on a
// pod. The resolvers below decide it; /v1/explain only renders it (endpointNote).
type endpointRefusal uint8

const (
	// endpointFieldsRefused: servicemonitors refused one of the endpoint's
	// fields. Always alone: the refusal blanks the field, so any other reason
	// would describe the blank.
	endpointFieldsRefused endpointRefusal = 1 << iota
	endpointNoPort                        // port/targetPort resolve to no pod port
	endpointPathTooLong                   // path over MaxTargetPathBytes
	endpointPodExcluded                   // the pod is not Scrapeable
)

// endpointResolution is a monitor endpoint resolved against one pod, or
// (refused != 0) why it has no target.
type endpointResolution struct {
	scheme, path string
	port         int32
	refused      endpointRefusal
}

// monitorEndpoint resolves a ServiceMonitor endpoint against a pod behind a
// Service.
func monitorEndpoint(pod kubemeta.Pod, svc *services.Service, ep servicemonitors.Endpoint) endpointResolution {
	if ep.Refused != "" {
		return endpointResolution{refused: endpointFieldsRefused}
	}
	var port int32
	var ok bool
	if svc != nil {
		port, ok = monitorPodPort(pod, svc, ep)
	}
	return resolveEndpoint(&pod, ep.Scheme, ep.Path, port, ok)
}

// resolveEndpoint is the half both monitor kinds share. An excluded pod must not
// hide a port or path that resolves on no pod, so both are recorded.
func resolveEndpoint(pod *kubemeta.Pod, scheme, path string, port int32, portOK bool) endpointResolution {
	var r endpointResolution
	if unscrapeableReasons(pod) != 0 {
		r.refused |= endpointPodExcluded
	}
	if !portOK {
		r.refused |= endpointNoPort
		return r
	}
	scheme, path, ok := defaultSchemePath(monitorScheme(scheme), path)
	if !ok {
		r.refused |= endpointPathTooLong
		return r
	}
	r.scheme, r.path, r.port = scheme, path, port
	return r
}

// monitorScheme folds an endpoint's scheme to lower case: the CRD admits `HTTPS`,
// and defaultSchemePath maps anything but "https" to plaintext, which would send
// credentials in cleartext. Only monitor doors fold; prometheus.io/scheme is
// documented lower-case. The length check keeps EqualFold off long tenant
// strings.
func monitorScheme(scheme string) string {
	if len(scheme) == len("https") && strings.EqualFold(scheme, "https") {
		return "https"
	}
	return scheme
}

// stampEndpoint copies the endpoint's auth/TLS, cadence and relabeling onto a
// target.
func stampEndpoint(t *kubemeta.ScrapeTarget, ep servicemonitors.Endpoint) {
	t.ScrapeAuth = ep.ScrapeAuth
	t.Interval = ep.Interval
	t.ScrapeTimeout = ep.ScrapeTimeout
	t.MetricRelabelings = slices.Grow(t.MetricRelabelings, len(ep.MetricRelabelings))
	for _, r := range ep.MetricRelabelings {
		t.MetricRelabelings = append(t.MetricRelabelings, r.RelabelRule)
	}
}

// PodMonitorTargets derives the targets a PodMonitor endpoint declares on a pod
// the caller has already matched. Port names a container port; targetPort
// (deprecated) is a number or container port name.
func PodMonitorTargets(pod kubemeta.Pod, monitor string, ep servicemonitors.Endpoint) []kubemeta.ScrapeTarget {
	r := podMonitorEndpoint(pod, ep)
	if r.refused != 0 {
		return nil
	}
	t := makeTarget(pod, r.scheme, r.path, r.port)
	t.Source = "podmonitor"
	t.Monitor = monitor
	stampEndpoint(&t, ep)
	return []kubemeta.ScrapeTarget{t}
}

// PodMonitorTargetURL is MonitorTargetURL for a PodMonitor endpoint.
func PodMonitorTargetURL(pod kubemeta.Pod, ep servicemonitors.Endpoint) (string, bool) {
	r := podMonitorEndpoint(pod, ep)
	if r.refused != 0 {
		return "", false
	}
	return targetURL(pod, r.scheme, r.path, r.port), true
}

// podMonitorEndpoint resolves a PodMonitor endpoint against a pod.
func podMonitorEndpoint(pod kubemeta.Pod, ep servicemonitors.Endpoint) endpointResolution {
	if ep.Refused != "" {
		return endpointResolution{refused: endpointFieldsRefused}
	}
	port, ok := podMonitorPodPort(pod, ep)
	return resolveEndpoint(&pod, ep.Scheme, ep.Path, port, ok)
}

// podMonitorPodPort resolves the pod port a PodMonitor endpoint targets.
func podMonitorPodPort(pod kubemeta.Pod, ep servicemonitors.Endpoint) (int32, bool) {
	if ep.Port == "" && ep.TargetPort == nil {
		return 0, false // same phantom-target guard as ServiceMonitors
	}
	if ep.Port != "" {
		return containerPortByName(pod, ep.Port)
	}
	return targetPortOnPod(pod, *ep.TargetPort)
}

// targetPortOnPod resolves a monitor endpoint's targetPort against a pod: a
// number (or numeric string), else a container-port name.
func targetPortOnPod(pod kubemeta.Pod, tp intstr.IntOrString) (int32, bool) {
	// Not tp.IntValue(): it ignores parse errors and does not bound the result.
	if n, ok := monitorPortNumber(tp); ok {
		return n, true
	}
	if tp.Type != intstr.String {
		return 0, false
	}
	return containerPortByName(pod, tp.StrVal)
}

// containerPortByName resolves a container-port name to one pod port. Every path
// that resolves a name must use it, so that a name declared twice gets one answer.
func containerPortByName(pod kubemeta.Pod, name string) (int32, bool) {
	p, ok := namedPort(pod, name)
	return p.port, ok
}

// portDeclaration is the container port a name resolves to, and what decided it.
type portDeclaration struct {
	port    int32
	tcp     bool
	regular bool // declared in spec.containers
}

// namedPort prefers TCP, then regular containers, then the first declaration. For
// a TCP Service port that is the order of Kubernetes' podutil.FindPort, which
// requires the protocol to match and, since v1.32, searches native sidecars after
// spec.containers. Pod.Containers lists init containers first, so a plain walk
// would pick a mesh sidecar's "metrics" port over the app's. FindPort has no
// answer for the other cases; here they resolve, because the user named the port.
//
// The empty-name check must stay: a `targetPort: ""` would otherwise match the
// first unnamed container port and create a target nobody declared.
func namedPort(pod kubemeta.Pod, name string) (best portDeclaration, ok bool) {
	if name == "" {
		return portDeclaration{}, false
	}
	for _, c := range pod.Containers {
		for _, p := range c.Ports {
			if p.Name != name {
				continue
			}
			d := portDeclaration{port: p.Port, tcp: isTCP(p.Protocol), regular: regularContainer(c)}
			if !ok || d.preferredTo(best) {
				best, ok = d, true
			}
		}
	}
	return best, ok
}

func (d portDeclaration) preferredTo(o portDeclaration) bool {
	if d.tcp != o.tcp {
		return d.tcp
	}
	return d.regular && !o.regular
}

// isTCP reports whether a declared port can be scraped. Kubernetes defaults an
// empty protocol to TCP.
func isTCP(protocol string) bool {
	return protocol == "" || protocol == "TCP"
}

// regularContainer reports whether this is one of spec.containers. It tests for
// the other two types, so a container without a Type counts as regular.
func regularContainer(c kubemeta.Container) bool {
	return c.Type != "init" && c.Type != "ephemeral"
}

// monitorPortNumber extracts a numeric targetPort within the valid port range.
func monitorPortNumber(tp intstr.IntOrString) (int32, bool) {
	if tp.Type != intstr.Int {
		return parsePort(tp.StrVal)
	}
	if n := tp.IntVal; 1 <= n && n <= 65535 {
		return n, true
	}
	return 0, false
}

// parsePort parses one decimal port entry, accepting exactly what
// strconv.ParseInt(entry, 10, 32) and a 1-65535 check accept, so an overflowing
// value is rejected and never truncated to another port. Hand-written because
// ParseInt allocates on error, and named entries in tenant-authored lists all
// fail. Callers may try a rejected entry as a port name: Kubernetes requires a
// letter in one, so an out-of-range number cannot match.
func parsePort(entry string) (int32, bool) {
	s := entry
	if s != "" && (s[0] == '+' || s[0] == '-') {
		if s[0] == '-' {
			// ParseInt reads any value after a minus as <= 0.
			return 0, false
		}
		s = s[1:]
	}
	if s == "" {
		return 0, false
	}
	var n int32
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c < '0' || c > '9' {
			return 0, false
		}
		// Rejected whatever follows, and stopping here keeps n from overflowing.
		if n = n*10 + int32(c-'0'); n > 65535 {
			return 0, false
		}
	}
	if n < 1 {
		return 0, false
	}
	return n, true
}

// monitorPodPort resolves the pod port a ServiceMonitor endpoint targets.
func monitorPodPort(pod kubemeta.Pod, svc *services.Service, ep servicemonitors.Endpoint) (int32, bool) {
	// prometheus-operator emits no scrape config for an endpoint naming neither.
	// Without this guard an empty port would match a Service's unnamed port.
	if ep.Port == "" && ep.TargetPort == nil {
		return 0, false
	}
	// `port` wins when both are set, as in prometheus-operator.
	if ep.Port != "" {
		for _, sp := range svc.Ports {
			if sp.Name == ep.Port {
				return targetPodPort(pod, sp)
			}
		}
		return 0, false
	}
	return targetPortOnPod(pod, *ep.TargetPort)
}

// Scrapeable reports whether a pod can yield scrape targets: it must have a pod IP
// and be neither deleted, terminating nor finished.
//
// Terminating pods are excluded although their phase stays Running for the whole
// grace period: scraping one that is shutting down gives up=0 on every rollout.
// Prometheus' endpoints discovery drops them too.
func Scrapeable(pod kubemeta.Pod) bool {
	return unscrapeableReasons(&pod) == 0
}

// unscrapeable is the set of Scrapeable's conditions a pod fails. Scrapeable and
// ScrapeableReasons both read it, so /v1/explain cannot disagree with the
// derivation.
type unscrapeable uint8

const (
	unscrapeableNoIP        unscrapeable = 1 << iota // no pod IP yet
	unscrapeableDeleted                              // tombstoned
	unscrapeableTerminating                          // deletionTimestamp set
	unscrapeableFinished                             // Succeeded or Failed
)

// unscrapeableReasons evaluates every condition, without short-circuiting: the
// answer is the whole set.
func unscrapeableReasons(pod *kubemeta.Pod) unscrapeable {
	var u unscrapeable
	if pod.PodIP == "" {
		u |= unscrapeableNoIP
	}
	if pod.DeletedAt != nil {
		u |= unscrapeableDeleted
	}
	if pod.DeletionTimestamp != nil {
		u |= unscrapeableTerminating
	}
	if kubemeta.FinishedPhase(pod.Phase) {
		u |= unscrapeableFinished
	}
	return u
}

// MaxTargetPathBytes bounds the scrape path a target may carry. The path is
// tenant-supplied and copied into both URL and Path of every target, and the byte
// budget never refuses a pod's first one. Monitor paths have their own ceiling at
// parse time (servicemonitors.enforceFieldBounds), which must be no looser.
//
// Over it the door yields no targets: a truncated or defaulted path would scrape
// a URL nobody declared.
const MaxTargetPathBytes = 2 << 10

// doorRefusal is the set of reasons an annotation door (a pod's own annotations,
// or a Service's) yields no target before any port is resolved. The pod being
// excluded is not one of them: see Scrapeable.
type doorRefusal uint8

const (
	doorNotOptedIn  doorRefusal = 1 << iota // no prometheus.io/scrape="true"
	doorPathTooLong                         // prometheus.io/path over MaxTargetPathBytes
)

// annotationDoor resolves a door's opt-in and its scheme/path annotations. A
// refused door has no scheme or path.
func annotationDoor(annotations map[string]string) (scheme, path string, refused doorRefusal) {
	if !OptedIn(annotations) {
		refused |= doorNotOptedIn
	}
	scheme, path, ok := defaultSchemePath(annotations[AnnotationScheme], annotations[AnnotationPath])
	if !ok {
		refused |= doorPathTooLong
	}
	if refused != 0 {
		return "", "", refused
	}
	return scheme, path, 0
}

// defaultSchemePath applies the scrape scheme/path defaults. It reports false for
// a path over MaxTargetPathBytes, which no caller may serve. The scheme needs no
// ceiling: it becomes one of two constants.
func defaultSchemePath(scheme, path string) (string, string, bool) {
	if len(path) > MaxTargetPathBytes {
		return "", "", false
	}
	if scheme != "https" {
		scheme = "http"
	}
	if path == "" {
		path = "/metrics"
	}
	if !strings.HasPrefix(path, "/") {
		path = "/" + path
	}
	return scheme, path, true
}

func serviceInfo(svc *services.Service) *kubemeta.Service {
	return &kubemeta.Service{
		Name:        svc.Name,
		Namespace:   svc.Namespace,
		UID:         svc.UID,
		Labels:      svc.Labels,
		Annotations: svc.Annotations,
	}
}

func makeTarget(pod kubemeta.Pod, scheme, path string, port int32) kubemeta.ScrapeTarget {
	var buf [urlScratch]byte
	b, from, to := appendTargetURL(buf[:0], scheme, pod.PodIP, port, path)
	url := string(b)
	return kubemeta.ScrapeTarget{
		URL:    url,
		Scheme: scheme,
		// A substring of the URL, not a second string; both live and die with
		// this struct, so it pins nothing extra.
		Address: url[from:to],
		Port:    port,
		Path:    path,
		Pod:     pod,
	}
}

// targetURL is the URL makeTarget would give this target. Both must go through
// appendTargetURL: the URL is what the server dedups on and the agent schedules
// by.
func targetURL(pod kubemeta.Pod, scheme, path string, port int32) string {
	var buf [urlScratch]byte
	b, _, _ := appendTargetURL(buf[:0], scheme, pod.PodIP, port, path)
	return string(b)
}

// urlScratch is the stack buffer appendTargetURL builds into, so that an ordinary
// URL costs one allocation. A longer one grows onto the heap.
const urlScratch = 128

// appendTargetURL appends scheme://host:port + path to dst, reporting where the
// host:port substring begins and ends. It spells host:port as net.JoinHostPort
// does, which it does not call because that needs the port as a string.
func appendTargetURL(dst []byte, scheme, ip string, port int32, path string) (out []byte, from, to int) {
	dst = append(dst, scheme...)
	dst = append(dst, "://"...)
	from = len(dst)
	if strings.IndexByte(ip, ':') >= 0 {
		dst = append(dst, '[')
		dst = append(dst, ip...)
		dst = append(dst, ']')
	} else {
		dst = append(dst, ip...)
	}
	dst = append(dst, ':')
	dst = strconv.AppendInt(dst, int64(port), 10)
	to = len(dst)
	return append(dst, path...), from, to
}

// podPorts appends to dst the ports the pod's port annotation resolves to, each
// once, up to MaxPortsPerPod; without an annotation, all container ports declared
// as TCP. tr, when not nil, is told what became of every entry or declaration.
func podPorts(dst []int32, pod kubemeta.Pod, tr *portTrace) []int32 {
	offer := func(st portStep) {
		switch {
		case st.port < 1 || st.port > 65535:
			st.outcome = portOutOfRange
		case slices.Contains(dst, st.port):
			st.outcome = portDuplicate
		case len(dst) >= MaxPortsPerPod:
			st.outcome = portCapped
		default:
			st.outcome = portServed
			dst = append(dst, st.port)
		}
		tr.record(st)
	}

	ann, explicit := portAnnotation(pod.Annotations)
	if !explicit {
		for _, c := range pod.Containers {
			for _, p := range c.Ports {
				st := portStep{portName: p.Name, port: p.Port, protocol: p.Protocol}
				if !isTCP(p.Protocol) {
					st.outcome = portNotTCP
					tr.record(st)
					continue
				}
				offer(st)
			}
		}
		return dst
	}
	for entry := range listEntries(ann) {
		if tr == nil && len(dst) >= MaxPortsPerPod {
			break // the cap is reached; stop parsing a hostile-length list
		}
		if tr.repeated(entry) {
			continue
		}
		if n, ok := parsePort(entry); ok {
			offer(portStep{entry: entry, port: n})
			continue
		}
		if p, ok := containerPortByName(pod, entry); ok {
			offer(portStep{entry: entry, portName: entry, port: p})
			continue
		}
		tr.record(portStep{entry: entry, outcome: portUnresolved})
	}
	return dst
}

// selectServicePorts resolves the service's port annotation (each entry a service
// port number or name) against its declared ports; without an annotation, all
// service ports.
//
// Each service port is selected at most once, in the order the entries first name
// it. A repeat could not add a target, and without this a tenant-authored list
// would cost entries × ports for every pod behind the Service.
//
// tr, when not nil, is told what every entry selected; ServiceDoor.podPorts then
// says what each selected port became (portTrace.settle).
func selectServicePorts(svc *services.Service, tr *portTrace) []services.Port {
	ann, explicit := portAnnotation(svc.Annotations)
	if !explicit {
		if tr != nil {
			for _, sp := range svc.Ports {
				tr.record(portStep{svcPort: sp, outcome: portSelected})
			}
		}
		return svc.Ports
	}
	ix := newServicePortIndex(svc.Ports)
	var picked []bool
	var out []services.Port
	var buf [8]int32
	for entry := range listEntries(ann) {
		if tr.repeated(entry) {
			continue
		}
		matches := ix.appendMatches(buf[:0], entry)
		if len(matches) == 0 {
			tr.record(portStep{entry: entry, outcome: portUnselected})
		}
		for _, i := range matches {
			if picked == nil {
				picked = make([]bool, len(svc.Ports))
			}
			if picked[i] {
				tr.record(portStep{entry: entry, svcPort: svc.Ports[i], outcome: portReselected})
				continue
			}
			picked[i] = true
			out = append(out, svc.Ports[i])
			tr.record(portStep{entry: entry, svcPort: svc.Ports[i], outcome: portSelected})
		}
		if tr == nil && len(out) == len(svc.Ports) {
			break // every port is selected; the rest of the list can add nothing
		}
	}
	return out
}

// servicePortIndex answers which of a Service's ports an annotation entry names,
// by name or by number, in the Service's own port order. A small list is scanned
// linearly; a larger one is indexed, since entries and ports are both
// tenant-authored and a scan costs their product.
type servicePortIndex struct {
	ports    []services.Port
	byName   map[string]int32 // first index carrying the name; nil when scanned linearly
	byNum    map[int32]int32  // first index carrying the number
	nextName []int32          // next index with the same name, or -1
	nextNum  []int32          // next index with the same number, or -1
}

// indexServicePortsOver is the port count past which servicePortIndex builds its
// maps; below it a linear scan is cheaper and allocates nothing.
const indexServicePortsOver = 16

func newServicePortIndex(ports []services.Port) servicePortIndex {
	ix := servicePortIndex{ports: ports}
	if len(ports) <= indexServicePortsOver {
		return ix
	}
	ix.byName = make(map[string]int32, len(ports))
	ix.byNum = make(map[int32]int32, len(ports))
	next := make([]int32, 2*len(ports))
	ix.nextName, ix.nextNum = next[:len(ports)], next[len(ports):]
	// Built back to front, so each map holds the first index for its key and
	// every chain runs in ascending port order.
	for i := len(ports) - 1; i >= 0; i-- {
		sp := &ports[i]
		ix.nextName[i] = -1
		if j, ok := ix.byName[sp.Name]; ok {
			ix.nextName[i] = j
		}
		ix.byName[sp.Name] = int32(i)
		ix.nextNum[i] = -1
		if j, ok := ix.byNum[sp.Port]; ok {
			ix.nextNum[i] = j
		}
		ix.byNum[sp.Port] = int32(i)
	}
	return ix
}

// appendMatches appends to dst the indexes of the ports entry names, in ascending
// order, each once. entry must not be empty, or it would match an unnamed port;
// listEntries drops blank entries.
func (ix *servicePortIndex) appendMatches(dst []int32, entry string) []int32 {
	n, numeric := parsePort(entry)
	if ix.byName == nil {
		for i := range ix.ports {
			if sp := &ix.ports[i]; sp.Name == entry || (numeric && sp.Port == n) {
				dst = append(dst, int32(i))
			}
		}
		return dst
	}
	a, b := int32(-1), int32(-1)
	if j, ok := ix.byName[entry]; ok {
		a = j
	}
	if numeric {
		if j, ok := ix.byNum[n]; ok {
			b = j
		}
	}
	// Merge the two ascending chains; a port selected by both name and number is
	// one match.
	for a >= 0 || b >= 0 {
		switch {
		case b < 0 || (a >= 0 && a < b):
			dst = append(dst, a)
			a = ix.nextName[a]
		case a < 0 || b < a:
			dst = append(dst, b)
			b = ix.nextNum[b]
		default:
			dst = append(dst, a)
			a, b = ix.nextName[a], ix.nextNum[b]
		}
	}
	return dst
}

// targetsTCP reports whether a Service port leads to TCP: the port itself and, when its
// targetPort is a name, the declaration that resolves to. A numeric targetPort that a
// container declares as UDP still counts as TCP, because Kubernetes publishes an endpoint
// for the TCP Service port. A name the pod lacks is not its concern.
func targetsTCP(pod kubemeta.Pod, sp services.Port) bool {
	if !isTCP(sp.Protocol) {
		return false
	}
	d, ok := namedPort(pod, sp.TargetPortName)
	return !ok || d.tcp
}

// targetPodPort translates a service port to the pod port it targets.
func targetPodPort(pod kubemeta.Pod, sp services.Port) (int32, bool) {
	if sp.TargetPortName != "" {
		return containerPortByName(pod, sp.TargetPortName)
	}
	if sp.TargetPortNum != 0 {
		return sp.TargetPortNum, true
	}
	return sp.Port, true
}

// listEntries yields the entries cli.SplitList(s) would return, without building
// the list: annotations can hold thousands of entries and the walk usually stops
// early.
func listEntries(s string) iter.Seq[string] {
	return func(yield func(string) bool) {
		for part := range strings.SplitSeq(s, ",") {
			if part = strings.TrimSpace(part); part != "" && !yield(part) {
				return
			}
		}
	}
}
