// SPDX-License-Identifier: MIT

package server

// GET /v1/explain/{namespace}/{name}: why is this pod (not) scraped? It walks
// the same decision chain as nodeTargets for one pod and reports every verdict.
//
// It must not move the target derivation's decision counters or emit its
// warnings: polling it would inflate the rates operators read as refusals per
// scrape cycle. So it does not call the reporting functions, and it sets
// targetDedup.diagnostic. The owner and namespace enrichment it shares with
// /v1/pods does move its own counters.

import (
	"net/http"
	"strconv"
	"strings"

	"github.com/JohanLindvall/kubescrape/internal/clip"
	"github.com/JohanLindvall/kubescrape/internal/scrape"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// explainDoc is the response shape, in the order of the decision chain. Fields
// that do not apply are omitted.
type explainDoc struct {
	Namespace string `json:"namespace"`
	Pod       string `json:"pod"`
	Found     bool   `json:"found"`
	// Hint carries the one next step when the walk ends early.
	Hint string `json:"hint,omitempty"`

	// AnnotationsOmitted is the pod's kubescrape.io/annotations-omitted note. An
	// oversized prometheus.io/* annotation is refused at the source, so without
	// this the document would describe a pod nobody annotated.
	AnnotationsOmitted string `json:"annotationsOmitted,omitempty"`
	// OwnersOmitted mirrors kubemeta.Pod.OwnersOmitted: a truncated owner chain
	// changes attribution (service.name, workload labels).
	OwnersOmitted int `json:"ownersOmitted,omitempty"`

	Scrapeable       bool                  `json:"scrapeable,omitempty"`
	NotScrapeableWhy []string              `json:"notScrapeableWhy,omitempty"`
	PodAnnotated     bool                  `json:"podAnnotated,omitempty"`
	ScrapeAnnotation string                `json:"scrapeAnnotation,omitempty"`
	PortAnnotation   string                `json:"portAnnotation,omitempty"`
	PortAnnotated    bool                  `json:"portAnnotated,omitempty"`
	PortEntries      []scrape.PortVerdict  `json:"portEntries,omitempty"`
	DeclaredPorts    []scrape.DeclaredPort `json:"declaredPorts,omitempty"`
	Services         []explainService      `json:"services,omitempty"`
	MonitorsEnabled  bool                  `json:"monitorsEnabled"`
	PodMonitors      []explainMonitor      `json:"podMonitors,omitempty"`
	Targets          []explainTarget       `json:"targets"`

	// The ...NotShown counters tell a truncated list from a complete one: every
	// list here is bounded (see the maxExplain constants). NotShown is their sum.
	NotShown              int `json:"notShown,omitempty"`
	PortEntriesNotShown   int `json:"portEntriesNotShown,omitempty"`
	DeclaredPortsNotShown int `json:"declaredPortsNotShown,omitempty"`
	ServicesNotShown      int `json:"servicesNotShown,omitempty"`
	PodMonitorsNotShown   int `json:"podMonitorsNotShown,omitempty"`

	// MergeCeilings reports, once per URL, the merge ceilings hit there and how
	// many endpoints each one bound.
	MergeCeilings []explainMergeCeiling `json:"mergeCeilings,omitempty"`
	// CappedTargets counts the targets the per-pod ceilings refused, as
	// kubescrape_scrape_targets_capped_total does on the served path. The notes
	// on the individual entries name which ones.
	CappedTargets int `json:"cappedTargets,omitempty"`
	// CappedTargetsBySize is how many of CappedTargets the byte ceiling
	// (scrape.MaxTargetBytesPerPod) refused. It can bind at an ordinary target
	// count and has a different remedy.
	CappedTargetsBySize int `json:"cappedTargetsBySize,omitempty"`
	// PodDocumentBytes is what the byte ceiling charges once per target; reported
	// only when that ceiling bound.
	PodDocumentBytes int `json:"podDocumentBytes,omitempty"`
	// ServiceViewsTrimmed counts the served targets whose Service view the byte
	// ceiling reduced to name, namespace and UID (targetDedup.boundSwapView);
	// targets[].serviceViewTrimmed marks which.
	ServiceViewsTrimmed int `json:"serviceViewsTrimmed,omitempty"`
}

// explainService is one Service whose selector matches the pod.
type explainService struct {
	Name          string               `json:"name"`
	Annotated     bool                 `json:"annotated"`
	PortAnnotated bool                 `json:"portAnnotated,omitempty"`
	PortEntries   []scrape.PortVerdict `json:"portEntries,omitempty"`
	// ServiceMonitors selecting this Service, one entry per endpoint.
	Monitors []explainMonitor `json:"serviceMonitors,omitempty"`

	PortEntriesNotShown int `json:"portEntriesNotShown,omitempty"`
	MonitorsNotShown    int `json:"serviceMonitorsNotShown,omitempty"`
}

// explainMergeCeiling is how many monitor endpoints folding into one URL had
// something refused by each ceiling.
type explainMergeCeiling struct {
	URL                string `json:"url"`
	RelabelCapped      int    `json:"relabelCapped,omitempty"`
	ContributorsCapped int    `json:"contributorsCapped,omitempty"`
	// Note carries the ceiling wordings. They must not live only on the endpoint
	// entries, which are truncated when a ceiling is likeliest to bind.
	Note string `json:"note,omitempty"`
}

// explainMonitor is one monitor endpoint's verdict against this pod.
type explainMonitor struct {
	Monitor  string `json:"monitor"`
	Resolved bool   `json:"resolved"`
	URL      string `json:"url,omitempty"`
	Note     string `json:"note,omitempty"`
}

// explainTarget is one final target the node response would carry for this pod.
type explainTarget struct {
	URL      string   `json:"url"`
	Source   string   `json:"source"`
	Monitor  string   `json:"monitor,omitempty"`
	Monitors []string `json:"monitors,omitempty"`
	// CollidesWith lists this pod's other served targets that export the same
	// series identity: same host:port, different path or scheme, which the
	// exported (job, instance) cannot tell apart (scrape.InstanceCollisions).
	CollidesWith       []string `json:"collidesWith,omitempty"`
	ServiceViewTrimmed bool     `json:"serviceViewTrimmed,omitempty"`
}

// What one /v1/explain document may materialise. These bound only the response:
// every door is still walked and every target still derived, so parity with
// nodeTargets holds.
//
// The route is unauthenticated and every list here grows with input a namespace
// tenant supplies (monitor endpoints, matching Services, port annotation
// entries), so an unbounded document would let any pod request megabytes with a
// tiny GET. Everything refused is counted into the ...NotShown fields.
//
// A truncation moves no counter and logs nothing: the caller controls the rate,
// so a line per truncation would be an amplifier.
const (
	// In pairs: the per-doc bound holds however entries are distributed, and the
	// per-list bound keeps one Service or monitor pile-up from using all of it.
	maxExplainServices          = 16 // doc; a Service is one list
	maxExplainPortEntriesPerDoc = 96
	maxExplainPortEntries       = 32 // per portEntries list
	maxExplainDeclaredPorts     = 64 // doc; declaredPorts is one list
	maxExplainMonitorsPerDoc    = 64
	maxExplainMonitors          = 32 // per serviceMonitors/podMonitors list
	// maxExplainValueBytes bounds one echoed annotation value.
	maxExplainValueBytes = 512
)

// explainBudget bounds one kind of repeated entry, per list and across the
// document.
type explainBudget struct {
	perList, perDoc int
	used, hidden    int
}

// room reports whether the current list, holding inList entries, may take one
// more, and charges the document budget if so. On false the caller must count
// the entry into its ...NotShown field and through hide.
func (b *explainBudget) room(inList int) bool {
	if inList >= b.perList || b.used >= b.perDoc {
		return false
	}
	b.used++
	return true
}

// hide records n entries this budget refused.
func (b *explainBudget) hide(n int) { b.hidden += n }

// clipList keeps the prefix of v the budget allows, returning how many entries
// it refused: room for a list that is already built.
func clipList[T any](b *explainBudget, v []T) ([]T, int) {
	room := max(min(b.perList, b.perDoc-b.used), 0)
	if len(v) <= room {
		b.used += len(v)
		return v, 0
	}
	b.used += room
	b.hide(len(v) - room)
	return v[:room], len(v) - room
}

// clipValue bounds an echoed annotation value.
func clipValue(v string) string { return clip.Marked(v, maxExplainValueBytes, "…(truncated)") }

// mergeCeilingRef is what every endpoint a merge ceiling bound carries in its
// note, in place of the ceiling's long wording: repeating that per endpoint
// would grow the document with the pile-up the ceiling refuses.
const mergeCeilingRef = "; a merge ceiling bound it — see mergeCeilings for this URL"

// ceilingLeadIn is the subject the scrape package's ceiling wordings follow.
const ceilingLeadIn = "each endpoint counted here merged into the target for this URL"

// explainCeilings collects the per-URL merge-ceiling summary.
type explainCeilings struct {
	byURL map[string]*explainMergeCeiling
	order []string
}

// note counts what rep refused into the URL's mergeCeilings entry, writing each
// ceiling's wording there once, and returns the suffix for this endpoint's note
// ("" when nothing was refused).
func (c *explainCeilings) note(url string, rep scrape.MergeReport) string {
	if !rep.RelabelCapped && !rep.ContributorsCapped {
		return ""
	}
	e := c.byURL[url]
	if e == nil {
		if c.byURL == nil {
			c.byURL = map[string]*explainMergeCeiling{}
		}
		e = &explainMergeCeiling{URL: url}
		c.byURL[url] = e
		c.order = append(c.order, url)
	}
	if rep.RelabelCapped && e.RelabelCapped == 0 {
		e.Note += scrape.MergedRelabelCeilingNote()
	}
	if rep.ContributorsCapped && e.ContributorsCapped == 0 {
		e.Note += scrape.MergedContributorCeilingNote()
	}
	if rep.RelabelCapped {
		e.RelabelCapped++
	}
	if rep.ContributorsCapped {
		e.ContributorsCapped++
	}
	return mergeCeilingRef
}

// list renders the summary in first-encounter order, so the document is stable.
func (c *explainCeilings) list() []explainMergeCeiling {
	if len(c.order) == 0 {
		return nil
	}
	out := make([]explainMergeCeiling, 0, len(c.order))
	for _, url := range c.order {
		e := *c.byURL[url]
		e.Note = ceilingLeadIn + e.Note
		out = append(out, e)
	}
	return out
}

func (s *Server) handleExplain(w http.ResponseWriter, r *http.Request) {
	if !s.requireReady(w, "") {
		return
	}
	doc, _ := s.explainPod(r.PathValue("namespace"), r.PathValue("name"))
	// 200 even for a miss: the explanation is the resource, and `curl -f` would
	// hide the body of a 404.
	s.writeJSON(w, http.StatusOK, doc)
}

// explainPod builds the document and also returns the targets it derived, so the
// parity test can compare fields the document does not carry (relabel chain,
// cadence) with what nodeTargets serves.
func (s *Server) explainPod(namespace, name string) (explainDoc, []kubemeta.ScrapeTarget) {
	doc := explainDoc{
		Namespace:       namespace,
		Pod:             name,
		MonitorsEnabled: s.monitors != nil,
		Targets:         []explainTarget{},
	}
	np, ok := s.store.GetPodByName(namespace, name)
	if !ok {
		doc.Hint = "pod not found in the store (wrong namespace/name, or deleted longer than -cache-ttl ago); the store is filled from the pod informer, so a very recently created pod may appear within a second"
		return doc, nil
	}
	doc.Found = true
	pod := np.Pod
	s.enrich(&pod, np.OwnerRefs)

	doc.NotScrapeableWhy = scrape.ScrapeableReasons(pod)
	doc.Scrapeable = len(doc.NotScrapeableWhy) == 0
	doc.PodAnnotated = scrape.OptedIn(pod.Annotations)
	doc.ScrapeAnnotation = clipValue(pod.Annotations[scrape.AnnotationScrape])
	doc.PortAnnotation = clipValue(pod.Annotations[scrape.AnnotationPort])
	doc.AnnotationsOmitted = clipValue(pod.Annotations[kubemeta.OmittedAnnotation])
	doc.OwnersOmitted = pod.OwnersOmitted
	portBudget := explainBudget{perList: maxExplainPortEntries, perDoc: maxExplainPortEntriesPerDoc}
	declaredBudget := explainBudget{perList: maxExplainDeclaredPorts, perDoc: maxExplainDeclaredPorts}
	svcBudget := explainBudget{perList: maxExplainServices, perDoc: maxExplainServices}
	monBudget := explainBudget{perList: maxExplainMonitors, perDoc: maxExplainMonitorsPerDoc}
	var ceilings explainCeilings

	doc.DeclaredPorts, doc.DeclaredPortsNotShown = clipList(&declaredBudget, scrape.DeclaredPorts(pod))
	doc.PortEntries, doc.PortAnnotated = scrape.ExplainPodPorts(pod)

	monitored := s.monitoredServices()
	svcs := s.services.InNamespaces([]string{pod.Namespace})
	matched := matchingServices(svcs[pod.Namespace], pod.Labels, nil)
	podMonitors := podMonitorsFor(pod, s.allPodMonitors(), nil)

	// The same sweep as the node response; diagnostic keeps it from moving
	// obs.ScrapeTargetsCapped.
	var targets []kubemeta.ScrapeTarget
	sweep := podSweep{d: targetDedup{diagnostic: true}}
	d := &sweep.d
	// Accumulated here because doc.Services is clipped: reading it back would
	// claim "nothing opts this pod in" when the annotated Service was not listed.
	svcOptIn := false
	// The Service being walked, listed or counted as not shown after its last
	// step. Its targets are derived either way.
	var es explainService
	var show, open bool
	endService := func() {
		if !open {
			return
		}
		open = false
		monBudget.hide(es.MonitorsNotShown)
		if show {
			doc.Services = append(doc.Services, es)
		} else {
			doc.ServicesNotShown++
		}
	}
	sweep.run(&targets, &pod, matched, monitored, podMonitors, func(st sweepStep) {
		switch st.kind {
		case sweepPodDoor:
			// The byte ceiling can refuse this door's targets from the second one
			// on (targetDedup.add).
			noteCapped(doc.PortEntries, st.refused, d.podBytes)
			// Clip after the notes are written: the ceiling refuses the tail of the
			// list, so clipping first would hide it from the notes.
			doc.PortEntries, doc.PortEntriesNotShown = clipList(&portBudget, doc.PortEntries)
		case sweepServiceDoor:
			endService()
			open, show = true, svcBudget.room(len(doc.Services))
			es = explainService{Name: st.svc.Name, Annotated: scrape.OptedIn(st.svc.Annotations)}
			if serviceOptsIn(st.svc, monitored) {
				svcOptIn = true
			}
			if show {
				es.PortEntries, es.PortAnnotated = scrape.ExplainServicePorts(pod, st.svc)
				noteCapped(es.PortEntries, st.refused, d.podBytes)
				es.PortEntries, es.PortEntriesNotShown = clipList(&portBudget, es.PortEntries)
			}
		case sweepServiceMonitor:
			// Already offered and counted; only the verdict may be left out.
			em := explainMonitorEndpoint(d, &ceilings, &pod, st)
			if show && monBudget.room(len(es.Monitors)) {
				es.Monitors = append(es.Monitors, em)
			} else {
				es.MonitorsNotShown++
			}
		case sweepPodMonitor:
			endService()
			em := explainMonitorEndpoint(d, &ceilings, &pod, st)
			if monBudget.room(len(doc.PodMonitors)) {
				doc.PodMonitors = append(doc.PodMonitors, em)
			} else {
				doc.PodMonitorsNotShown++
			}
		}
	})
	endService()
	svcBudget.hide(doc.ServicesNotShown)
	monBudget.hide(doc.PodMonitorsNotShown)
	// Read off the same dedup, so that this cannot describe a target list the
	// server does not serve.
	collidesWith := map[string][]string{}
	for _, c := range d.collisions() {
		for _, ct := range c.Targets {
			for _, other := range c.Targets {
				if other.URL != ct.URL {
					collidesWith[ct.URL] = append(collidesWith[ct.URL], other.URL)
				}
			}
		}
	}
	for _, t := range targets {
		doc.Targets = append(doc.Targets, explainTarget{
			URL: t.URL, Source: t.Source, Monitor: t.Monitor, Monitors: t.Monitors,
			CollidesWith:       collidesWith[t.URL],
			ServiceViewTrimmed: d.trimmedAt(t.URL) >= 0,
		})
	}
	doc.ServiceViewsTrimmed = len(d.trimmed)

	doc.CappedTargets = d.capped
	doc.CappedTargetsBySize = d.cappedBySize
	if d.cappedBySize > 0 {
		doc.PodDocumentBytes = d.podBytes
	}
	doc.MergeCeilings = ceilings.list()
	doc.NotShown = portBudget.hidden + declaredBudget.hidden + svcBudget.hidden + monBudget.hidden

	if len(doc.Targets) == 0 && doc.Hint == "" {
		// svcOptIn and podMonitors both cover the unclipped matches, so an opt-in
		// that was clipped out of the document is not reported as missing.
		switch {
		case !doc.Scrapeable:
			doc.Hint = "pod is not scrapeable; see notScrapeableWhy"
		case !doc.PodAnnotated && !svcOptIn && len(podMonitors) == 0:
			doc.Hint = "nothing opts this pod into scraping: no prometheus.io/scrape=\"true\" pod annotation, no scrape-annotated or monitor-selected Service selecting it, and no PodMonitor matching it"
		default:
			// A monitor may be the only opt-in, and then the answer is in its
			// endpoint's note.
			doc.Hint = "an opt-in exists but no port resolved; see portEntries / services[].portEntries for the " +
				"annotation doors' entry-by-entry verdicts and services[].serviceMonitors[].note / podMonitors[].note " +
				"for the monitor endpoints'"
		}
	}
	return doc, targets
}

// noteCapped rewrites the verdicts of ports one door resolved and the
// accumulator refused. internal/scrape cannot see the per-pod ceilings, so its
// verdict would claim the port is served. The port is removed and the note
// replaces the door's own caveat, which would be false.
//
// Keyed by pod port: a door dedupes by it, so at most one of its verdicts
// claims any given port.
func noteCapped(verdicts []scrape.PortVerdict, refused []portRefusal, podBytes int) {
	if len(refused) == 0 {
		return
	}
	for i := range verdicts {
		v := &verdicts[i]
		// One list per ceiling: an entry with several ports can hit both, and their
		// remedies differ.
		var overCount, overBytes []string
		kept := v.Ports[:0]
		for _, p := range v.Ports {
			verdict := targetAccepted
			for _, r := range refused { // at most scrape.MaxPortsPerPod long
				if r.port == p {
					verdict = r.verdict
				}
			}
			switch verdict {
			case targetRefusedCount:
				overCount = append(overCount, strconv.Itoa(int(p)))
			case targetRefusedBytes:
				overBytes = append(overBytes, strconv.Itoa(int(p)))
			default:
				kept = append(kept, p)
			}
		}
		if len(overCount) == 0 && len(overBytes) == 0 {
			continue
		}
		v.Ports = kept
		if len(v.Ports) == 0 {
			v.Ports = nil // omitempty: an empty array reads as "resolves, to nothing"
		}
		v.Note = ""
		if len(overCount) > 0 {
			v.Note = scrape.CeilingNote("port " + strings.Join(overCount, ", "))
		}
		if len(overBytes) > 0 {
			if v.Note != "" {
				v.Note += "; "
			}
			v.Note += scrape.SizeCeilingNote("port "+strings.Join(overBytes, ", "), podBytes)
		}
	}
}

// explainMonitorEndpoint words one monitor step of the sweep, for both monitor
// kinds.
func explainMonitorEndpoint(d *targetDedup, ceilings *explainCeilings, pod *kubemeta.Pod, st sweepStep) explainMonitor {
	em := explainMonitor{Monitor: st.monitor}
	o := st.offer
	switch {
	case !o.resolved && st.kind == sweepPodMonitor:
		em.Note = scrape.PodMonitorEndpointNote(*pod, *st.endpoint)
		return em
	case !o.resolved:
		em.Note = scrape.MonitorEndpointNote(*pod, st.svc, *st.endpoint)
		return em
	}
	em.Resolved, em.URL = true, o.url
	if o.repeat {
		em.Note = "already folded in through an earlier Service selecting this pod; each monitor endpoint is honoured once per URL, so this repeat changes nothing"
		return em
	}
	em.Note = explainOfferNote(d, ceilings, o)
	return em
}

// explainOfferNote is the note for a resolved monitor endpoint that was not a
// repeat.
func explainOfferNote(d *targetDedup, ceilings *explainCeilings, o endpointOffer) string {
	if o.merged {
		return "merged into the target already held for this URL" + ceilings.note(o.url, o.rep)
	}
	// A refused endpoint resolved to a URL but is not scraped, so it needs a
	// note; empty when it was accepted.
	return o.refused.note("this endpoint", d.podBytes)
}
