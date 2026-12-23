// SPDX-License-Identifier: MIT

package server

// podSweep, the ONE walk over every door that can produce a target for a pod.
// nodeTargets and /v1/explain both run it; what they do with each step is all
// they differ in.

import (
	"github.com/JohanLindvall/kubescrape/internal/scrape"
	"github.com/JohanLindvall/kubescrape/internal/servicemonitors"
	"github.com/JohanLindvall/kubescrape/internal/services"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// podSweep offers every door's targets to one pod's accumulator, in the order
// the dedup's precedence depends on: the pod's own annotations; then, per
// matched Service, the Service's annotations and the ServiceMonitor endpoints
// selecting it; then the PodMonitors. Each step is reported to the caller as it
// completes. The served derivation counts and warns, explain writes verdicts,
// and neither can walk a door the other does not, or in another order.
//
// One value serves a whole request: its maps are reused across pods, and the
// per-pod state is reset by run, never by the caller.
type podSweep struct {
	d targetDedup
	// offers dedupes monitor endpoint declarations: they are swept once per
	// matched SERVICE, so a pod behind two Services reaches the merge twice with
	// the same declaration, and the merge is a fold and cannot tell
	// (monitorOffers' doc has the whole story).
	offers monitorOffers
	// doors memoises each scrape-annotated Service's pod-independent half for
	// the request (scrape.ServiceDoor): its port selection walks a
	// tenant-authored list that nothing about the pod changes.
	doors serviceDoors
	// refusals is the scratch behind sweepStep.refused.
	refusals []portRefusal
}

// portRefusal is a port one annotation door resolved and the accumulator turned
// away. Only the accumulator knows: the per-pod ceilings bind across every door
// at once, so two doors individually under them can still overflow together.
type portRefusal struct {
	port    int32
	verdict targetVerdict
}

type sweepKind uint8

const (
	sweepPodDoor        sweepKind = iota // the pod's own annotations
	sweepServiceDoor                     // svc's annotations
	sweepServiceMonitor                  // one ServiceMonitor endpoint, reached through svc
	sweepPodMonitor                      // one PodMonitor endpoint
)

// sweepStep is what one step of the sweep did.
type sweepStep struct {
	kind sweepKind
	// svc is the matched Service (sweepServiceDoor, sweepServiceMonitor). Its
	// door step always comes first, whether or not it is annotated.
	svc *services.Service
	// refused is what the ceilings refused of an annotation door's targets.
	// Valid until the next step.
	refused []portRefusal
	// monitor ("ns/name"), endpoint and offer describe a monitor step. offer.held
	// is valid until the next step.
	monitor  string
	endpoint *servicemonitors.Endpoint
	offer    endpointOffer
}

// run sweeps one pod, appending its targets to out. matched and podMonitors are
// the Services and PodMonitors selecting the pod.
func (w *podSweep) run(out *[]kubemeta.ScrapeTarget, pod *kubemeta.Pod, matched []*services.Service, monitored map[string][]monitorEndpoint, podMonitors []podMonitorRef, visit func(sweepStep)) {
	w.d.reset(out)
	w.offers.reset()

	visit(sweepStep{kind: sweepPodDoor, refused: w.addDoor(scrape.PodTargets(*pod))})
	for _, svc := range matched {
		visit(sweepStep{kind: sweepServiceDoor, svc: svc, refused: w.addDoor(w.doors.targets(*pod, svc))})
		for _, sme := range monitored[svc.UID] {
			visit(sweepStep{
				kind: sweepServiceMonitor, svc: svc, monitor: sme.monitor, endpoint: sme.endpoint,
				offer: w.d.offerServiceMonitor(&w.offers, pod, svc, sme),
			})
		}
	}
	// No offer dedup on this sweep: a PodMonitor selects PODS, so each of its
	// endpoints is offered once per pod with no enclosing per-Service loop and
	// there is no repeat to suppress.
	for _, pm := range podMonitors {
		for i := range pm.monitor.Endpoints {
			ep := &pm.monitor.Endpoints[i]
			visit(sweepStep{
				kind: sweepPodMonitor, monitor: pm.name, endpoint: ep,
				offer: w.d.offerPodMonitor(pod, pm.name, ep),
			})
		}
	}
}

// addDoor offers an annotation door's targets to the accumulator, returning the
// ones it refused.
func (w *podSweep) addDoor(targets []kubemeta.ScrapeTarget) []portRefusal {
	w.refusals = w.refusals[:0]
	for _, t := range targets {
		if v := w.d.add(t); !v.ok() {
			w.refusals = append(w.refusals, portRefusal{port: t.Port, verdict: v})
		}
	}
	return w.refusals
}
