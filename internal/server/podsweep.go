// SPDX-License-Identifier: MIT

package server

import (
	"github.com/JohanLindvall/kubescrape/internal/scrape"
	"github.com/JohanLindvall/kubescrape/internal/servicemonitors"
	"github.com/JohanLindvall/kubescrape/internal/services"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// podSweep offers every door's targets to one pod's accumulator, in the order
// the dedup's precedence depends on: the pod's own annotations; then, per
// matched Service, its annotations and the ServiceMonitor endpoints selecting
// it; then the PodMonitors. nodeTargets and /v1/explain both run it and differ
// only in what they do with each reported step.
//
// One value serves a whole request: its maps are reused across pods, and run
// resets the per-pod state.
type podSweep struct {
	d      targetDedup
	offers monitorOffers
	// doors memoises each Service's pod-independent half for the request.
	doors serviceDoors
	// refusals is the scratch behind sweepStep.refused.
	refusals []portRefusal
}

// portRefusal is a port one annotation door resolved and the accumulator turned
// away. Only the accumulator knows: the per-pod ceilings bind across all doors.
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
	// No offer dedup here: a PodMonitor selects pods, so each of its endpoints is
	// offered once per pod.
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
