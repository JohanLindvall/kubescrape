// SPDX-License-Identifier: MIT

package scrape

import (
	"github.com/JohanLindvall/kubescrape/internal/agent/attrs"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// Finding served targets that share one exported series identity.
//
// The agent exports a target as job = service.namespace/service.name and
// instance = host:port; the path is only in url.full, which OTLP→Prometheus
// translation does not make a label. So two paths on one container port, or two
// hostNetwork replicas of one workload annotated with one port, arrive as one
// (job, instance), and `up` and every shared metric name conflict.
//
// Both targets are still served and the collision reported: two paths are two
// GETs, so merging would mean silently dropping one. The scan covers the whole
// node because hostNetwork replicas collide across pods: a target's port comes
// from an annotation, not from an observed bind.
//
// Different workloads sharing host:port are not reported: their jobs differ, so
// no series collide.
//
// The job must come from attrs.ServiceName, which the agent exports under; a
// second derivation could drift. A resourceAttributes template overriding
// service.name on the agent is not visible here.

// CollidingTarget names one member of an InstanceCollision. Pod is needed because
// two hostNetwork replicas agree on every other field.
type CollidingTarget struct {
	URL     string `json:"url"`
	Source  string `json:"source"`
	Monitor string `json:"monitor,omitempty"`
	Pod     string `json:"pod"` // "namespace/name"
}

// InstanceCollision is one exported series identity shared by two or more served
// targets, held in served order.
type InstanceCollision struct {
	// Job is the shared Prometheus job, "namespace/workload".
	Job string `json:"job"`
	// Address is the shared host:port, the Prometheus instance.
	Address string            `json:"address"`
	Targets []CollidingTarget `json:"targets"`
}

// instanceKey is a target's exported identity; a struct, so keying allocates
// nothing.
type instanceKey struct {
	namespace string // service.namespace
	service   string // service.name
	address   string // service.instance.id
}

// instanceSlot is what the scan remembers per identity.
type instanceSlot struct {
	first int
	group int // index into the result, or -1 while the identity is still unique
}

// InstanceScan finds the served targets that share one exported identity. The
// zero value is ready; reuse one to avoid allocating its map again. Not safe for
// concurrent use.
type InstanceScan struct {
	seen map[instanceKey]instanceSlot
}

// Collisions reports the identities that more than one of targets exports, in
// first-appearance order, each group in served order. A caller passing one pod's
// targets does not see collisions across pods.
func (s *InstanceScan) Collisions(targets []kubemeta.ScrapeTarget) []InstanceCollision {
	if len(targets) < 2 {
		return nil // nothing to collide with, and the map is never touched
	}
	if s.seen == nil {
		s.seen = make(map[instanceKey]instanceSlot, len(targets))
	} else {
		clear(s.seen)
	}
	var out []InstanceCollision
	for i := range targets {
		k := identityOf(&targets[i])
		slot, dup := s.seen[k]
		if !dup {
			s.seen[k] = instanceSlot{first: i, group: -1}
			continue
		}
		if slot.group < 0 {
			slot.group = len(out)
			s.seen[k] = slot
			out = append(out, InstanceCollision{
				Job:     k.namespace + "/" + k.service,
				Address: k.address,
				Targets: []CollidingTarget{describeColliding(&targets[slot.first])},
			})
		}
		g := &out[slot.group]
		g.Targets = append(g.Targets, describeColliding(&targets[i]))
	}
	return out
}

// identityOf is the (job, instance) a target will be exported under.
func identityOf(t *kubemeta.ScrapeTarget) instanceKey {
	return instanceKey{
		namespace: t.Pod.Namespace,
		service:   attrs.ServiceName(t.Pod),
		address:   t.Address,
	}
}

func describeColliding(t *kubemeta.ScrapeTarget) CollidingTarget {
	return CollidingTarget{
		URL:     t.URL,
		Source:  t.Source,
		Monitor: t.Monitor,
		Pod:     t.Pod.Namespace + "/" + t.Pod.Name,
	}
}
