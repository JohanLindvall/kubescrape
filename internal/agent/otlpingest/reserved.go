// SPDX-License-Identifier: MIT

package otlpingest

// Reserved-attribute stripping at first receipt.
//
// kubescrape reserves a few attribute keys as its own plumbing, and their consumers
// only check presence, so a sender's copy would steer routing (and tenant headers)
// or be deleted as an operator's drop(). It must die at the application-facing hop.
// The trace tier's internal receiver does not strip: its payloads were sanitized
// when an application pushed them.
//
// The sender's own identity claim (ReservedAttrs.Identity) rides the same walk.

import (
	"context"
	"log/slog"
	"slices"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/ptrace"

	"github.com/JohanLindvall/kubescrape/internal/agent/attrs"
	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// ReservedAttrs names the attribute keys an application-facing receiver strips from
// every accepted payload. The zero value strips nothing.
//
// Resource/Element and Identity are reported separately because they mean opposite
// things: only kubescrape has a reason to set a plumbing marker, while every
// conformant SDK ships identity attributes and their removal is routine.
type ReservedAttrs struct {
	// Resource keys are plumbing markers on a resource. Counted in
	// kubescrape_ingest_reserved_stripped_total{key} and warned about.
	Resource []string
	// Element keys are plumbing markers on log records, spans, metric Metadata and
	// data points: everywhere the transform prune reads its drop marker. Reported
	// like Resource.
	Element []string
	// Identity keys are the sender's identity claim on a resource
	// (Enricher.SenderIdentityStrip). Counted in
	// kubescrape_ingest_identity_stripped_total{key} and logged at Debug.
	Identity []string
}

func (r ReservedAttrs) empty() bool {
	return len(r.Resource) == 0 && len(r.Element) == 0 && len(r.Identity) == 0
}

// senderControlledIdentity are attrs.ReservedIdentity keys left to the sender. With
// service.name, which is sender-controlled by design, they are how a sender names
// itself to the backend, and nothing in kubescrape keys on them. Taking them would
// gain no protection and cost a plain-SDK sender its instance identity.
//
// resolvedWins reads this list and the receipt strip derives from resolvedWins, so
// the exemption holds on both the stripped and the resolved path.
var senderControlledIdentity = []string{"service.namespace", "service.instance.id"}

// SenderIdentityStrip returns the resource keys an application-facing receiver
// strips at first receipt as a sender's identity claim (ReservedAttrs.Identity).
//
// internal/agent/route keys tenancy on k8s.namespace.name, so a pod declaring
// another namespace would have its records exported to that tenant's endpoint under
// that tenant's headers. Enrichment cannot stand in for the strip: it has nothing
// to correct on a resource it cannot resolve. The cost is that an unresolvable
// sender loses its honestly declared k8s.pod.name and siblings, which nothing here
// can tell from forged ones, and one resolved only by pod UID loses its container
// name, which a pod-level answer cannot supply.
//
// The keys are attrs.ReservedIdentityKeys() filtered through resolvedWins, so the
// strip and the merge cannot disagree about what a sender owns. Both kinds of
// lookup key are exempt, because the strip runs before enrichment, which would
// otherwise have nothing to resolve by.
//
// Accepted residual: the same tenancy crossing is still reachable through the
// lookup keys. The metadata service is unauthenticated and serves every container's
// id and pod UID, cluster-wide, so a pod can read a victim's container.id, push it,
// and have the victim's namespace written onto its resource. Refusing objects on
// other nodes would not close this, since a co-located victim stays reachable, and
// it would break senders that describe objects across the cluster, the trace tier,
// and receivers behind a Service. Closing it takes authentication on the listener
// or the metadata service.
func (e *Enricher) SenderIdentityStrip() []string {
	lookup := slices.Concat(e.containerIDKeys, e.podUIDKeys)
	return slices.DeleteFunc(attrs.ReservedIdentityKeys(), func(k string) bool {
		return !e.resolvedWins(k, lookup)
	})
}

const reservedWarnEvery = time.Minute

// removeAll deletes every entry keyed k from m and returns how many it removed.
//
// pcommon.Map.Remove stops at the first match, but an OTLP attribute list may
// repeat a key, so a single Remove would leave a survivor that every Get then
// reads: sending k8s.namespace.name twice would defeat the strip.
//
// Do not loop Remove instead: it rescans from the start each time, which is
// quadratic in sender-chosen sizes. The probe keeps a clean map free, since this
// runs per record, point and span.
func removeAll(m pcommon.Map, k string) int {
	if _, ok := m.Get(k); !ok {
		return 0
	}
	n := 0
	m.RemoveIf(func(key string, _ pcommon.Value) bool {
		if key != k {
			return false
		}
		n++
		return true
	})
	return n
}

// stripReserved removes each reserved plumbing key from m, counting every
// occurrence and warning per key.
func (s *Server) stripReserved(m pcommon.Map, keys []string) {
	for _, k := range keys {
		n := removeAll(m, k)
		if n == 0 {
			continue
		}
		obs.IngestReservedStripped.WithLabelValues(k).Add(float64(n))
		if allow, _ := s.reservedWarns.Allow(k); allow {
			s.log.Warn("ingest: a sender shipped an attribute reserved for kubescrape's own plumbing; stripped at receipt so wire data cannot steer routing or masquerade as an operator-intended drop",
				"key", k, "occurrences", n)
		}
	}
}

// stripIdentity removes each sender-identity key from m. It logs at Debug, because
// honest senders ship these keys on every push.
//
// The level is checked before the throttle, whose mutex would otherwise be taken
// per key per resource of every push. The count must not depend on the log level.
func (s *Server) stripIdentity(m pcommon.Map, keys []string) {
	for _, k := range keys {
		n := removeAll(m, k)
		if n == 0 {
			continue
		}
		obs.IngestIdentityStripped.WithLabelValues(k).Add(float64(n))
		if !s.log.Enabled(context.Background(), slog.LevelDebug) {
			continue
		}
		if allow, _ := s.reservedWarns.Allow(k); allow {
			s.log.Debug("ingest: a sender declared its own Kubernetes identity; stripped at receipt because this listener authenticates nothing and routing keys tenancy on the namespace (enrichment sets these for a resource it can resolve)",
				"key", k)
		}
	}
}

// sanitizeLogs strips the reserved plumbing keys and the sender's identity claim
// from a pushed logs payload. The identity strip is resource-only: a record's
// attributes are the sender's content, and logchain.Resolver ranks identity keys
// resource-first, so a record's copy cannot satisfy a namespace rule
// (TestRecordNamespaceCannotSatisfyANamespaceAllowlist).
func (s *Server) sanitizeLogs(ld plog.Logs) {
	ra := s.cfg.ReservedAttrs
	if ra.empty() {
		return
	}
	rls := ld.ResourceLogs()
	for i := 0; i < rls.Len(); i++ {
		rl := rls.At(i)
		s.stripReserved(rl.Resource().Attributes(), ra.Resource)
		s.stripIdentity(rl.Resource().Attributes(), ra.Identity)
		if len(ra.Element) == 0 {
			continue
		}
		sls := rl.ScopeLogs()
		for j := 0; j < sls.Len(); j++ {
			lrs := sls.At(j).LogRecords()
			for k := 0; k < lrs.Len(); k++ {
				s.stripReserved(lrs.At(k).Attributes(), ra.Element)
			}
		}
	}
}

// sanitizeTraces is sanitizeLogs for traces. It must run after the RejectTraces
// guard, which refuses on a marker this removes.
func (s *Server) sanitizeTraces(td ptrace.Traces) {
	ra := s.cfg.ReservedAttrs
	if ra.empty() {
		return
	}
	rss := td.ResourceSpans()
	for i := 0; i < rss.Len(); i++ {
		rs := rss.At(i)
		s.stripReserved(rs.Resource().Attributes(), ra.Resource)
		s.stripIdentity(rs.Resource().Attributes(), ra.Identity)
		if len(ra.Element) == 0 {
			continue
		}
		sss := rs.ScopeSpans()
		for j := 0; j < sss.Len(); j++ {
			sps := sss.At(j).Spans()
			for k := 0; k < sps.Len(); k++ {
				s.stripReserved(sps.At(k).Attributes(), ra.Element)
			}
		}
	}
}

// sanitizeMetrics is sanitizeLogs for metrics.
func (s *Server) sanitizeMetrics(md pmetric.Metrics) {
	ra := s.cfg.ReservedAttrs
	if ra.empty() {
		return
	}
	rms := md.ResourceMetrics()
	for i := 0; i < rms.Len(); i++ {
		rm := rms.At(i)
		s.stripReserved(rm.Resource().Attributes(), ra.Resource)
		s.stripIdentity(rm.Resource().Attributes(), ra.Identity)
		if len(ra.Element) == 0 {
			continue
		}
		sms := rm.ScopeMetrics()
		for j := 0; j < sms.Len(); j++ {
			ms := sms.At(j).Metrics()
			for k := 0; k < ms.Len(); k++ {
				s.sanitizeMetricElements(ms.At(k), ra.Element)
			}
		}
	}
}

// sanitizeMetricElements strips keys from a metric's Metadata and from every data
// point: the transform prune reads its marker in both places.
func (s *Server) sanitizeMetricElements(m pmetric.Metric, keys []string) {
	s.stripReserved(m.Metadata(), keys)
	for a := range dataPointAttrs(m) {
		s.stripReserved(a, keys)
	}
}
