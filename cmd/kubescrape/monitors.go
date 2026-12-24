// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/dynamic/dynamicinformer"
	"k8s.io/client-go/tools/cache"

	"github.com/JohanLindvall/kubescrape/internal/cli"
	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/internal/servicemonitors"
)

// startServiceMonitors sets up and starts the monitor informers. When neither CRD
// is installed it warns and returns a nil Index, not an error.
func startServiceMonitors(ctx context.Context, dynClient dynamic.Interface, disco discovery.DiscoveryInterface, resync time.Duration, allowNS map[string]bool, log *slog.Logger) (*servicemonitors.Index, []syncGate, error) {
	// Disable only when discovery ANSWERS that neither CRD is served: an informer
	// for a missing CRD would wedge readiness. Failing to ask is fatal, or a
	// momentary API error would drop every monitor target for the process lifetime.
	// The two CRDs install independently.
	served, err := monitoringResources(disco)
	if err != nil {
		return nil, nil, fmt.Errorf("checking for the monitoring CRDs: %w", err)
	}
	haveSM, havePM := served[servicemonitors.GVR.Resource], served[servicemonitors.PodGVR.Resource]
	if !haveSM && !havePM {
		log.Warn("servicemonitors requested but neither the ServiceMonitor nor the PodMonitor CRD is available; disabling")
		return nil, nil, nil
	}
	dynFactory := dynamicinformer.NewDynamicSharedInformerFactory(dynClient, resync)
	monitors := servicemonitors.NewIndex()
	// kubescrape_monitor_parse_errors_total counts only news, so this gauge is what
	// shows a monitor that is still broken.
	obs.RegisterMonitorsRejected(monitorsRejectedHook(monitors, haveSM, havePM))
	var synced []syncGate
	if haveSM {
		smSynced, err := monitorInformer(dynFactory, servicemonitors.GVR, kindServiceMonitor, allowNS, log,
			monitors.UpsertChanged, monitors.Delete)
		if err != nil {
			return nil, nil, err
		}
		// Readiness must cover both monitor caches: /v1/nodes/{node}/targets reads
		// the PodMonitor index too.
		synced = append(synced, syncGate{kindServiceMonitor, smSynced})
	}

	// Probes are deliberately unsupported: blackbox probing has no node affinity.
	if havePM {
		pmSynced, err := monitorInformer(dynFactory, servicemonitors.PodGVR, kindPodMonitor, allowNS, log,
			monitors.UpsertPodMonitorChanged, monitors.DeletePodMonitor)
		if err != nil {
			return nil, nil, err
		}
		synced = append(synced, syncGate{kindPodMonitor, pmSynced})
		log.Info("podmonitor discovery enabled")
	}
	dynFactory.Start(ctx.Done())
	log.Info("monitor discovery enabled", "servicemonitors", haveSM, "podmonitors", havePM)
	return monitors, synced, nil
}

// monitorUpsert is one monitor kind's index upsert; news is false when the
// delivery repeats one already reported.
type monitorUpsert = func(*unstructured.Unstructured) (eps []servicemonitors.Endpoint, news bool, err error)

// monitorInformer wires one monitor kind's informer. Both kinds must share this
// chain: it holds the namespace gate, which is the multi-tenant boundary.
func monitorInformer(
	dynFactory dynamicinformer.DynamicSharedInformerFactory,
	gvr schema.GroupVersionResource,
	kind string,
	allowNS map[string]bool,
	log *slog.Logger,
	upsert monitorUpsert,
	del func(namespace, name string),
) (cache.InformerSynced, error) {
	inf := dynFactory.ForResource(gvr).Informer()
	if err := inf.SetTransform(stripManagedFields); err != nil {
		return nil, fmt.Errorf("%s informer transform: %w", kind, err)
	}
	if err := watchErrors(inf, gvr.Resource); err != nil {
		return nil, fmt.Errorf("%s watch error handler: %w", kind, err)
	}
	refused := newMonitorRefusals()
	reg, err := inf.AddEventHandler(typedHandler(freshness.slot(gvr.Resource),
		func(u *unstructured.Unstructured) {
			if !monitorAllowed(allowNS, refused, kind, u, log) {
				return
			}
			eps, news, err := upsert(u)
			if err != nil {
				// An unparseable monitor is dropped from the index with every target it
				// contributed, so it is counted. Only on news: a resync re-delivers the
				// same broken monitor every period.
				if news {
					obs.MonitorParseErrors.WithLabelValues(kind).Inc()
					log.Warn("parsing "+kind, "error", err,
						"namespace", u.GetNamespace(), "name", u.GetName())
				}
				return
			}
			if news {
				// Only on news, or a resync repeats the report every period.
				warnIgnored(log, kind, u, eps)
			}
		},
		func(u *unstructured.Unstructured) {
			refused.forget(u.GetNamespace(), u.GetName())
			del(u.GetNamespace(), u.GetName())
		},
	))
	if err != nil {
		return nil, fmt.Errorf("registering %s handler: %w", kind, err)
	}
	return reg.HasSynced, nil
}

// parseNamespaceSet turns a comma-separated flag value into a lookup set. An
// empty or whitespace-only value yields nil, meaning "no restriction".
func parseNamespaceSet(s string) map[string]bool {
	nss := cli.SplitList(s)
	if len(nss) == 0 {
		return nil
	}
	out := make(map[string]bool, len(nss))
	for _, ns := range nss {
		out[ns] = true
	}
	return out
}

// monitorAllowed reports whether a monitor's namespace is one the operator
// permits to drive scrapes. A nil set allows everything (the default).
//
// It must gate indexing, not target derivation: an indexed monitor widens
// AuthSecretRefs, the allowlist of Secrets /v1/scrape-auth will read. A refusal is
// reported once per change of the monitor, since informers re-deliver every object.
func monitorAllowed(allowNS map[string]bool, refused *monitorRefusals, kind string, u *unstructured.Unstructured, log *slog.Logger) bool {
	if allowNS == nil || allowNS[u.GetNamespace()] {
		return true
	}
	if refused.news(u) {
		obs.MonitorNamespaceRefused.WithLabelValues(kind).Inc()
		log.Info("monitor ignored: its namespace is not permitted by -monitor-namespaces",
			"kind", kind, "monitor", u.GetNamespace()+"/"+u.GetName())
	}
	return false
}

// monitorRefusals records the resourceVersion at which each refused monitor was
// reported. It is bounded by the monitors the informer caches; the delete handler
// clears entries.
type monitorRefusals struct {
	mu   sync.Mutex
	seen map[string]string // namespace/name -> reported resourceVersion
}

func newMonitorRefusals() *monitorRefusals {
	return &monitorRefusals{seen: make(map[string]string)}
}

// news reports whether u's refusal is unreported at its resourceVersion. An empty
// one is always news.
func (r *monitorRefusals) news(u *unstructured.Unstructured) bool {
	key, rv := u.GetNamespace()+"/"+u.GetName(), u.GetResourceVersion()
	r.mu.Lock()
	defer r.mu.Unlock()
	prev, seen := r.seen[key]
	r.seen[key] = rv
	return !seen || rv == "" || prev != rv
}

func (r *monitorRefusals) forget(namespace, name string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.seen, namespace+"/"+name)
}

// The kind label every monitor metric shares.
const (
	kindServiceMonitor = "servicemonitor"
	kindPodMonitor     = "podmonitor"
)

// monitorsRejectedHook adapts the index's Rejected counts to the watched kinds.
// An unwatched kind is absent rather than 0, which would claim it is clean.
func monitorsRejectedHook(monitors *servicemonitors.Index, haveSM, havePM bool) func() map[string]int {
	return func() map[string]int {
		sm, pm := monitors.Rejected()
		out := make(map[string]int, 2)
		if haveSM {
			out[kindServiceMonitor] = sm
		}
		if havePM {
			out[kindPodMonitor] = pm
		}
		return out
	}
}

// monitoringResources lists which monitoring.coreos.com resources the cluster
// serves. It answers per resource: another CRD (PrometheusRule) can register the
// group alone. A missing group is an empty set, not an error.
func monitoringResources(d discovery.DiscoveryInterface) (map[string]bool, error) {
	list, err := d.ServerResourcesForGroupVersion(servicemonitors.GVR.GroupVersion().String())
	if err != nil {
		if apierrors.IsNotFound(err) || apimeta.IsNoMatchError(err) {
			return map[string]bool{}, nil
		}
		return nil, err
	}
	out := map[string]bool{}
	for _, r := range list.APIResources {
		out[r.Name] = true
	}
	return out, nil
}

// warnIgnored reports the endpoint fields of a monitor that kubescrape parsed but
// does not interpret, so a user learns that part of their CR has no effect.
func warnIgnored(log *slog.Logger, kind string, u *unstructured.Unstructured, eps []servicemonitors.Endpoint) {
	if fields := servicemonitors.IgnoredFields(eps); len(fields) > 0 {
		obs.MonitorFieldsIgnored.WithLabelValues(kind).Inc()
		log.Warn("monitor uses fields kubescrape does not interpret; those clauses have no effect",
			"kind", kind, "monitor", u.GetNamespace()+"/"+u.GetName(),
			"fields", strings.Join(fields, ","))
	}
}
