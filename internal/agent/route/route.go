// SPDX-License-Identifier: MIT

// Package route fans exported payloads out to multiple destinations/tenants by
// Kubernetes namespace: each route matches `k8s.namespace.name` globs and forwards to
// its own OTLP client; unmatched resources go to the default exporter. The first
// matching route wins.
//
// It sits between the transforms and the delivery chain (producers → transform → router
// → {default buffered chain | route clients}).
//
// Never mutate the caller's payload: producers retry the SAME object, and the
// spanmetrics tap reads it after the export. A payload that goes whole to one
// destination, with no script marker, is forwarded uncopied, so a destination may only
// READ what it is handed; a split COPIES resources.
//
// Delivery is at-least-once per destination: a failed destination fails the whole
// export, and the retry sends duplicates to those that succeeded, unless the payload is
// marked with Reoffer (reoffer.go).
//
// Route destinations are direct clients: a route outage is back-pressure to the
// producer, not spooling.
package route

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/ptrace"

	"github.com/JohanLindvall/kubescrape/internal/agent/otlpexport"
	"github.com/JohanLindvall/kubescrape/internal/logdedupe"
	"github.com/JohanLindvall/kubescrape/internal/metrics"
	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// Config is the agent config's routing section.
type Config struct {
	Routes []Route `json:"routes"`
}

type Route struct {
	Name string `json:"name"`
	// Namespaces are glob patterns matched against k8s.namespace.name
	// (path.Match syntax: "team-a-*", "prod").
	Namespaces []string `json:"namespaces"`
	// Endpoint overrides the OTLP destination (empty = the default endpoint, for
	// header-only tenant routing).
	Endpoint string `json:"endpoint,omitempty"`
	// Headers are extra headers for this route (e.g. X-Scope-OrgID).
	Headers map[string]string `json:"headers,omitempty"`

	// Credentials for this route's destination. A route naming its OWN endpoint does
	// NOT inherit the default chain's credentials: that would disclose them to another
	// host, often another tenant's.
	//
	// A route with no endpoint, or repeating -otlp-endpoint, IS the default
	// destination: it inherits everything, and a field set here wins. See
	// otlpexport.ExportConfig.RouteConfig.
	BearerTokenFile string `json:"bearerTokenFile,omitempty"`
	ClientCertFile  string `json:"clientCertFile,omitempty"`
	ClientKeyFile   string `json:"clientKeyFile,omitempty"`
	CAFile          string `json:"caFile,omitempty"`
	// Insecure allows plaintext gRPC to this route (for HTTP the scheme in Endpoint
	// decides). Nil INHERITS -otlp-insecure: it is transport, not a credential, and a
	// plain bool would silently mean TLS.
	Insecure *bool `json:"insecure,omitempty"`
	// InsecureSkipVerify skips verifying the destination's TLS certificate. Unlike
	// Insecure it is NOT inherited by a route with its own endpoint: it is a trust
	// decision about the deployment's own collector.
	InsecureSkipVerify *bool `json:"insecureSkipVerify,omitempty"`
}

// ExportOverride is the route's destination fields in the shape
// otlpexport.ExportConfig.RouteConfig reads.
func (rt Route) ExportOverride() otlpexport.ExportOverride {
	return otlpexport.ExportOverride{
		Endpoint:           rt.Endpoint,
		Headers:            rt.Headers,
		BearerTokenFile:    rt.BearerTokenFile,
		CAFile:             rt.CAFile,
		Insecure:           rt.Insecure,
		InsecureSkipVerify: rt.InsecureSkipVerify,
		ClientCertFile:     rt.ClientCertFile,
		ClientKeyFile:      rt.ClientKeyFile,
	}
}

// Exporter is a full destination for logs and metrics; traces are optional
// (TracesExporter).
type Exporter interface {
	ExportLogs(ctx context.Context, ld plog.Logs) error
	ExportMetrics(ctx context.Context, md pmetric.Metrics) error
}

type TracesExporter interface {
	ExportTraces(ctx context.Context, td ptrace.Traces) error
}

// Destination pairs a compiled route with its exporter.
type Destination struct {
	Name       string
	Namespaces []string
	Exporter   Exporter
}

// ScriptMarker is the reserved resource attribute a transform script's route("name")
// verb stamps. The router honors it BEFORE the namespace globs and strips it from the
// outgoing copy. An unknown name falls to the default chain with a throttled warning,
// never to loss.
const ScriptMarker = "kubescrape.route"

// Router splits payloads across destinations.
type Router struct {
	def   Exporter
	dests []Destination
	// unknownRouteGate throttles the unknown-ScriptMarker warning, which would repeat
	// per record.
	unknownRouteGate logdedupe.Throttle
	// log is nil in production, meaning the process default (see logger()).
	log *slog.Logger
	// health[i] narrates dests[i]'s outcomes; nil for a destination that narrates
	// itself (otlpexport.HealthReporter).
	health []*otlpexport.FailureReporter
	// nsMemo remembers namespace verdicts (nsmemo.go). dests must not change after New,
	// or they go stale.
	nsMemo nsMemo
	// counters[i][signal] are dests[i]'s outcome counters, bound once: WithLabelValues
	// allocates and takes the vec's mutex on every call.
	counters [][numSignals]routeCounters
}

type routeCounters struct{ routed, failed *metrics.RegCounter }

// The signals a destination's counters are bound for, in signalIndex order.
const numSignals = 3

var signalNames = [numSignals]string{"logs", "metrics", "traces"}

// signalIndex maps an export's signal name to its counters.
func signalIndex(signal string) int {
	switch signal {
	case "logs":
		return 0
	case "metrics":
		return 1
	default:
		return 2
	}
}

// New builds a Router forwarding unmatched resources to def.
func New(def Exporter, dests []Destination) *Router {
	r := &Router{def: def, dests: dests}
	r.health = make([]*otlpexport.FailureReporter, len(dests))
	r.counters = make([][numSignals]routeCounters, len(dests))
	for i, d := range dests {
		// Bound up front, so a configured route publishes 0 rather than being absent
		// until its first part.
		for s, sig := range signalNames {
			r.counters[i][s] = routeCounters{
				routed: obs.Routed.WithLabelValues(d.Name, sig),
				failed: obs.RouteFailures.WithLabelValues(d.Name, sig),
			}
		}
		// A destination that narrates itself (an *otlpexport.Client) must not be
		// narrated twice.
		if hr, ok := d.Exporter.(otlpexport.HealthReporter); ok && hr.ReportsHealth() {
			continue
		}
		// The route NAME: a Destination does not know its endpoint, which the startup
		// summary logs.
		r.health[i] = otlpexport.NewFailureReporter(nil, "a routing destination", "route", d.Name)
	}
	return r
}

// noteDest counts and narrates one destination's result for one signal. Only a
// DELIVERED part counts as routed; counting before the send would tally attempts.
func (r *Router) noteDest(i int, signal string, err error) error {
	c := r.counters[i][signalIndex(signal)]
	if err == nil {
		c.routed.Inc()
	} else {
		c.failed.Inc()
	}
	if i < len(r.health) && r.health[i] != nil {
		r.health[i].Note(signal, err)
	}
	return err
}

// match returns the destination index for a resource (-1 = default) and whether a
// ScriptMarker was present. A marker forces the SPLIT path even for the default
// destination, because it may only be stripped from a copy.
//
// note gates the unknown-route report: split matches the resource at a run's boundary
// twice, and only its grouping pass may count it.
func (r *Router) match(res pcommon.Resource, note bool) (idx int, marked bool) {
	v := r.decide(res.Attributes(), false)
	if note && v.reason == reasonMarkerNamesNoRoute {
		obs.RouteUnknown.Inc()
		if r.unknownRouteGate.Allow(time.Minute) {
			r.logger().Warn("a transform script routed a payload to a name no route defines; it goes to the default "+
				"chain instead, so the records are delivered but not to the tenant the script asked for",
				"route", v.want)
		}
	}
	return v.idx, v.marked
}

// The branches a routing decision can take, as the Debug line names them.
const (
	reasonScriptMarker       = "scriptMarker"
	reasonMarkerNamesNoRoute = "scriptMarkerNamesNoRoute"
	reasonNoNamespace        = "noNamespaceAttribute"
	reasonNamespaceGlob      = "namespaceGlob"
	reasonNoGlobMatched      = "noGlobMatched"
)

// verdict is one resource's routing decision. Its strings are views of payload
// attributes or constants, so building one allocates nothing.
type verdict struct {
	idx    int
	marked bool
	reason string
	want   string // the ScriptMarker's value, when marked
	ns     string // the namespace attribute's value, when the decision read it
	pat    string // the glob that matched; filled only when narrating
}

// decide is THE routing decision, shared by match and explainExport so the Debug line
// cannot describe a different router.
//
// narrate also fills in the glob that matched, which the namespace memo does not keep,
// so it bypasses the memo. It changes no idx.
func (r *Router) decide(attrs pcommon.Map, narrate bool) verdict {
	if v, ok := attrs.Get(ScriptMarker); ok {
		want := v.Str()
		for i, d := range r.dests {
			if d.Name == want {
				return verdict{idx: i, marked: true, reason: reasonScriptMarker, want: want}
			}
		}
		return verdict{idx: -1, marked: true, reason: reasonMarkerNamesNoRoute, want: want}
	}
	// A Router with no destinations exists only to strip the marker above; skip the
	// attribute scan.
	if len(r.dests) == 0 && !narrate {
		return verdict{idx: -1, reason: reasonNoGlobMatched}
	}
	ns, ok := attrs.Get(namespaceAttr)
	if !ok {
		// Self-metrics, node and cadvisor-rollup resources carry no namespace, so only
		// a script marker can route them.
		return verdict{idx: -1, reason: reasonNoNamespace}
	}
	out := verdict{ns: ns.Str()}
	if narrate {
		out.idx, out.pat = r.globNamespace(out.ns)
	} else {
		out.idx = r.namespaceDest(out.ns)
	}
	out.reason = reasonNoGlobMatched
	if out.idx >= 0 {
		out.reason = reasonNamespaceGlob
	}
	return out
}

func (r *Router) ExportLogs(ctx context.Context, ld plog.Logs) error {
	groups, whole := r.split("logs", ld.ResourceLogs().Len(), func(i int) pcommon.Resource {
		return ld.ResourceLogs().At(i).Resource()
	})
	if groups == nil { // one destination, forwarded uncopied
		if whole >= 0 {
			return r.noteDest(whole, "logs", r.dests[whole].Exporter.ExportLogs(ctx, ld))
		}
		return r.def.ExportLogs(ctx, ld)
	}
	parts := make([]plog.Logs, len(r.dests)+1)
	for i := range parts {
		parts[i] = plog.NewLogs()
	}
	// COPY, never move: the producer retries the SAME object, and the spanmetrics tap
	// reads it after the forward.
	rls := ld.ResourceLogs()
	for i := 0; i < rls.Len(); i++ {
		g := groups[i]
		dst := parts[g+1].ResourceLogs().AppendEmpty()
		rls.At(i).CopyTo(dst)
		stripMarker(dst.Resource())
	}
	var def func() error
	if parts[0].ResourceLogs().Len() > 0 {
		def = func() error { return r.def.ExportLogs(ctx, parts[0]) }
	}
	return r.sendSplit(ctx, "logs", def,
		func(i int) bool { return parts[i+1].ResourceLogs().Len() > 0 },
		func(i int) error { return r.dests[i].Exporter.ExportLogs(ctx, parts[i+1]) })
}

func (r *Router) ExportMetrics(ctx context.Context, md pmetric.Metrics) error {
	groups, whole := r.split("metrics", md.ResourceMetrics().Len(), func(i int) pcommon.Resource {
		return md.ResourceMetrics().At(i).Resource()
	})
	if groups == nil { // see ExportLogs
		if whole >= 0 {
			return r.noteDest(whole, "metrics", r.dests[whole].Exporter.ExportMetrics(ctx, md))
		}
		return r.def.ExportMetrics(ctx, md)
	}
	parts := make([]pmetric.Metrics, len(r.dests)+1)
	for i := range parts {
		parts[i] = pmetric.NewMetrics()
	}
	rms := md.ResourceMetrics()
	for i := 0; i < rms.Len(); i++ {
		g := groups[i]
		dst := parts[g+1].ResourceMetrics().AppendEmpty()
		rms.At(i).CopyTo(dst)
		stripMarker(dst.Resource())
	}
	var def func() error
	if parts[0].ResourceMetrics().Len() > 0 {
		def = func() error { return r.def.ExportMetrics(ctx, parts[0]) }
	}
	return r.sendSplit(ctx, "metrics", def,
		func(i int) bool { return parts[i+1].ResourceMetrics().Len() > 0 },
		func(i int) error { return r.dests[i].Exporter.ExportMetrics(ctx, parts[i+1]) })
}

// ExportTraces splits and forwards like ExportLogs. The default exporter may not
// support traces; it then errors only if its share is non-empty.
func (r *Router) ExportTraces(ctx context.Context, td ptrace.Traces) error {
	groups, whole := r.split("traces", td.ResourceSpans().Len(), func(i int) pcommon.Resource {
		return td.ResourceSpans().At(i).Resource()
	})
	defTraces, defOK := r.def.(TracesExporter)
	if groups == nil { // see ExportLogs
		if whole >= 0 {
			return r.noteDest(whole, "traces", r.exportRouteTraces(ctx, whole, td))
		}
		if !defOK {
			return errors.New("default exporter does not support traces")
		}
		return defTraces.ExportTraces(ctx, td)
	}
	parts := make([]ptrace.Traces, len(r.dests)+1)
	for i := range parts {
		parts[i] = ptrace.NewTraces()
	}
	rss := td.ResourceSpans()
	for i := 0; i < rss.Len(); i++ {
		g := groups[i]
		dst := parts[g+1].ResourceSpans().AppendEmpty()
		rss.At(i).CopyTo(dst)
		stripMarker(dst.Resource())
	}
	var def func() error
	if parts[0].ResourceSpans().Len() > 0 {
		def = func() error {
			if !defOK {
				return errors.New("default exporter does not support traces")
			}
			return defTraces.ExportTraces(ctx, parts[0])
		}
	}
	return r.sendSplit(ctx, "traces", def,
		func(i int) bool { return parts[i+1].ResourceSpans().Len() > 0 },
		func(i int) error { return r.exportRouteTraces(ctx, i, parts[i+1]) })
}

// sendSplit sends one split payload's non-empty shares and joins their results. def is
// nil when the default share is empty.
//
// For a Reoffered payload the route shares go FIRST, and a TRANSIENT failure among them
// withholds the default share, since the retry would spool it a second time. The error
// is then transient, so the producer retries rather than dropping a batch whose default
// share has not gone anywhere.
func (r *Router) sendSplit(ctx context.Context, signal string, def func() error,
	hasRoute func(int) bool, sendRoute func(int) error) error {
	reoffer := def != nil && Reoffered(ctx)
	var errs []error
	if def != nil && !reoffer {
		errs = append(errs, def())
	}
	for i := range r.dests {
		if hasRoute(i) {
			errs = append(errs, r.noteDest(i, signal, sendRoute(i)))
		}
	}
	if reoffer {
		if otlpexport.AnyTransient(errs) {
			if r.debugEnabled() {
				r.logger().Debug("a route share failed transiently; holding this payload's default share for the producer's retry",
					"signal", signal)
			}
			return joinShares(errs)
		}
		errs = append(errs, def())
	}
	return joinShares(errs)
}

// joinShares is JoinErrs for the results of shares that were all sent, so that a nil
// result is a share its destination accepted.
func joinShares(errs []error) error {
	err := otlpexport.JoinErrs(errs)
	if err != nil && slices.Contains(errs, nil) {
		return otlpexport.MarkPartlyDelivered(err)
	}
	return err
}

// exportRouteTraces sends td to route i. A destination without trace support fails like
// any other, so noteDest reports it.
func (r *Router) exportRouteTraces(ctx context.Context, i int, td ptrace.Traces) error {
	d := r.dests[i]
	te, ok := d.Exporter.(TracesExporter)
	if !ok {
		return errors.New("route " + d.Name + " does not support traces")
	}
	return te.ExportTraces(ctx, td)
}

// split computes the payload's routing. groups == nil means NO split: every resource
// goes to one destination (whole, -1 = the default chain) and none carries a script
// marker. Otherwise groups[i] is resource i's destination and whole is meaningless.
//
// The no-split answer must not allocate: it is the usual case for every export. So
// extend the run of resources sharing one unmarked destination first, and build the
// slice only where it breaks.
func (r *Router) split(signal string, n int, res func(int) pcommon.Resource) (groups []int, whole int) {
	// ONE Enabled call per export: explainExport walks every resource.
	dbg := r.debugEnabled()
	whole = -1
	i := 0
	for ; i < n; i++ {
		idx, marked := r.match(res(i), false)
		if marked || (i > 0 && idx != whole) {
			break
		}
		whole = idx
	}
	if i == n {
		if dbg {
			r.explainExport(signal, n, res, nil, whole)
		}
		return nil, whole
	}
	groups = make([]int, n)
	for j := 0; j < i; j++ {
		groups[j] = whole
	}
	for ; i < n; i++ {
		groups[i], _ = r.match(res(i), true)
	}
	if dbg {
		r.explainExport(signal, n, res, groups, -1)
	}
	return groups, -1
}

// stripMarker removes the script-routing marker from a COPIED resource.
func stripMarker(res pcommon.Resource) {
	res.Attributes().Remove(ScriptMarker)
}
