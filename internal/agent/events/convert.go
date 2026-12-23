// SPDX-License-Identifier: MIT

package events

// The involved object's identity becomes the resource, so an event about a pod correlates
// with that pod's logs and metrics.

import (
	"context"
	"errors"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"

	"github.com/JohanLindvall/kubescrape/internal/agent/attrs"
	"github.com/JohanLindvall/kubescrape/internal/agent/logchain"
	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// ScopeName is wire-visible: changing it splits every event stream at the upgrade.
const ScopeName = "github.com/JohanLindvall/kubescrape/agent/events"

// ingest converts one event into a batch entry, resolving its resource.
func (r *Reader) ingest(ctx context.Context, e *corev1.Event) {
	body := e.Message
	if body == "" {
		body = e.Reason
	}
	okey := obsKey{uid: string(e.UID), rv: e.ResourceVersion}
	if sc := r.cfg.Chain.Scrub; sc != nil {
		// Scrub before anything copies from the body. A re-delivered event is redacted
		// again but not counted again: kubescrape_log_scrubbed_total is per record.
		if r.wasObserved(okey) {
			body = sc.ScrubUncounted(body)
		} else {
			body = sc.Scrub(body)
		}
	}
	sev, sevText := severityOf(e.Type)
	key, res := r.resource(ctx, e)

	ent := entry{
		body: body, ts: eventTime(e), severity: sev, sevText: sevText,
		resKey: key, res: res, rv: e.ResourceVersion,
		meta: newEventMeta(e),
		okey: okey,
	}
	if len(r.batch) >= r.retainCap() {
		r.shedOldest()
	}
	r.batch = append(r.batch, ent)
	obs.EventsObserved.WithLabelValues(eventTypeLabel(e.Type)).Inc()
}

// eventTypeLabels is every value eventTypeLabel can return, so that publishMetrics can give
// each a series at zero.
var eventTypeLabels = []string{"normal", "warning", "other"}

// eventTypeLabel bounds the label to three values: the core/v1 create path does not
// validate Event.Type, and the metric registry has no cardinality cap.
func eventTypeLabel(t string) string {
	// EqualFold, because ToLower would allocate for every event.
	switch {
	case strings.EqualFold(t, "normal"):
		return "normal"
	case strings.EqualFold(t, "warning"):
		return "warning"
	default:
		return "other"
	}
}

// eventMeta is the event's own attributes. Plain fields and not a map: the batch retains
// them through a collector outage, and put must write them in one fixed order.
type eventMeta struct {
	uid, name, reason, action, typ                     string
	involvedKind, involvedName, involvedUID, fieldPath string
	reportingComponent, reportingInstance              string
	count                                              int64
}

func newEventMeta(e *corev1.Event) eventMeta {
	m := eventMeta{
		uid: string(e.UID), name: e.Name, reason: e.Reason, action: e.Action, typ: e.Type,
		involvedKind: e.InvolvedObject.Kind, involvedName: e.InvolvedObject.Name,
		involvedUID: string(e.InvolvedObject.UID), fieldPath: e.InvolvedObject.FieldPath,
		reportingComponent: reportingComponent(e), reportingInstance: e.ReportingInstance,
		count: int64(e.Count),
	}
	if e.Series != nil && e.Series.Count > 0 {
		m.count = int64(e.Series.Count)
	}
	return m
}

// put omits unset fields; the count is always present.
func (m *eventMeta) put(dst pcommon.Map) {
	dst.EnsureCapacity(dst.Len() + 12)
	putStr(dst, "k8s.event.uid", m.uid)
	putStr(dst, "k8s.event.name", m.name)
	putStr(dst, "k8s.event.reason", m.reason)
	putStr(dst, "k8s.event.action", m.action)
	putStr(dst, "k8s.event.type", m.typ)
	dst.PutInt("k8s.event.count", m.count)
	putStr(dst, "k8s.event.involved_object.kind", m.involvedKind)
	putStr(dst, "k8s.event.involved_object.name", m.involvedName)
	putStr(dst, "k8s.event.involved_object.uid", m.involvedUID)
	putStr(dst, "k8s.event.involved_object.field_path", m.fieldPath)
	putStr(dst, "k8s.event.reporting_component", m.reportingComponent)
	putStr(dst, "k8s.event.reporting_instance", m.reportingInstance)
}

func putStr(dst pcommon.Map, k, v string) {
	if v != "" {
		dst.PutStr(k, v)
	}
}

func reportingComponent(e *corev1.Event) string {
	if e.ReportingController != "" {
		return e.ReportingController
	}
	return e.Source.Component
}

// maxResCache bounds the resource memo, which is cleared when the batch settles: a
// collector outage settles nothing.
const maxResCache = 1024

// unresolvedRetryAfter is how long a failed pod resolution is memoized.
const unresolvedRetryAfter = 30 * time.Second

// unresolvedGroup suffixes the grouping key of a resource built without the pod's resolved
// identity: a group takes its first entry's resource, so sharing one would strip the
// records that did resolve.
const unresolvedGroup = "\x00unresolved"

type resEntry struct {
	res pcommon.Resource
	// group is the grouping key records carrying res are filed under.
	group string
	// retryAt is zero for a resource that is final for the batch, else when a failed
	// resolution may be tried again.
	retryAt time.Time
}

// resolution is how buildResource came by a resource.
type resolution int

const (
	// resolvedFinal: the pod resolved, or the object is not one that is looked
	// up; nothing a later event could learn would change it.
	resolvedFinal resolution = iota
	// resolvedFailed: a pod whose lookup failed or answered another
	// incarnation; the resource carries only the event's own identity.
	resolvedFailed
	// resolvedInterrupted: the lookup was cut short by the reader's own
	// context — a shutdown or a lost lease, not a metadata failure.
	resolvedInterrupted
)

// resource returns the involved object's resource and its grouping key, memoized for the
// life of the batch.
//
// The batch lasts as long as a collector outage, so a failed resolution is retried after
// unresolvedRetryAfter, and its records are grouped apart (unresolvedGroup). A lookup that
// the reader's own context cut short is neither memoized nor reported.
func (r *Reader) resource(ctx context.Context, e *corev1.Event) (string, pcommon.Resource) {
	obj := e.InvolvedObject
	key := resourceKey(&obj)
	if c, ok := r.resCache[key]; ok && (c.retryAt.IsZero() || r.now().Before(c.retryAt)) {
		return c.group, c.res
	}
	res, how := r.buildResource(ctx, e)
	c := resEntry{res: res, group: key}
	switch how {
	case resolvedInterrupted:
		return key + unresolvedGroup, res
	case resolvedFailed:
		c.group = key + unresolvedGroup
		c.retryAt = r.now().Add(unresolvedRetryAfter)
	}
	if r.resCache == nil {
		r.resCache = make(map[string]resEntry, 8)
	} else if _, ok := r.resCache[key]; !ok && len(r.resCache) >= maxResCache {
		clear(r.resCache)
	}
	r.resCache[key] = c
	return c.group, c.res
}

// resourceKey identifies the involved object; events about one object share a ResourceLogs.
func resourceKey(obj *corev1.ObjectReference) string {
	var key strings.Builder
	key.WriteString(obj.Kind)
	key.WriteByte('\x00')
	key.WriteString(obj.Namespace)
	key.WriteByte('\x00')
	key.WriteString(obj.Name)
	key.WriteByte('\x00')
	key.WriteString(string(obj.UID))
	return key.String()
}

// buildResource resolves a pod through the metadata service, whose tombstones keep
// just-deleted pods resolvable. Any other object gets the identity the event carries.
func (r *Reader) buildResource(ctx context.Context, e *corev1.Event) (pcommon.Resource, resolution) {
	obj := e.InvolvedObject
	res := pcommon.NewResource()
	// No Node: the reader's own node has nothing to do with where the event happened.
	actx := attrs.Context{}

	resolved, how := false, resolvedFinal
	if obj.Kind == "Pod" && obj.Name != "" && obj.Namespace != "" && r.cfg.Meta != nil {
		pod, err := r.lookupPod(ctx, &obj)
		switch {
		case (err != nil || pod == nil) && ctx.Err() != nil:
			// Cut short by a shutdown or a lost lease, which says nothing about the
			// metadata service.
			how = resolvedInterrupted
		case err != nil || pod == nil:
			how = resolvedFailed
			// The event still exports, so nothing else shows the lost correlation.
			r.reportUnresolved(&obj, reasonLookup, err)
		case !pod.AnswersFor(string(obj.UID)):
			// Another incarnation of that name: adopting it would misattribute the event.
			// The lookup succeeded, so no metadata counter shows this.
			how = resolvedFailed
			r.reportUnresolved(&obj, reasonUIDMismatch, nil)
		default:
			actx.Pod = pod
			resolved = true
		}
	}
	a := res.Attributes()
	if !resolved {
		if obj.Namespace != "" {
			a.PutStr("k8s.namespace.name", obj.Namespace)
		}
		if attr, ok := attrs.KindAttribute(obj.Kind); ok && obj.Name != "" {
			a.PutStr(attr, obj.Name)
		}
		if obj.Kind == "Pod" && obj.Name != "" {
			// Still correlate by name even when the pod is long gone.
			a.PutStr("k8s.pod.name", obj.Name)
		}
		if obj.Name != "" {
			a.PutStr("service.name", obj.Name)
		} else {
			a.PutStr("service.name", "kubernetes-events")
		}
	}
	r.cfg.Attrs.Build(res, actx)
	return res, how
}

// Pod lookup bounds (see lookupPod).
const (
	// podLookupTimeout bounds one lookup, which the server answers from its store without
	// waiting. The shared client's timeout is much longer, for lookups the server may hold.
	podLookupTimeout = 2 * time.Second
	// podLookupPause is how long lookups stay off after one timed out.
	podLookupPause = 30 * time.Second
)

// errPodLookupsPaused is what an event skipped by the pause is reported with.
var errPodLookupsPaused = errors.New("pod lookups are paused: the metadata service did not answer an earlier one within " +
	podLookupTimeout.String())

// lookupPod resolves the involved pod. It runs on the reader's only goroutine, which also
// services the watch, so a metadata service that hangs must cost attribution and never the
// stream: a lookup that times out pauses further ones for podLookupPause.
//
// Only a timeout pauses. A refused connection fails at once, and pausing on it would lose
// attribution after the service is back.
func (r *Reader) lookupPod(ctx context.Context, obj *corev1.ObjectReference) (*kubemeta.Pod, error) {
	if r.now().Before(r.podLookupsPausedUntil) {
		return nil, errPodLookupsPaused
	}
	timeout := r.lookupTimeout
	if timeout <= 0 {
		timeout = podLookupTimeout
	}
	lctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	pod, err := r.cfg.Meta.PodByName(lctx, obj.Namespace, obj.Name)
	if err != nil && ctx.Err() == nil && errors.Is(lctx.Err(), context.DeadlineExceeded) {
		r.podLookupsPausedUntil = r.now().Add(podLookupPause)
		if r.lookupPauseWarn.Allow(unresolvedWarnEvery) {
			r.log.Warn("the metadata service did not answer a pod lookup in time; pausing pod lookups so the event stream keeps flowing — events meanwhile keep the identity they carry",
				"timeout", timeout, "backoff", podLookupPause, "namespace", obj.Namespace, "pod", obj.Name, "error", err)
		}
	}
	return pod, err
}

// Reasons for obs.EventsUnresolved.
const (
	reasonLookup      = "lookup"
	reasonUIDMismatch = "uid_mismatch"
)

// unresolvedReasons is every value reportUnresolved can pass, for publishMetrics.
var unresolvedReasons = []string{reasonLookup, reasonUIDMismatch}

const unresolvedWarnEvery = 5 * time.Minute

// reportUnresolved records that an event is exported without its pod's resolved identity.
func (r *Reader) reportUnresolved(obj *corev1.ObjectReference, reason string, err error) {
	obs.EventsUnresolved.WithLabelValues(reason).Inc()
	args := []any{"reason", reason, "namespace", obj.Namespace, "pod", obj.Name, "uid", string(obj.UID)}
	if err != nil {
		// Only when there is one: error=<nil> reads as an error nobody can look up.
		args = append(args, "error", err)
	}
	r.log.Debug("the involved pod did not resolve; the event keeps the identity it carries", args...)
	if r.unresolvedWarn.Allow(unresolvedWarnEvery) {
		r.log.Warn("events about pods are being exported without the pod's resolved identity (owner chain, labels, node, service.name), so they will not correlate with that pod's logs and metrics", args...)
	}
}

// convert groups the batch into one ResourceLogs per involved object. Bodies were scrubbed
// at ingest.
//
// A watch restart re-delivers the batch, and its entries convert afresh. The observed set
// tells the chain about them (logchain.Input.Observed); without it the configured log
// metrics would count them again on every restart.
func (r *Reader) convert() plog.Logs {
	// The payload covers only the entries present now. A restart with redelivers=false
	// appends more, which settle must not retire.
	r.rendered = len(r.batch)
	ld := plog.NewLogs()
	groups := logchain.NewGroups(ld, ScopeName, 8)
	sink := &recordSink{observed: pcommon.NewTimestampFromTime(time.Now())}
	cc := r.cfg.Chain
	cc.Scrub = nil // scrubbed at ingest
	chain := logchain.NewChain[string](cc, false)

	for _, e := range r.batch {
		observed := r.wasObserved(e.okey)
		body, extracted := chain.Line(e.body, observed) // Scrub is nil here: ingest redacted it
		key := chain.GroupKey(e.resKey, extracted)
		// Built before the record, because metric and rule resolution reads the group's
		// resource.
		sink.e = e
		sink.e.body = body
		ent := groups.Get(key, extracted, sink)
		sink.sl = ent.SL
		chain.Emit(sink, logchain.Input[string]{
			Body: body, Lifted: extracted, Resource: ent.Res, BoundKey: key,
			Observed: observed,
		})
	}
	// After the loop, never inside it: see markObserved.
	r.markObserved(r.batch)
	// An all-dropped group leaves an empty ResourceLogs behind.
	logchain.Prune(ld)
	return ld
}

// recordSink is the chain's Producer for events.
type recordSink struct {
	sl       plog.ScopeLogs
	e        entry
	observed pcommon.Timestamp
}

func (s *recordSink) Dest() plog.LogRecordSlice { return s.sl.LogRecords() }

// FillResource copies the identity resolved at ingest.
func (s *recordSink) FillResource(res pcommon.Resource) { s.e.res.CopyTo(res) }

func (s *recordSink) Stamp(lr plog.LogRecord) {
	e := &s.e
	lr.SetTimestamp(pcommon.NewTimestampFromTime(e.ts))
	lr.SetObservedTimestamp(s.observed)
	lr.SetSeverityNumber(e.severity)
	lr.SetSeverityText(e.sevText)
	lr.Body().SetStr(e.body)
	e.meta.put(lr.Attributes())
}

// eventTime resolves an event's occurrence time across the two API shapes:
// core/v1 carries first/lastTimestamp, events.k8s.io carries eventTime and
// series.lastObservedTime, and either may be unset per reporting component.
func eventTime(e *corev1.Event) time.Time {
	if e.Series != nil && !e.Series.LastObservedTime.IsZero() {
		return e.Series.LastObservedTime.Time
	}
	if !e.LastTimestamp.IsZero() {
		return e.LastTimestamp.Time
	}
	if !e.EventTime.IsZero() {
		return e.EventTime.Time
	}
	if !e.FirstTimestamp.IsZero() {
		return e.FirstTimestamp.Time
	}
	return e.CreationTimestamp.Time
}

// severityOf maps the event type onto OTLP severity. The text is lowercase, because that is
// what logenrich.Apply overwrites it with when it parses a level.
func severityOf(eventType string) (plog.SeverityNumber, string) {
	if strings.EqualFold(eventType, corev1.EventTypeWarning) {
		return plog.SeverityNumberWarn, "warn"
	}
	return plog.SeverityNumberInfo, "info"
}
