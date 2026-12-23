// SPDX-License-Identifier: MIT

// Package debugtap is the agent's on-demand equivalent of a collector debug
// exporter: GET /debug/otlp streams the payloads flowing through the export chain
// as OTLP JSON Lines, filtered by resource attributes and downsampled by a
// percentage. /debug/otlp/ui is a minimal page driving it.
//
// The tap sits between the transforms and the router, so it shows payloads
// post-transform and before fan-out. The agent's self-metrics bypass it.
//
// With no subscriber the tap costs one atomic load per export. Otherwise filtering
// and marshaling run on the exporting goroutine, but a slow reader never blocks an
// export: its payloads are dropped, counted and reported on its own stream.
package debugtap

import (
	"context"
	"errors"
	"log/slog"
	"math/rand/v2"
	"path"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/ptrace"

	"github.com/JohanLindvall/kubescrape/internal/agent/otlpexport"
	"github.com/JohanLindvall/kubescrape/internal/logdedupe"
)

type signal uint8

const (
	sigLogs signal = 1 << iota
	sigMetrics
	sigTraces
	sigAll = sigLogs | sigMetrics | sigTraces
)

// attrFilter is one resource-attribute condition: a resource matches when any of
// its attributes has a key matching key and a scalar value matching value. A
// subscriber's filters are ANDed.
type attrFilter struct {
	key   glob
	value glob
}

// newAttrFilter compiles a filter whose halves ServeHTTP has validated.
func newAttrFilter(key, value string) attrFilter {
	return attrFilter{key: compileGlob(key), value: compileGlob(value)}
}

func (f attrFilter) matches(attrs pcommon.Map) bool {
	for k, v := range attrs.All() {
		if f.key.match(k) {
			if s, ok := filterValue(v); ok && f.value.match(s) {
				return true
			}
		}
	}
	return false
}

// filterValue renders an attribute value for the value half of a filter. Map, Slice
// and Bytes values never match: rendering them allocates in proportion to a size
// the sender chose, per filter, resource and export, on the exporting goroutine.
// Truncating instead could match a glob the whole value does not. A string's length
// is the sender's too, but a cap on it would bound nothing, since the same bytes can
// be spread over many resources; glob keeps its matching cheap instead.
func filterValue(v pcommon.Value) (string, bool) {
	switch v.Type() {
	case pcommon.ValueTypeStr:
		return v.Str(), true
	case pcommon.ValueTypeEmpty, pcommon.ValueTypeBool, pcommon.ValueTypeInt, pcommon.ValueTypeDouble:
		return v.AsString(), true
	default: // rendered size is the sender's choice
		return "", false
	}
}

// glob is one half of an attribute filter: path.Match syntax in which '/' is an
// ordinary character, or `*nginx*` could never match "docker.io/library/nginx:1.25".
//
// Matching runs on the exporting goroutine against sender-chosen operands, so the
// shapes are split by cost: a literal is ==, a `*`-only glob is substring scans, and
// anything else is path.Match with '/' replaced by NUL in both operands, copying
// the name only when it holds a '/'.
type glob struct {
	kind globKind
	lit  string   // globLiteral: the whole pattern
	segs []string // globStars: the literal runs around the '*'s, len >= 2
	neut string   // globGeneral: the pattern with '/' neutralized
}

type globKind uint8

const (
	globLiteral globKind = iota
	globStars
	globGeneral
)

func compileGlob(pat string) glob {
	switch {
	case !strings.ContainsAny(pat, `*?[\`):
		return glob{kind: globLiteral, lit: pat}
	case !strings.ContainsAny(pat, `?[\`):
		return glob{kind: globStars, segs: strings.Split(pat, "*")}
	default:
		return glob{kind: globGeneral, neut: strings.ReplaceAll(pat, "/", "\x00")}
	}
}

func (g glob) match(s string) bool {
	switch g.kind {
	case globLiteral:
		return s == g.lit
	case globStars:
		return starMatch(g.segs, s)
	default:
		ok, _ := path.Match(g.neut, strings.ReplaceAll(s, "/", "\x00"))
		return ok
	}
}

// starMatch matches a glob whose only metacharacter is '*', given as the literal
// runs between the stars (at least two). Taking each middle run leftmost is exact:
// any later occurrence leaves strictly less for the rest.
func starMatch(segs []string, s string) bool {
	first, last := segs[0], segs[len(segs)-1]
	if !strings.HasPrefix(s, first) {
		return false
	}
	s = s[len(first):]
	if !strings.HasSuffix(s, last) {
		return false
	}
	s = s[:len(s)-len(last)]
	for _, mid := range segs[1 : len(segs)-1] {
		i := strings.Index(s, mid)
		if i < 0 {
			return false
		}
		s = s[i+len(mid):]
	}
	return true
}

// maxSubscribers bounds concurrent debug streams. Each costs a render per export on
// the exporting goroutine (~70 ms for a 16 MiB payload), which for logs is the
// single sweep goroutine serving every log file on the node.
const maxSubscribers = 4

// maxAttrFilters bounds one stream's filter list. Filters that all match (`*/*=*`)
// each walk every attribute of every resource of every export, and net/url alone
// would allow 10,000 of them.
const maxAttrFilters = 16

// maxAttrFilterBytes bounds one filter's `key=value` text, since matching costs in
// proportion to the pattern's length and the request line may be 1 MiB. The longest
// value a Kubernetes object puts in an attribute is a 253-byte DNS name. The bound
// is not in config.Glob, which also validates operator-authored startup config.
const maxAttrFilterBytes = 512

// maxQueuedBytes bounds what one subscriber's channel may hold: its 256 slots of
// 16 MiB renders would otherwise be 4 GB pinned by a reader that stopped reading.
const maxQueuedBytes = 32 << 20

// dropReportEvery paces the stream's drop report when nothing is being delivered.
const dropReportEvery = 2 * time.Second

type subscriber struct {
	signals signal
	filters []attrFilter
	sample  float64 // percent of matching RESOURCES kept, 0-100
	ch      chan []byte
	dropped atomic.Int64
	// oversized counts payloads larger than the whole queue budget, which no
	// reader is fast enough for. Reset on report, like dropped.
	oversized atomic.Int64
	// droppedAll is the lifetime total of both, for the detach line.
	droppedAll atomic.Int64
	// queued tracks the bytes sitting in ch.
	queued atomic.Int64
	since  time.Time
}

// Tap wraps the export chain and fans matching payloads out to subscribers.
type Tap struct {
	inner  otlpexport.Exporter
	traces otlpexport.TracesExporter // nil when the chain has no trace capability

	active atomic.Int32 // len(subs); the zero-subscriber fast path
	mu     sync.Mutex
	subs   map[int]*subscriber
	next   int

	randFloat func() float64
	// maxQueuedBytes and dropReportEvery; fields so that tests can lower them.
	queueBudget int64
	reportEvery time.Duration
}

// New wraps inner. Trace capability follows inner's.
func New(inner otlpexport.Exporter) *Tap {
	traces, _ := inner.(otlpexport.TracesExporter)
	return &Tap{
		inner: inner, traces: traces, subs: map[int]*subscriber{}, randFloat: rand.Float64,
		queueBudget: maxQueuedBytes, reportEvery: dropReportEvery,
	}
}

var logsMarshaler = &plog.JSONMarshaler{}
var metricsMarshaler = &pmetric.JSONMarshaler{}
var tracesMarshaler = &ptrace.JSONMarshaler{}

func (t *Tap) ExportLogs(ctx context.Context, ld plog.Logs) error {
	if t.active.Load() > 0 {
		t.offer(sigLogs, func(sub *subscriber) ([]byte, *renderFailure) { return t.renderLogs(ld, sub) })
	}
	return t.inner.ExportLogs(ctx, ld)
}

func (t *Tap) ExportMetrics(ctx context.Context, md pmetric.Metrics) error {
	if t.active.Load() > 0 {
		t.offer(sigMetrics, func(sub *subscriber) ([]byte, *renderFailure) { return t.renderMetrics(md, sub) })
	}
	return t.inner.ExportMetrics(ctx, md)
}

func (t *Tap) ExportTraces(ctx context.Context, td ptrace.Traces) error {
	if t.active.Load() > 0 {
		t.offer(sigTraces, func(sub *subscriber) ([]byte, *renderFailure) { return t.renderTraces(td, sub) })
	}
	if t.traces == nil {
		return errors.New("the export chain has no trace capability")
	}
	return t.traces.ExportTraces(ctx, td)
}

// renderFailure is a marshal error, kept apart from "nothing matched" so that only
// the former is reported.
type renderFailure struct {
	signal string
	err    error
}

var marshalWarns = &logdedupe.Throttle{}

const marshalWarnEvery = time.Minute

// A stream that keeps every resource (keepsAll) marshals the payload itself, not a
// copy: the marshaler only reads, and offer renders while the exporter's caller
// still holds the payload.

func (t *Tap) renderLogs(ld plog.Logs, sub *subscriber) ([]byte, *renderFailure) {
	out := ld
	if !sub.keepsAll() {
		out = plog.NewLogs()
		for i := 0; i < ld.ResourceLogs().Len(); i++ {
			rl := ld.ResourceLogs().At(i)
			if sub.keeps(rl.Resource().Attributes(), t.randFloat) {
				rl.CopyTo(out.ResourceLogs().AppendEmpty())
			}
		}
	}
	if out.ResourceLogs().Len() == 0 {
		return nil, nil
	}
	b, err := logsMarshaler.MarshalLogs(out)
	if err != nil {
		return nil, &renderFailure{signal: "logs", err: err}
	}
	return b, nil
}

func (t *Tap) renderMetrics(md pmetric.Metrics, sub *subscriber) ([]byte, *renderFailure) {
	out := md
	if !sub.keepsAll() {
		out = pmetric.NewMetrics()
		for i := 0; i < md.ResourceMetrics().Len(); i++ {
			rm := md.ResourceMetrics().At(i)
			if sub.keeps(rm.Resource().Attributes(), t.randFloat) {
				rm.CopyTo(out.ResourceMetrics().AppendEmpty())
			}
		}
	}
	if out.ResourceMetrics().Len() == 0 {
		return nil, nil
	}
	b, err := metricsMarshaler.MarshalMetrics(out)
	if err != nil {
		return nil, &renderFailure{signal: "metrics", err: err}
	}
	return b, nil
}

func (t *Tap) renderTraces(td ptrace.Traces, sub *subscriber) ([]byte, *renderFailure) {
	out := td
	if !sub.keepsAll() {
		out = ptrace.NewTraces()
		for i := 0; i < td.ResourceSpans().Len(); i++ {
			rs := td.ResourceSpans().At(i)
			if sub.keeps(rs.Resource().Attributes(), t.randFloat) {
				rs.CopyTo(out.ResourceSpans().AppendEmpty())
			}
		}
	}
	if out.ResourceSpans().Len() == 0 {
		return nil, nil
	}
	b, err := tracesMarshaler.MarshalTraces(out)
	if err != nil {
		return nil, &renderFailure{signal: "traces", err: err}
	}
	return b, nil
}

func (s *subscriber) drop() {
	s.dropped.Add(1)
	s.droppedAll.Add(1)
}

func (s *subscriber) dropOversized() {
	s.oversized.Add(1)
	s.droppedAll.Add(1)
}

func (s *subscriber) keepsAll() bool { return len(s.filters) == 0 && s.sample >= 100 }

func (s *subscriber) keeps(attrs pcommon.Map, randFloat func() float64) bool {
	if !matchAll(attrs, s.filters) {
		return false
	}
	return s.sample >= 100 || randFloat()*100 < s.sample
}

// offer renders the payload once per subscriber and delivers without blocking: an
// over-budget or full channel counts a drop instead. t.mu must be released before
// rendering, or one debug session serialises every export in the process. A
// snapshotted subscriber is safe unlocked: its fields are set before publication,
// its counters are atomics, and its channel is never closed.
func (t *Tap) offer(sig signal, render func(*subscriber) ([]byte, *renderFailure)) {
	t.mu.Lock()
	subs := make([]*subscriber, 0, len(t.subs))
	for _, sub := range t.subs {
		if sub.signals&sig != 0 {
			subs = append(subs, sub)
		}
	}
	t.mu.Unlock()
	for _, sub := range subs {
		b, failed := render(sub)
		if b == nil {
			// No matching resource is ordinary. A marshal failure is reported, or
			// the stream would look like a filter that matches nothing.
			if failed != nil && marshalWarns.Allow(marshalWarnEvery) {
				slog.Warn("rendering a payload for a /debug/otlp stream failed, so that stream silently "+
					"skips it; the export itself is unaffected", "signal", failed.signal, "error", failed.err)
			}
			continue
		}
		// Reserve before the send: load-then-add would let concurrent exports
		// pass the budget check together.
		n := int64(len(b))
		if n > t.queueBudget {
			sub.dropOversized()
			continue
		}
		if sub.queued.Add(n) > t.queueBudget {
			sub.queued.Add(-n)
			sub.drop()
			continue
		}
		select {
		case sub.ch <- b:
		default:
			sub.queued.Add(-n)
			sub.drop()
		}
	}
}

func matchAll(attrs pcommon.Map, filters []attrFilter) bool {
	for _, f := range filters {
		if !f.matches(attrs) {
			return false
		}
	}
	return true
}

// subscribe attaches a stream; nil means the subscriber cap is reached.
func (t *Tap) subscribe(sig signal, filters []attrFilter, sample float64) (*subscriber, func()) {
	sub := &subscriber{signals: sig, filters: filters, sample: sample, ch: make(chan []byte, 256), since: time.Now()}
	t.mu.Lock()
	if len(t.subs) >= maxSubscribers {
		t.mu.Unlock()
		return nil, nil
	}
	id := t.next
	t.next++
	t.subs[id] = sub
	t.active.Store(int32(len(t.subs)))
	t.mu.Unlock()
	return sub, func() {
		t.mu.Lock()
		delete(t.subs, id)
		t.active.Store(int32(len(t.subs)))
		t.mu.Unlock()
	}
}

// Streams reports how many debug streams are attached, for tests.
func (t *Tap) Streams() int { return int(t.active.Load()) }

// oldestStream reports the age of the longest-held stream and how many are
// attached.
func (t *Tap) oldestStream() (age time.Duration, streams int) {
	now := time.Now()
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, sub := range t.subs {
		if d := now.Sub(sub.since); d > age {
			age = d
		}
	}
	return age, len(t.subs)
}
