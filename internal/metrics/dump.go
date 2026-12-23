// SPDX-License-Identifier: MIT

package metrics

// A non-mutating read of a Registry, for serving its metrics over a Prometheus scrape.
// Dump must touch NONE of the interval state the push depends on (sealing, initial
// flags, counter-func deltas), or a scrape would steal samples from the exporter.

import (
	"log/slog"
	"slices"
	"strings"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/clip"
)

// RegistrySeries is one registered metric's current state.
type RegistrySeries struct {
	Name string
	Desc string
	// Kind is CounterType, GaugeType or HistogramType.
	Kind string
	// Bounds are a histogram's bucket bounds without the +Inf bucket; nil for
	// other kinds.
	Bounds []float64
	Points []RegistryPoint
}

// RegistryPoint is one label combination's current value.
type RegistryPoint struct {
	// Labels are the (key, value) pairs, key-sorted.
	Labels [][2]string
	// Value is the counter total or gauge value.
	Value float64
	// Count/Sum/Buckets are histogram-only: total observations, their sum, and
	// the CUMULATIVE count per Bounds entry (the +Inf bucket is Count).
	Count   uint64
	Sum     float64
	Buckets []uint64
}

// Dump reads every registered series and evaluated func metric. It is safe to call
// concurrently with observations and Export, and changes nothing a later export reads.
// It does start a new func evaluation pass (PerPass).
func (r *Registry) Dump() []RegistrySeries {
	r.mu.Lock()
	sers := append([]*series(nil), r.series...)
	funcs := append([]*gaugeFunc(nil), r.funcs...)
	r.mu.Unlock()
	r.passes.Add(1)

	// Func-backed series report the live fn() value and skip their db, which holds
	// the same total as Export's accumulated deltas.
	funcBacked := make(map[*series]bool, len(funcs))
	for _, gf := range funcs {
		funcBacked[gf.s] = true
	}

	out := make([]RegistrySeries, 0, len(sers))
	for _, s := range sers {
		if funcBacked[s] {
			continue
		}
		if d, ok := r.dumpSeries(s); ok {
			out = append(out, d)
		}
	}
	// Several funcs may share one name and series. Emit one entry per SERIES: a
	// repeated name and label set fails Gather, and promhttp then answers 500 to
	// every scrape.
	at := make(map[*series]int, len(funcs))
	for _, gf := range funcs {
		d := dumpFunc(gf)
		if i, ok := at[gf.s]; ok {
			mergeFuncPoints(&out[i], d.Points, gf.s.kind == kindCounter)
			continue
		}
		at[gf.s] = len(out)
		out = append(out, d)
	}
	return out
}

// mergeFuncPoints folds one more func's points into its series' entry, as Export does:
// counters add up, and for a gauge the last registration wins.
func mergeFuncPoints(d *RegistrySeries, pts []RegistryPoint, counter bool) {
	for _, p := range pts {
		i := indexPoint(d.Points, p.Labels)
		if i < 0 {
			d.Points = append(d.Points, p)
			continue
		}
		if counter {
			d.Points[i].Value += p.Value
		} else {
			d.Points[i].Value = p.Value
		}
	}
	sortPoints(d.Points)
}

// indexPoint returns the position of the point with exactly these labels, or -1.
func indexPoint(ps []RegistryPoint, lbls [][2]string) int {
	for i := range ps {
		if slices.Equal(ps[i].Labels, lbls) {
			return i
		}
	}
	return -1
}

// kindType maps a series kind to its exported type name; ok is false for kinds the
// Registry never mints.
func kindType(k seriesKind) (string, bool) {
	switch k {
	case kindCounter:
		return CounterType, true
	case kindGauge:
		return GaugeType, true
	case kindHistogram:
		return HistogramType, true
	default:
		return "", false
	}
}

// dumpFunc evaluates one func metric live. gf.mu serializes fn() with Export's own call.
// It must not touch gf.last, which belongs to the push path.
func dumpFunc(gf *gaugeFunc) RegistrySeries {
	kind, _ := kindType(gf.s.kind) // funcs are only ever counters or gauges
	d := RegistrySeries{Name: gf.s.name, Desc: gf.s.desc, Kind: kind}
	gf.mu.Lock()
	defer gf.mu.Unlock()
	if gf.fnVec != nil {
		for lv, v := range gf.fnVec() {
			d.Points = append(d.Points, RegistryPoint{
				Labels: [][2]string{{gf.labelName, lv}}, Value: v,
			})
		}
		sortPoints(d.Points)
		return d
	}
	d.Points = []RegistryPoint{{Value: gf.fn()}}
	return d
}

// dumpSeries reads one series' samples under its lock. A point whose labels do not parse
// is skipped and counted.
func (r *Registry) dumpSeries(s *series) (RegistrySeries, bool) {
	kind, ok := kindType(s.kind)
	if !ok {
		return RegistrySeries{}, false
	}
	d := RegistrySeries{Name: s.name, Desc: s.desc, Kind: kind}
	if s.kind == kindHistogram {
		d.Bounds = slices.Clone(s.bounds)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.kind != kindHistogram {
		for samp := range s.all() {
			lbls, err := parseLabels(samp.labels)
			if err != nil {
				r.noteLabelParseError(s.name, samp.labels, err)
				continue
			}
			d.Points = append(d.Points, RegistryPoint{Labels: pairs(lbls), Value: samp.value})
		}
		sortPoints(d.Points)
		return d, true
	}

	// Buckets stay CUMULATIVE here; the OTLP render converts its own copy. counts
	// is cloned because the live array keeps counting after the unlock.
	for samp := range s.all() {
		lbls, err := parseLabels(samp.labels)
		if err != nil {
			r.noteLabelParseError(s.name, samp.labels, err)
			continue
		}
		d.Points = append(d.Points, RegistryPoint{
			Labels:  pairs(lbls),
			Count:   samp.count,
			Sum:     samp.value,
			Buckets: slices.Clone(samp.counts),
		})
	}
	sortPoints(d.Points)
	return d, true
}

// dumpLabelWarnEvery bounds the skipped-point warnings; Dump runs once per scrape and
// the condition persists.
const dumpLabelWarnEvery = 10 * time.Minute

// noteLabelParseError counts a point Dump could not render and names it at most once per
// window. It runs under the series lock on the scrape path, so it must stay cheap.
func (r *Registry) noteLabelParseError(metric, labels string, err error) {
	r.skippedPoints.Add(1)
	if !r.dumpWarn.Allow(dumpLabelWarnEvery) {
		return
	}
	// Registry labels come from this process's own code, so the string is safe to log.
	slog.Default().Warn("a self-metric data point was skipped: its stored label set could not be parsed back, "+
		"so it is missing from the Prometheus /metrics response this process serves for itself",
		"metric", metric, "labels", truncLabelString(labels), "error", err,
		"skipped", r.skippedPoints.Load(),
		"note", "this response is where kubescrape_* metrics are delivered only while the OTLP self-metrics push "+
			"is off (-self-metrics-interval=0), so there is no pushed copy: the point is not delivered anywhere "+
			"until the corruption is fixed. Further reports are suppressed for "+dumpLabelWarnEvery.String())
}

// NoteSkippedPoint counts a data point a CONSUMER of Dump could not render, and names it
// at most once per window. The obs bridge calls it when client_golang refuses a point: an
// invalid name, or a label value that is not UTF-8. It shares Dump's counter because
// both lose a point from the same /metrics response.
func (r *Registry) NoteSkippedPoint(metric string, err error) {
	r.skippedPoints.Add(1)
	if !r.dumpWarn.Allow(dumpLabelWarnEvery) {
		return
	}
	slog.Default().Warn("a self-metric data point was skipped: the Prometheus exposition could not be built for it, "+
		"so it is missing from the /metrics response this process serves for itself",
		"metric", metric, "error", err, "skipped", r.skippedPoints.Load(),
		"note", "every self-metric name and label NAME comes from code in kubescrape, so a refused name is a bug here; "+
			"a refused label VALUE (not valid UTF-8) is an operator-supplied string, such as a readiness gate named "+
			"after a flag value, and the error quotes it. This response carries kubescrape_* metrics only while "+
			"the OTLP self-metrics push is off (-self-metrics-interval=0), so there is no pushed copy: the point "+
			"is not delivered anywhere until the cause is fixed. Further reports are suppressed for "+
			dumpLabelWarnEvery.String())
}

func truncLabelString(s string) string {
	const maxLoggedLabelBytes = 256
	return clip.Ellipsis(s, maxLoggedLabelBytes)
}

func pairs(l labels) [][2]string {
	if len(l) == 0 {
		return nil
	}
	out := make([][2]string, 0, len(l))
	for _, e := range l {
		out = append(out, [2]string{e.key, e.value})
	}
	return out
}

// sortPoints orders points by their labels, so that a dump is deterministic.
func sortPoints(ps []RegistryPoint) {
	slices.SortFunc(ps, func(a, b RegistryPoint) int {
		n := min(len(a.Labels), len(b.Labels))
		for i := range n {
			if c := strings.Compare(a.Labels[i][0], b.Labels[i][0]); c != 0 {
				return c
			}
			if c := strings.Compare(a.Labels[i][1], b.Labels[i][1]); c != 0 {
				return c
			}
		}
		return len(a.Labels) - len(b.Labels)
	})
}
