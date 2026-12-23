// SPDX-License-Identifier: MIT

package route

// Debug narration of a routing decision already taken: why did this telemetry go to the
// default chain instead of route X?
//
// One line per EXPORT, never per resource: a KSM scrape is one payload of a few
// thousand resources. The worked examples tell a missing namespace attribute from a
// glob that did not match, which have opposite fixes.

import (
	"context"
	"log/slog"
	"strconv"
	"strings"

	"go.opentelemetry.io/collector/pdata/pcommon"
)

// namespaceAttr is the resource attribute routing keys on.
const namespaceAttr = "k8s.namespace.name"

// debugSamples bounds the worked examples on the line.
const debugSamples = 3

// logger is the router's logger; nil means the process default. Tests set the field.
func (r *Router) logger() *slog.Logger {
	if r.log != nil {
		return r.log
	}
	return slog.Default()
}

func (r *Router) debugEnabled() bool {
	return r.logger().Enabled(context.Background(), slog.LevelDebug)
}

// explainExport narrates one export's routing. groups and whole are split's answer, so
// the counts cannot claim a split the router did not take; reasons and examples come
// from decide.
func (r *Router) explainExport(signal string, n int, res func(int) pcommon.Resource, groups []int, whole int) {
	var (
		byRoute  = make([]int, len(r.dests))
		reasons  = map[string]int{}
		samples  []string
		def, rtd int
	)
	for i := range n {
		v := r.decide(res(i).Attributes(), true)
		idx := whole
		if groups != nil {
			idx = groups[i]
		}
		reasons[v.reason]++
		if idx >= 0 {
			byRoute[idx]++
			rtd++
		} else {
			def++
		}
		if len(samples) < debugSamples {
			samples = append(samples, sample(r.destName(idx), v.ns, v.pat, v.reason))
		}
	}
	args := []any{
		"signal", signal,
		"resources", n,
		"attr", namespaceAttr,
		"routed", rtd,
		"defaulted", def,
		"reasons", joinCounts(reasonOrder(reasons), reasons),
		"examples", strings.Join(samples, " "),
	}
	if len(r.dests) > 0 {
		names := make([]string, len(r.dests))
		for i, d := range r.dests {
			names[i] = d.Name
		}
		args = append(args, "byRoute", joinCountsIdx(names, byRoute))
	}
	if groups == nil {
		// Say that no split happened, not merely that every group went to one place.
		if whole >= 0 {
			args = append(args, "route", r.destName(whole))
			r.logger().Debug("routing sent this whole export to one route (no split, no copy)", args...)
			return
		}
		r.logger().Debug("routing sent this whole export to the default chain (no split)", args...)
		return
	}
	r.logger().Debug("routing split this export across destinations", args...)
}

func (r *Router) destName(idx int) string {
	if idx < 0 || idx >= len(r.dests) {
		return "default"
	}
	return r.dests[idx].Name
}

// sample renders one worked example as ns:route[reason], a single logfmt-safe token.
func sample(dest, ns, pat, reason string) string {
	if ns == "" {
		ns = "-"
	}
	if pat != "" {
		return ns + ":" + dest + "[" + reason + "=" + pat + "]"
	}
	return ns + ":" + dest + "[" + reason + "]"
}

// reasonOrder gives the reason histogram a stable rendering order.
func reasonOrder(m map[string]int) []string {
	all := []string{reasonScriptMarker, reasonNamespaceGlob, reasonNoGlobMatched, reasonNoNamespace, reasonMarkerNamesNoRoute}
	out := make([]string, 0, len(m))
	for _, k := range all {
		if m[k] > 0 {
			out = append(out, k)
		}
	}
	return out
}

func joinCounts(keys []string, m map[string]int) string {
	var sb strings.Builder
	for _, k := range keys {
		if sb.Len() > 0 {
			sb.WriteByte(',')
		}
		sb.WriteString(k)
		sb.WriteByte('=')
		sb.WriteString(strconv.Itoa(m[k]))
	}
	return sb.String()
}

func joinCountsIdx(names []string, counts []int) string {
	var sb strings.Builder
	for i, n := range names {
		if sb.Len() > 0 {
			sb.WriteByte(',')
		}
		sb.WriteString(n)
		sb.WriteByte('=')
		sb.WriteString(strconv.Itoa(counts[i]))
	}
	return sb.String()
}
