// SPDX-License-Identifier: MIT

package promscrape

// The package's label-slice helpers. Labels stay in exposition order, and every
// reader takes the FIRST match, so both fronts must refuse a repeated label name.

import (
	"math"
	"strconv"
)

// labelValue returns the value of the first label called name, "" if none: a
// missing label and an empty one are the same, as in Prometheus.
func labelValue(labels []Label, name string) string {
	for _, l := range labels {
		if l.Name == name {
			return l.Value
		}
	}
	return ""
}

// hasLabel reports whether labels already carry name. withComponent needs it
// for the synthesized `le`/`quantile` too, which appendProtoLabels cannot see.
func hasLabel(labels []Label, name string) bool {
	for i := range labels {
		if labels[i].Name == name {
			return true
		}
	}
	return false
}

// labelOrName resolves a relabel source label; `__name__` is the metric name.
func labelOrName(name string, labels []Label, key string) string {
	if key == "__name__" {
		return name
	}
	return labelValue(labels, key)
}

func appendLabelsExcept(dst []Label, labels []Label, except string) []Label {
	for _, l := range labels {
		if l.Name != except {
			dst = append(dst, l)
		}
	}
	return dst
}

// labelFloat parses `le` or `quantile`. NaN and -Inf, which ParseFloat accepts,
// are refused: an unorderable bound corrupts the bucket sort. +Inf is legitimate,
// being the histogram's overflow bucket.
func labelFloat(labels []Label, name string) (float64, bool) {
	v, err := strconv.ParseFloat(labelValue(labels, name), 64)
	if err != nil {
		return 0, false
	}
	if math.IsNaN(v) || math.IsInf(v, -1) {
		return 0, false
	}
	return v, true
}
