// SPDX-License-Identifier: MIT

package servicemonitors

import (
	"slices"
	"strings"
)

// maxIgnoredFields bounds the entries one monitor's report may carry that embed
// a tenant-chosen value (`action=`, `separator=`). They are joined into one log
// record, and a CR can hold any number of distinct ones across its endpoints.
//
// Only those count against it. The other entries come from a closed set and are
// always kept, so that a flood of echoes cannot push out the ones saying an
// endpoint yields no targets.
const maxIgnoredFields = 64

// ignoredFieldsCapped stands for the omitted entries. The tilde sorts it last.
const ignoredFieldsCapped = "~(more fields omitted)"

// isValueEcho reports whether a report entry embeds a tenant-chosen value
// ("field=value"). No name in the closed set carries an '='.
func isValueEcho(entry string) bool { return strings.Contains(entry, "=") }

// IgnoredFields returns the distinct entries of these endpoints' Ignored lists,
// sorted, with the tenant-valued ones bounded by maxIgnoredFields.
func IgnoredFields(eps []Endpoint) []string {
	seen := map[string]bool{}
	var out []string
	for _, ep := range eps {
		for _, f := range ep.Ignored {
			if !seen[f] {
				seen[f] = true
				out = append(out, f)
			}
		}
	}
	slices.Sort(out)
	// Sort before cutting, so that identical CRs report the same entries
	// whatever their endpoint order.
	kept, echoes := out[:0], 0
	for _, f := range out {
		if isValueEcho(f) {
			if echoes++; echoes > maxIgnoredFields {
				continue
			}
		}
		kept = append(kept, f)
	}
	if echoes > maxIgnoredFields {
		kept = append(kept, ignoredFieldsCapped)
	}
	return kept
}
