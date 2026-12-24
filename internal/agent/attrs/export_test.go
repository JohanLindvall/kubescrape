// SPDX-License-Identifier: MIT

package attrs

import (
	"maps"
	"slices"
)

// ReservedPlumbingKeys returns the reserved plumbing set, sorted, for the
// external test package, which can import the markers without a cycle.
func ReservedPlumbingKeys() []string {
	return slices.Sorted(maps.Keys(reservedPlumbing))
}
