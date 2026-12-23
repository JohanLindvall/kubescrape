// SPDX-License-Identifier: MIT

package bearer

import (
	"testing"

	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// readErrors reads one role's counter. The counters are shared by every test in this
// binary, so assert deltas.
func readErrors(t *testing.T, role string) float64 {
	t.Helper()
	return obs.BearerTokenReadErrors.WithLabelValues(role).Value()
}
