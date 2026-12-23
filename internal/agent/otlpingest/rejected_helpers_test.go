// SPDX-License-Identifier: MIT

package otlpingest

import "github.com/JohanLindvall/kubescrape/internal/obs"

// ingestRejectedTotal sums kubescrape_ingest_rejected_total over its reasons,
// for tests that do not care which bound refused.
func ingestRejectedTotal() float64 {
	var n float64
	for _, reason := range []string{shedInFlight, shedBuffer, shedDecoded} {
		n += obs.IngestRejected.WithLabelValues(reason).Value()
	}
	return n
}
