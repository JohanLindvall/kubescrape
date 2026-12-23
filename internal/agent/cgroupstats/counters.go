// SPDX-License-Identifier: MIT

package cgroupstats

import (
	"github.com/JohanLindvall/kubescrape/internal/metrics"
	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// counters are this pipeline's label bindings of the obs families.
//
// They are bound in New, after the cgroup-version check, not in a package-level var:
// binding publishes the series at zero, and every agent imports this package, so
// agents without the sampler would claim healthy zeros.
type counters struct {
	readCPUStat, readMemCurrent, readMemStat *metrics.RegCounter

	unresolvedPending, unresolvedUnreachable *metrics.RegCounter
	unresolvedAbandoned, unresolvedExport    *metrics.RegCounter

	cappedTracked, cappedPending *metrics.RegCounter

	listErrRoot, listErrSubtree *metrics.RegCounter

	droppedUnresolved, droppedExport, droppedTooShort *metrics.RegCounter

	heldWindows, heldExpired *metrics.RegCounter
}

func newCounters() *counters {
	// Unlabeled families publish nothing until touched. Adding zero makes a healthy
	// sampler distinguishable from an absent one.
	for _, c := range []*metrics.RegCounter{
		obs.CgroupSamples, obs.CgroupOpenErrors, obs.CgroupCounterResets,
		obs.CgroupScanTruncated, obs.CgroupContainersRetired,
	} {
		c.Add(0)
	}
	return &counters{
		readCPUStat:    obs.CgroupReadErrors.WithLabelValues(fileCPUStat),
		readMemCurrent: obs.CgroupReadErrors.WithLabelValues(fileMemCurrent),
		readMemStat:    obs.CgroupReadErrors.WithLabelValues(fileMemStat),

		unresolvedPending:     obs.CgroupUnresolved.WithLabelValues("pending"),
		unresolvedUnreachable: obs.CgroupUnresolved.WithLabelValues("unreachable"),
		unresolvedAbandoned:   obs.CgroupUnresolved.WithLabelValues("abandoned"),
		unresolvedExport:      obs.CgroupUnresolved.WithLabelValues("export"),

		cappedTracked: obs.CgroupContainersCapped.WithLabelValues("tracked"),
		cappedPending: obs.CgroupContainersCapped.WithLabelValues("pending"),

		listErrRoot:    obs.CgroupDiscoveryErrors.WithLabelValues("root"),
		listErrSubtree: obs.CgroupDiscoveryErrors.WithLabelValues("subtree"),

		droppedUnresolved: obs.CgroupWindowsDropped.WithLabelValues("unresolved"),
		droppedExport:     obs.CgroupWindowsDropped.WithLabelValues("export_failed"),
		// See Sampler.finalWindowLocked.
		droppedTooShort: obs.CgroupWindowsDropped.WithLabelValues("too_short"),

		heldWindows: obs.CgroupHeldWindows.WithLabelValues("held"),
		heldExpired: obs.CgroupHeldWindows.WithLabelValues("expired"),
	}
}
