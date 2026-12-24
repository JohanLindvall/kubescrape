// SPDX-License-Identifier: MIT

package scrape

import (
	"encoding/json"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/JohanLindvall/kubescrape/internal/servicemonitors"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// Many monitors resolving to one URL, each adding only a finer interval, are
// bounded by no relabel or port ceiling. Without this one the monitors list
// grows with every monitor, in every matching pod's target.
func TestContributorListStopsAtTheCeiling(t *testing.T) {
	const monitors = 2000
	name := func(i int) string {
		return "default/sm-" + strconv.Itoa(1000000+i) + "-" + strings.Repeat("a", 40)
	}
	held := mergeHeld(name(0), servicemonitors.Endpoint{Interval: strconv.Itoa(monitors) + "s"})
	refused := 0
	for i := 1; i < monitors; i++ {
		// Strictly finer each time, so every endpoint contributes.
		rep := MergeMonitorEndpoint(&held, name(i), &servicemonitors.Endpoint{
			Interval: strconv.Itoa(monitors-i) + "s",
		}, 0)
		if rep.ContributorsCapped {
			refused++
		}
		if len(held.Monitors) > MaxContributorsPerTarget {
			t.Fatalf("after %d merges the contributor list is %d long; the ceiling is %d",
				i, len(held.Monitors), MaxContributorsPerTarget)
		}
	}
	if len(held.Monitors) != MaxContributorsPerTarget {
		t.Fatalf("contributor list is %d long, want exactly the ceiling %d", len(held.Monitors), MaxContributorsPerTarget)
	}
	// Every refusal is reported: lost attribution is invisible in the scraped
	// data.
	if want := monitors - MaxContributorsPerTarget; refused != want {
		t.Errorf("%d merges reported ContributorsCapped, want %d (one per monitor past the ceiling)", refused, want)
	}
	// The served list is a prefix in encounter order, holder first, so the
	// document and its ETag are stable.
	for i, m := range held.Monitors {
		if m != name(i) {
			t.Fatalf("contributor %d is %q, want %q (the list must be the encounter-order prefix)", i, m, name(i))
		}
	}
	doc, err := json.Marshal(held)
	if err != nil {
		t.Fatal(err)
	}
	if len(doc) > 8<<10 {
		t.Errorf("one merged target marshals to %d bytes after %d monitors", len(doc), monitors)
	}
	t.Logf("%d monitors -> %d contributors, %d byte target", monitors, len(held.Monitors), len(doc))
}

// The ceiling refuses attribution, never configuration: every merge rule still
// holds for a monitor past it.
func TestContributorCeilingRefusesAttributionNotConfiguration(t *testing.T) {
	held := mergeHeld("ns/holder", servicemonitors.Endpoint{Interval: "60s"})
	for i := range MaxContributorsPerTarget * 2 {
		MergeMonitorEndpoint(&held, "ns/filler-"+strconv.Itoa(i), &servicemonitors.Endpoint{
			Interval: strconv.Itoa(59-i%50) + "s",
		}, 0)
	}
	if len(held.Monitors) != MaxContributorsPerTarget {
		t.Fatalf("setup: contributor list is %d long, want the ceiling %d", len(held.Monitors), MaxContributorsPerTarget)
	}
	if slices.Contains(held.Monitors, "ns/late") {
		t.Fatal("setup: the late monitor is already listed")
	}

	rep := MergeMonitorEndpoint(&held, "ns/late", &servicemonitors.Endpoint{
		Interval: "1s", ScrapeTimeout: "1s",
		ScrapeAuth:        kubemeta.ScrapeAuth{AuthSecret: "ns/tok/token"},
		MetricRelabelings: costed(keepRule),
	}, 0)
	if !rep.ContributorsCapped {
		t.Error("a contribution past the ceiling was not reported")
	}
	if !rep.AuthAdopted || held.AuthSecret != "ns/tok/token" {
		t.Errorf("one-sided auth was not adopted past the ceiling: adopted=%v secret=%q", rep.AuthAdopted, held.AuthSecret)
	}
	if held.Interval != "1s" || held.ScrapeTimeout != "1s" {
		t.Errorf("the finer cadence did not win past the ceiling: interval=%q timeout=%q", held.Interval, held.ScrapeTimeout)
	}
	if n := len(held.MetricRelabelings); n != 1 || held.MetricRelabelings[0].Regex != keepRule.Regex {
		t.Errorf("the relabel chain did not concatenate past the ceiling: %+v", held.MetricRelabelings)
	}
	if slices.Contains(held.Monitors, "ns/late") {
		t.Errorf("the refused monitor was listed anyway: %v", held.Monitors)
	}
}

// A listed monitor contributing again lost nothing, so reporting it would warn
// and count falsely on every derivation.
func TestListedContributorIsNotRefusedByTheCeiling(t *testing.T) {
	held := mergeHeld("ns/holder", servicemonitors.Endpoint{Interval: "9000s"})
	for i := range MaxContributorsPerTarget * 2 {
		MergeMonitorEndpoint(&held, "ns/m-"+strconv.Itoa(i), &servicemonitors.Endpoint{
			Interval: strconv.Itoa(8999-i) + "s",
		}, 0)
	}
	if len(held.Monitors) != MaxContributorsPerTarget {
		t.Fatalf("setup: contributor list is %d long, want the ceiling %d", len(held.Monitors), MaxContributorsPerTarget)
	}
	listed := held.Monitors[MaxContributorsPerTarget-1]
	if rep := MergeMonitorEndpoint(&held, listed, &servicemonitors.Endpoint{Interval: "1s"}, 0); rep.ContributorsCapped {
		t.Errorf("%q is on the contributor list and lost nothing, but its second endpoint was reported refused", listed)
	}
	// The holder's own second endpoint is not a contributor: Monitor names it.
	if rep := MergeMonitorEndpoint(&held, "ns/holder", &servicemonitors.Endpoint{Interval: "500ms"}, 0); rep.ContributorsCapped {
		t.Error("the URL holder's own second endpoint was reported refused by the contributor ceiling")
	}
}
