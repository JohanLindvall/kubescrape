// SPDX-License-Identifier: MIT

package promscrape

import (
	"slices"
	"strings"
	"time"

	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// TargetStatus is one target's last scrape outcome, exposed on the agent's
// GET /debug/targets.
type TargetStatus struct {
	Pipeline  string `json:"pipeline"` // targets | cadvisor | node | summary (the pipeline* consts)
	URL       string `json:"url"`
	Source    string `json:"source,omitempty"`  // pod | service | servicemonitor | podmonitor (discovered targets)
	Monitor   string `json:"monitor,omitempty"` // ns/name of the ServiceMonitor or PodMonitor
	Namespace string `json:"namespace,omitempty"`
	Pod       string `json:"pod,omitempty"`
	Up        bool   `json:"up"`
	// Pending marks a discovered target not scraped yet. Up is meaningless
	// while set.
	Pending  bool      `json:"pending,omitempty"`
	Error    string    `json:"error,omitempty"`
	Duration string    `json:"duration,omitempty"`
	Samples  int       `json:"samples,omitempty"`
	Scraped  time.Time `json:"scraped,omitzero"`
	// key is the merge identity publishStatus carries across cycles.
	key string
}

// CycleStatus is the per-target view after the last completed scrape cycle.
type CycleStatus struct {
	Completed time.Time      `json:"completed"`
	Targets   []TargetStatus `json:"targets"`
}

// publishStatus merges the cycle's outcomes into the per-target snapshot. It
// must merge, not replace: a cycle scrapes only what was due, so a target keeps
// its last outcome until it is due again. A target gone from the list is dropped,
// unless the list failed to fetch (targetsOK false): an outage must not empty the
// debug page.
func (s *Scraper) publishStatus(outcomes []scrapeOutcome, targets []kubemeta.ScrapeTarget, targetsOK bool, completed time.Time) {
	// Keyed like the schedule: two hostNetwork pods can share a URL, and one
	// row would mask the other (see scheduleKey).
	key := func(pipeline, id string) string { return pipeline + "|" + id }
	prev := map[string]TargetStatus{}
	if old := s.status.Load(); old != nil {
		for _, ts := range old.Targets {
			prev[ts.key] = ts
		}
	}

	st := &CycleStatus{Completed: completed, Targets: make([]TargetStatus, 0, len(outcomes)+len(targets))}
	seen := map[string]bool{}
	for _, o := range outcomes {
		ts := TargetStatus{
			Pipeline: o.pipeline,
			URL:      o.url,
			Up:       o.ok,
			Error:    o.err,
			Duration: o.duration.Round(time.Millisecond).String(),
			Samples:  o.samples,
			Scraped:  completed,
			key:      key(o.pipeline, o.url),
		}
		if o.target != nil {
			ts.Source = o.target.Source
			ts.Monitor = o.target.Monitor
			ts.Namespace = o.target.Pod.Namespace
			ts.Pod = o.target.Pod.Name
			ts.key = key(o.pipeline, scheduleKey(*o.target))
		}
		seen[ts.key] = true
		st.Targets = append(st.Targets, ts)
	}

	// Current-but-not-scraped-this-cycle targets: last outcome, or Pending.
	for i := range targets {
		t := &targets[i]
		k := key(pipelineTargets, scheduleKey(*t))
		if seen[k] {
			continue
		}
		seen[k] = true
		if ts, ok := prev[k]; ok {
			st.Targets = append(st.Targets, ts)
			continue
		}
		st.Targets = append(st.Targets, TargetStatus{
			Pipeline:  pipelineTargets,
			URL:       t.URL,
			Source:    t.Source,
			Monitor:   t.Monitor,
			Namespace: t.Pod.Namespace,
			Pod:       t.Pod.Name,
			Pending:   true,
			key:       k,
		})
	}

	// The kubelet pipelines, which have their own cadence, and the discovered
	// targets when this cycle could not fetch the list.
	for k, ts := range prev {
		if seen[k] {
			continue
		}
		if ts.Pipeline != pipelineTargets || !targetsOK {
			st.Targets = append(st.Targets, ts)
		}
	}

	sortTargets(st.Targets)
	s.status.Store(st)
}

func sortTargets(ts []TargetStatus) {
	// Failures first, then pending, then by URL.
	slices.SortFunc(ts, func(a, b TargetStatus) int {
		aDown, bDown := !a.Up && !a.Pending, !b.Up && !b.Pending
		if aDown != bDown {
			if aDown {
				return -1
			}
			return 1
		}
		if a.Pending != b.Pending {
			if a.Pending {
				return -1
			}
			return 1
		}
		return strings.Compare(a.URL, b.URL)
	})
}

// Status returns the per-target outcomes, nil before the first cycle finishes.
func (s *Scraper) Status() *CycleStatus {
	return s.status.Load()
}
