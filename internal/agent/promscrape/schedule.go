// SPDX-License-Identifier: MIT

package promscrape

// Per-target scheduling: the loop's tick, each target's resolved interval and
// timeout, and the due times cycle() consults.

import (
	"context"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/promdur"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// Run scrapes until ctx is done; the first cycle starts immediately. The loop
// ticks at the finest cadence any target asks for, and each target is scraped
// when its own period has elapsed. A non-positive -scrape-interval runs no cycle
// and returns when ctx is done.
func (s *Scraper) Run(ctx context.Context) {
	tick := s.cfg.Interval
	if tick <= 0 {
		// time.NewTicker panics on a non-positive duration.
		s.log.Warn("scrape interval is not positive; the scrape loop will not run", "interval", tick)
		<-ctx.Done()
		return
	}
	ticker := time.NewTicker(tick)
	defer ticker.Stop()
	for {
		s.cycle(ctx)
		if want := s.tickInterval(); want != tick {
			tick = want
			ticker.Reset(tick)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// tickInterval is the smallest interval any target requested, floored at 1s so
// a nonsense CR cannot spin the scraper.
func (s *Scraper) tickInterval() time.Duration {
	s.dueMu.Lock()
	defer s.dueMu.Unlock()
	out := s.cfg.Interval
	for _, iv := range s.targetIntervals {
		if iv > 0 && iv < out {
			out = iv
		}
	}
	return max(out, time.Second)
}

// parseTargetDuration parses one monitor-supplied duration field (kind names it
// in the warn key, attr in the log line). ok is false for an unusable value; the
// caller falls back to its default, since a typo in an optional field should not
// cost the target's metrics.
//
// The value is logged but must not be part of the key: each edit of a monitor
// would mint a never-expiring entry in the shared table (see warnOnce).
func (s *Scraper) parseTargetDuration(t kubemeta.ScrapeTarget, kind, attr, value string) (time.Duration, bool) {
	// promdur.Interval is also what the metadata service's monitor merge uses,
	// so both judge a value alike.
	d, ok := promdur.Interval(value)
	if !ok {
		s.warnOnce(kind+":"+warnTarget(t), "ignoring invalid scrape "+kind+" on target",
			"url", t.URL, "monitor", t.Monitor, attr, clipForLog(value))
		return 0, false
	}
	return d, true
}

// targetInterval resolves a target's effective scrape period.
func (s *Scraper) targetInterval(t kubemeta.ScrapeTarget) time.Duration {
	if t.Interval == "" {
		return s.cfg.Interval
	}
	if d, ok := s.parseTargetDuration(t, "interval", "interval", t.Interval); ok {
		return d
	}
	return s.cfg.Interval
}

// targetTimeout resolves a target's per-scrape timeout.
func (s *Scraper) targetTimeout(t kubemeta.ScrapeTarget, interval time.Duration) time.Duration {
	out := s.cfg.Timeout
	asked := time.Duration(0)
	if t.ScrapeTimeout != "" {
		if d, ok := s.parseTargetDuration(t, "timeout", "scrapeTimeout", t.ScrapeTimeout); ok {
			out, asked = d, d
		}
	}
	// Clamped to the target's interval and the agent's own: cycle() waits for
	// every scrape it started, so one long timeout stalls the whole node. Users
	// cannot see the agent's interval from their CR, so the clamp is reported.
	got := min(out, interval, s.cfg.Interval)
	if asked > 0 && got < asked {
		s.warnOnce("timeoutclamp:"+warnTarget(t), "scrape timeout clamped below the monitor's scrapeTimeout; raise -scrape-interval to allow a longer one",
			"url", t.URL, "monitor", t.Monitor,
			"scrapeTimeout", asked, "effective", got, "scrapeInterval", s.cfg.Interval)
	}
	return got
}

// dueNow reports whether key is due at now, and records its next due time in due,
// this cycle's schedule, for setSchedule or setKubeletSchedule to commit. start is
// when the cycle began, at or before now.
func (s *Scraper) dueNow(due map[string]time.Time, start, now time.Time, key string, iv time.Duration) bool {
	next, scheduled := s.dueAt(key)
	if scheduled && now.Add(iv/10).Before(next) {
		// Not due: the iv/10 slack absorbs a tick landing slightly early. A
		// shortened interval must pull the stored time in, or a target edited
		// from 2h to 30s stays unscraped for the residual 2h.
		if n := now.Add(iv); next.After(n) {
			next = n
		}
		due[key] = next
		return false
	}
	if scheduled {
		// Advance from the due time, not from now: folding the slack in every
		// round would drift the target ~10% faster.
		if n := next.Add(iv); n.After(now) {
			due[key] = n
			return true
		}
	}
	// New, or fell far behind. Anchored on the cycle's start, which the ticks
	// follow: anchored on now, a slow target fetch would leave the next tick "not due".
	if n := start.Add(iv); n.After(now) {
		due[key] = n
	} else {
		due[key] = now.Add(iv)
	}
	return true
}

func (s *Scraper) dueAt(url string) (time.Time, bool) {
	s.dueMu.Lock()
	defer s.dueMu.Unlock()
	t, ok := s.due[url]
	return t, ok
}

// setSchedule replaces the per-target schedule with this cycle's.
func (s *Scraper) setSchedule(due map[string]time.Time, intervals map[string]time.Duration) {
	s.dueMu.Lock()
	defer s.dueMu.Unlock()
	s.due, s.targetIntervals = due, intervals
}

// setKubeletSchedule commits only the kubelet entries of a cycle whose target
// list could not be fetched, leaving the target schedule untouched.
func (s *Scraper) setKubeletSchedule(due map[string]time.Time) {
	s.dueMu.Lock()
	defer s.dueMu.Unlock()
	if s.due == nil {
		// The first cycle can be a failing one.
		s.due = make(map[string]time.Time, len(kubeletDueKeys))
	}
	for _, k := range kubeletDueKeys {
		if when, ok := due[k]; ok {
			s.due[k] = when
		}
	}
}

// The schedule keys of the kubelet scrapes, NUL-prefixed so they cannot collide
// with a target's. kubeletDueKeys must list them all: it is what
// setKubeletSchedule commits.
const (
	dueKeyCadvisor = "\x00cadvisor"
	dueKeyNode     = "\x00node"
	dueKeySummary  = "\x00summary"
)

var kubeletDueKeys = []string{dueKeyCadvisor, dueKeyNode, dueKeySummary}

// scheduleKey identifies one target's schedule slot. The URL alone does not: two
// hostNetwork pods with the same annotated port have identical URLs, and sharing a
// slot would put both on one cadence. The separators are always present, so an
// empty URL cannot collide with the kubelet keys.
func scheduleKey(t kubemeta.ScrapeTarget) string {
	return t.URL + "\x00" + t.Pod.UID + "\x00" + t.Source + "\x00" + t.Monitor
}
