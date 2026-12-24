// SPDX-License-Identifier: MIT

package metaclient

// reportCache runs once per lookup and checks Logger.Enabled before the throttle, whose
// clock read costs more. The summary still appears at most once per interval, and no slot
// is spent while Debug is off.

import (
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"
)

// With the throttle first, lookups taken while Debug was off would claim the slot, and
// raising the level would be answered with silence for up to an interval.
func TestCacheSummaryAppearsAsSoonAsDebugIsRaised(t *testing.T) {
	srv, _ := cachingServer(t, `"v1"`, `{"name":"pod1","namespace":"ns1"}`)

	level := &slog.LevelVar{}
	level.Set(slog.LevelInfo)
	buf := &syncBuf{}
	c := New(Config{Base: srv.URL, Timeout: time.Second,
		Log: slog.New(slog.NewTextHandler(buf, &slog.HandlerOptions{Level: level}))})

	// These must not spend the throttle slot.
	for range 50 {
		if _, err := c.PodByName(context.Background(), "ns1", "pod1"); err != nil {
			t.Fatal(err)
		}
	}
	if buf.String() != "" {
		t.Fatalf("nothing may be logged above Debug:\n%s", buf.String())
	}

	level.Set(slog.LevelDebug)
	if _, err := c.PodByName(context.Background(), "ns1", "pod1"); err != nil {
		t.Fatal(err)
	}
	if n := strings.Count(buf.String(), "metadata cache"); n != 1 {
		t.Errorf("cache summaries on the first lookup after raising the level = %d, want 1.\n"+
			"A throttle consulted before Logger.Enabled spends its slot while Debug is off, "+
			"which delays this by up to %s:\n%s", n, cacheReportInterval, buf.String())
	}
}

// The tallies count every lookup, including those taken before Debug was on.
func TestCacheSummaryTalliesAreCumulativeAcrossTheLevelChange(t *testing.T) {
	srv, _ := cachingServer(t, `"v1"`, `{"name":"pod1","namespace":"ns1"}`)

	level := &slog.LevelVar{}
	level.Set(slog.LevelInfo)
	buf := &syncBuf{}
	c := New(Config{Base: srv.URL, Timeout: time.Second,
		Log: slog.New(slog.NewTextHandler(buf, &slog.HandlerOptions{Level: level}))})

	for range 10 {
		if _, err := c.PodByName(context.Background(), "ns1", "pod1"); err != nil {
			t.Fatal(err)
		}
	}
	level.Set(slog.LevelDebug)
	if _, err := c.PodByName(context.Background(), "ns1", "pod1"); err != nil {
		t.Fatal(err)
	}
	if got := c.hits.Load(); got != 10 {
		t.Errorf("hits = %d, want 10 (every lookup counts, not only the observed ones)", got)
	}
	if got := c.fetched.Load(); got != 1 {
		t.Errorf("fetched = %d, want 1", got)
	}
	if out := buf.String(); !strings.Contains(out, "hits=10") {
		t.Errorf("the summary must carry the pre-Debug tallies:\n%s", out)
	}
}
