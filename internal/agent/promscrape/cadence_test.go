// SPDX-License-Identifier: MIT

package promscrape

import (
	"context"
	"errors"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// slowTargets answers each fetch after fetch(elapsed) says how long it takes and whether
// it succeeds, elapsed being the time since the scraper started.
type slowTargets struct {
	start   time.Time
	targets []kubemeta.ScrapeTarget
	fetch   func(elapsed time.Duration) (took time.Duration, err error)
}

func (s *slowTargets) NodeTargets(ctx context.Context, _ string) ([]kubemeta.ScrapeTarget, error) {
	took, err := s.fetch(time.Since(s.start))
	select {
	case <-time.After(took):
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if err != nil {
		return nil, err
	}
	return s.targets, nil
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// scrapeStarts runs the scrape loop for runFor on a fake clock and returns when each scrape
// of its one target started.
func scrapeStarts(t *testing.T, runFor time.Duration, fetch func(time.Duration) (time.Duration, error)) []time.Duration {
	t.Helper()
	var (
		mu     sync.Mutex
		starts []time.Duration
	)
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		s := New(Config{
			Node: "n1", Interval: 2 * time.Second, Timeout: time.Second, StartTime: start,
			Exporter: &captureExporter{},
			Targets:  &slowTargets{start: start, targets: []kubemeta.ScrapeTarget{testTarget("http://a:1")}, fetch: fetch},
		})
		s.http.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
			mu.Lock()
			defer mu.Unlock()
			starts = append(starts, time.Since(start))
			return &http.Response{
				StatusCode: http.StatusOK, Header: http.Header{}, Request: r,
				Body: io.NopCloser(strings.NewReader("m 1\n")),
			}, nil
		})
		ctx, cancel := context.WithTimeout(t.Context(), runFor)
		defer cancel()
		s.Run(ctx)
	})
	return starts
}

// The first list fetch delays a new target's first scrape and must not cost it the second.
func TestSlowFirstFetchDoesNotSkipTheNextScrape(t *testing.T) {
	got := scrapeStarts(t, 9*time.Second, func(elapsed time.Duration) (time.Duration, error) {
		if elapsed == 0 {
			return 400 * time.Millisecond, nil
		}
		return 0, nil
	})
	want := []time.Duration{400 * time.Millisecond, 2 * time.Second, 4 * time.Second, 6 * time.Second, 8 * time.Second}
	if !slices.Equal(got, want) {
		t.Errorf("scrapes started at %v, want %v", got, want)
	}
}

// A target unscraped through a metadata outage longer than the stale-list grace is far
// behind its due time when a slow fetch brings it back.
func TestTargetFarBehindCatchesUpWithoutADoubledGap(t *testing.T) {
	const back = 10 * time.Minute
	got := scrapeStarts(t, back+7*time.Second, func(elapsed time.Duration) (time.Duration, error) {
		switch {
		case elapsed == 0 || elapsed > back:
			return 0, nil
		case elapsed == back:
			return 400 * time.Millisecond, nil
		}
		return 0, errors.New("metadata service down")
	})
	i := slices.IndexFunc(got, func(d time.Duration) bool { return d >= back })
	if i < 1 || back-got[i-1] < 4*time.Minute {
		t.Fatalf("scrapes started at %v; the outage never left the target far behind", got)
	}
	want := []time.Duration{back + 400*time.Millisecond, back + 2*time.Second, back + 4*time.Second, back + 6*time.Second}
	if !slices.Equal(got[i:], want) {
		t.Errorf("scrapes after the outage started at %v, want %v", got[i:], want)
	}
}
