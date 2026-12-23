// SPDX-License-Identifier: MIT

package selfmeta

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// waitFor polls until cond holds for the log output and returns it.
func waitFor(t *testing.T, out *syncBuffer, what string, cond func(string) bool) string {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		if s := out.String(); cond(s) {
			return s
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s; log so far:\n%s", what, out.String())
	return ""
}

// A Warn that simply stops cannot be told from a lookup that is still broken. The
// recovery line also names the outage, during which exports carried the stale value.
func TestPollReportsRecoveryAfterAFailedLookup(t *testing.T) {
	var out syncBuffer
	log := slog.New(slog.NewTextHandler(&out, &slog.HandlerOptions{Level: slog.LevelDebug}))
	var calls atomic.Int64
	resolve := func(context.Context) (*kubemeta.Pod, error) {
		if calls.Add(1) == 1 {
			return nil, errors.New("dial tcp 10.0.0.1:80: connect: connection refused")
		}
		return testPod(), nil
	}
	// So the second attempt lands without waiting for the default retry.
	prev := firstRetry
	firstRetry = time.Millisecond
	t.Cleanup(func() { firstRetry = prev })

	get := startPoll(t, resolve, PollConfig[kubemeta.Pod]{
		Refresh: time.Minute, What: "this pod's own metadata", Log: log,
	})
	// The line is logged before the value is stored, so wait for both.
	line := waitFor(t, &out, "the recovery line and the resolved value", func(s string) bool {
		return strings.Contains(s, "succeeded again") && get() != nil
	})
	if !strings.Contains(line, `level=WARN msg="resolving this pod's own metadata failed`) {
		t.Errorf("the first failure must warn and name WHAT failed:\n%s", line)
	}
	if !strings.Contains(line, "failures=1") {
		t.Errorf("the recovery must say how many attempts the outage cost:\n%s", line)
	}
}

// The message must name the lookup, or a failed node lookup points the operator at
// /v1/self.
func TestPollNamesWhatItIsResolving(t *testing.T) {
	for _, tc := range []struct{ name, what, want string }{
		{"explicit", "this node's metadata", "resolving this node's metadata failed"},
		// With nothing configured the type is at least unambiguous.
		{"fallback to the type", "", "resolving kubemeta.Pod failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var out syncBuffer
			log := slog.New(slog.NewTextHandler(&out, &slog.HandlerOptions{Level: slog.LevelDebug}))
			prev := firstRetry
			firstRetry = time.Millisecond
			t.Cleanup(func() { firstRetry = prev })
			startPoll(t, func(context.Context) (*kubemeta.Pod, error) {
				return nil, errors.New("nope")
			}, PollConfig[kubemeta.Pod]{Refresh: time.Minute, What: tc.what, Log: log})
			waitFor(t, &out, tc.want, func(s string) bool { return strings.Contains(s, tc.want) })
		})
	}
}

// After the first Warn the repeats are Debug until the re-warn interval elapses. The
// re-warn itself runs on logdedupe.Throttle's real clock and is not covered here.
func TestPollRepeatFailuresStayQuiet(t *testing.T) {
	var out syncBuffer
	log := slog.New(slog.NewTextHandler(&out, &slog.HandlerOptions{Level: slog.LevelDebug}))
	prev := firstRetry
	firstRetry = time.Millisecond
	t.Cleanup(func() { firstRetry = prev })
	var calls atomic.Int64
	startPoll(t, func(context.Context) (*kubemeta.Pod, error) {
		calls.Add(1)
		return nil, errors.New("nope")
	}, PollConfig[kubemeta.Pod]{Refresh: time.Minute, What: "this pod's own metadata", Log: log})

	waitFor(t, &out, "several attempts", func(string) bool { return calls.Load() >= 5 })
	if n := strings.Count(out.String(), "level=WARN"); n != 1 {
		t.Errorf("WARN lines = %d after %d attempts, want exactly 1:\n%s", n, calls.Load(), out.String())
	}
}
