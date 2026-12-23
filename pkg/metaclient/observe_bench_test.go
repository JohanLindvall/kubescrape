// SPDX-License-Identifier: MIT

package metaclient

// observe() runs once per metadata lookup. BenchmarkCacheHitPod and Parallel measure the
// whole lookup and are too noisy to resolve a change of this size. The parallel arm shows
// contention on the five atomics in one struct.

import (
	"log/slog"
	"os"
	"testing"
)

func benchObserveClient() *Client {
	// Info is the shipped level: the summary is Debug-only, so this is the disabled
	// path.
	return New(Config{Base: "http://x", Log: slog.New(slog.NewTextHandler(os.Stderr,
		&slog.HandlerOptions{Level: slog.LevelInfo}))})
}

func BenchmarkObserve(b *testing.B) {
	b.Run("cached", func(b *testing.B) {
		c := benchObserveClient()
		b.ReportAllocs()
		for b.Loop() {
			c.observe(OutcomeCached)
		}
	})
	b.Run("cachedParallel", func(b *testing.B) {
		c := benchObserveClient()
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				c.observe(OutcomeCached)
			}
		})
	})
	b.Run("withHook", func(b *testing.B) {
		var n int
		c := New(Config{Base: "http://x", Observe: func(string) { n++ },
			Log: slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))})
		b.ReportAllocs()
		for b.Loop() {
			c.observe(OutcomeNotModified)
		}
		_ = n
	})
}
