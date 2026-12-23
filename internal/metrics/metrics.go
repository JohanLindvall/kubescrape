// SPDX-License-Identifier: MIT

// Package metrics holds TWO products that share one sample store (series):
//
//   - DynamicMetricSet (dynamic.go, compile.go, export.go) builds metrics from log
//     lines by declared rules. Its labels come from data, so its series expire, are
//     capped in number, and count the observations they refuse.
//
//   - Registry (registry.go, dump.go) is a process's own self-telemetry. Its labels
//     come from code, so it has neither expiry nor cap.
//
// Both render OTLP through render.go, so a change there changes both wire formats.
package metrics

import (
	"sync"
	"sync/atomic"
	"time"
)

// epochSeconds is a coarse wall clock, refreshed every ten seconds, that spares the
// observe path a time.Now per log line. It starts on the first series built, not in
// an init(), so that importing this package costs no goroutine; it never stops.
var (
	epochSeconds atomic.Int64
	epochOnce    sync.Once
)

func startEpochClock() {
	epochOnce.Do(func() {
		epochSeconds.Store(time.Now().Unix())
		go func() {
			for t := range time.Tick(10 * time.Second) {
				epochSeconds.Store(t.Unix())
			}
		}()
	})
}

// coarseEpoch is the default clock of a series.
func coarseEpoch() int64 { return epochSeconds.Load() }
