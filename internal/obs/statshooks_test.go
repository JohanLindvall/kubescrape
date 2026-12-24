// SPDX-License-Identifier: MIT

package obs

import "testing"

// Every struct-shaped stats hook registers one func per field from one
// snapshot closure. The snapshot must run once per pass, or the source's lock is taken
// per field and the fields come from different instants.
//
// This registers into the process-global Registry, but the series read only the fakes
// below, so repeat runs (-count=N) are harmless.
func TestStatsHooksSampleTheirSourceOncePerPass(t *testing.T) {
	var sg, rs, ts, st, buf int
	RegisterServiceGraphStats(func() ServiceGraphStat {
		sg++
		return ServiceGraphStat{Pending: sg, Completed: uint64(sg), VirtualNode: uint64(sg), Unkeyable: uint64(sg)}
	})
	RegisterServiceGraphResharder(func() ServiceGraphReshardStat {
		rs++
		return ServiceGraphReshardStat{SpansForwarded: uint64(rs), SpansLocal: uint64(rs)}
	})
	RegisterTailSamplingStats(func() TailSamplingStat {
		ts++
		return TailSamplingStat{Traces: ts, Spans: ts}
	})
	RegisterStoreStats(func() (int, int) {
		st++
		return st, st
	})
	RegisterBufferStats(func() map[string]BufferStat {
		buf++
		return map[string]BufferStat{"logs": {Backlog: int64(buf), Cap: int64(buf), Segments: buf}}
	})

	for pass := 1; pass <= 2; pass++ {
		Registry.Dump()
		for name, got := range map[string]int{
			"RegisterServiceGraphStats":     sg,
			"RegisterServiceGraphResharder": rs,
			"RegisterTailSamplingStats":     ts,
			"RegisterStoreStats":            st,
			"RegisterBufferStats":           buf,
		} {
			if got != pass {
				t.Errorf("after %d scrape(s), %s sampled its source %d times, want %d: once per pass, not once per field",
					pass, name, got, pass)
			}
		}
	}
}
