// SPDX-License-Identifier: MIT

package cgroupstats

// The sample path: the per-interval sweep over every tracked container.

import (
	"context"
	"path/filepath"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// sampleLoop must do nothing that can block; see Sampler.
func (s *Sampler) sampleLoop(ctx context.Context) {
	sampleTick := time.NewTicker(s.interval)
	defer sampleTick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-sampleTick.C:
			s.sample()
		}
	}
}

// sample reads every tracked container once. It must stay allocation-free
// (TestSampleAllocationBudget) and must not block: every read is a pread on a
// descriptor already held.
func (s *Sampler) sample() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, c := range s.tracked {
		if !c.open {
			continue // a vanished cgroup, waiting for its final flush
		}
		s.sampleOne(c)
	}
}

func (s *Sampler) sampleOne(c *container) {
	obs.CgroupSamples.Inc()
	c.tried = true

	if usec, err := readField(c.fds.cpuStat, s.buf, keyUsageUsec); err != nil {
		s.c.readCPUStat.Inc()
		s.warnRead(c, fileCPUStat, err)
	} else {
		c.readOK = true
		// Read the clock per container, not per sweep: the container's offset
		// within the sweep then cancels out instead of adding jitter to the divisor.
		now := s.now()
		// rebase says this reading becomes the next interval's baseline.
		rebase := true
		switch {
		case !c.havePrev:
		case usec < c.prevUsec:
			// The cgroup was replaced under the same path. The unsigned difference
			// would be a huge rate, so skip the interval and start over.
			obs.CgroupCounterResets.Inc()
		case now.Sub(c.prevAt) < s.minElapsed:
			// The sampler was blocked and the ticker is catching up. usage_usec
			// advances in scheduler quanta, so a rate over a few milliseconds is
			// noise that looks like a real burst in _max.
			//
			// Keeping the old baseline charges this CPU time to the next interval, so
			// none is lost. The window has one sample fewer, visible in
			// container_cpu_usage_samples, and a burst in this sliver is diluted.
			rebase = false
		default:
			if el := now.Sub(c.prevAt).Seconds(); el > 0 {
				// Microseconds of CPU time per wall second: cores.
				c.cpu.add(float64(usec-c.prevUsec) / 1e6 / el)
			}
		}
		if rebase {
			c.prevUsec, c.prevAt, c.havePrev = usec, now, true
		}
	}

	// The working set is a level, not a rate, so a short interval cannot corrupt it
	// and minElapsed does not apply.
	cur, curErr := readValue(c.fds.memCurrent, s.buf)
	if curErr != nil {
		s.c.readMemCurrent.Inc()
		s.warnRead(c, fileMemCurrent, curErr)
	} else {
		c.readOK = true
	}
	// Not on a slower cadence than memory.current: the working set is their
	// difference, so a stale value biases exactly the peaks wanted here.
	inactive, inactErr := readField(c.fds.memStat, s.buf, keyInactiveFile)
	if inactErr != nil {
		s.c.readMemStat.Inc()
		s.warnRead(c, fileMemStat, inactErr)
	} else {
		c.readOK = true
	}
	if curErr == nil && inactErr == nil {
		// cadvisor's definition of the working set, matched exactly so that the
		// values are comparable with the series they annotate.
		var ws float64
		if cur > inactive {
			ws = float64(cur - inactive)
		}
		c.mem.add(ws)
	}
}

// warnRead names one failing cgroup file per readWarnEvery. A container removed
// between two discovery passes fails every read until the next, so some noise is
// normal.
func (s *Sampler) warnRead(c *container, file string, err error) {
	if !s.readWarn.Allow(readWarnEvery) {
		return
	}
	s.log.Warn("cgroup read failed (throttled; a container removed between discovery passes fails every read until the next one)",
		"path", filepath.Join(c.dir, file), "error", err)
}
