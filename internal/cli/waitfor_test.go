// SPDX-License-Identifier: MIT

package cli

import (
	"sync"
	"testing"
	"time"
)

// With a spent budget a zero timer can fire before the goroutine that observes the
// WaitGroup runs. A drained group must still not be reported as stuck.
func TestWaitForAnswersAnAlreadyDrainedGroupAtASpentBudget(t *testing.T) {
	for _, budget := range []time.Duration{0, -time.Millisecond, -1200 * time.Millisecond} {
		var wg sync.WaitGroup // nothing added: already drained
		for i := range 200 {
			if !WaitFor(&wg, budget) {
				t.Fatalf("WaitFor(drained, %v) reported a timeout on attempt %d: a spent budget must not beat a wait that is already satisfied", budget, i)
			}
		}
	}
}

// The scheduling grace must not hide a group that is still running.
func TestWaitForStillTimesOutOnAGroupThatHasNotStopped(t *testing.T) {
	var wg sync.WaitGroup
	wg.Add(1)
	defer wg.Done()
	if WaitFor(&wg, 0) {
		t.Error("WaitFor reported a live group as stopped at a spent budget")
	}
	start := time.Now()
	if WaitFor(&wg, 20*time.Millisecond) {
		t.Error("WaitFor reported a live group as stopped")
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Errorf("WaitFor blocked for %v past a 20ms budget", elapsed)
	}
}

func TestWaitForReturnsAsSoonAsTheGroupDrains(t *testing.T) {
	var wg sync.WaitGroup
	wg.Go(func() { time.Sleep(5 * time.Millisecond) })
	start := time.Now()
	if !WaitFor(&wg, time.Minute) {
		t.Fatal("WaitFor timed out on a group that drained")
	}
	if d := time.Since(start); d > 10*time.Second {
		t.Errorf("WaitFor took %v; it waited out the budget instead of the group", d)
	}
}
