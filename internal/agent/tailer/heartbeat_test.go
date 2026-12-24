// SPDX-License-Identifier: MIT

package tailer

import (
	"context"
	"testing"

	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// Every completed sweep moves kubescrape_log_sweeps_total, files or not: it shows that the
// sweep goroutine is alive.
func TestSweepIsTheHeartbeat(t *testing.T) {
	tl := driveTailer(t.TempDir(), &fakeExporter{})
	before := obs.LogSweeps.Value()
	tl.sweep(context.Background(), true)
	tl.sweep(context.Background(), false)
	if got := obs.LogSweeps.Value() - before; got != 2 {
		t.Fatalf("kubescrape_log_sweeps_total moved by %v for two sweeps of an empty directory, want 2", got)
	}
}
