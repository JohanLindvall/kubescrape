// SPDX-License-Identifier: MIT

package journald

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/agent/logchain"
	"github.com/JohanLindvall/kubescrape/internal/logline"
	"github.com/JohanLindvall/kubescrape/internal/testsupport"
)

// An all-dropped batch must commit without exporting: a record-less payload still costs
// an RPC, and a spool frame under -buffer-dir, every flush interval.
//
// Waiting for the commit proves that the reader ingested and flushed at all.
func TestAllDroppedBatchCommitsWithoutExporting(t *testing.T) {
	rules, err := logline.NewLineFilter([]logline.LineRule{{Action: "drop", MatchRegexp: []string{"__line__=noise"}}})
	if err != nil {
		t.Fatal(err)
	}
	entries := []rawEntry{
		mkEntry("c1", "kubelet.service", "noise one", "6"),
		mkEntry("c2", "kubelet.service", "noise two", "6"),
	}
	pos := mustOpenPositions(t, filepath.Join(t.TempDir(), "positions.json"))
	exp := &captureExporter{}
	r := New(Config{Exporter: exp, FlushInterval: 20 * time.Millisecond, Chain: logchain.Config{Rules: rules}, Positions: pos})
	r.open = fakeOpener(entries, false)
	r.positionPersistEvery = 0 // see startReader
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); r.Run(ctx) }()
	t.Cleanup(func() { cancel(); <-done })

	testsupport.WaitFor(t, "the all-dropped batch committed", func() bool { return pos.JournalCursor() == "c2" })
	// attempts counts refused calls too.
	if n := exp.attempts(); n != 0 {
		t.Fatalf("%d export calls for an all-dropped batch; want none", n)
	}
}
