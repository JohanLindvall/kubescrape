// SPDX-License-Identifier: MIT

package journald

import (
	"context"
	"strings"
	"testing"

	"github.com/JohanLindvall/kubescrape/internal/agent/logchain"
	"github.com/JohanLindvall/kubescrape/internal/logline"
	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// Truncation happens on read, so it is counted for every entry of a settled batch, also
// when the rules drop them all and nothing is exported.
func TestAuditFixTruncationCountedWhenTheRulesDropTheBatch(t *testing.T) {
	rules, err := logline.NewLineFilter([]logline.LineRule{
		{Action: "drop", MatchRegexp: []string{"__line__=x"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	before := obs.JournalTruncated.Value()

	exp := &captureExporter{}
	r := New(Config{Exporter: exp, Chain: logchain.Config{Rules: rules}, MaxEntryBytes: 20})
	body, origLen := r.sanitize(strings.Repeat("x", 200), "unit.service")
	if origLen == 0 {
		t.Fatal("precondition: the message must be truncated")
	}
	r.ingest(mkEntry("c1", "a.service", "", "6"), body, origLen)
	if err := r.flush(context.Background()); err != nil {
		t.Fatal(err)
	}

	exp.mu.Lock()
	sends := len(exp.batches)
	exp.mu.Unlock()
	if sends != 0 {
		t.Fatalf("precondition: the rules must empty the payload, got %d exports", sends)
	}
	if got := obs.JournalTruncated.Value(); got != before+1 {
		t.Fatalf("JournalTruncated delta = %v across an all-dropped batch, want 1: "+
			"a truncation counted only when a sibling entry survives makes the metric batch-dependent", got-before)
	}
}
