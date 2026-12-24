// SPDX-License-Identifier: MIT

package promscrape

import (
	"context"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"

	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// Any annotated pod decides what the agent parses, and a small gzip body of long `# TYPE`
// lines with no samples could fill the parser's TYPE table. pkg/promparse bounds that
// (TestTypeTableRetentionIsBoundedByBytes); here the refusal must survive the scrape
// session and move the malformed counter, or the scrape looks like an idle exporter's.
func TestTypeBombIsCountedMalformed(t *testing.T) {
	const lines = 200
	// Far past the parser's family-token bound.
	name := strings.Repeat("a", 16<<10)
	var sb strings.Builder
	for range lines {
		sb.WriteString("# TYPE " + name + " counter\n")
	}
	sb.WriteString("real_metric 1\n") // one honest sample, so the export path runs

	exp := &captureExporter{}
	s := New(Config{Node: "n1", Interval: time.Minute, Exporter: exp, StartTime: time.Now()})
	before := obs.ScrapeMalformed.WithLabelValues(pipelineTargets).Value()

	cb := newBatcher(func(pcommon.Resource) {}, time.Now(), time.Now())
	samples, err := s.parseAndExport(context.Background(), strings.NewReader(sb.String()), false, false, cb, pipelineTargets, "t")
	if err != nil {
		t.Fatal(err)
	}
	if got := obs.ScrapeMalformed.WithLabelValues(pipelineTargets).Value() - before; got != lines {
		t.Fatalf("malformed counted = %v, want %d: a target whose TYPE lines the parser refuses must be "+
			"distinguishable from an idle one", got, lines)
	}
	if samples != 1 || exp.points() != 1 {
		t.Fatalf("parsed %d samples, exported %d points, want 1 and 1 — refusing the declarations must not cost the exposition its data",
			samples, exp.points())
	}
}
