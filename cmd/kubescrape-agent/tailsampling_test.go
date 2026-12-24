// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"log/slog"
	"testing"

	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/ptrace"

	"github.com/JohanLindvall/kubescrape/internal/agent/servicegraph"
	"github.com/JohanLindvall/kubescrape/internal/agent/tailbuffer"
	"github.com/JohanLindvall/kubescrape/internal/agent/tailsample"
)

// chainOut is the collector end of the owner chain.
type chainOut struct {
	captureTraces
}

func (*chainOut) ExportLogs(context.Context, plog.Logs) error          { return nil }
func (*chainOut) ExportMetrics(context.Context, pmetric.Metrics) error { return nil }

// tailCfg keeps only traces with an ERROR span and has a window that never closes
// during the test.
func tailCfg() *tailbuffer.Config {
	return &tailbuffer.Config{
		Config: tailsample.Config{Policies: []tailsample.PolicyConfig{{
			Name: "errors", Type: tailsample.TypeStatusCode,
			StatusCode: &tailsample.StatusCodeConfig{StatusCodes: []string{"ERROR"}},
		}}},
		DecisionWait: "1h",
	}
}

// tailChain is an owner chain that ends in out. end shuts it down.
func tailChain(t *testing.T, cfg *tailbuffer.Config, proc *servicegraph.Processor) (chain servicegraph.TracesExporter, out *chainOut, end func() error) {
	t.Helper()
	log := slog.New(slog.DiscardHandler)
	lc, end := testLifecycle(t, log)
	out = &chainOut{}
	p := &pipelines{lc: lc, log: log, out: out, fileCfg: agentConfig{TailSampling: cfg}}
	chain, err := p.buildOwnerChain(proc, nil)
	if err != nil {
		t.Fatalf("buildOwnerChain: %v", err)
	}
	return chain, out, end
}

// Edge pairing and span metrics count requests, so they must see the spans that
// tail sampling drops: the tail sampler is the last step above the exporter.
func TestTailSamplingSitsBelowThePairTap(t *testing.T) {
	proc := servicegraph.NewProcessor(servicegraph.Config{}, nil, slog.New(slog.DiscardHandler))
	chain, out, end := tailChain(t, tailCfg(), proc)

	// No error, so the policy drops this trace.
	if err := chain.ExportTraces(context.Background(), oneClientSpan()); err != nil {
		t.Fatalf("ExportTraces: %v", err)
	}
	if got := proc.Stats().Items; got != 1 {
		t.Fatalf("the pairing store took %d half-edges, want 1 — the graph must see spans tail sampling drops", got)
	}
	if got := out.spans(); got != 0 {
		t.Fatalf("%d spans reached the collector before the decision window closed", got)
	}

	// The shutdown flush decides the trace.
	if err := end(); err != nil {
		t.Fatal(err)
	}
	if got := out.spans(); got != 0 {
		t.Fatalf("%d spans reached the collector for a trace no policy matched", got)
	}
}

// Buffered spans are already acked, so a graceful stop must export the keeps.
func TestShutdownFlushExportsTheKeeps(t *testing.T) {
	proc := servicegraph.NewProcessor(servicegraph.Config{}, nil, slog.New(slog.DiscardHandler))
	chain, out, end := tailChain(t, tailCfg(), proc)

	td := oneClientSpan()
	td.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0).Status().SetCode(ptrace.StatusCodeError)
	if err := chain.ExportTraces(context.Background(), td); err != nil {
		t.Fatalf("ExportTraces: %v", err)
	}
	if got := out.spans(); got != 0 {
		t.Fatalf("%d spans reached the collector before the decision window closed", got)
	}
	if err := end(); err != nil {
		t.Fatal(err)
	}
	if got := out.spans(); got != 1 {
		t.Fatalf("the shutdown flush exported %d spans, want 1 (buffered spans are acked to their senders — a graceful stop must not drop them)", got)
	}
}

func TestTailSamplingIsOffWithoutPolicies(t *testing.T) {
	proc := servicegraph.NewProcessor(servicegraph.Config{}, nil, slog.New(slog.DiscardHandler))
	chain, out, _ := tailChain(t, nil, proc)
	if err := chain.ExportTraces(context.Background(), oneClientSpan()); err != nil {
		t.Fatalf("ExportTraces: %v", err)
	}
	if got := out.spans(); got != 1 {
		t.Fatalf("%d spans reached the collector, want 1 (nothing should be buffered)", got)
	}
}
