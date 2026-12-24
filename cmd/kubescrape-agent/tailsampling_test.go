// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"log/slog"
	"sync"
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

func tailChain(t *testing.T, proc *servicegraph.Processor) (*pipelines, servicegraph.TracesExporter, *chainOut, func()) {
	t.Helper()
	out := &chainOut{}
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	p := &pipelines{
		wg: &wg, log: slog.New(slog.DiscardHandler), out: out,
		fileCfg: agentConfig{TailSampling: tailCfg()},
	}
	chain, err := p.buildOwnerChain(ctx, proc)
	if err != nil {
		cancel()
		t.Fatalf("buildOwnerChain: %v", err)
	}
	return p, chain, out, func() { cancel(); wg.Wait() }
}

// Edge pairing and span metrics count requests, so they must see the spans that
// tail sampling drops: the tail sampler is the last step above the exporter.
func TestTailSamplingSitsBelowThePairTap(t *testing.T) {
	proc := servicegraph.NewProcessor(servicegraph.Config{}, nil, slog.New(slog.DiscardHandler))
	p, chain, out, stop := tailChain(t, proc)
	defer stop()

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
	if got := p.tailBuffer.Stats().Spans; got != 1 {
		t.Fatalf("the tail buffer holds %d spans, want 1", got)
	}

	// The shutdown flush decides the trace.
	p.tailBuffer.Flush(context.Background())
	if got := out.spans(); got != 0 {
		t.Fatalf("%d spans reached the collector for a trace no policy matched", got)
	}
}

// Buffered spans are already acked, so a graceful stop must export the keeps.
func TestShutdownFlushExportsTheKeeps(t *testing.T) {
	proc := servicegraph.NewProcessor(servicegraph.Config{}, nil, slog.New(slog.DiscardHandler))
	p, chain, out, stop := tailChain(t, proc)
	defer stop()

	td := oneClientSpan()
	td.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0).Status().SetCode(ptrace.StatusCodeError)
	if err := chain.ExportTraces(context.Background(), td); err != nil {
		t.Fatalf("ExportTraces: %v", err)
	}
	if got := out.spans(); got != 0 {
		t.Fatalf("%d spans reached the collector before the decision window closed", got)
	}
	p.tailBuffer.Flush(context.Background())
	if got := out.spans(); got != 1 {
		t.Fatalf("the shutdown flush exported %d spans, want 1 (buffered spans are acked to their senders — a graceful stop must not drop them)", got)
	}
}

func TestTailSamplingIsOffWithoutPolicies(t *testing.T) {
	proc := servicegraph.NewProcessor(servicegraph.Config{}, nil, slog.New(slog.DiscardHandler))
	out := &chainOut{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var wg sync.WaitGroup
	p := &pipelines{wg: &wg, log: slog.New(slog.DiscardHandler), out: out}
	chain, err := p.buildOwnerChain(ctx, proc)
	if err != nil {
		t.Fatalf("buildOwnerChain: %v", err)
	}
	if p.tailBuffer != nil {
		t.Fatal("a tail-sampling buffer was built for a config with no tailSampling section")
	}
	if err := chain.ExportTraces(ctx, oneClientSpan()); err != nil {
		t.Fatalf("ExportTraces: %v", err)
	}
	if got := out.spans(); got != 1 {
		t.Fatalf("%d spans reached the collector, want 1 (nothing should be buffered)", got)
	}
	cancel()
	wg.Wait()
}
