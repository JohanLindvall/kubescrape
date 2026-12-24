// SPDX-License-Identifier: MIT

package main

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/plog/plogotlp"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/ptrace"

	"github.com/JohanLindvall/kubescrape/internal/agent/lifecycle"
	"github.com/JohanLindvall/kubescrape/internal/testsupport"
)

// shutdownAgent is the command line of an agent that holds something in every place a
// shutdown has to empty, and exports none of it by itself while the test runs.
type shutdownAgent struct {
	args         []string
	logs, traces string // OTLP/HTTP addresses of the receivers
}

func newShutdownAgent(t *testing.T, extra ...string) shutdownAgent {
	dir := t.TempDir()
	a := shutdownAgent{logs: testsupport.FreeAddr(t), traces: testsupport.FreeAddr(t)}
	a.args = append([]string{
		"-config=" + writeFile(t, dir, "config.yaml", `
logMetrics:
  metrics:
    - {name: accepted_lines, type: counter, value: "1", match: ["accepted=yes"]}
tailSampling:
  decisionWait: 1h
  policies:
    - {name: all, type: alwaysSample}
`),
		"-node-metadata-refresh=0", "-otlp-retry-backoff=10ms",
		"-ingest", "-ingest-grpc-endpoint=", "-ingest-http-endpoint=" + a.logs,
		"-service-graph", "-service-graph-token-file=" + writeFile(t, dir, "token", "secret"),
		"-service-graph-listen=" + testsupport.FreeAddr(t), "-service-graph-ingest-grpc=", "-service-graph-ingest-http=" + a.traces,
		"-ingest-span-metrics",
		// Only the shutdown exports these.
		"-service-graph-interval=1h", "-ingest-span-metrics-interval=1h", "-logs-metrics-interval=1h", "-self-metrics-interval=1h",
	}, extra...)
	return a
}

// push gives the agent one log line and one traced call. It has accepted both once this
// returns.
func (a shutdownAgent) push(t *testing.T) {
	t.Helper()
	pushClientServerCall(t, a.traces)
	ld := plog.NewLogs()
	ld.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords().AppendEmpty().Body().SetStr("accepted=yes")
	pushOTLP(t, a.logs, "/v1/logs", plogotlp.NewExportRequestFromLogs(ld))
}

// expectPushed checks that c received what push gave to an agent: the spans, and every
// metric derived from the two pushes, exported once.
func (c *stubCollector) expectPushed(t *testing.T) {
	t.Helper()
	if got, want := c.spanNames(), []string{"client call", "server call"}; !slices.Equal(got, want) {
		t.Errorf("the collector got the spans %q, want %q", got, want)
	}
	got, exports := c.lastValues(), map[string]int{}
	c.eachMetric(func(_ int, m pmetric.Metric) { exports[m.Name()]++ })
	for name, want := range map[string]float64{
		"traces.span.metrics.calls":            2,
		"traces_service_graph_request_total":   1,
		"accepted_lines":                       1,
		"kubescrape_tail_sampling_spans_total": 2, // counted by the flush of the tail buffer
	} {
		if got[name] != want {
			t.Errorf("the collector got %s = %v, want %v", name, got[name], want)
		}
		if exports[name] != 1 {
			t.Errorf("the collector got %s %d times, want once", name, exports[name])
		}
	}
}

// lastValues sums the data points of each number metric over the last payload with it.
func (c *stubCollector) lastValues() map[string]float64 {
	last, out := map[string]int{}, map[string]float64{}
	c.eachMetric(func(payload int, m pmetric.Metric) {
		var dps pmetric.NumberDataPointSlice
		switch m.Type() {
		case pmetric.MetricTypeSum:
			dps = m.Sum().DataPoints()
		case pmetric.MetricTypeGauge:
			dps = m.Gauge().DataPoints()
		default:
			return
		}
		if last[m.Name()] != payload {
			last[m.Name()], out[m.Name()] = payload, 0
		}
		for _, dp := range dps.All() {
			out[m.Name()] += numberValue(dp)
		}
	})
	return out
}

// spoolLeft is in the warning about a disk buffer that a shutdown could not empty.
const spoolLeft = "left in the disk buffer"

func TestShutdownDeliversWhatWasAcceptedBeforeIt(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		args []string
	}{
		{"direct", nil},
		{"spooled", []string{"-buffer-dir=" + t.TempDir()}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			collector := newStubCollector(t)
			a := newShutdownAgent(t, append(collector.agentArgs(), tc.args...)...)
			agent := startAgent(t, a.args...)
			a.push(t)
			if err := agent.terminate(t); err != nil {
				t.Fatalf("the agent did not exit cleanly: %v", err)
			}
			collector.expectPushed(t)
			if strings.Contains(agent.log.String(), spoolLeft) {
				t.Error("the shutdown reports a backlog in an empty spool")
			}
		})
	}
}

// Nothing can be delivered, so the spool must keep it, the acknowledged spans included,
// for the next start.
func TestShutdownWithAnUnreachableCollectorKeepsTheSpool(t *testing.T) {
	t.Parallel()
	spool := "-buffer-dir=" + t.TempDir()
	a := newShutdownAgent(t, spool)
	agent := startAgent(t, a.args...)
	a.push(t)
	if err := agent.terminate(t); err != nil {
		t.Fatalf("the agent did not exit cleanly: %v", err)
	}
	if !strings.Contains(agent.log.String(), "shutdown complete") {
		t.Error("the shutdown did not run to its end")
	}
	if !strings.Contains(agent.log.String(), spoolLeft) {
		t.Error("the shutdown does not report what it left in the spool")
	}

	collector := newStubCollector(t)
	next := startAgent(t, append(newShutdownAgent(t, spool).args, collector.agentArgs()...)...)
	testsupport.WaitFor(t, "the spool to drain", func() bool {
		return len(collector.spanNames()) == 2 && collector.lastValues()["accepted_lines"] == 1
	})
	if err := next.terminate(t); err != nil {
		t.Fatalf("the next agent did not exit cleanly: %v", err)
	}
}

func TestShutdownWithAnUnreachableCollector(t *testing.T) {
	t.Parallel()
	a := newShutdownAgent(t)
	agent := startAgent(t, a.args...)
	pushClientServerCall(t, a.traces) // a log line would be refused
	if err := agent.terminate(t); err != nil {
		t.Fatalf("the agent did not exit cleanly: %v", err)
	}
	if !strings.Contains(agent.log.String(), "shutdown complete") {
		t.Error("the shutdown did not run to its end")
	}
}

// failingStart makes the start of an agent fail at its last step, once release is called.
// Until then the start waits there, with every other pipeline running.
func failingStart(t *testing.T) (args []string, release func()) {
	root := t.TempDir()
	fifo := filepath.Join(root, "cgroup.controllers")
	if err := syscall.Mkfifo(fifo, 0o600); err != nil {
		t.Fatal(err)
	}
	return []string{"-cgroup-stats", "-cgroup-stats-root=" + root}, func() {
		// No memory controller, which refuses the start.
		if err := os.WriteFile(fifo, []byte("cpu\n"), 0); err != nil {
			t.Fatal(err)
		}
	}
}

// The receivers acknowledge spans before the last step that can fail, so a failed start
// must deliver them like a normal shutdown.
func TestFailedStartDeliversWhatWasAcceptedBeforeIt(t *testing.T) {
	t.Parallel()
	collector := newStubCollector(t)
	args, fail := failingStart(t)
	a := newShutdownAgent(t, append(collector.agentArgs(), args...)...)
	agent := launchAgent(t, a.args...)
	a.push(t)
	fail()
	if err := agent.wait(); err == nil {
		t.Fatal("the agent started without a usable cgroup root")
	}
	if !strings.Contains(agent.log.String(), "without the memory controller") {
		t.Error("the agent did not fail for the reason the test arranged")
	}
	collector.expectPushed(t)
}

func TestFailedStartWithAnUnreachableCollector(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		args []string
		logs []string
	}{
		{"direct", nil, nil},
		{"spooled", []string{"-buffer-dir=" + t.TempDir()}, []string{spoolLeft}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			args, fail := failingStart(t)
			a := newShutdownAgent(t, append(args, tc.args...)...)
			agent := launchAgent(t, a.args...)
			pushClientServerCall(t, a.traces)
			fail()
			if err := agent.wait(); err == nil {
				t.Fatal("the agent started without a usable cgroup root")
			}
			for _, want := range append(tc.logs, "without the memory controller", "shutdown complete") {
				if !strings.Contains(agent.log.String(), want) {
					t.Errorf("the agent did not log %q", want)
				}
			}
		})
	}
}

// Every export blocks until its context ends, so only the limits of the stages get the
// shutdown to its end.
func TestShutdownWithACollectorThatNeverAnswers(t *testing.T) {
	t.Parallel()
	hang := make(chan struct{})
	collector := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { <-hang }))
	t.Cleanup(func() { close(hang); collector.Close() })
	a := newShutdownAgent(t, "-otlp-protocol=http", "-otlp-endpoint="+collector.URL)
	agent := startAgent(t, a.args...)
	pushClientServerCall(t, a.traces)
	begin := time.Now()
	if err := agent.terminate(t); err != nil {
		t.Fatalf("the agent did not exit cleanly: %v", err)
	}
	if !strings.Contains(agent.log.String(), "shutdown complete") {
		t.Error("the shutdown did not run to its end")
	}
	if took := time.Since(begin); took > lifecycle.Budget {
		t.Errorf("the shutdown took %v, more than its budget of %v", took, lifecycle.Budget)
	}
}

// Reading the debug token can fail, so it must come before any pipeline starts: a
// receiver would acknowledge pushes for an agent that never runs.
func TestNothingServesBeforeAFatalRead(t *testing.T) {
	t.Parallel()
	a := newShutdownAgent(t, "-listen="+testsupport.FreeAddr(t), "-debug-token-file="+filepath.Join(t.TempDir(), "missing"))
	agent := launchAgent(t, a.args...)
	if err := agent.wait(); err == nil {
		t.Fatal("the agent started without its debug token")
	}
	out := agent.log.String()
	if !strings.Contains(out, "-debug-token-file: ") {
		t.Error("the agent did not fail for the reason the test arranged")
	}
	for _, started := range []string{"otlp ingest started", "trace tier started"} {
		if strings.Contains(out, started) {
			t.Errorf("%q was logged before the debug token was read", started)
		}
	}
}

// A half-edge whose window closed is an edge, also if no sweep came by before the
// shutdown.
func TestShutdownExportsTheEdgesThatCameDue(t *testing.T) {
	t.Parallel()
	collector := newStubCollector(t)
	a := newShutdownAgent(t, append(collector.agentArgs(),
		"-config="+writeFile(t, t.TempDir(), "config.yaml", "serviceGraph: {wait: 1ms}\n"))...)
	agent := startAgent(t, a.args...)
	pushSpans(t, a.traces, func(span spanFunc) {
		span("client", 1, 0, ptrace.SpanKindClient).Attributes().PutStr("peer.service", "database")
	})
	time.Sleep(2 * time.Millisecond) // the window, on the clock of the agent
	if err := agent.terminate(t); err != nil {
		t.Fatalf("the agent did not exit cleanly: %v", err)
	}
	if got := collector.lastValues()["traces_service_graph_request_total"]; got != 1 {
		t.Errorf("the collector got %v edges, want 1", got)
	}
}
