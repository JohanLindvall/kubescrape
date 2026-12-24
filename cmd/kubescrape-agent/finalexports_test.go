// SPDX-License-Identifier: MIT

package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"

	"github.com/JohanLindvall/kubescrape/internal/testsupport"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// A transform script can emit_metric on any metric the agent exports, the final exports
// included, so the log-metrics export must come after those. The self-metrics come after
// it in turn, since they carry its counters.
func TestFinalLogMetricsExportCarriesWhatScriptsEmitOnTheFinalExports(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	config := writeFile(t, dir, "config.yaml", `
logMetrics:
  metrics:
    - {name: script_seen, type: counter, value: "1", match: ["never=x"]}
`)
	// One observation per exported metric. Self-metrics are left out because their last
	// export necessarily follows the log metrics' own.
	transforms := writeFile(t, dir, "transforms.yaml", `
metrics: |
  def transform(batch):
      for m in batch:
          if not m.name.startswith("kubescrape_") and m.name != "script_seen":
              m.emit_metric("script_seen", 1, {"metric": m.name})
`)
	containerID := strings.Repeat("ab", 32)
	collector := newStubCollector(t)
	ingest := testsupport.FreeAddr(t)
	agent := startAgent(t, append(collector.agentArgs(),
		"-metadata-endpoint="+containerMetadataServer(t, containerID), "-node-metadata-refresh=0",
		"-config="+config, "-transforms-file="+transforms,
		"-cgroup-stats", "-cgroup-stats-root="+fakeCgroupRoot(t, containerID), "-cgroup-stats-interval=100ms",
		"-service-graph", "-service-graph-token-file="+writeFile(t, dir, "token", "secret"),
		"-service-graph-listen="+testsupport.FreeAddr(t), "-service-graph-ingest-grpc=", "-service-graph-ingest-http="+ingest,
		"-ingest-span-metrics",
		// Only the shutdown exports these.
		"-scrape-interval=1h", "-service-graph-interval=1h", "-ingest-span-metrics-interval=1h", "-logs-metrics-interval=1h",
		// Reports the sampler's progress.
		"-self-metrics-interval=100ms",
	)...)

	pushClientServerCall(t, ingest)
	// A window needs two samples, and a sample is counted before it is taken.
	testsupport.WaitFor(t, "three cgroup samples", func() bool {
		samples := 0.0
		collector.eachMetric(func(_ int, m pmetric.Metric) {
			if m.Name() == "kubescrape_cgroup_samples_total" {
				samples = numberValue(m.Sum().DataPoints().At(0))
			}
		})
		return samples >= 3
	})
	if err := agent.terminate(t); err != nil {
		t.Fatalf("the agent did not exit cleanly: %v", err)
	}

	exported, observed := map[string]float64{}, map[string]float64{}
	lastLogMetrics, lastSelfMetrics := -1, -1
	collector.eachMetric(func(payload int, m pmetric.Metric) {
		switch name := m.Name(); {
		case name == "script_seen":
			lastLogMetrics = payload
			for _, dp := range m.Sum().DataPoints().All() {
				metric, _ := dp.Attributes().Get("metric")
				observed[metric.Str()] = numberValue(dp) // cumulative
			}
		case strings.HasPrefix(name, "kubescrape_"):
			lastSelfMetrics = payload
		default:
			exported[name]++
		}
	})
	for _, name := range []string{
		"container_memory_working_set_bytes_max", "traces.span.metrics.calls", "traces_service_graph_request_total",
	} {
		if exported[name] == 0 {
			t.Errorf("%s was never exported, so its pipeline is not covered", name)
		}
	}
	for name, n := range exported {
		if observed[name] != n {
			t.Errorf("%s was exported %v times, but the collector got %v of the script's observations of it", name, n, observed[name])
		}
	}
	if lastSelfMetrics < lastLogMetrics {
		t.Errorf("the last self-metrics (payload %d) came before the last log metrics (payload %d), whose counters they carry",
			lastSelfMetrics, lastLogMetrics)
	}
}

func numberValue(dp pmetric.NumberDataPoint) float64 {
	if dp.ValueType() == pmetric.NumberDataPointValueTypeInt {
		return float64(dp.IntValue())
	}
	return dp.DoubleValue()
}

const testPodUID = "11111111-2222-3333-4444-555555555555"

// containerMetadataServer is a metadata service that knows one container, and
// returns its URL.
func containerMetadataServer(t *testing.T, containerID string) string {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/containers/", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(kubemeta.ContainerMetadata{
			ContainerID: containerID,
			Container:   kubemeta.Container{Name: "app", ID: containerID},
			Pod:         kubemeta.Pod{Name: "pod", Namespace: "ns", UID: testPodUID},
		})
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv.URL
}

// fakeCgroupRoot lays out a cgroup v2 mount holding one container.
func fakeCgroupRoot(t *testing.T, containerID string) string {
	root := t.TempDir()
	writeFile(t, root, "cgroup.controllers", "cpu memory pids\n")
	dir := filepath.Join(root, "kubepods.slice", "kubepods-besteffort.slice",
		"kubepods-besteffort-pod"+strings.ReplaceAll(testPodUID, "-", "_")+".slice", "cri-containerd-"+containerID+".scope")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	writeFile(t, dir, "cpu.stat", "usage_usec 1000\n")
	writeFile(t, dir, "memory.current", "1048576\n")
	writeFile(t, dir, "memory.stat", "inactive_file 4096\n")
	return root
}

// pushClientServerCall pushes the two halves of one call over OTLP/HTTP, which makes one
// service-graph edge. The agent has counted both once this returns.
func pushClientServerCall(t *testing.T, addr string) {
	t.Helper()
	pushSpans(t, addr, func(span spanFunc) {
		span("client", 1, 0, ptrace.SpanKindClient)
		span("server", 2, 1, ptrace.SpanKindServer)
	})
}

// spanFunc adds the span id of service, a second long, to the pushed trace.
type spanFunc func(service string, id, parent byte, kind ptrace.SpanKind) ptrace.Span

// pushSpans pushes the spans that add makes, in one request over OTLP/HTTP.
func pushSpans(t *testing.T, addr string, add func(spanFunc)) {
	t.Helper()
	td := ptrace.NewTraces()
	add(func(service string, id, parent byte, kind ptrace.SpanKind) ptrace.Span {
		rs := td.ResourceSpans().AppendEmpty()
		rs.Resource().Attributes().PutStr("service.name", service)
		s := rs.ScopeSpans().AppendEmpty().Spans().AppendEmpty()
		s.SetName(service + " call")
		s.SetKind(kind)
		s.SetTraceID(pcommon.TraceID{1})
		s.SetSpanID(pcommon.SpanID{id})
		s.SetParentSpanID(pcommon.SpanID{parent})
		now := time.Now()
		s.SetStartTimestamp(pcommon.NewTimestampFromTime(now.Add(-time.Second)))
		s.SetEndTimestamp(pcommon.NewTimestampFromTime(now))
		return s
	})
	pushOTLP(t, addr, "/v1/traces", ptraceotlp.NewExportRequestFromTraces(td))
}

// pushOTLP pushes req over OTLP/HTTP and expects it to be accepted. It waits for the
// listener, which binds in the background.
func pushOTLP(t *testing.T, addr, path string, req interface{ MarshalProto() ([]byte, error) }) {
	t.Helper()
	body, err := req.MarshalProto()
	if err != nil {
		t.Fatal(err)
	}
	var resp *http.Response
	testsupport.WaitFor(t, "the listener on "+addr, func() bool {
		resp, err = http.Post("http://"+addr+path, "application/x-protobuf", bytes.NewReader(body))
		return err == nil
	})
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("pushing to %s: %s", path, resp.Status)
	}
}
