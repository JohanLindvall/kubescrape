// SPDX-License-Identifier: MIT

package chartcheck

import (
	"os"
	"path/filepath"
	"regexp"
	"testing"
)

// The agent must not tail the gateway it ships its logs to, so
// -logs-exclude-namespaces follows the one logs destination: export.logs.endpoint
// if set, otherwise -otlp-endpoint, never both. Missing the override causes a
// feedback loop. Keeping the base beside it drops a namespace's logs, silently,
// since files are skipped at discovery.
func TestLogsExcludeNamespacesFollowsTheOneLogsDestination(t *testing.T) {
	helm := helmBin(t)
	const base = "otel-collector.observability.svc:4317" // namespace: observability
	const loki = "http://loki-gateway.logging.svc:4318"  // namespace: logging

	for _, tc := range []struct {
		name   string
		values string
		want   string
		why    string
	}{
		{
			name:   "base-is-the-logs-destination",
			values: "agent:\n  otlp:\n    endpoint: " + base + "\n",
			want:   "obs,observability",
			why:    "with no export.logs the flag base receives the logs, so its namespace must be excluded",
		},
		{
			name: "override-replaces-the-base",
			values: "agent:\n  otlp:\n    endpoint: " + base + "\n" +
				"  config:\n    export:\n      logs:\n        endpoint: " + loki + "\n        protocol: http\n",
			want: "obs,logging",
			why:  "export.logs REPLACES the base for logs, so the base is a metrics/traces-only address and must not contribute",
		},
		{
			name: "override-without-an-endpoint-inherits-the-base",
			values: "agent:\n  otlp:\n    endpoint: " + base + "\n" +
				"  config:\n    export:\n      logs:\n        compression: none\n",
			want: "obs,observability",
			why:  "an export.logs section with an empty endpoint inherits the base, so the base is still the logs destination",
		},
		{
			name: "all-three-overridden-leaves-the-base-undialled",
			values: "agent:\n  otlp:\n    endpoint: " + base + "\n" +
				"  config:\n    export:\n      logs:\n        endpoint: " + loki + "\n        protocol: http\n" +
				"      metrics:\n        endpoint: http://mimir-gateway.metrics.svc:4318\n        protocol: http\n" +
				"      traces:\n        endpoint: http://tempo-gateway.tracing.svc:4318\n        protocol: http\n",
			want: "obs,logging",
			why:  "BuildExporter constructs no Default when every signal is overridden — nothing dials the base at all",
		},
		{
			name: "metrics-only-override-keeps-the-base",
			values: "agent:\n  otlp:\n    endpoint: " + base + "\n" +
				"  config:\n    export:\n      metrics:\n        endpoint: http://mimir-gateway.metrics.svc:4318\n        protocol: http\n",
			want: "obs,observability",
			why:  "a metrics override says nothing about where logs go; the base still carries them",
		},
		// A gRPC target scheme is a legal spelling of the same destination.
		{
			name:   "grpc-dns-target",
			values: "agent:\n  otlp:\n    endpoint: dns:///" + base + "\n",
			want:   "obs,observability",
			why:    "dns:/// is a gRPC target scheme for the same Service; its namespace must still be derived",
		},
		{
			name:   "grpc-dns-target-with-a-resolver-authority",
			values: "agent:\n  otlp:\n    endpoint: dns://10.96.0.10/" + base + "\n",
			want:   "obs,observability",
			why:    "the authority of a dns:// target names the DNS SERVER, not the destination",
		},
		{
			name:   "grpc-passthrough-target",
			values: "agent:\n  otlp:\n    endpoint: passthrough:///" + base + "\n",
			want:   "obs,observability",
			why:    "passthrough:/// is a gRPC target scheme for the same Service",
		},
		{
			name:   "external-grpc-target-still-adds-nothing",
			values: "agent:\n  otlp:\n    endpoint: dns:///otel.grafana.net:443\n",
			want:   "obs",
			why:    "stripping the scheme must not make an external host's second label a namespace",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			vals := filepath.Join(dir, "values.yaml")
			if err := os.WriteFile(vals, []byte(tc.values), 0o600); err != nil {
				t.Fatal(err)
			}
			// Differs from the endpoints' namespaces, so the release term cannot mask the
			// endpoint term.
			out, err := helmTemplate(helm, "obs", "-f", vals, "--show-only", "templates/agent.yaml")
			if err != nil {
				t.Fatalf("helm template failed: %v\n%s", err, out)
			}
			m := regexp.MustCompile(`-logs-exclude-namespaces=(\S*)`).FindSubmatch(out)
			if m == nil {
				t.Fatalf("no -logs-exclude-namespaces in the rendered DaemonSet:\n%s", out)
			}
			if got := string(m[1]); got != tc.want {
				t.Errorf("-logs-exclude-namespaces=%s, want %s — %s", got, tc.want, tc.why)
			}
		})
	}
}
