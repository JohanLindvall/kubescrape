// SPDX-License-Identifier: MIT

package servicegraph

import (
	"strings"
	"testing"
)

// The dry run must judge a shard set exactly as a start does: a laxer one passes a
// config that aborts every pod, a stricter one refuses a config that starts. The
// fixtures are pure shape, because ValidateAgainst cannot read files and may
// legitimately differ there.
func TestValidateAgainstMatchesNewResharder(t *testing.T) {
	base := otlpexportConfigForTest()
	yes := true

	for _, tc := range []struct {
		name    string
		cfg     ReshardConfig
		wantErr string // substring; "" = both must accept
	}{
		{
			name: "template, plaintext gRPC in-cluster",
			cfg:  ReshardConfig{StatefulSet: "sg", Replicas: 3, Namespace: "monitoring"},
		},
		{
			// The CA bundle would be a no-op: a security control that silently does
			// nothing.
			name:    "caFile on a plaintext gRPC hop",
			cfg:     ReshardConfig{StatefulSet: "sg", Replicas: 2, Namespace: "monitoring", Insecure: &yes, CAFile: "/etc/kubescrape/ca.pem"},
			wantErr: "the gRPC connection is plaintext",
		},
		{
			name:    "explicit endpoints without a scheme under protocol: http",
			cfg:     ReshardConfig{Protocol: "http", Endpoints: []string{"sg-0.sg.monitoring.svc:4319", "sg-1.sg.monitoring.svc:4319"}},
			wantErr: "needs an http:// or https:// scheme",
		},
		{
			name: "explicit endpoints WITH a scheme under protocol: http",
			cfg:  ReshardConfig{Protocol: "http", Endpoints: []string{"http://sg-0.sg.monitoring.svc:4319"}},
		},
		{
			// NewResharder builds no client for this pod, so refusing here would fail
			// a config that starts.
			name: "the only shard is ourselves, and its client is never built",
			cfg: ReshardConfig{StatefulSet: "sg", Replicas: 1, Namespace: "monitoring", Self: "sg-0",
				Insecure: &yes, CAFile: "/etc/kubescrape/ca.pem"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dry := tc.cfg.ValidateAgainst(base)
			r, start := NewResharder(tc.cfg, base, discardLog())
			if r != nil {
				defer func() { _ = r.Close() }()
			}
			if (dry != nil) != (start != nil) {
				t.Fatalf("the dry run and the start disagree: ValidateAgainst = %v, NewResharder = %v", dry, start)
			}
			if tc.wantErr == "" {
				if dry != nil {
					t.Fatalf("rejected a shard set a real start accepts: %v", dry)
				}
				return
			}
			if dry == nil {
				t.Fatalf("-check-config accepted a shard set that aborts the trace tier at startup (want an error naming %q)", tc.wantErr)
			}
			if !strings.Contains(dry.Error(), tc.wantErr) {
				t.Fatalf("dry-run error %q does not name the mistake (%q)", dry, tc.wantErr)
			}
			// The CrashLoop's message must match what CI said.
			if dry.Error() != start.Error() {
				t.Fatalf("dry run says %q, the start says %q", dry, start)
			}
			if !strings.Contains(dry.Error(), "service-graph shard ") {
				t.Fatalf("error %q does not say which shard", dry)
			}
		})
	}
}

// The dry run must not need $POD_NAMESPACE: it commonly runs in CI, where the
// namespace is unknown.
func TestValidateAgainstNeedsNoNamespace(t *testing.T) {
	t.Setenv("POD_NAMESPACE", "")
	cfg := ReshardConfig{StatefulSet: "sg", Replicas: 2} // no namespace anywhere
	if err := cfg.ValidateAgainst(otlpexportConfigForTest()); err != nil {
		t.Fatalf("the dry run demanded a namespace it has no business resolving: %v", err)
	}

	// It still renders a complete destination for the shape rules to judge.
	got := cfg.targets(dryRunNamespace)
	if len(got) != 2 || !strings.Contains(got[0].endpoint, dryRunNamespace) {
		t.Fatalf("targets = %+v, want the placeholder namespace in a complete hostname", got)
	}
	// A broken shape is still caught with the namespace unknown.
	yes := true
	cfg.Insecure, cfg.CAFile = &yes, "/etc/kubescrape/ca.pem"
	if err := cfg.ValidateAgainst(otlpexportConfigForTest()); err == nil {
		t.Fatal("an unresolved namespace made the dry run blind to a plaintext TLS contradiction")
	}
}
