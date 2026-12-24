// SPDX-License-Identifier: MIT

package tailbuffer

import (
	"context"
	"fmt"
	"testing"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"
)

// The same 20-span trace arriving in more or fewer pushes. A trace keeps one
// copy of the resource attributes per push and resource: about 320 B for a bare
// service.name, 1 KiB for an enriched resource. That is not worth interning: the
// resources of one trace mostly differ, decisionWait bounds how many pushes one
// sender's spans arrive in, and merging would compare attribute maps under the
// mutex every sender shares.
func BenchmarkAssembleByPushSize(b *testing.B) {
	for _, rich := range []bool{false, true} {
		for _, per := range []int{20, 10, 5, 2, 1} {
			b.Run(fmt.Sprintf("%s/%dPerPush", resLabel(rich), per), func(b *testing.B) {
				payloads := buildPushes(20, per, rich)
				buf := benchBuffer(b, 1<<20)
				ctx := context.Background()
				b.ReportAllocs()
				for b.Loop() {
					for _, p := range payloads {
						if err := buf.ExportTraces(ctx, p); err != nil {
							b.Fatal(err)
						}
					}
					buf.reset()
				}
			})
		}
	}
}

func resLabel(rich bool) string {
	if rich {
		return "EnrichedResource"
	}
	return "MinimalResource"
}

// buildPushes splits one trace of `spans` spans into pushes of `per` spans.
func buildPushes(spans, per int, rich bool) []ptrace.Traces {
	out := make([]ptrace.Traces, 0, spans/per)
	for i := 0; i < spans; i += per {
		specs := make([]spanSpec, 0, per)
		for j := range per {
			specs = append(specs, spanSpec{trace: 1, span: uint64(i + j + 1), end: 10, attrs: map[string]any{
				"http.route": "/api/v1/orders", "http.status_code": 200,
			}})
		}
		td := payload("checkout", specs...)
		if rich {
			enrichResource(td.ResourceSpans().At(0).Resource().Attributes())
		}
		out = append(out, td)
	}
	return out
}

// enrichResource adds the attributes the tier's ingest enricher stamps.
func enrichResource(m pcommon.Map) {
	for k, v := range map[string]string{
		"k8s.namespace.name":  "shop",
		"k8s.pod.name":        "checkout-7d9f8b6c4d-x2k9p",
		"k8s.pod.uid":         "3f2a1c8e-9b4d-4e7a-8c1f-2d5e6a7b8c9d",
		"k8s.container.name":  "checkout",
		"k8s.node.name":       "ip-10-0-3-217.eu-west-1.compute.internal",
		"k8s.deployment.name": "checkout",
		"k8s.pod.ip":          "10.244.3.17",
		"service.namespace":   "shop",
		"service.instance.id": "3f2a1c8e-9b4d-4e7a-8c1f-2d5e6a7b8c9d/checkout",
		"service.version":     "1.42.0",
		"cloud.region":        "eu-west-1",
		"telemetry.sdk.name":  "opentelemetry",
	} {
		m.PutStr(k, v)
	}
}
