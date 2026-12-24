// SPDX-License-Identifier: MIT

package servicemonitors

import (
	"slices"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// Fields kubescrape cannot honour must be reported, never silently dropped.
func TestIgnoredFieldsCoverUninterpreted(t *testing.T) {
	u := &unstructured.Unstructured{Object: map[string]any{
		"metadata": map[string]any{"namespace": "ns", "name": "m"},
		"spec": map[string]any{
			"sampleLimit": int64(10000),
			"targetLimit": int64(5),
			"jobLabel":    "app",
			"selector":    map[string]any{},
			"endpoints": []any{map[string]any{
				"port": "http",
				"tlsConfig": map[string]any{
					"caFile":   "/etc/prometheus/secrets/etcd/ca.crt",
					"certFile": "/etc/prometheus/secrets/etcd/tls.crt",
					"keyFile":  "/etc/prometheus/secrets/etcd/tls.key",
				},
				"metricRelabelings": []any{map[string]any{
					"action":       "keep",
					"sourceLabels": []any{"__name__", "namespace"},
					"separator":    "@",
					"regex":        "kube_pod_info@prod",
				}},
			}},
		},
	}}
	m, err := Parse(u)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	got := strings.Join(IgnoredFields(m.Endpoints), ",")
	for _, want := range []string{
		"tlsConfig.caFile", "tlsConfig.certFile", "tlsConfig.keyFile",
		"metricRelabelings.separator=@", "sampleLimit", "targetLimit", "jobLabel",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("IgnoredFields missing %q; got %q", want, got)
		}
	}
	// The agent joins with ';', so applying the rule could invert a keep into a
	// drop.
	if n := len(m.Endpoints[0].MetricRelabelings); n != 0 {
		t.Errorf("custom-separator rule was kept (%d rules); it must be skipped", n)
	}
}

// filterRunning lives on the endpoint, not on the spec. Its default is true, and
// `false` asks for the opposite of what scrape.Scrapeable does.
func TestFilterRunningIsReportedFromTheEndpoint(t *testing.T) {
	pm := func(ep map[string]any) *unstructured.Unstructured {
		return &unstructured.Unstructured{Object: map[string]any{
			"metadata": map[string]any{"namespace": "ns", "name": "pm"},
			"spec": map[string]any{
				"selector":            map[string]any{},
				"podMetricsEndpoints": []any{ep},
			},
		}}
	}
	m, err := ParsePodMonitor(pm(map[string]any{"port": "metrics", "filterRunning": false}))
	if err != nil {
		t.Fatalf("ParsePodMonitor: %v", err)
	}
	if got := IgnoredFields(m.Endpoints); !strings.Contains(strings.Join(got, ","), "filterRunning") {
		t.Errorf("filterRunning: false must be reported as ignored; got %q", got)
	}
	// The default matches what kubescrape does, so it must stay quiet.
	m, err = ParsePodMonitor(pm(map[string]any{"port": "metrics", "filterRunning": true}))
	if err != nil {
		t.Fatalf("ParsePodMonitor: %v", err)
	}
	if got := IgnoredFields(m.Endpoints); strings.Contains(strings.Join(got, ","), "filterRunning") {
		t.Errorf("filterRunning: true agrees with Scrapeable and must not be reported; got %q", got)
	}
	// On the spec the CRD does not accept it, so reporting it would be false.
	u := &unstructured.Unstructured{Object: map[string]any{
		"metadata": map[string]any{"namespace": "ns", "name": "pm"},
		"spec": map[string]any{
			"selector":            map[string]any{},
			"filterRunning":       false,
			"podMetricsEndpoints": []any{map[string]any{"port": "metrics"}},
		},
	}}
	m, err = ParsePodMonitor(u)
	if err != nil {
		t.Fatalf("ParsePodMonitor: %v", err)
	}
	if got := IgnoredFields(m.Endpoints); strings.Contains(strings.Join(got, ","), "filterRunning") {
		t.Errorf("spec-level filterRunning is not a CRD field; got %q", got)
	}

	// The ServiceMonitor arm shares endpointSpec and must report it identically.
	sm := &unstructured.Unstructured{Object: map[string]any{
		"metadata": map[string]any{"namespace": "ns", "name": "sm"},
		"spec": map[string]any{
			"selector":  map[string]any{},
			"endpoints": []any{map[string]any{"port": "http", "filterRunning": false}},
		},
	}}
	smm, err := Parse(sm)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if got := IgnoredFields(smm.Endpoints); !strings.Contains(strings.Join(got, ","), "filterRunning") {
		t.Errorf("ServiceMonitor endpoint filterRunning: false must be reported; got %q", got)
	}
}

// An endpoint naming only portNumber resolves to no targets, which must not be
// silent.
func TestPodMonitorPortNumberIsReported(t *testing.T) {
	u := &unstructured.Unstructured{Object: map[string]any{
		"metadata": map[string]any{"namespace": "ns", "name": "pm"},
		"spec": map[string]any{
			"selector":            map[string]any{},
			"podMetricsEndpoints": []any{map[string]any{"portNumber": int64(9090)}},
		},
	}}
	m, err := ParsePodMonitor(u)
	if err != nil {
		t.Fatalf("ParsePodMonitor: %v", err)
	}
	if got := IgnoredFields(m.Endpoints); !strings.Contains(strings.Join(got, ","), "portNumber") {
		t.Errorf("portNumber must be reported as uninterpreted; got %q", got)
	}
	// It still yields no targets.
	if len(m.Endpoints) != 1 || m.Endpoints[0].Port != "" || m.Endpoints[0].TargetPort != nil {
		t.Errorf("portNumber must not be interpreted as a port: %+v", m.Endpoints[0])
	}
}

// Exercised through the real unstructured decode, which the reflection-based
// classification test cannot see: a quantity, a string list and a plain string
// each decode differently.
func TestNewlyParsedFieldsAreReportedThroughTheDecode(t *testing.T) {
	u := &unstructured.Unstructured{Object: map[string]any{
		"metadata": map[string]any{"namespace": "ns", "name": "m"},
		"spec": map[string]any{
			"selector":                       map[string]any{},
			"scrapeProtocols":                []any{"PrometheusText0.0.4"},
			"fallbackScrapeProtocol":         "PrometheusText0.0.4",
			"selectorMechanism":              "RelabelConfig",
			"nativeHistogramBucketLimit":     int64(160),
			"nativeHistogramMinBucketFactor": "1.1",
			"convertClassicHistogramsToNHCB": true,
			"scrapeClassicHistograms":        true,
			"endpoints": []any{map[string]any{
				"port":                 "http",
				"noProxy":              "10.0.0.0/8",
				"proxyFromEnvironment": true,
				"proxyConnectHeader": map[string]any{
					"Proxy-Authorization": []any{map[string]any{"name": "s", "key": "k"}},
				},
			}},
		},
	}}
	m, err := Parse(u)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	got := IgnoredFields(m.Endpoints)
	for _, want := range []string{
		"scrapeProtocols", "fallbackScrapeProtocol", "selectorMechanism",
		"nativeHistogramBucketLimit", "nativeHistogramMinBucketFactor",
		"convertClassicHistogramsToNHCB", "scrapeClassicHistograms",
		"noProxy", "proxyFromEnvironment", "proxyConnectHeader",
	} {
		if !slices.Contains(got, want) {
			t.Errorf("%s is set on the CR and not reported: %v", want, got)
		}
	}
	// proxyConnectHeader carries SecretKeySelectors but is not honoured, so it must
	// not reach the scrape-auth allowlist.
	ix := NewIndex()
	if err := ix.Upsert(u); err != nil {
		t.Fatal(err)
	}
	if refs := ix.AuthSecretRefs(); len(refs.refs) != 0 {
		t.Errorf("proxyConnectHeader's secret refs reached the scrape-auth allowlist: %v", refs)
	}
}

// Such an endpoint resolves to no targets, deliberately narrower than
// prometheus-operator, which scrapes every port. That must not be silent.
func TestEndpointNamingNoPortIsReported(t *testing.T) {
	sm := &unstructured.Unstructured{Object: map[string]any{
		"metadata": map[string]any{"namespace": "ns", "name": "m"},
		"spec": map[string]any{
			"selector":  map[string]any{},
			"endpoints": []any{map[string]any{"path": "/metrics"}},
		},
	}}
	m, err := Parse(sm)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if got := IgnoredFields(m.Endpoints); !slices.Contains(got, "port(unset)") {
		t.Errorf("an endpoint naming no port yields no targets and must say so; got %v", got)
	}
	sm.Object["spec"].(map[string]any)["endpoints"] = []any{map[string]any{"port": "http"}}
	m, err = Parse(sm)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if got := IgnoredFields(m.Endpoints); slices.Contains(got, "port(unset)") {
		t.Errorf("an endpoint naming a port must not report port(unset); got %v", got)
	}
	// portNumber already names the cause, and the endpoint does name a port, so
	// reporting an unset one too would be false.
	pm := &unstructured.Unstructured{Object: map[string]any{
		"metadata": map[string]any{"namespace": "ns", "name": "pm"},
		"spec": map[string]any{
			"selector":            map[string]any{},
			"podMetricsEndpoints": []any{map[string]any{"portNumber": int64(9090)}},
		},
	}}
	pmm, err := ParsePodMonitor(pm)
	if err != nil {
		t.Fatalf("ParsePodMonitor: %v", err)
	}
	got := IgnoredFields(pmm.Endpoints)
	if !slices.Contains(got, "portNumber") || slices.Contains(got, "port(unset)") {
		t.Errorf("portNumber alone must report portNumber and nothing about an unset port; got %v", got)
	}
}

// A separator is only written between two sourceLabels values, so with zero or one
// the rule applies exactly as the CR wrote it. Skipping it would fail open.
func TestCustomSeparatorOnOneSourceLabelIsApplied(t *testing.T) {
	ep := monitorWithRelabelings(t, []any{
		map[string]any{"action": "keep", "sourceLabels": []any{"__name__"}, "separator": ",", "regex": "up|foo_.*"},
		map[string]any{"action": "drop", "separator": "@", "regex": "x"},
	}).Endpoints[0]
	if len(ep.MetricRelabelings) != 2 || ep.MetricRelabelings[0].Regex != "up|foo_.*" {
		t.Fatalf("a rule whose separator is never written was not applied: %+v", ep.MetricRelabelings)
	}
	for _, ig := range ep.Ignored {
		if strings.HasPrefix(ig, "metricRelabelings.separator=") {
			t.Errorf("an applied rule is reported as skipped: %q", ig)
		}
	}
}
