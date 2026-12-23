// SPDX-License-Identifier: MIT

package scrape

import (
	"reflect"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/util/intstr"

	"github.com/JohanLindvall/kubescrape/internal/servicemonitors"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

func TestPodMonitorTargets(t *testing.T) {
	pod := basePod() // declares container port "metrics" = 9090

	ts := PodMonitorTargets(pod, "ns/pm", servicemonitors.Endpoint{Port: "metrics"})
	if len(ts) != 1 || ts[0].Port != 9090 || ts[0].Source != "podmonitor" || ts[0].Monitor != "ns/pm" {
		t.Fatalf("by name: %+v", ts)
	}
	tp := intstr.FromInt32(8080)
	ts = PodMonitorTargets(pod, "ns/pm", servicemonitors.Endpoint{TargetPort: &tp})
	if len(ts) != 1 || ts[0].Port != 8080 {
		t.Fatalf("by number: %+v", ts)
	}
	if ts := PodMonitorTargets(pod, "ns/pm", servicemonitors.Endpoint{}); ts != nil {
		t.Fatalf("empty endpoint produced targets: %+v", ts)
	}
	if ts := PodMonitorTargets(pod, "ns/pm", servicemonitors.Endpoint{Port: "nope"}); ts != nil {
		t.Fatalf("unknown port name produced targets: %+v", ts)
	}
	ts = PodMonitorTargets(pod, "ns/pm", servicemonitors.Endpoint{
		Port: "metrics", Scheme: "https",
		ScrapeAuth: kubemeta.ScrapeAuth{InsecureSkipVerify: true, AuthSecret: "ns/tok/token"},
		MetricRelabelings: costed(
			kubemeta.RelabelRule{Action: "drop", SourceLabels: []string{"__name__"}, Regex: "go_.*"},
		),
	})
	if len(ts) != 1 || !ts[0].InsecureSkipVerify || ts[0].AuthSecret != "ns/tok/token" ||
		len(ts[0].MetricRelabelings) != 1 || ts[0].Scheme != "https" {
		t.Fatalf("endpoint stamping: %+v", ts)
	}
}

// notStampedVerbatim are the string fields that do not carry a sentinel to the
// target: Port, Path and Scheme are translated, Ignored is only reported, and
// Refused means there is no target.
var notStampedVerbatim = map[string]bool{
	"Port": true, "Path": true, "Scheme": true, "Ignored": true, "Refused": true,
}

// A field stampEndpoint forgets is silently lost; for a credential that means
// scraping unauthenticated. So every string field gets a sentinel that must
// reach the target.
//
// Only string-kind fields are covered. Assert a field of another kind by hand,
// as TestPodMonitorTargets does for InsecureSkipVerify and MetricRelabelings.
func TestEveryEndpointFieldReachesTheTarget(t *testing.T) {
	ep := servicemonitors.Endpoint{Port: "metrics"}
	v := reflect.ValueOf(&ep).Elem()
	typ := v.Type()
	want := map[string]string{} // field name -> sentinel
	// VisibleFields, not NumField: the auth/TLS strings are promoted from the
	// embedded kubemeta.ScrapeAuth.
	for _, f := range reflect.VisibleFields(typ) {
		if f.Anonymous || f.Type.Kind() != reflect.String || notStampedVerbatim[f.Name] {
			continue
		}
		sentinel := "sentinel-" + f.Name
		v.FieldByIndex(f.Index).SetString(sentinel)
		want[f.Name] = sentinel
	}
	if _, ok := want["AuthCredentials"]; !ok {
		t.Fatal("the sweep did not reach the promoted auth/TLS strings")
	}
	ep.Path = "/sentinel-path"
	ep.Scheme = "https"

	ts := PodMonitorTargets(basePod(), "ns/pm", ep)
	if len(ts) != 1 {
		t.Fatalf("want 1 target, got %d", len(ts))
	}
	got := ts[0]

	var carried []string
	tv := reflect.ValueOf(got)
	for _, f := range reflect.VisibleFields(tv.Type()) {
		if fv := tv.FieldByIndex(f.Index); !f.Anonymous && fv.Kind() == reflect.String {
			carried = append(carried, fv.String())
		}
	}
	haystack := strings.Join(carried, "\x00")
	for field, sentinel := range want {
		if !strings.Contains(haystack, sentinel) {
			t.Errorf("Endpoint.%s never reaches the target: stampEndpoint does not copy it "+
				"(add it there, beside the other endpoint fields)", field)
		}
	}
	if !strings.Contains(got.URL, "/sentinel-path") {
		t.Errorf("Endpoint.Path did not reach the target URL: %q", got.URL)
	}
	if got.Scheme != "https" || !strings.HasPrefix(got.URL, "https://") {
		t.Errorf("Endpoint.Scheme did not reach the target: scheme=%q url=%q", got.Scheme, got.URL)
	}
}
