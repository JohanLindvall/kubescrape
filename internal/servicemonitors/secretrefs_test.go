// SPDX-License-Identifier: MIT

package servicemonitors

import (
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// everySecretField is an endpoint body naming every secret-bearing field, each
// with a distinct secret name so a missing one is identifiable.
func everySecretField() map[string]any {
	return map[string]any{
		"port":              "metrics",
		"bearerTokenSecret": map[string]any{"name": "bearer", "key": "token"},
		"basicAuth": map[string]any{
			"username": map[string]any{"name": "basic", "key": "user"},
			"password": map[string]any{"name": "basic", "key": "pass"},
		},
		"authorization": map[string]any{
			"type":        "Bearer",
			"credentials": map[string]any{"name": "authz", "key": "creds"},
		},
		"tlsConfig": map[string]any{
			"ca":        map[string]any{"secret": map[string]any{"name": "tls", "key": "ca.crt"}},
			"cert":      map[string]any{"secret": map[string]any{"name": "tls", "key": "tls.crt"}},
			"keySecret": map[string]any{"name": "tls", "key": "tls.key"},
		},
	}
}

func serviceMonitorCR(ns, name string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"metadata": map[string]any{"name": name, "namespace": ns},
		"spec": map[string]any{
			"selector":  map[string]any{"matchLabels": map[string]any{"app": "x"}},
			"endpoints": []any{everySecretField()},
		},
	}}
}

func podMonitorCR(ns, name string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"metadata": map[string]any{"name": name, "namespace": ns},
		"spec": map[string]any{
			"selector":            map[string]any{"matchLabels": map[string]any{"app": "x"}},
			"podMetricsEndpoints": []any{everySecretField()},
		},
	}}
}

// Every secret ref must be both namespaced and allowlisted. One that is not
// namespaced can never match an allowlist entry, and one that is not allowlisted
// gets a 404 from /v1/scrape-auth; either way the only signal is up=0.
func TestEverySecretRefIsNamespacedAndAllowlisted(t *testing.T) {
	for _, tc := range []struct {
		kind   string
		upsert func(*Index, *unstructured.Unstructured) error
		cr     *unstructured.Unstructured
		eps    func(*Index) []Endpoint
	}{
		{
			kind:   "ServiceMonitor",
			upsert: (*Index).Upsert,
			cr:     serviceMonitorCR("monitoring", "sm"),
			eps:    func(ix *Index) []Endpoint { return ix.Endpoints("monitoring", "sm") },
		},
		{
			kind:   "PodMonitor",
			upsert: (*Index).UpsertPodMonitor,
			cr:     podMonitorCR("monitoring", "pm"),
			eps:    func(ix *Index) []Endpoint { return ix.PodMonitors()[0].Endpoints },
		},
	} {
		t.Run(tc.kind, func(t *testing.T) {
			ix := NewIndex()
			if err := tc.upsert(ix, tc.cr); err != nil {
				t.Fatal(err)
			}
			eps := tc.eps(ix)
			if len(eps) != 1 {
				t.Fatalf("endpoints = %d, want 1", len(eps))
			}
			ep := eps[0]
			refs := ix.AuthSecretRefs()

			set := 0
			for _, p := range ep.secretRefs() {
				if *p == "" {
					continue
				}
				set++
				// The prefix confines a monitor to secrets in its own namespace.
				if !strings.HasPrefix(*p, "monitoring/") {
					t.Errorf("%s ref %q is not namespaced; it can never match an allowlist entry", tc.kind, *p)
				}
				if strings.Count(*p, "/") != 2 {
					t.Errorf("%s ref %q is not ns/name/key", tc.kind, *p)
				}
				if !refs.Has(*p) {
					t.Errorf("%s ref %q is carried on the endpoint but NOT allowlisted: /v1/scrape-auth would 404 it and the target scrapes unauthenticated", tc.kind, *p)
				}
			}
			// A new secret-bearing field without a fixture above would otherwise pass
			// vacuously.
			if set != len(ep.secretRefs()) {
				t.Errorf("%s populated %d of %d secret fields: everySecretField() must name every one, or a new field goes untested",
					tc.kind, set, len(ep.secretRefs()))
			}
			if set == 0 {
				t.Fatalf("%s parsed no secret refs at all", tc.kind)
			}
		})
	}
}

// secretRefs returns pointers, so AuthSecretRefs must read the stored endpoints
// rather than a loop variable's copy.
func TestAuthSecretRefsReadsTheStoredEndpoints(t *testing.T) {
	ix := NewIndex()
	if err := ix.Upsert(serviceMonitorCR("monitoring", "sm")); err != nil {
		t.Fatal(err)
	}
	refs := ix.AuthSecretRefs()
	for _, want := range []string{
		"monitoring/bearer/token",
		"monitoring/basic/user", "monitoring/basic/pass",
		"monitoring/authz/creds",
		"monitoring/tls/ca.crt", "monitoring/tls/tls.crt", "monitoring/tls/tls.key",
	} {
		if !refs.Has(want) {
			t.Errorf("%q missing from the allowlist", want)
		}
	}
	if refs.Len() != 7 {
		t.Errorf("allowlist has %d entries, want 7 (%v)", refs.Len(), refs.refs)
	}
}

// ServeMux unescapes %2F inside one path segment, so a '/' in a name or key would
// let a monitor in `tenant` mint "tenant/victim/creds/token" and satisfy a request
// for another namespace's secret. Such a ref reads as absent.
func TestSecretRefsRejectPathSeparators(t *testing.T) {
	for _, tc := range []struct{ name, key string }{
		{"victim/creds", "token"},
		{"creds", "sub/token"},
		{"a/b", "c/d"},
	} {
		u := &unstructured.Unstructured{Object: map[string]any{
			"metadata": map[string]any{"name": "sm", "namespace": "tenant"},
			"spec": map[string]any{
				"selector": map[string]any{},
				"endpoints": []any{map[string]any{
					"port":              "metrics",
					"bearerTokenSecret": map[string]any{"name": tc.name, "key": tc.key},
				}},
			},
		}}
		m, err := Parse(u)
		if err != nil {
			t.Fatalf("Parse: %v", err)
		}
		if got := m.Endpoints[0].AuthSecret; got != "" {
			t.Errorf("bearerTokenSecret {name:%q key:%q} rendered the ambiguous ref %q",
				tc.name, tc.key, got)
		}
		ix := NewIndex()
		if err := ix.Upsert(u); err != nil {
			t.Fatal(err)
		}
		for ref := range ix.AuthSecretRefs().refs {
			t.Errorf("allowlist gained %q from a ref carrying a path separator", ref)
		}
	}
	m, err := Parse(serviceMonitorCR("prod", "sm"))
	if err != nil {
		t.Fatal(err)
	}
	if got := m.Endpoints[0].AuthSecret; got != "prod/bearer/token" {
		t.Errorf("AuthSecret = %q, want prod/bearer/token", got)
	}
}
