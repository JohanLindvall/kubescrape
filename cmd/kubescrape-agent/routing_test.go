// SPDX-License-Identifier: MIT

package main

import (
	"maps"
	"reflect"
	"strings"
	"testing"

	"github.com/JohanLindvall/kubescrape/internal/agent/otlpexport"
	"github.com/JohanLindvall/kubescrape/internal/agent/route"
)

// A route with no endpoint inherits the flag base. When every signal is
// overridden nothing dials that base, so the tenant's telemetry would go to
// whatever -otlp-endpoint defaults to.
func TestRouteWithoutEndpointRejectedWhenTheBaseIsUnused(t *testing.T) {
	full := &otlpexport.ExportConfig{
		Logs:    &otlpexport.ExportOverride{Endpoint: "https://loki:443", Protocol: "http"},
		Metrics: &otlpexport.ExportOverride{Endpoint: "https://mimir:443", Protocol: "http"},
		Traces:  &otlpexport.ExportOverride{Endpoint: "https://tempo:443", Protocol: "http"},
	}
	headerOnly := []route.Route{{Name: "tenant-a", Namespaces: []string{"a-*"}, Headers: map[string]string{"X-Scope-OrgID": "a"}}}

	cfg := agentConfig{Export: full, Routing: &route.Config{Routes: headerOnly}}
	if err := validateConfig(cfg, ""); err == nil {
		t.Fatal("accepted a header-only route inheriting a base the deployment never dials")
	}

	// Here the base is the metrics and traces destination.
	partial := &otlpexport.ExportConfig{Logs: full.Logs}
	cfg = agentConfig{Export: partial, Routing: &route.Config{Routes: headerOnly}}
	if err := validateConfig(cfg, ""); err != nil {
		t.Fatalf("rejected a header-only route where the base IS the fallback destination: %v", err)
	}

	// A headers-only override still inherits the base endpoint, so the base is a
	// destination. The check must look at endpoints, not at which overrides exist.
	inherits := &otlpexport.ExportConfig{
		Logs:    full.Logs,
		Metrics: full.Metrics,
		Traces:  &otlpexport.ExportOverride{Headers: map[string]string{"X-Scope-OrgID": "traces"}},
	}
	cfg = agentConfig{Export: inherits, Routing: &route.Config{Routes: headerOnly}}
	if err := validateConfig(cfg, ""); err != nil {
		t.Fatalf("rejected a route inheriting a base that a header-only override still dials: %v", err)
	}
}

// Compares routeExportConfig field for field with a hand-written derivation. The
// base sets every destination-scoped field, so none that is dropped or newly
// inherited can hide behind a zero value. A route that repeats the base endpoint
// is covered by TestRouteRepeatingTheBaseEndpointIsTheBaseDestination.
func TestRouteExportConfigMatchesTheOldDerivation(t *testing.T) {
	oldDerivation := func(exp *otlpexport.ExportConfig, rt route.Route) otlpexport.Config {
		rcfg := exp.ApplyBase(baseExportConfig())
		if len(rt.Headers) > 0 {
			merged := make(map[string]string, len(rcfg.Headers)+len(rt.Headers))
			maps.Copy(merged, rcfg.Headers)
			maps.Copy(merged, rt.Headers)
			rcfg.Headers = merged
		}
		if rt.Endpoint != "" {
			rcfg.Endpoint = rt.Endpoint
			rcfg.BearerTokenFile = rt.BearerTokenFile
			rcfg.ClientCertFile = rt.ClientCertFile
			rcfg.ClientKeyFile = rt.ClientKeyFile
			rcfg.CAFile = rt.CAFile
			if rt.Insecure != nil {
				rcfg.Insecure = *rt.Insecure
			}
			// The flag's skip-verify is not carried to an own endpoint
			// (TestRouteOwnEndpointDoesNotInheritSkipVerify).
			rcfg.InsecureSkipVerify = false
			if rt.InsecureSkipVerify != nil {
				rcfg.InsecureSkipVerify = *rt.InsecureSkipVerify
			}
		}
		return rcfg
	}

	// Bearer, CA and skip-verify come from the flags; headers and the client pair
	// from the export section.
	oldEP, oldBearer, oldCA, oldSkip := *otlpEndpoint, *otlpBearer, *otlpCAFile, *otlpSkipTLS
	defer func() { *otlpEndpoint, *otlpBearer, *otlpCAFile, *otlpSkipTLS = oldEP, oldBearer, oldCA, oldSkip }()
	*otlpEndpoint = "base-collector:4317"
	*otlpBearer = "/base/bearer-token"
	*otlpCAFile = "/base/ca.pem"
	*otlpSkipTLS = true

	exp := &otlpexport.ExportConfig{
		Headers:        map[string]string{"X-Scope-OrgID": "base", "X-Base": "1"},
		ClientCertFile: "/base/client.pem",
		ClientKeyFile:  "/base/client-key.pem",
	}

	insecureTrue, insecureFalse := true, false
	for _, tc := range []struct {
		name string
		rt   route.Route
	}{
		{"base-only route", route.Route{
			Name: "t", Namespaces: []string{"t-*"},
		}},
		{"own-endpoint route with credentials", route.Route{
			Name: "t", Namespaces: []string{"t-*"},
			Endpoint:        "https://tenant.example.com:443",
			BearerTokenFile: "/route/bearer-token",
			ClientCertFile:  "/route/client.pem",
			ClientKeyFile:   "/route/client-key.pem",
			CAFile:          "/route/ca.pem",
			Insecure:        &insecureTrue,
		}},
		{"own-endpoint route with an explicit insecure:false", route.Route{
			Name: "t", Namespaces: []string{"t-*"},
			Endpoint: "tenant.example.com:4317",
			Insecure: &insecureFalse,
		}},
		{"own-endpoint route opting into skip-verify", route.Route{
			Name: "t", Namespaces: []string{"t-*"},
			Endpoint:           "https://tenant.example.com:443",
			InsecureSkipVerify: &insecureTrue,
		}},
		{"own-endpoint route without credentials", route.Route{
			Name: "t", Namespaces: []string{"t-*"},
			Endpoint: "https://tenant.example.com:443",
		}},
		{"headers merge onto an own-endpoint route", route.Route{
			Name: "t", Namespaces: []string{"t-*"},
			Endpoint: "https://tenant.example.com:443",
			Headers:  map[string]string{"X-Scope-OrgID": "route", "X-Route": "1"},
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := routeExportConfig(exp, tc.rt)
			if err != nil {
				t.Fatalf("routeExportConfig: %v", err)
			}
			if want := oldDerivation(exp, tc.rt); !reflect.DeepEqual(got, want) {
				t.Errorf("derivation drifted from the old one:\n got: %+v\nwant: %+v", got, want)
			}
		})
	}
}

// Unset insecure inherits -otlp-insecure (default true), and an explicit value
// wins. Treating unset as false would switch a plaintext route to TLS, which
// fails as endless transient Unavailable that -check-config cannot see.
func TestRouteInsecureUnsetInheritsTheFlagBase(t *testing.T) {
	rt := route.Route{Name: "t", Namespaces: []string{"t-*"}, Endpoint: "collector.team-a:4317"}

	got, err := routeExportConfig(nil, rt)
	if err != nil {
		t.Fatalf("routeExportConfig: %v", err)
	}
	if !got.Insecure {
		t.Fatal("an insecure-less own-endpoint route flipped to TLS: pre-field configs dial plaintext through the base")
	}

	no := false
	rt.Insecure = &no
	if got, err = routeExportConfig(nil, rt); err != nil || got.Insecure {
		t.Fatalf("insecure:false must mean TLS whatever the base (insecure=%v, err=%v)", got.Insecure, err)
	}

	// With a TLS base.
	oldInsecure := *otlpInsecure
	defer func() { *otlpInsecure = oldInsecure }()
	*otlpInsecure = false
	rt.Insecure = nil
	if got, err = routeExportConfig(nil, rt); err != nil || got.Insecure {
		t.Fatalf("unset insecure must inherit a TLS base (insecure=%v, err=%v)", got.Insecure, err)
	}
	yes := true
	rt.Insecure = &yes
	if got, err = routeExportConfig(nil, rt); err != nil || !got.Insecure {
		t.Fatalf("insecure:true must mean plaintext whatever the base (insecure=%v, err=%v)", got.Insecure, err)
	}
}

// -otlp-tls-insecure-skip-verify is a decision about the deployment's own
// collector. Carried to another host it would send the route's credentials to an
// unverified peer, so such a route opts in itself and the drop is warned about.
func TestRouteOwnEndpointDoesNotInheritSkipVerify(t *testing.T) {
	oldSkip := *otlpSkipTLS
	defer func() { *otlpSkipTLS = oldSkip }()
	*otlpSkipTLS = true

	rt := route.Route{
		Name: "saas", Namespaces: []string{"t-*"},
		Endpoint: "saas.example:443", BearerTokenFile: "/tok",
	}
	got, err := routeExportConfig(nil, rt)
	if err != nil {
		t.Fatalf("routeExportConfig: %v", err)
	}
	if got.InsecureSkipVerify {
		t.Fatal("an own-endpoint route inherited -otlp-tls-insecure-skip-verify: its own bearer token goes to an unverified peer")
	}
	if got.BearerTokenFile != "/tok" {
		t.Fatalf("the route's own credential was lost: %+v", got)
	}
	if w := warnText(agentConfig{Routing: &route.Config{Routes: []route.Route{rt}}}); !strings.Contains(w, `routing route "saas"`) ||
		!strings.Contains(w, "-otlp-tls-insecure-skip-verify") {
		t.Fatalf("the dropped skip-verify must be reported by configWarnings, got: %q", w)
	}

	yes := true
	rt.InsecureSkipVerify = &yes
	if got, err = routeExportConfig(nil, rt); err != nil || !got.InsecureSkipVerify {
		t.Fatalf("an explicit route insecureSkipVerify:true must apply (skip=%v, err=%v)", got.InsecureSkipVerify, err)
	}
	if w := warnText(agentConfig{Routing: &route.Config{Routes: []route.Route{rt}}}); strings.Contains(w, "-otlp-tls-insecure-skip-verify") {
		t.Fatalf("a route that set its own insecureSkipVerify was still reported as dropping the flag: %q", w)
	}

	// An endpoint-less route goes to the default destination, so it inherits.
	headerOnly := route.Route{Name: "hdr", Namespaces: []string{"t-*"}, Headers: map[string]string{"X-Scope-OrgID": "t"}}
	if got, err = routeExportConfig(nil, headerOnly); err != nil || !got.InsecureSkipVerify {
		t.Fatalf("an endpoint-less route must inherit the flag (skip=%v, err=%v)", got.InsecureSkipVerify, err)
	}
}

// A route repeating -otlp-endpoint names the base destination and keeps the
// credentials issued for that host. The route's own fields still win.
func TestRouteRepeatingTheBaseEndpointIsTheBaseDestination(t *testing.T) {
	oldEP, oldBearer, oldCA, oldSkip := *otlpEndpoint, *otlpBearer, *otlpCAFile, *otlpSkipTLS
	defer func() { *otlpEndpoint, *otlpBearer, *otlpCAFile, *otlpSkipTLS = oldEP, oldBearer, oldCA, oldSkip }()
	*otlpEndpoint = "base-collector:4317"
	*otlpBearer = "/base/bearer-token"
	*otlpCAFile = "/base/ca.pem"
	*otlpSkipTLS = true
	exp := &otlpexport.ExportConfig{ClientCertFile: "/base/client.pem", ClientKeyFile: "/base/client-key.pem"}

	rt := route.Route{
		Name: "tenant-b", Namespaces: []string{"b-*"},
		Endpoint: "base-collector:4317",
		Headers:  map[string]string{"X-Scope-OrgID": "b"},
	}
	got, err := routeExportConfig(exp, rt)
	if err != nil {
		t.Fatalf("routeExportConfig: %v", err)
	}
	want := exp.ApplyBase(baseExportConfig())
	want.Headers = map[string]string{"X-Scope-OrgID": "b"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("a route repeating the base endpoint is not the base destination:\n got: %+v\nwant: %+v", got, want)
	}
	if w := warnText(agentConfig{Export: exp, Routing: &route.Config{Routes: []route.Route{rt}}}); strings.Contains(w, `routing route "tenant-b"`) {
		t.Fatalf("nothing is dropped for a route repeating the base endpoint, yet it was warned about: %q", w)
	}

	no := false
	rt.BearerTokenFile, rt.CAFile, rt.InsecureSkipVerify = "/route/token", "/route/ca.pem", &no
	if got, err = routeExportConfig(exp, rt); err != nil {
		t.Fatalf("routeExportConfig: %v", err)
	}
	if got.BearerTokenFile != "/route/token" || got.CAFile != "/route/ca.pem" || got.InsecureSkipVerify {
		t.Fatalf("the route's own fields must win over the base: %+v", got)
	}
	if got.ClientCertFile != "/base/client.pem" {
		t.Fatalf("an unset route client pair must keep the base destination's: %+v", got)
	}
}

// Overrides that repeat -otlp-endpoint still dial the base, so an endpoint-less
// route may inherit it.
func TestRouteWithoutEndpointAcceptedWhenOverridesRepeatTheBase(t *testing.T) {
	oldEP := *otlpEndpoint
	defer func() { *otlpEndpoint = oldEP }()
	*otlpEndpoint = "base-collector:4317"
	repeat := &otlpexport.ExportConfig{
		Logs:    &otlpexport.ExportOverride{Endpoint: "base-collector:4317", Headers: map[string]string{"X-Signal": "logs"}},
		Metrics: &otlpexport.ExportOverride{Endpoint: "base-collector:4317", Headers: map[string]string{"X-Signal": "metrics"}},
		Traces:  &otlpexport.ExportOverride{Endpoint: "base-collector:4317", Headers: map[string]string{"X-Signal": "traces"}},
	}
	headerOnly := []route.Route{{Name: "tenant-a", Namespaces: []string{"a-*"}, Headers: map[string]string{"X-Scope-OrgID": "a"}}}
	if err := validateConfig(agentConfig{Export: repeat, Routing: &route.Config{Routes: headerOnly}}, ""); err != nil {
		t.Fatalf("refused an endpoint-less route although every override dials the base: %v", err)
	}
}

// An endpoint-less route applies its own credentials to the default destination,
// so it must behave as the same route with that endpoint written out.
func TestEndpointlessRouteAppliesItsOwnCredentials(t *testing.T) {
	oldEP, oldBearer, oldCA, oldSkip := *otlpEndpoint, *otlpBearer, *otlpCAFile, *otlpSkipTLS
	defer func() { *otlpEndpoint, *otlpBearer, *otlpCAFile, *otlpSkipTLS = oldEP, oldBearer, oldCA, oldSkip }()
	*otlpEndpoint = "base-collector:4317"
	*otlpBearer = "/base/bearer-token"
	*otlpCAFile = "/base/ca.pem"
	*otlpSkipTLS = true

	no := false
	endpointless := route.Route{
		Name: "tenant-c", Namespaces: []string{"c-*"},
		Headers:         map[string]string{"X-Scope-OrgID": "c"},
		BearerTokenFile: "/route/token", CAFile: "/route/ca.pem", InsecureSkipVerify: &no,
	}
	repeating := endpointless
	repeating.Endpoint = *otlpEndpoint
	for _, rt := range []route.Route{endpointless, repeating} {
		got, err := routeExportConfig(nil, rt)
		if err != nil {
			t.Fatalf("routeExportConfig(endpoint %q): %v", rt.Endpoint, err)
		}
		if got.Endpoint != "base-collector:4317" {
			t.Errorf("endpoint %q: the default destination is the base's, got %q", rt.Endpoint, got.Endpoint)
		}
		if got.BearerTokenFile != "/route/token" || got.CAFile != "/route/ca.pem" || got.InsecureSkipVerify {
			t.Errorf("endpoint %q: the route's own credentials must win over the base it reaches: %+v", rt.Endpoint, got)
		}
	}
}

// A lone key must not be dropped silently in favour of the base's pair. The flag
// base has no TLS material here, so only the half pair can cause the refusal.
func TestRouteWithHalfAClientPairIsRefused(t *testing.T) {
	oldEP := *otlpEndpoint
	defer func() { *otlpEndpoint = oldEP }()
	*otlpEndpoint = "base-collector:4317"
	no := false
	for _, rt := range []route.Route{
		{Name: "key-only", Namespaces: []string{"k-*"}, ClientKeyFile: "/route/client-key.pem", Insecure: &no},
		{Name: "key-only-repeat", Namespaces: []string{"k-*"}, Endpoint: "base-collector:4317", ClientKeyFile: "/route/client-key.pem", Insecure: &no},
		{Name: "key-only-own", Namespaces: []string{"k-*"}, Endpoint: "tenant.example.com:4317", ClientKeyFile: "/route/client-key.pem", Insecure: &no},
	} {
		_, err := validateRoutes(nil, []route.Route{rt})
		if err == nil || !strings.Contains(err.Error(), `"`+rt.Name+`"`) || !strings.Contains(err.Error(), "clientCertFile and clientKeyFile") {
			t.Errorf("route %q carries half a client pair and was not refused for it by name: %v", rt.Name, err)
		}
	}
}
