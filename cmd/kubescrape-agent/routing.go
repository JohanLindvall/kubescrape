// SPDX-License-Identifier: MIT

package main

import (
	"fmt"

	"github.com/JohanLindvall/kubescrape/internal/agent/otlpexport"
	"github.com/JohanLindvall/kubescrape/internal/agent/route"
	"github.com/JohanLindvall/kubescrape/internal/config"
)

// validateRoutes checks the routing section and derives every route's export
// config, in route order. compileConfig calls it once, and start() dials the configs
// it returned, so the dry run and the start cannot disagree.
//
// A repeated name is refused: route("name") resolves to the first one, and every
// per-route series and failure line is keyed by it.
func validateRoutes(exp *otlpexport.ExportConfig, routes []route.Route) ([]otlpexport.Config, error) {
	cfgs := make([]otlpexport.Config, 0, len(routes))
	seen := make(map[string]int, len(routes))
	for i, rt := range routes {
		rcfg, err := validateRoute(exp, i, rt)
		if err != nil {
			return nil, err
		}
		if j, dup := seen[rt.Name]; dup {
			return nil, fmt.Errorf("routing route %d: name %q is already used by route %d", i, rt.Name, j)
		}
		seen[rt.Name] = i
		if err := rcfg.Validate(); err != nil {
			return nil, fmt.Errorf("routing route %q: %w", rt.Name, err)
		}
		cfgs = append(cfgs, rcfg)
	}
	return cfgs, nil
}

// validateRoute checks one route's shape and derives its export config; i is its
// index. A malformed namespace glob must fail here: at runtime it reads as no
// match, and the tenant's telemetry goes to the default destination (config.Glob).
func validateRoute(exp *otlpexport.ExportConfig, i int, rt route.Route) (otlpexport.Config, error) {
	if rt.Name == "" || len(rt.Namespaces) == 0 {
		return otlpexport.Config{}, fmt.Errorf("routing route %d: name and namespaces are required", i)
	}
	for _, pat := range rt.Namespaces {
		if err := config.Glob(pat); err != nil {
			return otlpexport.Config{}, fmt.Errorf("routing route %q: invalid namespace pattern %q: %w", rt.Name, pat, err)
		}
	}
	return routeExportConfig(exp, rt)
}

// routeExportConfig derives one route destination's client config, through
// otlpexport's ExportConfig.RouteConfig, shared with the export.<signal> overrides.
//
// A route naming its own endpoint must not inherit the flag base's bearer token, CA
// or skip-verify, nor the export section's client certificate: they would go to
// another tenant's host. It does inherit the transport settings, export.headers and,
// unless it sets its own, insecure.
//
// A route without an endpoint inherits the flag base, which is refused when every
// signal is overridden: nothing dials the base then, so the tenant's telemetry
// would go to a collector nobody configured.
func routeExportConfig(exp *otlpexport.ExportConfig, rt route.Route) (otlpexport.Config, error) {
	flagBase := baseExportConfig()
	if rt.Endpoint == "" && exp.BaseEndpointUnused(flagBase) {
		return otlpexport.Config{}, fmt.Errorf("routing route %q: no endpoint, and the flag base is not a destination here (export: gives every signal its own endpoint, so nothing dials -otlp-endpoint) — give the route its own endpoint", rt.Name)
	}
	o := rt.ExportOverride()
	return exp.RouteConfig(&o, flagBase), nil
}
