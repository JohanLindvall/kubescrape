// SPDX-License-Identifier: MIT

package main

// The metadata service's /v1 routes, except /v1/scrape-auth, are unauthenticated by
// design, because none serves telemetry bodies or credentials. These tests make a new
// route state which kind it is.

import (
	"os"
	"regexp"
	"strings"
	"testing"
)

// metadataRoutes classifies every route Server.Handler registers: true needs the
// -scrape-auth-token-file bearer token, false is open.
var metadataRoutes = map[string]bool{
	// Metadata the agents poll: no log line, sample or credential.
	// kubemeta.FilterAnnotations drops annotations that could carry an applied spec.
	"/v1/containers/{id...}":         false,
	"/v1/pods/{namespace}/{name}":    false,
	"/v1/pod-uids/{uid}":             false,
	"/v1/pod-ips/{ip}":               false,
	"/v1/nodes/{node}/targets":       false,
	"/v1/nodes/{node}/metadata":      false,
	"/v1/self":                       false, // about the caller's own connection
	"/v1/explain/{namespace}/{name}": false, // the same metadata as a narrative
	// Returns resolved Secret material.
	"/v1/scrape-auth/{namespace}/{name}/{key}": true,
	// A static page, its redirect, and the kubelet's probes.
	"/debug":     false,
	"/debug/{$}": false,
	"/{$}":       false,
	"/healthz":   false,
	"/readyz":    false,
}

// Reads the real routing table.
func TestMetadataServiceServesNoDataBearingDebugSurface(t *testing.T) {
	src, err := os.ReadFile("../../internal/server/server.go")
	if err != nil {
		t.Fatal(err)
	}
	body := string(src)
	start := strings.Index(body, "func (s *Server) Handler() http.Handler {")
	if start < 0 {
		t.Fatal("Server.Handler is gone; this test can no longer see the routing table it audits")
	}
	end := strings.Index(body[start:], "\n\treturn mux\n}")
	if end < 0 {
		t.Fatal("cannot find the end of Server.Handler")
	}
	body = body[start : start+end]

	re := regexp.MustCompile(`mux\.HandleFunc\("GET ([^"]+)"`)
	seen := map[string]bool{}
	for _, m := range re.FindAllStringSubmatch(body, -1) {
		pattern := m[1]
		authed, known := metadataRoutes[pattern]
		if !known {
			t.Errorf("the metadata service registers GET %s, which metadataRoutes does not classify: this port "+
				"is unauthenticated apart from /v1/scrape-auth, so decide — and write down — whether the new "+
				"route may be read by any pod in the cluster", pattern)
			continue
		}
		seen[pattern] = true
		if authed && !strings.Contains(body, "handleScrapeAuth") {
			t.Errorf("GET %s is classified authenticated but the handler is gone", pattern)
		}
	}
	for pattern := range metadataRoutes {
		if !seen[pattern] {
			t.Errorf("metadataRoutes classifies GET %s but the metadata service no longer registers it", pattern)
		}
	}

	// The debug page is open, so it must not render store data.
	home, err := os.ReadFile("../../internal/server/debughome.go")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(home), "s.store") || strings.Contains(string(home), "s.cfg.Store") {
		t.Error("the metadata service's /debug homepage now reads the store: it is served without the readiness " +
			"gate and to any caller, so anything it renders is served to any caller too")
	}
}
