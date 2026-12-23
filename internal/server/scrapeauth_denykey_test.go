// SPDX-License-Identifier: MIT

package server

// Allowlist misses are keyed by path segments the caller chose, so they must
// not share a warning table with keys from the allowlist: a full table
// suppresses, and a caller could silence the RBAC and non-UTF-8 warnings an
// operator must act on.

import (
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/JohanLindvall/kubescrape/internal/servicemonitors"
)

func allowlistedMonitors(t *testing.T) *servicemonitors.Index {
	t.Helper()
	monitors := servicemonitors.NewIndex()
	if err := monitors.Upsert(&unstructured.Unstructured{Object: map[string]any{
		"metadata": map[string]any{"namespace": "monitoring", "name": "web"},
		"spec": map[string]any{
			"selector": map[string]any{},
			"endpoints": []any{map[string]any{
				"port":              "http-metrics",
				"bearerTokenSecret": map[string]any{"name": "tok", "key": "token"},
			}},
		},
	}}); err != nil {
		t.Fatal(err)
	}
	return monitors
}

func TestAllowlistMissesCannotSuppressTheRealAuthFailures(t *testing.T) {
	srv, h := authFixture(t,
		erroringSecrets{err: errors.New("secrets is forbidden: RBAC")},
		allowlistedMonitors(t))

	pad := strings.Repeat("q", 4096)
	for i := range 2 * maxScrapeAuthWarnRefs {
		get(t, fmt.Sprintf("%s/v1/scrape-auth/tenant/n%d%s/token", srv.URL, i, pad),
			"Bearer "+testScrapeToken)
	}

	// An allowlisted ref whose Secret cannot be read: nothing a caller sends
	// may have taken its slot.
	if status, _ := get(t, srv.URL+"/v1/scrape-auth/monitoring/tok/token",
		"Bearer "+testScrapeToken); status != http.StatusBadGateway {
		t.Fatalf("status = %d, want 502 from the failing secret read", status)
	}
	if got := h.matching("resolving scrape-auth secret"); len(got) != 1 {
		t.Errorf("the RBAC failure logged %d lines, want 1: a caller's refused refs filled the table it shares", len(got))
	}
	// The table holds the clipped key, so a long segment is not retained.
	for _, l := range h.matching("no indexed monitor endpoint") {
		if strings.Contains(l, pad) {
			t.Errorf("a refused ref reached the line unclipped")
			break
		}
	}
}
