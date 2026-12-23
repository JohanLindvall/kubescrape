// SPDX-License-Identifier: MIT

package server

// The allowlist is a flat "namespace/name/key" join, and ServeMux unescapes %2F
// inside a path segment, so a caller could re-cut the segments to match another
// entry. servicemonitors' secretRef.ref refuses to mint an entry with a
// separator, and the handler refuses to match one.

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/JohanLindvall/kubescrape/internal/servicemonitors"
	"github.com/JohanLindvall/kubescrape/internal/services"
	"github.com/JohanLindvall/kubescrape/internal/store"
)

// recordingSecrets records the arguments the handler passes. client-go would
// reject "tenant/victim", but Secrets is an exported interface, and another
// reader could perform the cross-namespace read.
type recordingSecrets struct {
	mu    sync.Mutex
	calls [][3]string
}

func (r *recordingSecrets) Get(_ context.Context, namespace, name, key string) (string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, [3]string{namespace, name, key})
	return "the-scrape-token", nil
}

func (r *recordingSecrets) seen() [][3]string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.calls
}

func TestScrapeAuthRefusesReCutPathSegments(t *testing.T) {
	// A namespace with a separator is how this test gets the ambiguous entry
	// into the allowlist. In a cluster a tenant could try the same with a
	// bearerTokenSecret named "victim/creds", which the CRD does not validate.
	monitors := servicemonitors.NewIndex()
	if err := monitors.Upsert(&unstructured.Unstructured{Object: map[string]any{
		"metadata": map[string]any{"namespace": "tenant/victim", "name": "sm"},
		"spec": map[string]any{
			"selector": map[string]any{},
			"endpoints": []any{map[string]any{
				"port":              "http",
				"bearerTokenSecret": map[string]any{"name": "creds", "key": "token"},
			}},
		},
	}}); err != nil {
		t.Fatal(err)
	}
	if !monitors.AuthSecretRefs().Has("tenant/victim/creds/token") {
		t.Fatalf("test setup: the allowlist entry under attack does not exist: %v", monitors.AuthSecretRefs())
	}

	secrets := &recordingSecrets{}
	srv := httptest.NewServer(New(Config{
		Store:            store.New(time.Minute),
		Services:         services.NewIndex(),
		Monitors:         monitors,
		Resolver:         stubResolver{},
		MaxWait:          500 * time.Millisecond,
		Ready:            closedChan(),
		Secrets:          secrets,
		ScrapeAuthTokens: staticTokens(testScrapeToken),
	}).Handler())
	t.Cleanup(srv.Close)

	// The caller's segments join to the monitor's allowlist key but name a
	// different Secret.
	status, body := get(t, srv.URL+"/v1/scrape-auth/tenant%2Fvictim/creds/token",
		"Bearer "+testScrapeToken)
	if status != http.StatusBadRequest {
		t.Errorf("status = %d, want 400: %s", status, body)
	}
	if calls := secrets.seen(); len(calls) > 0 {
		t.Errorf("the reader was asked for %v; a re-cut path must never reach it", calls)
	}

	// The other segments, and path traversal names, are refused too.
	for _, path := range []string{
		"/v1/scrape-auth/tenant/cre%2Fds/token",
		"/v1/scrape-auth/tenant/creds/to%2Fken",
		"/v1/scrape-auth/../creds/token",
		"/v1/scrape-auth/%2e%2e/creds/token",
	} {
		status, body := get(t, srv.URL+path, "Bearer "+testScrapeToken)
		if status == http.StatusOK {
			t.Errorf("GET %s = 200: %s", path, body)
		}
	}
	if calls := secrets.seen(); len(calls) > 0 {
		t.Errorf("the reader was asked for %v", calls)
	}

	if err := monitors.Upsert(&unstructured.Unstructured{Object: map[string]any{
		"metadata": map[string]any{"namespace": "monitoring", "name": "ok"},
		"spec": map[string]any{
			"selector": map[string]any{},
			"endpoints": []any{map[string]any{
				"port":              "http",
				"bearerTokenSecret": map[string]any{"name": "tok", "key": "token"},
			}},
		},
	}}); err != nil {
		t.Fatal(err)
	}
	if status, body := get(t, srv.URL+"/v1/scrape-auth/monitoring/tok/token",
		"Bearer "+testScrapeToken); status != http.StatusOK {
		t.Fatalf("a legitimate ref returned %d: %s", status, body)
	}
	if calls := secrets.seen(); len(calls) != 1 || calls[0] != [3]string{"monitoring", "tok", "token"} {
		t.Errorf("reader calls = %v, want exactly the legitimate one", calls)
	}
}
