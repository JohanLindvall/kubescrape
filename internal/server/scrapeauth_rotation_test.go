// SPDX-License-Identifier: MIT

package server

// The agent and the service read the same Secret on independent cadences, so an
// agent may present a rotated token before the service has read it. That must
// not be a 401 until the service's next periodic read.
// TestScrapeAuthAcceptsRotationSet covers the previous token's grace window.

import (
	"log/slog"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/JohanLindvall/kubescrape/internal/bearer"
	"github.com/JohanLindvall/kubescrape/internal/servicemonitors"
	"github.com/JohanLindvall/kubescrape/internal/services"
	"github.com/JohanLindvall/kubescrape/internal/store"
)

// testClock is locked because the handler reads it on the server's goroutine.
type testClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *testClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *testClock) advance(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

func TestScrapeAuthAcceptsATokenTheAgentRotatedToFirst(t *testing.T) {
	path := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(path, []byte("old-token"), 0o600); err != nil {
		t.Fatal(err)
	}
	clk := &testClock{t: time.Date(2026, 8, 12, 9, 0, 0, 0, time.UTC)}
	rt, err := bearer.NewRotating(path, slog.New(slog.DiscardHandler), bearer.WithClock(clk.now))
	if err != nil {
		t.Fatal(err)
	}

	monitors := servicemonitors.NewIndex()
	if err := monitors.Upsert(&unstructured.Unstructured{Object: map[string]any{
		"metadata": map[string]any{"namespace": "monitoring", "name": "web"},
		"spec": map[string]any{
			"selector": map[string]any{"matchLabels": map[string]any{"team": "obs"}},
			"endpoints": []any{map[string]any{
				"port":              "http-metrics",
				"bearerTokenSecret": map[string]any{"name": "tok", "key": "token"},
			}},
		},
	}}); err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(New(Config{
		Store:            store.New(time.Minute),
		Services:         services.NewIndex(),
		Monitors:         monitors,
		Resolver:         stubResolver{},
		MaxWait:          500 * time.Millisecond,
		Ready:            closedChan(),
		Secrets:          stubSecrets{value: "the-scrape-token"},
		ScrapeAuthTokens: rt.Tokens,
	}).Handler())
	defer srv.Close()
	url := srv.URL + "/v1/scrape-auth/monitoring/tok/token"

	if code, body := get(t, url, "Bearer old-token"); code != 200 {
		t.Fatalf("before the rotation: %d %s", code, body)
	}

	// The service re-reads on its own ticker, which puts it out of phase with
	// the agent.
	clk.advance(time.Minute)
	rt.Tokens()

	// The Secret changes, and an agent that has just re-read presents the new
	// token.
	clk.advance(time.Second)
	if err := os.WriteFile(path, []byte("new-token"), 0o600); err != nil {
		t.Fatal(err)
	}
	clk.advance(time.Second)

	if code, body := get(t, url, "Bearer new-token"); code != 200 {
		t.Fatalf("GET /v1/scrape-auth with the rotated token = %d %q; an agent that re-read the "+
			"shared Secret before the service did must not be 401'd for it", code, body)
	}
	// Agents that have not re-read yet keep working for the grace window.
	if code, body := get(t, url, "Bearer old-token"); code != 200 {
		t.Fatalf("GET /v1/scrape-auth with the predecessor = %d %q; the grace window covers every "+
			"agent that has not re-read yet", code, body)
	}
	if code, _ := get(t, url, "Bearer neither-token"); code != 401 {
		t.Fatalf("an unrelated token = %d, want 401", code)
	}
}
