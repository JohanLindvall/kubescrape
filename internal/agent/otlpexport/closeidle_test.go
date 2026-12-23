// SPDX-License-Identifier: MIT

package otlpexport

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

// Close must release the HTTP transport's pooled sockets too. The Client owns
// its transport and callers drop the Client, so nothing else can close them.
func TestCloseReleasesPooledHTTPConnections(t *testing.T) {
	var mu sync.Mutex
	closed := 0
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	srv.Config.ConnState = func(_ net.Conn, s http.ConnState) {
		if s == http.StateClosed {
			mu.Lock()
			closed++
			mu.Unlock()
		}
	}
	srv.Start()
	defer srv.Close()

	c, err := New(Config{Endpoint: srv.URL, Protocol: "http", Compression: "none", Timeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.ExportLogs(context.Background(), testLogsPayload()); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	before := closed
	mu.Unlock()
	if before != 0 {
		t.Fatalf("the connection was closed before Close (%d); the pool is not being exercised", before)
	}

	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	// The server observes the close asynchronously.
	deadline := time.Now().Add(5 * time.Second)
	for {
		mu.Lock()
		got := closed
		mu.Unlock()
		if got > before {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("Close left the idle HTTP connection open: nothing holds the Client any more, so it can never be closed")
		}
		time.Sleep(5 * time.Millisecond)
	}
}
