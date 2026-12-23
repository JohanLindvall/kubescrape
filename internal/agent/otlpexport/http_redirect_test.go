// SPDX-License-Identifier: MIT

package otlpexport

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/plog"
)

// On a redirect net/http closes the request body twice, once before
// CheckRedirect is consulted, while the writeLoop may still be reading it.
// Releasing the pooled buffer on Close would pool it twice and reset it under
// that read. Run with -race.
func TestRedirectDoesNotDoubleReleaseTheGzipBody(t *testing.T) {
	var wg sync.WaitGroup
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Answer before reading the body, so the writeLoop is still streaming
		// it.
		http.Redirect(w, r, "http://127.0.0.1:1/v1/logs", http.StatusFound)
	}))
	defer srv.Close()

	c, err := New(Config{
		Endpoint: srv.URL, Protocol: "http", Compression: "gzip",
		Timeout: 5 * time.Second, RetryAttempts: 1,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Big enough that writing it cannot complete before the redirect arrives.
	ld := plog.NewLogs()
	lrs := ld.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords()
	for range 20000 {
		lrs.AppendEmpty().Body().SetStr("a moderately long log line to make the payload big enough to stream")
	}

	for range 8 {
		wg.Go(func() {
			// The 302 must surface as an error, never as a false ack.
			if err := c.ExportLogs(context.Background(), ld); err == nil {
				t.Error("a redirect was reported as a successful export; offsets would commit for records the collector never saw")
			}
		})
	}
	wg.Wait()

	if b, err := gzipBody([]byte("still works"), effectiveGzipLevel(0)); err != nil {
		t.Fatalf("gzip pool unusable after the redirects: %v", err)
	} else {
		b.Release()
	}
}

// The invariant itself, since the race above depends on timing: Close must not
// release a body the transport may still be reading.
func TestPooledBodyReleasesOnlyOnceItIsFullyRead(t *testing.T) {
	gz, err := gzipBody([]byte("a payload net/http is still streaming"), effectiveGzipLevel(0))
	if err != nil {
		t.Fatal(err)
	}
	pb := &pooledBody{buf: gz}
	size := pb.buf.Len()

	_ = pb.Close()
	_ = pb.Close()
	pb.release()
	if pb.buf.Len() != size {
		t.Fatal("the buffer was released while the transport could still be reading it")
	}

	// At EOF the transport cannot touch it again.
	if _, err := io.Copy(io.Discard, pb); err != nil {
		t.Fatal(err)
	}
	pb.release()
	if pb.buf.Len() != 0 {
		t.Fatal("a fully-read buffer was not returned to the pool")
	}
	pb.release() // idempotent: a second release must not re-pool it
}
