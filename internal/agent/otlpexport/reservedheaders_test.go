// SPDX-License-Identifier: MIT

package otlpexport

// Static headers against the ones the transport sets itself. Left to the
// transports, HTTP would replace the header and gRPC would append a second
// value, so one config would behave differently by protocol.

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// The framing headers belong to the transport. Authorization is refused only
// beside a bearer token file: alone it is the only way to configure Basic auth.
func TestReservedStaticHeadersAreRefused(t *testing.T) {
	base := func(h map[string]string) Config {
		return Config{Endpoint: "collector:4317", Protocol: "grpc", Insecure: true, Headers: h}
	}
	for _, k := range []string{"Content-Type", "content-encoding", "CONTENT-LENGTH"} {
		err := base(map[string]string{k: "x"}).Validate()
		if err == nil || !strings.Contains(err.Error(), k) {
			t.Errorf("Validate with header %q = %v, want a refusal naming it", k, err)
		}
	}

	withToken := base(map[string]string{"authorization": "Basic Zm9v"})
	withToken.BearerTokenFile = "/var/run/secrets/token"
	if err := withToken.Validate(); err == nil {
		t.Error("an Authorization header beside a bearer token file must be refused: two credentials for one destination")
	}
	if err := base(map[string]string{"Authorization": "Basic Zm9v"}).Validate(); err != nil {
		t.Errorf("a static Authorization header without a bearer token file: %v, want accepted", err)
	}
	if err := base(map[string]string{"X-Scope-OrgID": "platform"}).Validate(); err != nil {
		t.Errorf("X-Scope-OrgID: %v, want accepted", err)
	}
}

// The transport's own headers are applied after the static ones, so a key that
// slipped past Validate still cannot replace the protobuf content type.
func TestTransportHeadersWinOverStaticOnes(t *testing.T) {
	var ct, enc, auth, tenant atomic.Value
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ct.Store(r.Header.Get("Content-Type"))
		enc.Store(r.Header.Get("Content-Encoding"))
		auth.Store(r.Header.Get("Authorization"))
		tenant.Store(r.Header.Get("X-Scope-OrgID"))
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	c, err := New(Config{
		Endpoint: srv.URL, Protocol: "http", Compression: "gzip", Timeout: 5 * time.Second,
		Headers: map[string]string{"X-Scope-OrgID": "platform", "Authorization": "Basic Zm9v"},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()

	// Validate refuses these, so plant them in headerKV, which both protocols
	// send from.
	c.headerKV = append(c.headerKV, "Content-Type", "text/plain", "Content-Encoding", "identity")

	if err := c.ExportLogs(context.Background(), testLogsPayload()); err != nil {
		t.Fatal(err)
	}
	if got := ct.Load(); got != "application/x-protobuf" {
		t.Errorf("Content-Type = %v, want the transport's application/x-protobuf", got)
	}
	if got := enc.Load(); got != "gzip" {
		t.Errorf("Content-Encoding = %v, want the transport's gzip", got)
	}
	// With no bearer token file the static credential still ships.
	if got := auth.Load(); got != "Basic Zm9v" {
		t.Errorf("Authorization = %v, want the configured static credential", got)
	}
	if got := tenant.Load(); got != "platform" {
		t.Errorf("X-Scope-OrgID = %v, want the static header", got)
	}
}
