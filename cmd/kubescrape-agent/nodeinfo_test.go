// SPDX-License-Identifier: MIT

package main

// startNodeInfo releases the metadata readiness gate through selfmeta.Poll's
// OnFirst hook; dropping it would leave every agent NotReady.

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/cli"
	"github.com/JohanLindvall/kubescrape/internal/testsupport"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
	"github.com/JohanLindvall/kubescrape/pkg/metaclient"
)

func discardLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func nodeMetaServer(t *testing.T, labels map[string]string) *metaclient.Client {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/nodes/node1/metadata" {
			http.Error(w, "unexpected path "+r.URL.Path, http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(kubemeta.NodeMetadata{
			Name: "node1", ObjectMeta: kubemeta.ObjectMeta{Labels: labels},
		})
	}))
	t.Cleanup(srv.Close)
	return metaclient.New(metaclient.Config{Base: srv.URL, Timeout: 5 * time.Second})
}

// The provider never yields nil: attribute templates dereference .Node. The gate
// clears once the first fetch lands.
func TestStartNodeInfoResolvesAndClearsTheGate(t *testing.T) {
	meta := nodeMetaServer(t, map[string]string{"topology.kubernetes.io/zone": "eu-1a"})
	ready := newReadiness()
	ctx := t.Context()

	info := startNodeInfo(ctx, meta, "node1", 50*time.Millisecond, discardLogger(), ready.gate(gateMetadata))
	if n := info(); n == nil || n.Name != "node1" {
		t.Fatalf("provider = %+v before the first fetch; want the bare node name", n)
	}

	// Wait for both: selfmeta.Poll publishes the value before it calls OnFirst,
	// which releases the gate.
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		n := info()
		if n != nil && n.Labels["topology.kubernetes.io/zone"] == "eu-1a" && len(ready.pending()) == 0 {
			break
		}
		time.Sleep(time.Millisecond)
	}
	if n := info(); n == nil || n.Labels["topology.kubernetes.io/zone"] != "eu-1a" {
		t.Fatalf("provider = %+v; want the fetched labels", n)
	}
	if pending := ready.pending(); len(pending) != 0 {
		t.Fatalf("readiness still pending %v; the metadata gate must clear on the first successful fetch", pending)
	}
}

// -node-metadata-refresh=0 disables the lookup; the provider still yields the
// bare name.
func TestStartNodeInfoZeroRefreshMakesNoRequest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// In memory: a socket would keep the bubble from settling.
		transport := &countingTransport{next: http.NewFileTransport(http.Dir(t.TempDir()))}
		meta := metaclient.New(metaclient.Config{Base: "http://metadata", Timeout: 5 * time.Second, Transport: transport})

		info := startNodeInfo(t.Context(), meta, "node1", 0, discardLogger(), nil)
		synctest.Wait()
		if n := info(); n == nil || n.Name != "node1" || len(n.Labels) != 0 {
			t.Fatalf("provider = %+v; want the bare node name", n)
		}
		if n := transport.n.Load(); n != 0 {
			t.Fatalf("%d requests with the lookup disabled", n)
		}
	})
}

// The agent also polls its own pod's metadata, so the warning must say which
// lookup failed.
func TestStartNodeInfoWarningNamesTheNodeMetadata(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// Serves no node, so every lookup is a 404.
		meta := metaclient.New(metaclient.Config{Base: "http://metadata", Timeout: 5 * time.Second,
			Transport: http.NewFileTransport(http.Dir(t.TempDir()))})
		var buf testsupport.LogBuffer
		startNodeInfo(t.Context(), meta, "node1", time.Minute, slog.New(cli.NewLogfmtHandler(&buf, slog.LevelInfo)), nil)
		synctest.Wait()
		if got := buf.String(); !strings.Contains(got, "resolving this node's metadata failed") {
			t.Errorf("the warning does not name the node metadata:\n%s", got)
		}
	})
}
