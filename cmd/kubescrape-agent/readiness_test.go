// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"log/slog"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/testsupport"
)

// /readyz gates the DaemonSet's rolling update, so it must stay not ready until
// the agent can work, or a broken rollout reaches every node.
func TestReadinessGates(t *testing.T) {
	r := newReadiness()
	if got := r.pending(); len(got) != 0 {
		t.Fatalf("a gateless agent must be ready immediately, pending=%v", got)
	}

	r.require(gateMetadata)
	if got := r.pending(); len(got) != 1 || got[0] != gateMetadata {
		t.Fatalf("pending = %v, want [%s]", got, gateMetadata)
	}

	// require must not clear a satisfied gate.
	r.done(gateMetadata)
	r.require(gateMetadata)
	if got := r.pending(); len(got) != 0 {
		t.Fatalf("pending = %v after the gate was satisfied, want none", got)
	}

	r.require("b")
	r.require("a")
	if got := strings.Join(r.pending(), ","); got != "a,b" {
		t.Fatalf("pending = %q, want a stable sorted list %q", got, "a,b")
	}
}

// Applications push to the ingest listeners, so a rolling update must not advance
// before they are bound.
func TestIngestGatesReadinessOnItsListeners(t *testing.T) {
	defer func(on bool, g, h string) {
		*ingestOn, *ingestGRPC, *ingestHTTP = on, g, h
	}(*ingestOn, *ingestGRPC, *ingestHTTP)

	builders, err := buildAttrs(nil)
	if err != nil {
		t.Fatal(err)
	}
	start := func(t *testing.T, grpcAddr, httpAddr string) (*pipelines, func()) {
		t.Helper()
		*ingestOn, *ingestGRPC, *ingestHTTP = true, grpcAddr, httpAddr
		ctx, cancel := context.WithCancel(context.Background())
		var wg sync.WaitGroup
		p := &pipelines{
			wg: &wg, stop: cancel, log: slog.New(slog.DiscardHandler),
			ready: newReadiness(), attrBuilders: builders,
			fatalErr: &atomic.Pointer[error]{},
		}
		if err := p.startIngest(ctx); err != nil {
			cancel()
			t.Fatalf("startIngest: %v", err)
		}
		return p, func() { cancel(); wg.Wait() }
	}

	// The gate must stay pending after a failed bind. The address is really held and
	// the assertion waits for p.fatal to record the bind error; asserting earlier
	// would also pass for a listener that fires Ready before binding.
	held, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = held.Close() }()
	p, stop := start(t, held.Addr().String(), "")
	for deadline := time.Now().Add(5 * time.Second); p.fatalErr.Load() == nil; {
		if time.Now().After(deadline) {
			stop()
			t.Fatalf("binding the held address %s never failed; the refusal half of this test cannot be exercised", held.Addr())
		}
		time.Sleep(5 * time.Millisecond)
	}
	if !slices.Contains(p.ready.pending(), gateIngest) {
		stop()
		t.Fatalf("pending = %v after the ingest listener failed to bind (%v); want %q: a rolling update would advance past a node whose receiver is a void",
			p.ready.pending(), *p.fatalErr.Load(), gateIngest)
	}
	stop()

	p, stop = start(t, testsupport.FreeAddr(t), "")
	defer stop()
	for deadline := time.Now().Add(5 * time.Second); slices.Contains(p.ready.pending(), gateIngest); {
		if time.Now().After(deadline) {
			t.Fatalf("gate %q still pending after the listener bound", gateIngest)
		}
		time.Sleep(5 * time.Millisecond)
	}
}
