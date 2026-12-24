// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"net"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/agent/lifecycle"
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
	start := func(t *testing.T, p *pipelines, grpcAddr string) {
		t.Helper()
		*ingestOn, *ingestGRPC, *ingestHTTP = true, grpcAddr, ""
		p.attrBuilders = builders
		if err := p.startIngest(); err != nil {
			t.Fatalf("startIngest: %v", err)
		}
	}

	// The gate must stay pending after a failed bind. The address is really held.
	held, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = held.Close() }()
	ctx, stop := context.WithCancel(t.Context())
	p := testPipelines(t)
	p.lc = lifecycle.New(ctx, stop, p.log)
	start(t, p, held.Addr().String())
	bindErr := p.lc.End(nil) // waits for the failure, which is all that stops this agent
	if bindErr == nil {
		t.Fatalf("binding the held address %s did not fail; the refusal half of this test cannot be exercised", held.Addr())
	}
	if !slices.Contains(p.ready.pending(), gateIngest) {
		t.Fatalf("pending = %v after the ingest listener failed to bind (%v); want %q: a rolling update would advance past a node whose receiver is a void",
			p.ready.pending(), bindErr, gateIngest)
	}

	p = testPipelines(t)
	start(t, p, testsupport.FreeAddr(t))
	for deadline := time.Now().Add(5 * time.Second); slices.Contains(p.ready.pending(), gateIngest); {
		if time.Now().After(deadline) {
			t.Fatalf("gate %q still pending after the listener bound", gateIngest)
		}
		time.Sleep(5 * time.Millisecond)
	}
}
