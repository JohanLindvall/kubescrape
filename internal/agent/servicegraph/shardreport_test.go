// SPDX-License-Identifier: MIT

package servicegraph

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/testsupport"
)

// The health line must name the shard: otlpexport's default wording, "the OTLP
// collector", would send the operator to the wrong workload.
func TestShardClientHealthLinesNameTheShard(t *testing.T) {
	down := testsupport.FreeAddr(t)

	log, dump := capturedLog()
	base := otlpexportConfigForTest()
	base.Timeout = 5 * time.Second
	r, err := NewResharder(ReshardConfig{Self: "self:4319", Endpoints: []string{down, "self:4319"}}, base, log)
	if err != nil {
		t.Fatalf("NewResharder: %v", err)
	}
	defer func() { _ = r.Close() }()
	c, ok := r.clients[down]
	if !ok {
		t.Fatalf("no client for the remote shard %q", down)
	}
	if err := c.ExportTraces(context.Background(), realisticBatch(1, 0)); err == nil {
		t.Fatal("an export to a closed port succeeded; the test exercises nothing")
	}
	out := dump()
	if !strings.Contains(out, "a trace-tier shard") || !strings.Contains(out, "shard="+down) {
		t.Errorf("the shard client's health line does not name the shard:\n%s", out)
	}
	if strings.Contains(out, "the OTLP collector") {
		t.Errorf("the shard client's health line calls a sibling shard the OTLP collector:\n%s", out)
	}
}
