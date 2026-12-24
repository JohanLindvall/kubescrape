// SPDX-License-Identifier: MIT

package main

import (
	"math"

	"github.com/JohanLindvall/kubescrape/internal/agent/otlpingest"
	"github.com/JohanLindvall/kubescrape/internal/agent/servicegraph"
	"github.com/JohanLindvall/kubescrape/internal/bearer"
	"github.com/JohanLindvall/kubescrape/pkg/otlpsplit"
)

// newInternalReceiver wires the internal hop's receiver to the flags and the owner
// chain. tok.Run must already be running: nothing else refreshes the cached set
// that the gRPC side reads.
func (p *pipelines) newInternalReceiver(tok *bearer.Rotating, owner servicegraph.TracesExporter) *otlpingest.InternalReceiver {
	return otlpingest.NewInternalReceiver(otlpingest.InternalConfig{
		GRPCAddr:     *serviceGraphListen,
		HTTPAddr:     *serviceGraphHTTPListen,
		MaxRecvBytes: sgMaxRecvBytes(),
		Tokens:       tok,
		TokenSource:  "-service-graph-token-file",
		Consume:      ownerReceive(owner),
		Ready:        p.ready.gate(gateServiceGraph),
		Logger:       p.log,
	})
}

// sgMaxRecvFloor is the lower bound when the sender's split size is unknown or
// small. It must not drop below the default split size, or a default sender's
// payloads would be refused.
const sgMaxRecvFloor = max(4<<20, otlpsplit.DefaultMaxBytes)

// sgEnrichHeadroom is allowed on top of the largest application push, for the
// resource attributes the entry shard adds to an unsplittable part.
const sgEnrichHeadroom = 1 << 20

// sgMaxRecvBytes caps one decoded payload on the internal hop. It must cover what
// the sending shard produces, or large traces fail depending on which shard owns
// them:
//
//   - parts split at -otlp-max-send-bytes, so the cap follows that flag;
//   - a single span over the split cap, which ships alone. Its size is bounded by
//     what the application ports admit, plus enrichment;
//   - with a negative flag, whole payloads, so there is no cap.
//
// The memory is bounded elsewhere: the port is authenticated, and siblings forward
// only what their own listeners admitted.
func sgMaxRecvBytes() int {
	ring := otlpingest.MaxPushBytes(*ingestGRPCMaxRecv) + sgEnrichHeadroom
	n := *otlpMaxSendBytes
	if n < 0 {
		// grpc-go's own ceiling, exceeded only if the application cap is.
		return max(math.MaxInt32, ring)
	}
	return max(sgMaxRecvFloor, n, ring)
}
