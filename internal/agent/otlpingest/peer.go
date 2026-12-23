// SPDX-License-Identifier: MIT

package otlpingest

import (
	"context"

	grpcpeer "google.golang.org/grpc/peer"

	"github.com/JohanLindvall/kubescrape/internal/peerip"
)

// peerIPCtxKey carries the connection's peer IP from the transport handlers to
// the enricher's fallback attribution. It is stamped only when that fallback is
// on (Server.stampPeer), because the stamp allocates on every push.
type peerIPCtxKey struct{}

func withPeerIP(ctx context.Context, hostport string) context.Context {
	// Shared with the metadata service's /v1/self: both look the result up in
	// the same pod-IP index, so both must canonicalise it the same way.
	host := peerip.From(hostport)
	if host == "" {
		return ctx
	}
	return context.WithValue(ctx, peerIPCtxKey{}, host)
}

func grpcPeerCtx(ctx context.Context) context.Context {
	return withPeerIP(ctx, grpcPeerAddr(ctx))
}

// grpcPeerAddr is the gRPC connection's peer address, or "". It allocates, so
// call it only where the result is read.
func grpcPeerAddr(ctx context.Context) string {
	if p, ok := grpcpeer.FromContext(ctx); ok && p.Addr != nil {
		return p.Addr.String()
	}
	return ""
}

func peerIP(ctx context.Context) string {
	ip, _ := ctx.Value(peerIPCtxKey{}).(string)
	return ip
}
