// SPDX-License-Identifier: MIT

package otlpingest

// EffectiveMaxInFlight is the concurrency bound a Server built with
// ServerConfig.MaxInFlight = n enforces. Report this rather than n, whose 0 reads
// as "unbounded".
func EffectiveMaxInFlight(n int) int {
	if n <= 0 {
		return defaultMaxInFlight
	}
	return n
}

// EffectiveMaxRecvBytes is the per-message gRPC cap a Server built with
// ServerConfig.MaxRecvBytes = n enforces, clamped to the largest message gRPC can
// frame.
func EffectiveMaxRecvBytes(n int) int {
	if n <= 0 {
		n = maxIngestGRPCMessage
	}
	return int(min(int64(n), maxGRPCFrameBytes))
}

// MaxPushBytes is the largest decoded payload one application push can carry into
// a Server built with ServerConfig.MaxRecvBytes = grpcMaxRecv, over either
// transport.
//
// The trace tier's re-shard hop must accept at least this much: a single span
// over the split cap ships alone, and a smaller cap would make delivery depend on
// which shard owns the trace.
func MaxPushBytes(grpcMaxRecv int) int {
	return max(maxIngestBody, EffectiveMaxRecvBytes(grpcMaxRecv))
}
