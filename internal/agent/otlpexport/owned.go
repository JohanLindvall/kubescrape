// SPDX-License-Identifier: MIT

package otlpexport

// Ownership: which side of the export seam still holds a copy.
//
// - A producer that OWNS its data can re-read it (tailer, journald, events), so a
//   failed export is back-pressure.
// - A FORWARDER of somebody else's push (OTLP ingest, the trace re-shard hop) hands the
//   failure back to a sender that retries. Spooling here is wrong: it acks data that
//   has not shipped, and the sender drops the only other copy.
//
// Traces are forwarded, so *Buffered passes them through, except from the tail-sampling
// buffer (agent/tailbuffer): it acks its senders before the decision, so a failed
// export there is loss. The marker travels on the call because the wiring in between
// (transform, router) is shared by both classes.

import "context"

type ownedKey struct{}

// Own marks ctx as carrying a payload whose sender has already been acked and holds no
// copy, so Buffered spools it even when it is traces.
//
// Only a layer that has ALREADY acked the sender may call it. Otherwise the payload is
// both spooled and retried by the sender: duplicates.
func Own(ctx context.Context) context.Context {
	if Owned(ctx) {
		return ctx
	}
	return context.WithValue(ctx, ownedKey{}, true)
}

// Owned reports whether ctx was marked by Own.
func Owned(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	v, _ := ctx.Value(ownedKey{}).(bool)
	return v
}
