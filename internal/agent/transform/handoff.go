// SPDX-License-Identifier: MIT

package transform

// Handoff: which side of the transform seam still needs the payload OBJECT.
//
// Scripts mutate pdata in place, so by default the wrapper runs them on a deep COPY:
// producers re-offer the SAME object after a failed export, and scripts are not
// idempotent; the spanmetrics tap also reads the batch it forwarded.
//
// The copy is wasted on a producer that rebuilds its payload from source after a
// failure. Handoff(ctx) is the caller's promise that it will neither RE-SEND the
// object's contents nor READ them back after the call returns, success or failure. The
// script then runs IN PLACE, and an error may leave the payload half-transformed. The
// marker rides the call because the layers in between are shared by both classes.
//
// Consumed(ctx) also promises that no retry runs the script over these RECORDS again,
// which licenses counting transform_dropped on a failed forward. Without that promise a
// failure's drops would count once per attempt. When in doubt use Handoff:
// under-counting is the safe side.
//
// Who hands off (each verified against its failure path):
//
// - agent/promscrape: every chunk export and the health export. A failed chunk is never
//   re-sent; the next cycle scrapes afresh. Consumed.
// - agent/cumagg (Store.Export, which spanmetrics and servicegraph use): Render is
//   fresh pdata per export, and a retry renders new points. Consumed.
// - agent/otlpingest: the logs and metrics forwards. The sender's retry is decoded
//   afresh, but it is the same records, so NOT Consumed.
// - internal/metrics (the Registry and DynamicMetricSet): marked at the call sites in
//   cmd/kubescrape-agent, because the package cannot import this one. Both render fresh
//   pdata per export. The Registry's marks are Consumed; the set's are NOT, because the
//   samples it retains (never the pdata) come back as the SAME points.
// - agent/cgroupstats: marked at the agent's call sites. A failed export's windows are
//   already reset and are counted lost. Consumed. It does read the payload's resource
//   count back for that counter, so under an in-place script it counts the survivors.
//
// Who must NOT hand off, and keeps the copy:
//
// - agent/tailbuffer: its retries re-send the SAME payload.
// - agent/journald, agent/events, agent/azurediag: logchain.Pending re-exports the SAME
//   payload across attempts.
// - agent/tailer: its retry loop re-sends the same batch. Instead it transforms each
//   batch once itself (Wrapper.TransformLogs) and exports through Wrapper.Inner().

import "context"

type handoffKey struct{}

// Handoff marks ctx as carrying a payload its caller relinquishes: after the export
// call returns, success or failure, the caller neither re-sends the object's contents
// nor reads them back. The Wrapper then runs the script IN PLACE. See the top of this
// file for who may mark.
func Handoff(ctx context.Context) context.Context {
	if HandedOff(ctx) {
		return ctx
	}
	return context.WithValue(ctx, handoffKey{}, true)
}

// HandedOff reports whether ctx was marked by Handoff or Consumed.
func HandedOff(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	v, _ := ctx.Value(handoffKey{}).(bool)
	return v
}

type consumedKey struct{}

// Consumed is Handoff plus a promise about the RECORDS: no retry offers them to the
// script again, because the attempt consumed their source or the next one renders NEW
// points. The Wrapper then counts a failed forward's drops, which would otherwise be
// counted nowhere.
func Consumed(ctx context.Context) context.Context {
	ctx = Handoff(ctx)
	if IsConsumed(ctx) {
		return ctx
	}
	return context.WithValue(ctx, consumedKey{}, true)
}

func IsConsumed(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	v, _ := ctx.Value(consumedKey{}).(bool)
	return v
}
