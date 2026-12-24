// SPDX-License-Identifier: MIT

package debugtap

// The HTTP half: GET /debug/otlp (the stream) and GET /debug/otlp/ui. The stream is
// every record the process exports, so the caller must gate both routes
// (cmd/kubescrape-agent's debugauth.go does); nothing in this package checks.

import (
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/config"
	"github.com/JohanLindvall/kubescrape/internal/logdedupe"
	"github.com/JohanLindvall/kubescrape/internal/peerip"
)

// Separate throttles, so that a flood of one condition cannot suppress another: who
// holds the slots and who is refused are read together. Pointers, because a
// Throttle holds an atomic and tests replace it.
var (
	streamRefusals = &logdedupe.Throttle{}
	streamAttaches = &logdedupe.Throttle{}
	// filterRefusals covers both filter ceilings, count and bytes.
	filterRefusals = &logdedupe.Throttle{}
)

const streamLogEvery = time.Minute

// ServeHTTP streams matching payloads as OTLP JSON Lines until the client
// disconnects.
//
// Query parameters:
//
//	signal  logs | metrics | traces — repeatable; default all three
//	attr    key=valueGlob — repeatable up to maxAttrFilters and up to
//	        maxAttrFilterBytes each, ANDed; both halves are path.Match globs
//	        over the RESOURCE attributes (attr=k8s.namespace.name=team-*)
//	sample  percentage of matching resources to keep, 0-100 (default 100)
func (t *Tap) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()

	sig := signal(0)
	for _, s := range q["signal"] {
		switch s {
		case "logs":
			sig |= sigLogs
		case "metrics":
			sig |= sigMetrics
		case "traces":
			sig |= sigTraces
		default:
			http.Error(w, fmt.Sprintf("unknown signal %q (logs|metrics|traces)", s), http.StatusBadRequest)
			return
		}
	}
	if sig == 0 {
		sig = sigAll
	}

	sample := 100.0
	if v := q.Get("sample"); v != "" {
		f, err := strconv.ParseFloat(v, 64)
		// ParseFloat accepts "NaN" and every comparison against it is false: the
		// stream would be silent, indistinguishable from no traffic.
		if err != nil || math.IsNaN(f) || f < 0 || f > 100 {
			http.Error(w, fmt.Sprintf("sample %q is not a percentage (0-100)", v), http.StatusBadRequest)
			return
		}
		sample = f
	}

	// Both ceilings are checked before anything parses the filters.
	if n := len(q["attr"]); n > maxAttrFilters {
		if filterRefusals.Allow(streamLogEvery) {
			slog.Warn("refusing a /debug/otlp stream: more resource-attribute filters than this endpoint "+
				"evaluates, and every filter is walked against every resource of every export on the "+
				"exporting goroutine; further refusals are throttled",
				"filters", n, "max", maxAttrFilters, "peer", peerip.ForLog(r.RemoteAddr))
		}
		http.Error(w, fmt.Sprintf("too many attr filters (%d; max %d) — they are ANDed, so narrow with fewer",
			n, maxAttrFilters), http.StatusBadRequest)
		return
	}
	var filters []attrFilter
	for _, a := range q["attr"] {
		// Log the length, never the glob: the caller chose those bytes.
		if len(a) > maxAttrFilterBytes {
			if filterRefusals.Allow(streamLogEvery) {
				slog.Warn("refusing a /debug/otlp stream: a resource-attribute filter is larger than this "+
					"endpoint matches with, and every glob is walked against every attribute of every "+
					"resource of every export on the exporting goroutine; further refusals are throttled",
					"bytes", len(a), "max", maxAttrFilterBytes, "peer", peerip.ForLog(r.RemoteAddr))
			}
			http.Error(w, fmt.Sprintf("attr filter is %d bytes (max %d) — each glob is matched against every "+
				"resource attribute of every export", len(a), maxAttrFilterBytes), http.StatusBadRequest)
			return
		}
		key, val, ok := strings.Cut(a, "=")
		if !ok || key == "" {
			http.Error(w, fmt.Sprintf("attr %q is not key=value", a), http.StatusBadRequest)
			return
		}
		// A malformed pattern never matches, which would stream silence
		// indistinguishable from no traffic.
		for _, g := range []string{key, val} {
			if err := config.Glob(g); err != nil {
				http.Error(w, fmt.Sprintf("attr %q: bad pattern %q: %v", a, g, err), http.StatusBadRequest)
				return
			}
		}
		filters = append(filters, newAttrFilter(key, val))
	}

	// Subscribe before the response header goes out, so a refusal can still
	// answer 503.
	sub, unsubscribe := t.subscribe(sig, filters, sample)
	if sub == nil {
		// The caller cannot see who holds the slots, so the line carries the
		// count and the oldest session's age.
		if streamRefusals.Allow(streamLogEvery) {
			oldest, streams := t.oldestStream()
			slog.Warn("refusing a /debug/otlp stream: every stream slot is taken, and each one costs a render "+
				"per export on the exporting goroutine; further refusals are throttled",
				"streams", streams, "max", maxSubscribers,
				"oldest", oldest.Round(time.Second), "peer", peerip.ForLog(r.RemoteAddr))
		}
		http.Error(w, fmt.Sprintf("too many debug streams (max %d); close one and retry", maxSubscribers),
			http.StatusServiceUnavailable)
		return
	}
	// Info, because an attached stream has a standing cost; throttled, because the
	// cap does not bound how often a client reconnects. Decided once, so that the
	// attach and detach lines are logged or suppressed together.
	started := time.Now()
	announced := streamAttaches.Allow(streamLogEvery)
	if announced {
		slog.Info("a /debug/otlp stream attached; it renders every matching payload on the exporting goroutine "+
			"until it disconnects; further attach/detach lines are throttled",
			"signal", sigNames(sig), "filters", len(filters), "sample", sample, "peer", peerip.ForLog(r.RemoteAddr))
	}
	defer func() {
		unsubscribe()
		if announced {
			slog.Info("a /debug/otlp stream detached",
				"signal", sigNames(sig), "wait", time.Since(started).Round(time.Millisecond),
				"dropped", sub.droppedAll.Load())
		}
	}()

	// The -listen server's WriteTimeout would kill this stream after 30s.
	rc := http.NewResponseController(w)
	_ = rc.SetWriteDeadline(time.Time{})
	_ = rc.SetReadDeadline(time.Time{})

	w.Header().Set("Content-Type", "application/x-ndjson")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	_, _ = fmt.Fprintf(w, "# streaming; signals=%s sample=%g%% filters=%d — one OTLP JSON payload per line\n",
		sigNames(sig), sample, len(filters))
	_ = rc.Flush()
	// Drops are also reported on a timer: a stream whose every payload is dropped
	// delivers nothing to report after.
	tick := time.NewTicker(t.reportEvery)
	defer tick.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case b := <-sub.ch:
			sub.queued.Add(int64(-len(b)))
			if _, err := w.Write(append(b, '\n')); err != nil {
				return
			}
			if err := rc.Flush(); err != nil {
				return
			}
			if !t.reportDrops(w, rc, sub) {
				return
			}
		case <-tick.C:
			if !t.reportDrops(w, rc, sub) {
				return
			}
		}
	}
}

// reportDrops tells the stream's reader about payloads it did not get since the
// last report, one line per cause, since the remedies differ. It reports false when
// the connection is gone.
func (t *Tap) reportDrops(w http.ResponseWriter, rc *http.ResponseController, sub *subscriber) bool {
	wrote := false
	if d := sub.dropped.Swap(0); d > 0 {
		if _, err := fmt.Fprintf(w, "# %d payload(s) dropped for this stream (slow reader)\n", d); err != nil {
			return false
		}
		wrote = true
	}
	if d := sub.oversized.Swap(0); d > 0 {
		if _, err := fmt.Fprintf(w, "# %d payload(s) rendered larger than this stream's whole queue budget (%d bytes) and were skipped; narrow the attr filters or the signal\n",
			d, t.queueBudget); err != nil {
			return false
		}
		wrote = true
	}
	if wrote {
		return rc.Flush() == nil
	}
	return true
}

func sigNames(s signal) string {
	var names []string
	if s&sigLogs != 0 {
		names = append(names, "logs")
	}
	if s&sigMetrics != 0 {
		names = append(names, "metrics")
	}
	if s&sigTraces != 0 {
		names = append(names, "traces")
	}
	return strings.Join(names, ",")
}

// ServeUI serves the built-in page. It must stay self-contained: it is usually
// reached through a port-forward from a machine that may have no route out, and it
// reads the node's telemetry.
func (t *Tap) ServeUI(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = w.Write([]byte(uiHTML))
}

const uiHTML = `<!doctype html>
<meta charset="utf-8">
<title>kubescrape OTLP debug</title>
<style>
  body { font: 14px/1.4 system-ui, sans-serif; margin: 1.5rem; max-width: 72rem; }
  fieldset { border: 1px solid #ccc; border-radius: 6px; margin-bottom: .75rem; }
  label { margin-right: 1rem; }
  input[type=text], input[type=number] { font: inherit; padding: .2rem .4rem; }
  #attrs { width: 28rem; }
  button { font: inherit; padding: .3rem 1rem; margin-right: .5rem; }
  #out { background: #111; color: #ddd; padding: .75rem; border-radius: 6px;
         min-height: 8rem; max-height: 34rem; overflow: auto;
         font: 12px/1.35 ui-monospace, monospace; white-space: pre-wrap;
         word-break: break-all; }
  #status { color: #666; margin-left: .5rem; }
</style>
<h1>OTLP debug stream</h1>
<p>Streams what this agent is exporting (post-transform), as OTLP JSON — the
on-demand counterpart of a collector debug exporter. Raw endpoint:
<code>GET /debug/otlp?signal=logs&amp;attr=k8s.namespace.name=team-*&amp;sample=10</code></p>
<fieldset><legend>Signals</legend>
  <label><input type="checkbox" id="sig-logs" checked> logs</label>
  <label><input type="checkbox" id="sig-metrics" checked> metrics</label>
  <label><input type="checkbox" id="sig-traces" checked> traces</label>
</fieldset>
<fieldset><legend>Resource attribute filters (key=value, one per line; * and ? are wildcards on both halves; ANDed; only scalar values match — a map, slice or bytes attribute never does)</legend>
  <textarea id="attrs" rows="3" placeholder="k8s.namespace.name=team-*&#10;service.name=checkout"></textarea>
</fieldset>
<fieldset><legend>Sample</legend>
  <label><input type="number" id="sample" min="0" max="100" step="1" value="100" style="width:5rem"> % of matching resources</label>
</fieldset>
<p>
  <button id="start">Start</button>
  <button id="stop" disabled>Stop</button>
  <button id="clear">Clear</button>
  <span id="status"></span>
</p>
<div id="out"></div>
<script>
"use strict";
let ctl = null, lines = 0;
const out = document.getElementById("out"), status = document.getElementById("status");
const startBtn = document.getElementById("start"), stopBtn = document.getElementById("stop");
function append(text) {
  out.appendChild(document.createTextNode(text));
  // Bound the DOM: keep roughly the last 500 lines.
  lines += (text.match(/\n/g) || []).length;
  while (lines > 500 && out.firstChild) {
    lines -= (out.firstChild.textContent.match(/\n/g) || []).length;
    out.removeChild(out.firstChild);
  }
  out.scrollTop = out.scrollHeight;
}
async function start() {
  const q = new URLSearchParams();
  for (const s of ["logs", "metrics", "traces"])
    if (document.getElementById("sig-" + s).checked) q.append("signal", s);
  // The endpoint reads no signal as all three.
  if (!q.has("signal")) { status.textContent = "select at least one signal"; return; }
  for (const line of document.getElementById("attrs").value.split("\n"))
    if (line.trim()) q.append("attr", line.trim());
  q.set("sample", document.getElementById("sample").value || "100");
  ctl = new AbortController();
  startBtn.disabled = true; stopBtn.disabled = false; status.textContent = "connecting…";
  try {
    const resp = await fetch("/debug/otlp?" + q, {signal: ctl.signal});
    if (!resp.ok) { append(await resp.text()); return; }
    status.textContent = "streaming";
    const reader = resp.body.getReader(), dec = new TextDecoder();
    for (;;) {
      const {done, value} = await reader.read();
      if (done) break;
      append(dec.decode(value, {stream: true}));
    }
  } catch (e) {
    if (e.name !== "AbortError") append("\n# " + e + "\n");
  } finally {
    startBtn.disabled = false; stopBtn.disabled = true; status.textContent = "stopped";
    ctl = null;
  }
}
document.getElementById("start").onclick = start;
document.getElementById("stop").onclick = () => ctl && ctl.abort();
document.getElementById("clear").onclick = () => { out.textContent = ""; lines = 0; };
</script>
`
