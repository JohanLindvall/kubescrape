// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/agent/promscrape"
	"github.com/JohanLindvall/kubescrape/internal/agent/tailer"
)

// debugMux is the -listen routing table. Separate from the server so that tests
// drive the real registrations, gates included.
func (p *pipelines) debugMux(guard *debugGuard, tl *tailer.Tailer, sc *promscrape.Scraper) *http.ServeMux {
	mux := http.NewServeMux()
	// Appended beside each registration, so it lists only what is served.
	links := []debugLink{
		{"/healthz", "/healthz", "liveness (static ok)"},
		{"/readyz", "/readyz", "readiness; pending gates in the body"},
	}
	ok := func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	}
	mux.HandleFunc("GET /healthz", ok)
	// A rolling update advances on this. The body names the pending gates, so a
	// stuck rollout is diagnosable from the probe alone.
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		if pending := p.ready.pending(); len(pending) > 0 {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = fmt.Fprintf(w, "not ready: %s\n", strings.Join(pending, ", "))
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	if tl != nil {
		mux.HandleFunc("GET /debug/tailer", guard.protect(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			enc := json.NewEncoder(w)
			enc.SetIndent("", "  ")
			_ = enc.Encode(tl.Status())
		}))
		links = append(links, debugLink{"/debug/tailer", "/debug/tailer",
			"per-file tail positions and lag (largest first), rate-limit state, malformed pod annotations"})
	}
	if sc != nil {
		mux.HandleFunc("GET /debug/targets", func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			enc := json.NewEncoder(w)
			enc.SetIndent("", "  ")
			_ = enc.Encode(sc.Status())
		})
		links = append(links, debugLink{"/debug/targets", "/debug/targets",
			"per-target last scrape outcomes, failures first, pending targets included"})
	}
	mux.HandleFunc("GET /debug/otlp", guard.protect(p.debugTap.ServeHTTP))
	mux.HandleFunc("GET /debug/otlp/ui", guard.protect(p.debugTap.ServeUI))
	links = append(links,
		debugLink{"/debug/otlp/ui", "/debug/otlp/ui",
			"live OTLP debug stream (UI): what this agent is exporting, filtered and sampled"},
		debugLink{"/debug/otlp?sample=100", "/debug/otlp",
			"the raw stream (curl -N): signal=logs|metrics|traces, attr=key=value globs, sample=pct"})
	if p.transforms != nil {
		// Shows which nodes have converged after a reload.
		mux.HandleFunc("GET /debug/transforms", func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]string{"hash": p.transforms.Active().Hash})
		})
		links = append(links, debugLink{"/debug/transforms", "/debug/transforms",
			"active transform program hash (per-node convergence after a reload)"})
	}
	var notes []string
	if *metricsListen != "" {
		notes = append(notes, "Prometheus metrics are on their own port: "+*metricsListen+" /metrics.")
	}
	if *pprofListen != "" {
		notes = append(notes, "pprof profiles are on their own port: "+*pprofListen+" /debug/pprof/.")
	}
	// Names the key that opens the gated surfaces: without this the refusal is
	// a bare 403 in a browser tab.
	if guard.authenticated() {
		notes = append(notes, "/debug/otlp, /debug/otlp/ui and /debug/tailer stream this node's exported "+
			"telemetry: they are served to a local connection (kubectl port-forward) or to a request carrying "+
			"the -debug-token-file bearer token.")
	} else {
		notes = append(notes, "/debug/otlp, /debug/otlp/ui and /debug/tailer stream this node's exported "+
			"telemetry: they are served ONLY to a local connection (kubectl port-forward, or a container in "+
			"this pod). Set -debug-token-file to read them from elsewhere with a bearer token.")
	}
	home := debugHome(links, notes)
	mux.HandleFunc("GET /debug", home)
	mux.HandleFunc("GET /debug/{$}", home)
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/debug", http.StatusTemporaryRedirect)
	})
	return mux
}

// debugShutdownGrace is how long the requests under way get when the agent stops.
const debugShutdownGrace = 5 * time.Second

// startDebugServer serves /healthz, /readyz and the /debug endpoints on
// -listen. It stops with the producers, so that a request under way is still answered
// and /readyz refuses connections as soon as the agent is stopping.
//
// guard is nil exactly when -listen is empty. run() must build it before any
// pipeline starts, because its token read is fatal.
func (p *pipelines) startDebugServer(guard *debugGuard, tl *tailer.Tailer, sc *promscrape.Scraper) {
	if *listen == "" {
		return
	}
	mux := p.debugMux(guard, tl, sc)
	// Tight timeouts are safe: every handler answers from memory.
	srv := &http.Server{
		Addr:              *listen,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       120 * time.Second,
	}
	p.spawn("health/debug server", func(ctx context.Context) {
		// Ends the debug streams, which Shutdown would wait for.
		srv.BaseContext = func(net.Listener) context.Context { return ctx }
		served := make(chan struct{})
		go func() {
			defer close(served)
			if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				// Fatal: without this port /readyz never passes, and exiting shows the
				// bind error instead of a probe timeout.
				p.lc.Fail("health/debug server", err)
			}
		}()
		<-ctx.Done()
		// WithoutCancel, not Background: the context's values must survive.
		shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), debugShutdownGrace)
		defer cancel()
		if err := srv.Shutdown(shutdownCtx); err != nil {
			// A handler still running here is cut without a response at exit.
			p.log.Warn("health/debug server did not shut down cleanly", "error", err, "addr", *listen)
		}
		<-served
	})
	access := "local-only"
	if guard.authenticated() {
		access = "token"
	}
	p.log.Info("health/debug server started", "addr", *listen, "debugAccess", access)
}
