// SPDX-License-Identifier: MIT

package obs

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/pprof"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/JohanLindvall/kubescrape/internal/metrics"
)

// RuntimeHandler serves the Go runtime and process metrics (go_*, process_*) and,
// when internal is true, the kubescrape_* Registry metrics.
//
// Callers pass internal exactly when the OTLP self-metrics push is off
// (-self-metrics-interval=0), so the two paths never both deliver. The runtime
// metrics are never pushed over OTLP.
func RuntimeHandler(internal bool) http.Handler {
	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewGoCollector())
	reg.MustRegister(collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	if internal {
		reg.MustRegister(registryCollector{reg: Registry})
	}
	return promhttp.HandlerFor(reg, promhttp.HandlerOpts{})
}

// registryCollector bridges a Registry onto a Prometheus scrape as const metrics,
// via Registry.Dump. It is an unchecked collector: the label sets are data-driven,
// so there is nothing to Describe. reg is a field so tests can use a private
// registry.
type registryCollector struct{ reg *metrics.Registry }

func (registryCollector) Describe(chan<- *prometheus.Desc) {}

func (c registryCollector) Collect(ch chan<- prometheus.Metric) {
	for _, s := range c.reg.Dump() {
		for _, p := range s.Points {
			names := make([]string, 0, len(p.Labels))
			values := make([]string, 0, len(p.Labels))
			for _, kv := range p.Labels {
				names = append(names, kv[0])
				values = append(values, kv[1])
			}
			desc := prometheus.NewDesc(s.Name, s.Desc, names, nil)
			var m prometheus.Metric
			var err error
			switch s.Kind {
			case metrics.CounterType:
				m, err = prometheus.NewConstMetric(desc, prometheus.CounterValue, p.Value, values...)
			case metrics.GaugeType:
				m, err = prometheus.NewConstMetric(desc, prometheus.GaugeValue, p.Value, values...)
			case metrics.HistogramType:
				buckets := make(map[float64]uint64, len(s.Bounds))
				for i, b := range s.Bounds {
					buckets[b] = p.Buckets[i]
				}
				m, err = prometheus.NewConstHistogram(desc, p.Count, p.Sum, buckets, values...)
			default:
				// Dump reports only the three kinds above, so this is a new kind that
				// has no case here.
				err = fmt.Errorf("no Prometheus mapping for series kind %q", s.Kind)
			}
			if err != nil {
				// Count the refusal: this can be the only delivery path, where a
				// missing point is a series every alert silently stops matching. It
				// is reachable: a label value from an operator-supplied string (a
				// gate named after a flag value) may not be valid UTF-8.
				c.reg.NoteSkippedPoint(s.Name, err)
				continue
			}
			ch <- m
		}
	}
}

// ServeMetrics starts a dedicated HTTP listener serving RuntimeHandler on /metrics.
// The caller must call the returned func to shut it down; it takes no context
// deliberately (see stopper). An empty addr disables it.
func ServeMetrics(addr string, internal bool, log *slog.Logger) (func(), error) {
	if addr == "" {
		return func() {}, nil
	}
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", RuntimeHandler(internal))
	srv := newServer(addr, mux)
	srv.WriteTimeout = 30 * time.Second
	return serve(srv, "metrics", "/metrics", log)
}

// newServer returns a server with every timeout but WriteTimeout, which would cut a
// long pprof profile?seconds=N short. Bounded because every pod can reach these
// ports, and a client that never finishes or closes holds a file descriptor the
// tailer needs.
func newServer(addr string, h http.Handler) *http.Server {
	return &http.Server{
		Addr:              addr,
		Handler:           h,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		IdleTimeout:       120 * time.Second,
	}
}

// serve binds srv.Addr and serves srv on it in the background, returning its
// stopper. The bind is synchronous so that its failure reaches the caller: with the
// OTLP push off, this port is the only delivery path for kubescrape_* metrics.
func serve(srv *http.Server, name, path string, log *slog.Logger) (func(), error) {
	ln, err := net.Listen("tcp", srv.Addr)
	if err != nil {
		return func() {}, fmt.Errorf("%s endpoint %s: %w", name, srv.Addr, err)
	}
	served := make(chan struct{})
	go func() {
		defer close(served)
		log.Info(name+" endpoint started", "addr", srv.Addr, "path", path)
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error(name+" endpoint failed", "addr", srv.Addr, "error", err)
		}
	}()
	return stopper(srv, served), nil
}

// ListenerShutdownTimeout bounds each ServeMetrics/ServePprof stopper's Shutdown.
// Both binaries run those after their own shutdown sequence, so it counts towards
// the termination grace budget they are tested against.
const ListenerShutdownTimeout = 5 * time.Second

// stopper returns an idempotent shutdown func for srv, which is its only shutdown.
// It waits for served, closed once Serve has returned: Shutdown misses a listener
// Serve has not registered yet, and a second Close here could return before Serve's
// own has finished.
//
// It must not be tied to the process signal context: that ends when shutdown
// starts, and the diagnostic listeners must stay up to observe the shutdown.
func stopper(srv *http.Server, served <-chan struct{}) func() {
	return sync.OnceFunc(func() {
		sctx, cancel := context.WithTimeout(context.Background(), ListenerShutdownTimeout)
		defer cancel()
		_ = srv.Shutdown(sctx)
		<-served
	})
}

// ServePprof starts a dedicated HTTP listener serving net/http/pprof under
// /debug/pprof. The caller must call the returned func to shut it down (see
// stopper). An empty addr disables it.
//
// It has its own port because profiles expose goroutine stacks and heap contents,
// so an operator can firewall it or bind it to localhost.
func ServePprof(addr string, log *slog.Logger) (func(), error) {
	if addr == "" {
		return func() {}, nil
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /debug/pprof/", pprof.Index)
	mux.HandleFunc("GET /debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("GET /debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("GET /debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("GET /debug/pprof/trace", pprof.Trace)
	return serve(newServer(addr, mux), "pprof", "/debug/pprof/", log)
}
