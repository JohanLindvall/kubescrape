// SPDX-License-Identifier: MIT

package otlpingest

// What Server and InternalReceiver share: the guards every OTLP listener needs, and
// the run/shutdown skeleton. The HTTP body cap and nesting guard are bodyReader's.

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/keepalive"
)

// keepaliveOption is the gRPC server keepalive policy of every kubescrape OTLP
// receiver. MaxConnectionIdle does not reap a connection with an open stream, which
// is why both receivers limit how long an upload may take; the age bounds limit what
// a peer can accumulate on one socket.
//
// An upload longer than the 30s grace can be cut when its connection ages out. It
// was never acked, so the sender retries it. The grace is not derived from
// reserveWindowFor, which exceeds it above ~12 MiB messages, because
// InternalReceiver shares this option and allows an upload far less.
func keepaliveOption() grpc.ServerOption {
	return grpc.KeepaliveParams(keepalive.ServerParameters{
		MaxConnectionIdle:     120 * time.Second,
		MaxConnectionAge:      30 * time.Minute,
		MaxConnectionAgeGrace: 30 * time.Second,
	})
}

// maxHeaderListBytes bounds one request's header block on both transports, whose
// defaults are 16 MiB (gRPC) and 1 MiB (HTTP). Headers are decoded before any
// application code or budget on listeners that are unauthenticated. 64 KiB is many
// times what any OTLP sender writes.
const maxHeaderListBytes = 64 << 10

// newPushGRPCServer returns a gRPC server with the guards every OTLP receiver needs.
// opts are the caller's own admission.
//
// maxStreams is per connection and connections are not capped, so neither it nor
// maxRecv is a server-wide bound.
func newPushGRPCServer(maxRecv int, maxStreams uint32, codec *depthGuardCodec, opts ...grpc.ServerOption) *grpc.Server {
	return grpc.NewServer(append([]grpc.ServerOption{
		keepaliveOption(),
		grpc.MaxRecvMsgSize(maxRecv),
		// grpc-go decodes the header block before a tap runs, so no admission or
		// authentication covers it.
		grpc.MaxHeaderListSize(maxHeaderListBytes),
		grpc.MaxConcurrentStreams(maxStreams),
		// Nesting costs stack that the message size does not bound, and the decode
		// runs before any interceptor.
		grpc.ForceServerCodecV2(codec),
	}, opts...)...)
}

// httpShutdownGrace bounds the shutdown of both transports: how long in-flight
// pushes get before Run force-closes their connections. Without the force-close a
// straggling push could be acked after the rest of the process has flushed and
// stopped.
const httpShutdownGrace = 5 * time.Second

// newPushHTTPServer returns the *http.Server shape for an OTLP/HTTP push listener.
// ReadTimeout covers the body, so 60s must fit a 16 MiB upload. WriteTimeout is
// omitted because its clock would race a slow but legal upload plus the forward.
//
// MaxHeaderBytes bounds the cost per connection, not in total: a parsed header
// costs ~3x its wire size while the body is read, charged to no budget, and the
// connection count is uncapped (docs/CONFIGURATION.md, Accepted security
// residuals).
func newPushHTTPServer(addr string, h http.Handler) *http.Server {
	fresh := &freshConns{conns: make(map[net.Conn]struct{})}
	srv := &http.Server{
		Addr:              addr,
		Handler:           h,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       60 * time.Second,
		IdleTimeout:       120 * time.Second,
		MaxHeaderBytes:    maxHeaderListBytes,
		ConnState:         fresh.state,
	}
	srv.RegisterOnShutdown(fresh.close)
	return srv
}

// freshConns tracks connections in StateNew, which http.Server.Shutdown treats as
// busy until they are over 5 seconds old. RegisterOnShutdown closes them when
// shutdown begins, so an unused connection cannot use up the grace. Connections
// that reach StateActive leave the set and still get the grace.
type freshConns struct {
	mu      sync.Mutex
	closing bool
	conns   map[net.Conn]struct{}
}

func (f *freshConns) state(c net.Conn, state http.ConnState) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if state != http.StateNew {
		delete(f.conns, c)
		return
	}
	if f.closing {
		_ = c.Close()
		return
	}
	f.conns[c] = struct{}{}
}

func (f *freshConns) close() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closing = true
	for c := range f.conns {
		_ = c.Close()
	}
	clear(f.conns)
}

// listeners runs an optional gRPC server and an optional HTTP server as one unit:
// both are bound before Ready fires, either failing takes the pair down, and both
// shut down when ctx is cancelled. With neither, Run is a no-op and Ready never
// fires.
type listeners struct {
	// Name prefixes log lines and errors ("otlp ingest", "service-graph
	// internal").
	Name   string
	Logger *slog.Logger // nil = slog.Default()

	// GRPC is served on GRPCAddr when non-nil.
	GRPC     *grpc.Server
	GRPCAddr string

	// HTTP is served on its own Addr when non-nil.
	HTTP *http.Server

	// Ready is called once every configured listener is bound. Readiness must not
	// answer before the port exists, or a rollout advances past a broken listener.
	Ready func()

	// shutdownGrace overrides httpShutdownGrace (tests only).
	shutdownGrace time.Duration
}

// Run serves until ctx is cancelled, then shuts both listeners down and returns
// nil. A runtime listener failure is returned; callers treat it as fatal.
func (l listeners) Run(ctx context.Context) error {
	log := l.Logger
	if log == nil {
		log = slog.Default()
	}
	errc := make(chan error, 2)
	started := 0

	if l.GRPC != nil {
		lis, err := net.Listen("tcp", l.GRPCAddr)
		if err != nil {
			return fmt.Errorf("%s gRPC listen %s: %w", l.Name, l.GRPCAddr, err)
		}
		started++
		go func() { errc <- l.GRPC.Serve(lis) }()
		log.Info(l.Name+" gRPC listening", "addr", l.GRPCAddr)
	}

	if l.HTTP != nil {
		// Not ListenAndServe: a bind failure must be known before Ready fires.
		lis, err := net.Listen("tcp", l.HTTP.Addr)
		if err != nil {
			if l.GRPC != nil {
				l.GRPC.Stop()
			}
			return fmt.Errorf("%s HTTP listen %s: %w", l.Name, l.HTTP.Addr, err)
		}
		started++
		go func() {
			if err := l.HTTP.Serve(lis); err != nil && !errors.Is(err, http.ErrServerClosed) {
				errc <- err
				return
			}
			errc <- nil
		}()
		log.Info(l.Name+" HTTP listening", "addr", l.HTTP.Addr)
	}

	if started == 0 {
		return nil
	}
	if l.Ready != nil {
		l.Ready()
	}

	var runErr error
	select {
	case <-ctx.Done():
	case err := <-errc:
		if err != nil {
			log.Error(l.Name+" listener failed", "error", err)
			runErr = fmt.Errorf("%s listener: %w", l.Name, err)
		}
	}
	l.shutdown(log)
	return runErr
}

// shutdown stops both listeners at once, under one grace. In sequence, the second
// would go on acking new pushes that the process' final flush no longer covers.
// Whatever is still in flight at the end is force-closed, and its sender retries.
func (l listeners) shutdown(log *slog.Logger) {
	grace := l.shutdownGrace
	if grace <= 0 {
		grace = httpShutdownGrace
	}
	sctx, cancel := context.WithTimeout(context.Background(), grace)
	defer cancel()

	var grpcDone chan struct{}
	if l.GRPC != nil {
		grpcDone = make(chan struct{})
		go func() {
			l.GRPC.GracefulStop()
			close(grpcDone)
		}()
	}
	if l.HTTP != nil {
		if err := l.HTTP.Shutdown(sctx); err != nil {
			// Shutdown never interrupts an active handler, so close its connection.
			// Warned about because the sender sees an unexplained transport failure.
			if errors.Is(err, context.DeadlineExceeded) {
				log.Warn(l.Name+": the HTTP listener still had pushes in flight when the shutdown grace expired; "+
					"their connections are closed and the senders will retry against the replacement pod",
					"addr", l.HTTP.Addr, "grace", grace, "error", err)
			} else {
				log.Warn(l.Name+": the HTTP listener failed to close cleanly during shutdown",
					"addr", l.HTTP.Addr, "error", err)
			}
			_ = l.HTTP.Close()
		}
	}
	if grpcDone != nil {
		select {
		case <-grpcDone:
		case <-sctx.Done():
			// Stop cancels the RPCs still running, which lets GracefulStop return.
			log.Warn(l.Name+": the gRPC listener still had pushes in flight when the shutdown grace expired; "+
				"their connections are closed and the senders will retry against the replacement pod",
				"addr", l.GRPCAddr, "grace", grace)
			l.GRPC.Stop()
			<-grpcDone
		}
	}
}
