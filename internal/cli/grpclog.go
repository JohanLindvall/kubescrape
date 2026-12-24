// SPDX-License-Identifier: MIT

package cli

// Routes grpc-go's logger, which otherwise writes its own format to stderr, into
// the process logger.

import (
	"context"
	"fmt"
	"log/slog"
	"runtime"
	"strings"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/clip"

	"google.golang.org/grpc/grpclog"
)

// maxGRPCVerbosity is the highest V level rendered at -log-level=debug. Above it
// is grpc's per-RPC, per-frame chatter.
const maxGRPCVerbosity = 2

// maxGRPCMessageBytes bounds one grpc message in a log record. Some embed bytes
// from the wire, such as a header value, so the sender chooses their size.
const maxGRPCMessageBytes = 2 << 10

// clipMessage cuts a rendered grpc message to maxGRPCMessageBytes, on a rune
// boundary, and marks it with the original length.
func clipMessage(s string) string {
	if len(s) <= maxGRPCMessageBytes {
		return s
	}
	return fmt.Sprintf("%s… (grpc message clipped; %d bytes)", clip.Runes(s, maxGRPCMessageBytes), len(s))
}

// grpcLogger adapts grpc's LoggerV2 onto an *slog.Logger. Error and Fatal map to
// Error; Info, which reports every channel state transition, maps to Debug.
//
// Warning must map to Debug, not Warn. grpc logs a metadata header it cannot decode
// at Warning, name and value verbatim, for any client of the unauthenticated
// listeners: at Warn a peer could flood the log or put a credential in it.
// Throttling would not stop the credential. At the default level grpc drops its
// own warnings too, so nothing is lost.
//
// Fatal must not exit: grpclog calls os.Exit itself after the logger returns.
type grpcLogger struct{ log *slog.Logger }

func (g grpcLogger) enabled(l slog.Level) bool {
	return g.log.Enabled(context.Background(), l)
}

// emit logs one message for the method that called it, which becomes the record's
// source. It renders only when the level is enabled. grpc has usually rendered the
// message already, so what bounds that cost is the servers' header limit
// (otlpingest.MaxHeaderListSizeOption).
func (g grpcLogger) emit(l slog.Level, render func(...any) string, args []any) {
	if !g.enabled(l) {
		return
	}
	var pc [1]uintptr
	runtime.Callers(2, pc[:]) // skips Callers and emit
	r := slog.NewRecord(time.Now(), l, clipMessage(render(args...)), pc[0])
	_ = g.log.Handler().Handle(context.Background(), r)
}

func (g grpcLogger) Info(args ...any)   { g.emit(slog.LevelDebug, fmt.Sprint, args) }
func (g grpcLogger) Infoln(args ...any) { g.emit(slog.LevelDebug, sprintln, args) }
func (g grpcLogger) Infof(format string, args ...any) {
	g.emit(slog.LevelDebug, sprintf(format), args)
}

func (g grpcLogger) Warning(args ...any)   { g.emit(slog.LevelDebug, fmt.Sprint, args) }
func (g grpcLogger) Warningln(args ...any) { g.emit(slog.LevelDebug, sprintln, args) }
func (g grpcLogger) Warningf(format string, args ...any) {
	g.emit(slog.LevelDebug, sprintf(format), args)
}

func (g grpcLogger) Error(args ...any)   { g.emit(slog.LevelError, fmt.Sprint, args) }
func (g grpcLogger) Errorln(args ...any) { g.emit(slog.LevelError, sprintln, args) }
func (g grpcLogger) Errorf(format string, args ...any) {
	g.emit(slog.LevelError, sprintf(format), args)
}

func (g grpcLogger) Fatal(args ...any)   { g.emit(slog.LevelError, fmt.Sprint, args) }
func (g grpcLogger) Fatalln(args ...any) { g.emit(slog.LevelError, sprintln, args) }
func (g grpcLogger) Fatalf(format string, args ...any) {
	g.emit(slog.LevelError, sprintf(format), args)
}

// V answers grpc's `if logger.V(n)` guards, so verbose sites are not formatted when
// nothing would print them.
func (g grpcLogger) V(l int) bool {
	if l > maxGRPCVerbosity {
		return false
	}
	return g.enabled(slog.LevelDebug)
}

// sprintln is fmt.Sprintln without the trailing newline, which would be escaped
// into the record.
func sprintln(args ...any) string {
	return strings.TrimSuffix(fmt.Sprintln(args...), "\n")
}

// sprintf is fmt.Sprintf with its format bound.
func sprintf(format string) func(...any) string {
	return func(args ...any) string { return fmt.Sprintf(format, args...) }
}

// setGRPCLogger routes grpc-go's package-level logger into log. SetLoggerV2 writes
// a global without a lock, so it must run before any gRPC client or listener
// exists.
func setGRPCLogger(log *slog.Logger) {
	grpclog.SetLoggerV2(grpcLogger{log})
}
