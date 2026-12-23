// SPDX-License-Identifier: MIT

package cli

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"k8s.io/klog/v2"
)

// newLogger builds the process logger from the -log-level flag value. A main calls
// SetupLogging instead: this alone leaves klog and grpclog writing their own
// formats into the same stream.
func newLogger(level string) (*slog.Logger, error) {
	var lvl slog.Level
	if err := lvl.UnmarshalText([]byte(level)); err != nil {
		return nil, fmt.Errorf("log level %q: %w", level, err)
	}
	return slog.New(NewLogfmtHandler(os.Stderr, lvl)), nil
}

// SetupLogging builds the process logger from -log-level and routes every other
// logger in the process into it, so that everything on stderr is logfmt. Call it
// before anything else in run() (see setGRPCLogger).
func SetupLogging(level string) (*slog.Logger, error) {
	log, err := newLogger(level)
	if err != nil {
		return nil, err
	}
	slog.SetDefault(log)
	// SetDefault also routes the stdlib log package here, at Info. What arrives is
	// net/http's reports, such as a recovered handler panic, which deserve Warn. Not
	// Error: a scrape target can trigger some of them.
	slog.SetLogLoggerLevel(slog.LevelWarn)
	klog.SetSlogLogger(log)
	setGRPCLogger(log)
	return log, nil
}

// NewLogfmtHandler is the one handler both binaries log through: slog.TextHandler
// plus safe keys. TextHandler quotes a key holding a space or '=', and a logfmt
// reader then sees one attribute as two wrong pairs, so such bytes become '_'.
// logfmt_test.go holds the round trip against this repo's own parser.
//
// Keys arrive through four doors. ReplaceAttr covers ordinary ones but is never
// called for a group, whose name becomes a key prefix: hence WithGroup, WithAttrs
// and Handle, the latter two at every depth and including a LogValuer that
// resolves to a group.
//
// Known residual: a control byte other than \n, \r and \t in a value is written as
// \x00, which the reader does not decode. The reference encoder does the same.
func NewLogfmtHandler(w io.Writer, level slog.Leveler) slog.Handler {
	return logfmtHandler{slog.NewTextHandler(w, &slog.HandlerOptions{
		Level:       level,
		ReplaceAttr: safeKeyAttr,
	})}
}

// logfmtHandler is slog.TextHandler plus the key guarantee.
type logfmtHandler struct{ slog.Handler }

// WithAttrs sanitizes group names among the attrs a logger carries. The caller's
// slice is never modified.
func (h logfmtHandler) WithAttrs(as []slog.Attr) slog.Handler {
	for _, a := range as {
		if !hasUnsafeGroupName(a) {
			continue
		}
		out := make([]slog.Attr, len(as))
		for i, a := range as {
			out[i] = safeGroupNames(a)
		}
		as = out
		break
	}
	return logfmtHandler{h.Handler.WithAttrs(as)}
}

// WithGroup sanitizes the group name. An empty one returns the receiver, as the
// slog.Handler contract requires.
func (h logfmtHandler) WithGroup(name string) slog.Handler {
	if name == "" {
		return h
	}
	return logfmtHandler{h.Handler.WithGroup(safeKey(name))}
}

// Handle sanitizes the group names of a record's own attrs, rebuilding the record
// only when one needs it.
func (h logfmtHandler) Handle(ctx context.Context, r slog.Record) error {
	unsafe := false
	r.Attrs(func(a slog.Attr) bool {
		if hasUnsafeGroupName(a) {
			unsafe = true
			return false
		}
		return true
	})
	if !unsafe {
		return h.Handler.Handle(ctx, r)
	}
	out := slog.NewRecord(r.Time, r.Level, r.Message, r.PC)
	r.Attrs(func(a slog.Attr) bool {
		out.AddAttrs(safeGroupNames(a))
		return true
	})
	return h.Handler.Handle(ctx, out)
}

// hasUnsafeGroupName reports whether a needs the rebuild: a group with an unsafe
// name at any depth, or a LogValuer. The latter is not resolved here, or LogValue
// would run twice per record. An empty group name is safe: slog inlines it.
func hasUnsafeGroupName(a slog.Attr) bool {
	switch a.Value.Kind() {
	case slog.KindLogValuer:
		return true
	case slog.KindGroup:
	default:
		return false
	}
	if a.Key != "" && safeKey(a.Key) != a.Key {
		return true
	}
	return slices.ContainsFunc(a.Value.Group(), hasUnsafeGroupName)
}

// safeGroupNames rewrites unsafe group names and resolves LogValuers at every
// depth. It returns the resolved value, so LogValue runs once. An empty group name
// stays empty, so slog still inlines the group.
func safeGroupNames(a slog.Attr) slog.Attr {
	v := a.Value.Resolve()
	if v.Kind() != slog.KindGroup {
		return slog.Attr{Key: a.Key, Value: v}
	}
	src := v.Group()
	dst := make([]slog.Attr, len(src))
	for i, sub := range src {
		dst[i] = safeGroupNames(sub)
	}
	key := a.Key
	if key != "" {
		key = safeKey(key)
	}
	return slog.Attr{Key: key, Value: slog.GroupValue(dst...)}
}

// safeKeyAttr is the ReplaceAttr hook. The zero Attr must keep its empty key, or
// TextHandler prints it instead of dropping it.
//
// A top-level `err` becomes `error`: client-go's errors arrive under it through
// klog and logr, and `error=` must find every failure.
func safeKeyAttr(groups []string, a slog.Attr) slog.Attr {
	if a.Key == "" && a.Value.Equal(slog.Value{}) {
		return a
	}
	if a.Key == dependencyErrKey && len(groups) == 0 {
		a.Key = "error"
		return a
	}
	a.Key = safeKey(a.Key)
	return a
}

// dependencyErrKey is the error key logr, and so client-go, writes.
const dependencyErrKey = "err"

// emptyKey replaces an empty key on a real value, since "=v" is not logfmt.
const emptyKey = "_"

// safeKey replaces every rune TextHandler would quote in a key with '_'. Printable
// non-ASCII is kept: it parses fine.
func safeKey(k string) string {
	if k == "" {
		return emptyKey
	}
	if !strings.ContainsFunc(k, unsafeKeyRune) {
		return k
	}
	return strings.Map(func(r rune) rune {
		if unsafeKeyRune(r) {
			return '_'
		}
		return r
	}, k)
}

// unsafeKeyRune mirrors log/slog's needsQuoting for a single rune. Invalid UTF-8
// arrives as utf8.RuneError.
func unsafeKeyRune(r rune) bool {
	if r < utf8.RuneSelf {
		return r <= ' ' || r == '=' || r == '"' || r == 0x7f
	}
	return r == utf8.RuneError || unicode.IsSpace(r) || !unicode.IsPrint(r)
}
