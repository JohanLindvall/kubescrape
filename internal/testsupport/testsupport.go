// SPDX-License-Identifier: MIT

// Package testsupport holds helpers that the tests of several packages share.
// Import it only from tests.
package testsupport

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net"
	"sync"
	"testing"
	"time"
)

// waitLimit is reached only on failure. A test whose property is a delay must
// assert that delay itself, in a synctest bubble.
const waitLimit = 30 * time.Second

// WaitFor polls cond until it holds and fails the test if it never does.
func WaitFor(t testing.TB, what string, cond func() bool) {
	t.Helper()
	if !poll(cond) {
		t.Fatalf("timed out waiting for %s", what)
	}
}

func poll(cond func() bool) bool {
	deadline := time.Now().Add(waitLimit)
	for !cond() {
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(2 * time.Millisecond)
	}
	return true
}

// usedAddrs holds the addresses FreeAddr has given to tests that are still running.
var usedAddrs sync.Map

// FreeAddr returns a loopback address where nothing listens, for code that binds its
// own address or must find nobody there. No other running test of this process gets the
// same one. The host is random so that another process is unlikely to take the port.
// Where only 127.0.0.1 is configured, as on macOS, that is more likely.
func FreeAddr(t testing.TB) string {
	t.Helper()
	octet := func() int { return 1 + rand.IntN(254) }
	for {
		ln, err := net.Listen("tcp", fmt.Sprintf("127.%d.%d.%d:0", octet(), octet(), octet()))
		if err != nil {
			ln, err = net.Listen("tcp", "127.0.0.1:0")
		}
		if err != nil {
			t.Fatal(err)
		}
		// Held until the return, so that a used address is not offered again.
		defer func() { _ = ln.Close() }()
		addr := ln.Addr().String()
		if _, used := usedAddrs.LoadOrStore(addr, nil); !used {
			t.Cleanup(func() { usedAddrs.Delete(addr) })
			return addr
		}
	}
}

// LogBuffer is a log destination that other goroutines may write while the test
// reads it. The zero value is ready to use.
type LogBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *LogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *LogBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func (b *LogBuffer) Reset() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.buf.Reset()
}

// WaitFor polls until cond holds for the output and returns that output. A
// timeout fails the test with the output so far.
func (b *LogBuffer) WaitFor(t testing.TB, what string, cond func(string) bool) string {
	t.Helper()
	var out string
	if !poll(func() bool { out = b.String(); return cond(out) }) {
		t.Fatalf("timed out waiting for %s; log so far:\n%s", what, out)
	}
	return out
}

// LogRecords is a slog handler that keeps every record at or above Level.
type LogRecords struct {
	Level slog.Level

	mu      sync.Mutex
	records []slog.Record
}

func (h *LogRecords) Enabled(_ context.Context, l slog.Level) bool { return l >= h.Level }

func (h *LogRecords) Handle(_ context.Context, r slog.Record) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.records = append(h.records, r)
	return nil
}

// WithAttrs panics rather than keep records without attributes the test expects.
func (h *LogRecords) WithAttrs([]slog.Attr) slog.Handler {
	panic("LogRecords does not keep logger attributes")
}

func (h *LogRecords) WithGroup(string) slog.Handler { panic("LogRecords does not keep groups") }

// Take returns the records since the previous call.
func (h *LogRecords) Take() []slog.Record {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := h.records
	h.records = nil
	return out
}
