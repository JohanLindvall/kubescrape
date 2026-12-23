// SPDX-License-Identifier: MIT

// Package testsupport holds helpers that the tests of several packages share.
// Import it only from tests.
package testsupport

import (
	"bytes"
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
