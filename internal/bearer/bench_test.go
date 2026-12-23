// SPDX-License-Identifier: MIT

package bearer

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/JohanLindvall/kubescrape/internal/testrace"
)

// Tokens() runs on every request to an authenticated receiver. Steady state means
// no re-read is due.
func BenchmarkTokensSteadyState(b *testing.B) {
	r := benchRotating(b)
	b.ReportAllocs()
	for b.Loop() {
		_ = r.Tokens()
	}
}

// Concurrent callers contend only on a brief r.mu hold: no file read or log write
// happens under it (logstall_test.go asserts that).
func BenchmarkTokensConcurrent(b *testing.B) {
	r := benchRotating(b)
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_ = r.Tokens()
		}
	})
}

func TestTokensAllocationBudget(t *testing.T) {
	if testrace.Enabled {
		t.Skip("the race detector changes escape analysis; an allocation ceiling means nothing under it")
	}
	r := benchRotating(t)
	// The one allocation is the returned accept set.
	if got := testing.AllocsPerRun(200, func() { _ = r.Tokens() }); got > 1 {
		t.Errorf("Tokens() allocates %v per call, want at most 1", got)
	}
}

func benchRotating(tb testing.TB) *Rotating {
	tb.Helper()
	path := filepath.Join(tb.TempDir(), "token")
	if err := os.WriteFile(path, []byte("a-token-value"), 0o600); err != nil {
		tb.Fatal(err)
	}
	// A frozen clock keeps every call in the steady state.
	r, err := NewRotating(path, nil, WithClock(newClock().now))
	if err != nil {
		tb.Fatal(err)
	}
	return r
}
