// SPDX-License-Identifier: MIT

package bearer

import (
	"bytes"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// gateWriter blocks on the record containing needle and passes everything else
// through, like a stderr pipe that nothing drains.
type gateWriter struct {
	needle  string
	started chan struct{}
	release chan struct{}
	once    sync.Once

	mu  sync.Mutex
	buf bytes.Buffer
}

func newGate(needle string) *gateWriter {
	return &gateWriter{needle: needle, started: make(chan struct{}), release: make(chan struct{})}
}

func (w *gateWriter) Write(p []byte) (int, error) {
	if strings.Contains(string(p), w.needle) {
		w.once.Do(func() { close(w.started) })
		<-w.release
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.Write(p)
}

func (w *gateWriter) String() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.String()
}

// Reporting a re-read's outcome under r.mu would park every concurrent auth check
// behind a stalled log write. All three records a re-read can produce are covered.
//
// The refresh's own goroutine writes them, so the test polls for the record after
// releasing the writer.
func TestTokensDoesNotHoldTheLockAcrossALogWrite(t *testing.T) {
	cases := []struct {
		name   string
		needle string
		// arm puts the Rotating in the state whose next Tokens() emits the gated
		// record.
		arm func(t *testing.T, r *Rotating, c *clock, path string)
	}{
		{
			name:   "rotation",
			needle: "rotated",
			arm: func(t *testing.T, r *Rotating, c *clock, path string) {
				if err := os.WriteFile(path, []byte("second"), 0o600); err != nil {
					t.Fatal(err)
				}
				c.advance(2 * DefaultRefreshInterval)
			},
		},
		{
			name:   "read failure",
			needle: "failed",
			arm: func(t *testing.T, r *Rotating, c *clock, path string) {
				if err := os.Remove(path); err != nil {
					t.Fatal(err)
				}
				c.advance(2 * DefaultRefreshInterval)
			},
		},
		{
			name:   "recovery",
			needle: "succeeded again",
			arm: func(t *testing.T, r *Rotating, c *clock, path string) {
				t.Helper()
				if err := os.Remove(path); err != nil {
					t.Fatal(err)
				}
				c.advance(2 * DefaultRefreshInterval)
				_ = r.Tokens() // fails; its Warn is not gated
				// Restore the SAME contents, so recovery is the only record.
				if err := os.WriteFile(path, []byte("first"), 0o600); err != nil {
					t.Fatal(err)
				}
				c.advance(2 * DefaultReadInterval) // a failed read backs off
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "token")
			if err := os.WriteFile(path, []byte("first"), 0o600); err != nil {
				t.Fatal(err)
			}
			gate := newGate(tc.needle)
			log := slog.New(slog.NewTextHandler(gate, &slog.HandlerOptions{Level: slog.LevelDebug}))
			c := newClock()
			r, err := NewRotating(path, log, WithClock(c.now))
			if err != nil {
				t.Fatal(err)
			}
			tc.arm(t, r, c, path)

			stuck := make(chan struct{})
			go func() {
				defer close(stuck)
				_ = r.Tokens()
			}()
			select {
			case <-gate.started:
			case <-time.After(5 * time.Second):
				t.Fatal("the gated log record was never written; the arm did not reach it")
			}

			// With the log write parked, any other caller must still be answered.
			answered := make(chan []string, 1)
			go func() { answered <- r.Tokens() }()
			select {
			case got := <-answered:
				if len(got) == 0 || got[0] == "" {
					t.Errorf("Tokens() = %v while a log write is stalled; want the accept set", got)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("Tokens() blocked behind a stalled log write: r.mu is held across the slog call, " +
					"so every authenticated request serialises behind the node's log writer")
			}

			// The record must still be written, only outside the critical section.
			close(gate.release)
			select {
			case <-stuck:
			case <-time.After(5 * time.Second):
				t.Fatal("the logging Tokens() never returned after the writer was released")
			}
			for deadline := time.Now().Add(5 * time.Second); !strings.Contains(gate.String(), tc.needle); {
				if time.Now().After(deadline) {
					t.Fatalf("the %s record never reached the log; got:\n%s", tc.name, gate.String())
				}
				time.Sleep(time.Millisecond)
			}
		})
	}
}
