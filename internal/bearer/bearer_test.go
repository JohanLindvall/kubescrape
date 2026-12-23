// SPDX-License-Identifier: MIT

package bearer

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

type clock struct {
	mu sync.Mutex
	t  time.Time
}

func newClock() *clock { return &clock{t: time.Date(2026, 8, 2, 12, 0, 0, 0, time.UTC)} }

func (c *clock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *clock) advance(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

func discard() *slog.Logger { return slog.New(slog.DiscardHandler) }

func write(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

// A token file that fails to re-read mid-rotation must keep serving the last good
// value: failing would fail exports and scrapes for a credential still held.
func TestFileKeepsLastGoodTokenAcrossAFailedReread(t *testing.T) {
	path := filepath.Join(t.TempDir(), "token")
	write(t, path, "  first\n")
	c := newClock()
	f := NewFile(path, discard(), WithClock(c.now))

	got, err := f.Token()
	if err != nil || got != "first" {
		t.Fatalf("Token = %q, %v; want first (whitespace trimmed)", got, err)
	}

	write(t, path, "second")
	if got, err := f.Token(); err != nil || got != "first" {
		t.Fatalf("within the read interval: Token = %q, %v; want the cached first", got, err)
	}
	c.advance(2 * DefaultReadInterval)
	if got, err := f.Token(); err != nil || got != "second" {
		t.Fatalf("after rotation: Token = %q, %v; want second", got, err)
	}

	// The swap window: the file is briefly gone. The token must survive it without
	// an error.
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	c.advance(2 * DefaultReadInterval)
	got, err = f.Token()
	if err != nil {
		t.Fatalf("a failed re-read returned an error (%v); the last good token must be served instead", err)
	}
	if got != "second" {
		t.Fatalf("after a failed re-read: Token = %q, want the last good token", got)
	}
}

// With no last good value the failure is the caller's, so a missing kubelet token
// file fails the scrape rather than sending it unauthenticated.
func TestFileWithNoGoodValueReportsTheError(t *testing.T) {
	f := NewFile(filepath.Join(t.TempDir(), "missing"), discard())
	if tok, err := f.Token(); err == nil {
		t.Fatalf("Token = %q, nil; an unreadable file with no cached value must be an error", tok)
	}
	if got := f.Get(); got != "" {
		t.Fatalf("Get = %q, want empty", got)
	}
}

func TestFileRejectsAnEmptyFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "token")
	for _, blank := range []string{"", "\n", "  \n\t"} {
		write(t, path, blank)
		if _, err := NewFile(path, discard()).Read(); err == nil {
			t.Errorf("blank token file %q must be an error", blank)
		}
	}
}

// The interval keeps a hot path (every kubelet scrape) off the filesystem, and must
// hold for failures too.
func TestFileDoesNotRetryPerCallWhileBroken(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "token")
	write(t, path, "tok")
	c := newClock()
	f := NewFile(path, discard(), WithClock(c.now))
	if _, err := f.Token(); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	c.advance(2 * DefaultReadInterval)
	if _, err := f.Token(); err != nil {
		t.Fatal(err)
	}
	// Restored without advancing the clock: the failed read re-stamped the fetch
	// time, so this call is served from cache.
	write(t, path, "new")
	if got, _ := f.Token(); got != "tok" {
		t.Fatalf("Token = %q, want the cached tok: a failed read must still consume the interval", got)
	}
	c.advance(2 * DefaultReadInterval)
	if got, _ := f.Token(); got != "new" {
		t.Fatalf("Token = %q, want new once the interval elapses again", got)
	}
}

// Clients re-read on their own cadence and would get a 401 without the grace.
func TestRotatingGraceWindow(t *testing.T) {
	path := filepath.Join(t.TempDir(), "token")
	write(t, path, "old-token\n")
	c := newClock()
	r, err := NewRotating(path, discard(), WithClock(c.now))
	if err != nil {
		t.Fatal(err)
	}
	if got := r.Tokens(); len(got) != 1 || got[0] != "old-token" {
		t.Fatalf("fresh: %v, want [old-token]", got)
	}

	// The clock has not moved, so neither the refresh nor the read interval has
	// elapsed.
	write(t, path, "new-token\n")
	if got := r.Tokens(); len(got) != 1 || got[0] != "old-token" {
		t.Fatalf("within the refresh cadence: %v, want the cached [old-token]", got)
	}

	// Past the read interval: both are accepted.
	c.advance(2 * DefaultReadInterval)
	if got := r.Tokens(); len(got) != 2 || got[0] != "new-token" || got[1] != "old-token" {
		t.Fatalf("during the grace window: %v, want [new-token old-token]", got)
	}

	// A re-read that finds no change must not re-arm the window.
	c.advance(2 * DefaultReadInterval)
	r.Tokens()
	c.advance(DefaultGrace)
	if got := r.Tokens(); len(got) != 1 || got[0] != "new-token" {
		t.Fatalf("past the window: %v, want [new-token] (an unchanged re-read must not extend it)", got)
	}
}

// The receiver's initial read is fatal, unlike the client's.
func TestNewRotatingRefusesAMissingOrEmptyFile(t *testing.T) {
	dir := t.TempDir()
	if _, err := NewRotating("", discard()); err != ErrNoPath {
		t.Errorf("empty path = %v, want ErrNoPath", err)
	}
	if _, err := NewRotating("   ", discard()); err != ErrNoPath {
		t.Errorf("blank path = %v, want ErrNoPath", err)
	}
	if _, err := NewRotating(filepath.Join(dir, "missing"), discard()); err == nil {
		t.Error("an unreadable token file must refuse to construct")
	}
	path := filepath.Join(dir, "token")
	write(t, path, "\n\n")
	if _, err := NewRotating(path, discard()); err == nil {
		t.Error("an empty token file must refuse to construct")
	}
}

// When the client re-reads first it presents a token the receiver has never seen,
// which no grace window can cover. The receiver must read soon instead, at
// DefaultRefreshInterval; at the client's cadence it would answer 401 for up to a
// minute.
func TestRotatingAcceptsATokenTheClientRotatedToFirst(t *testing.T) {
	path := filepath.Join(t.TempDir(), "token")
	write(t, path, "A")
	c := newClock()

	rt, err := NewRotating(path, discard(), WithClock(c.now))
	if err != nil {
		t.Fatal(err)
	}
	// t=1: the client reads A, so its cadence is one second ahead.
	c.advance(time.Second)
	f := NewFile(path, discard(), WithClock(c.now))
	if _, err := f.Read(); err != nil {
		t.Fatal(err)
	}
	// t=60: Run's ticker fires on the receiver.
	c.advance(DefaultReadInterval - time.Second)
	rt.Tokens()

	// t=61: the Secret is rotated. t=62: the client's own interval has elapsed,
	// so it presents the new token.
	c.advance(time.Second)
	write(t, path, "B")
	c.advance(time.Second)
	presented, err := f.Token()
	if err != nil {
		t.Fatal(err)
	}
	if presented != "B" {
		t.Fatalf("the client presents %q; the test needs it to have re-read first", presented)
	}
	if !Authorized("Bearer "+presented, rt.Tokens()) {
		t.Fatalf("the receiver rejected the rotated token the client already presents "+
			"(accepts %v); a client that re-reads first must not be 401'd", rt.Tokens())
	}
	// A client that has not re-read yet still authenticates with the predecessor.
	if !Authorized("Bearer A", rt.Tokens()) {
		t.Fatalf("the predecessor stopped being accepted (accepts %v); the grace window is what "+
			"covers every client that has not re-read yet", rt.Tokens())
	}
}

// A persisting failure backs off to the periodic interval, or a broken projection
// costs a failed read and a counter increment every second per receiver.
func TestRotatingBacksOffToTheIntervalOnceAFailurePersists(t *testing.T) {
	path := filepath.Join(t.TempDir(), "token")
	write(t, path, "tok")
	c := newClock()
	r, err := NewRotating(path, discard(), WithClock(c.now))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	// The first failure is retried at the refresh cadence; the second makes it a
	// persisting one.
	for i := range 2 {
		c.advance(DefaultRefreshInterval)
		if got := r.Tokens(); len(got) != 1 || got[0] != "tok" {
			t.Fatalf("after failed read %d: %v, want the last good [tok]", i+1, got)
		}
	}
	// A read at the refresh cadence would pick the new token up.
	write(t, path, "new")
	c.advance(2 * DefaultRefreshInterval)
	if got := r.Tokens(); len(got) != 1 || got[0] != "tok" {
		t.Fatalf("%v: a PERSISTING failure must consume the periodic interval, not the refresh cadence — "+
			"otherwise an unreadable token file is re-read once a second", got)
	}
	c.advance(DefaultReadInterval)
	if got := r.Tokens(); len(got) != 2 || got[0] != "new" || got[1] != "tok" {
		t.Fatalf("past the interval: %v, want [new tok]", got)
	}
}

// One failed read may just be a Secret swap. Backing off a whole read interval from
// it would mean a minute of 401s for every client that re-read first.
func TestRotatingRetriesTheFirstFailedReadAtTheRefreshCadence(t *testing.T) {
	path := filepath.Join(t.TempDir(), "token")
	write(t, path, "tok")
	c := newClock()
	r, err := NewRotating(path, discard(), WithClock(c.now))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	c.advance(DefaultRefreshInterval)
	if got := r.Tokens(); len(got) != 1 || got[0] != "tok" {
		t.Fatalf("after a failed read: %v, want the last good [tok]", got)
	}
	write(t, path, "new")
	c.advance(DefaultRefreshInterval)
	if got := r.Tokens(); len(got) != 2 || got[0] != "new" || got[1] != "tok" {
		t.Fatalf("one refresh after a single failed read: %v, want [new tok] — a transient failure "+
			"must not blind the receiver to a rotated token for the whole read interval", got)
	}
}

// A failed re-read on the ACCEPT side keeps the fleet authenticated.
func TestRotatingKeepsLastGoodTokenAcrossAFailedReread(t *testing.T) {
	path := filepath.Join(t.TempDir(), "token")
	write(t, path, "tok")
	c := newClock()
	r, err := NewRotating(path, discard(), WithClock(c.now))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	c.advance(2 * DefaultReadInterval)
	if got := r.Tokens(); len(got) != 1 || got[0] != "tok" {
		t.Fatalf("after a failed re-read: %v, want the last good [tok]", got)
	}
}

func TestParseHeader(t *testing.T) {
	for _, tc := range []struct {
		header string
		want   string
		ok     bool
	}{
		{"Bearer s3cr3t", "s3cr3t", true},
		{"bearer s3cr3t", "s3cr3t", true},
		{"BEARER   s3cr3t  ", "s3cr3t", true},
		{"Basic s3cr3t", "", false},
		{"s3cr3t", "", false},
		{"Bearer ", "", false},
		{"", "", false},
	} {
		got, ok := parseHeader(tc.header)
		if got != tc.want || ok != tc.ok {
			t.Errorf("parseHeader(%q) = %q, %v; want %q, %v", tc.header, got, ok, tc.want, tc.ok)
		}
	}
}

func TestAuthorized(t *testing.T) {
	tokens := []string{"new", "old"}
	if !Authorized("Bearer new", tokens) {
		t.Error("the current token must authorize")
	}
	if !Authorized("Bearer old", tokens) {
		t.Error("the grace-window token must authorize")
	}
	if Authorized("Bearer other", tokens) {
		t.Error("an unlisted token must not authorize")
	}
	if Authorized("Bearer x", nil) {
		t.Error("no configured tokens must authorize nothing")
	}
	// An empty candidate would match an empty presented token.
	if Authorized("Bearer  ", []string{""}) {
		t.Error("an empty candidate must never authorize")
	}
}

// Tokens() re-reads only when called and arms the grace window then. Without Run a
// rotation on a quiet receiver is noticed late, and the revoked token stays accepted
// past the documented grace.
func TestRotatingRunPicksUpRotationWithoutTraffic(t *testing.T) {
	path := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(path, []byte("first"), 0o600); err != nil {
		t.Fatal(err)
	}
	r, err := NewRotating(path, discard(), WithInterval(5*time.Millisecond), WithGrace(time.Minute))
	if err != nil {
		t.Fatal(err)
	}

	// Read the fields directly: Tokens() re-reads when stale itself, so polling
	// through it would pass with Run doing nothing.
	state := func() (cur, prev string) {
		r.mu.Lock()
		defer r.mu.Unlock()
		return r.cur, r.prev
	}

	ctx := t.Context()
	go r.Run(ctx)

	if err := os.WriteFile(path, []byte("second"), 0o600); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if cur, prev := state(); cur == "second" {
			// Without the predecessor the two ends would have to flip in lockstep.
			if prev != "first" {
				t.Fatalf("the previous token was not retained (prev=%q); the grace window did not arm", prev)
			}
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatal("Run did not pick up the rotated token without request traffic")
}

// Run must stop with its context, or every receiver leaks a ticker goroutine.
func TestRotatingRunStopsWithContext(t *testing.T) {
	path := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(path, []byte("tok"), 0o600); err != nil {
		t.Fatal(err)
	}
	r, err := NewRotating(path, discard(), WithInterval(time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { r.Run(ctx); close(done) }()
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return when its context was cancelled")
	}
}
