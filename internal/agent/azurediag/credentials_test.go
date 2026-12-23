// SPDX-License-Identifier: MIT

package azurediag

// A consumer rebuild is the recovery path for a refused credential, so it must
// present a fresh one rather than the cached token. During a token endpoint outage
// there is nothing fresh to get, so a new SASL session must not spend its own 10s
// round trip, or its own log line, finding that out.

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// erroringSource fails every poll, which makes Run close and rebuild the consumer.
type erroringSource struct{ err error }

func (s *erroringSource) poll(context.Context) ([][]byte, bool, error) { return nil, false, s.err }
func (s *erroringSource) commit(context.Context) error                 { return nil }
func (s *erroringSource) close()                                       {}

// A rebuild must drop the cached credential before opening the new consumer, or it
// re-presents the token the broker rejected until that expires on its own.
func TestRebuildingTheConsumerDropsTheCachedCredential(t *testing.T) {
	var mu sync.Mutex
	var order []string
	opened := make(chan struct{}, 8)

	r := New(Config{
		Logger:       slog.New(slog.DiscardHandler),
		RetryBackoff: time.Millisecond,
		Kafka: KafkaConfig{Invalidate: func() {
			mu.Lock()
			order = append(order, "invalidate")
			mu.Unlock()
		}},
	})
	r.open = func() (source, error) {
		mu.Lock()
		order = append(order, "open")
		mu.Unlock()
		opened <- struct{}{}
		return &erroringSource{err: errors.New("event hubs fetch: SASL authentication failed")}, nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { r.Run(ctx); close(done) }()
	for range 2 { // the first open, then the rebuild
		select {
		case <-opened:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for the consumer to be rebuilt")
		}
	}
	cancel()
	<-done

	mu.Lock()
	got := strings.Join(order[:3], ",")
	mu.Unlock()
	if got != "open,invalidate,open" {
		t.Fatalf("rebuild sequence = %q, want the cached credential dropped between the two opens", got)
	}
}

// Only a mechanism with a cache has an invalidation hook. The connection-string one
// re-reads its file per SASL session.
func TestResolveWiresCredentialInvalidationOnlyWhereACacheExists(t *testing.T) {
	mi := KafkaConfig{Namespace: "myns.servicebus.windows.net"}
	if err := mi.Resolve(slog.New(slog.DiscardHandler)); err != nil {
		t.Fatal(err)
	}
	if mi.Invalidate == nil {
		t.Error("the managed-identity path caches one token for ~1h and exposes no way to drop it")
	}

	path := filepath.Join(t.TempDir(), "cs")
	if err := os.WriteFile(path, []byte("Endpoint=sb://myns.servicebus.windows.net/;SharedAccessKeyName=r;SharedAccessKey=k"), 0o600); err != nil {
		t.Fatal(err)
	}
	cs := KafkaConfig{ConnectionStringFile: path}
	if err := cs.Resolve(slog.New(slog.DiscardHandler)); err != nil {
		t.Fatal(err)
	}
	if cs.Invalidate != nil {
		t.Error("the connection-string path re-reads per session: it has nothing to invalidate")
	}
	// A nil hook is safe to call through invalidateCredentials.
	cs.invalidateCredentials()
}

// Invalidate must be wired to the same token cache its Mechanism serves from: a hook
// bound to a second source would drop a cache nothing reads.
func TestResolvedInvalidateDropsTheTokenTheMechanismServes(t *testing.T) {
	var (
		mu      sync.Mutex
		fetches int
	)
	entra := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		mu.Lock()
		fetches++
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"access_token":"tok","expires_in":3600}`)
	}))
	defer entra.Close()
	tokenFile := filepath.Join(t.TempDir(), "federated-token")
	if err := os.WriteFile(tokenFile, []byte("assertion"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("AZURE_FEDERATED_TOKEN_FILE", tokenFile)
	t.Setenv("AZURE_TENANT_ID", "tenant")
	t.Setenv("AZURE_CLIENT_ID", "client")
	t.Setenv("AZURE_AUTHORITY_HOST", entra.URL)

	k := KafkaConfig{Namespace: "myns.servicebus.windows.net"}
	if err := k.Resolve(slog.New(slog.DiscardHandler)); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	authenticate := func() {
		t.Helper()
		if _, _, err := k.Mechanism.Authenticate(ctx, k.Brokers[0]); err != nil {
			t.Fatalf("authenticating: %v", err)
		}
	}
	count := func() int {
		mu.Lock()
		defer mu.Unlock()
		return fetches
	}
	authenticate()
	authenticate()
	if n := count(); n != 1 {
		t.Fatalf("token fetches after two sessions = %d, want 1 (cached)", n)
	}
	k.invalidateCredentials()
	authenticate()
	if n := count(); n != 2 {
		t.Fatalf("token fetches after Invalidate = %d, want 2: the hook dropped a cache the mechanism does not read", n)
	}
}

func TestInvalidateForcesAFreshTokenAndClearsTheBackoff(t *testing.T) {
	now := time.Unix(1000, 0)
	calls := 0
	fail := false
	ts := &tokenSource{
		log: slog.New(slog.DiscardHandler),
		now: func() time.Time { return now },
		fetch: func(context.Context) (string, time.Duration, error) {
			calls++
			if fail {
				return "", 0, errors.New("imds: HTTP 400: identity not found")
			}
			return "tok-" + strings.Repeat("x", calls), time.Hour, nil
		},
	}
	first, err := ts.get(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ts.get(context.Background()); err != nil || calls != 1 {
		t.Fatalf("get: %v, fetches = %d, want the token cached", err, calls)
	}
	ts.invalidate()
	second, err := ts.get(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if second == first || calls != 2 {
		t.Fatalf("after invalidate: token %q (was %q), fetches = %d — a rebuild re-presented the rejected credential", second, first, calls)
	}

	// A failed fetch arms the back-off; invalidate must clear that too, or the
	// rebuild waits it out.
	fail = true
	now = now.Add(time.Hour - time.Minute) // inside the refresh margin
	if _, err := ts.get(context.Background()); err != nil {
		t.Fatal("a stale-but-valid token is still served")
	}
	if calls != 3 {
		t.Fatalf("fetches = %d, want the refresh attempted", calls)
	}
	fail = false
	ts.invalidate()
	if _, err := ts.get(context.Background()); err != nil || calls != 4 {
		t.Fatalf("after invalidate under back-off: %v, fetches = %d, want an immediate re-fetch", err, calls)
	}
}

// get runs per SASL session, under a mutex, around a round trip with a 10s timeout.
// Without a back-off every new Kafka connection would queue behind a failing fetch.
func TestFailedTokenFetchBacksOffInsteadOfRetryingPerSession(t *testing.T) {
	now := time.Unix(1000, 0)
	calls := 0
	want := errors.New("imds: connection refused")
	ts := &tokenSource{
		log: slog.New(slog.DiscardHandler),
		now: func() time.Time { return now },
		fetch: func(context.Context) (string, time.Duration, error) {
			calls++
			return "", 0, want
		},
	}
	if _, err := ts.get(context.Background()); !errors.Is(err, want) {
		t.Fatalf("first get: %v, want the fetch error", err)
	}
	for range 20 {
		now = now.Add(time.Second)
		if _, err := ts.get(context.Background()); !errors.Is(err, want) {
			t.Fatalf("get inside the back-off: %v, want the cached cause", err)
		}
	}
	if calls != 1 {
		t.Fatalf("%d token round trips inside one back-off window: every SASL session is paying for the outage", calls)
	}
	now = now.Add(tokenRetryBackoff)
	if _, err := ts.get(context.Background()); !errors.Is(err, want) {
		t.Fatal(err)
	}
	if calls != 2 {
		t.Fatalf("fetches = %d after the back-off passed, want the endpoint re-tried", calls)
	}
}

// Past the cached token's expiry there is nothing left to serve, so holding the
// back-off would refuse sessions the endpoint might be able to answer.
func TestTokenBackoffNeverOutlivesTheTokenItProtects(t *testing.T) {
	now := time.Unix(1000, 0)
	calls := 0
	ts := &tokenSource{
		log: slog.New(slog.DiscardHandler),
		now: func() time.Time { return now },
		fetch: func(context.Context) (string, time.Duration, error) {
			calls++
			if calls == 1 {
				return "tok", time.Hour, nil
			}
			return "", 0, errors.New("endpoint down")
		},
	}
	if _, err := ts.get(context.Background()); err != nil {
		t.Fatal(err)
	}
	// 10s from expiry: the stale token is served, arming a back-off shorter than
	// tokenRetryBackoff.
	now = now.Add(time.Hour - 10*time.Second)
	if tok, err := ts.get(context.Background()); err != nil || tok != "tok" {
		t.Fatalf("stale-serve: %q, %v", tok, err)
	}
	now = now.Add(11 * time.Second) // past expiry
	if _, err := ts.get(context.Background()); err == nil {
		t.Fatal("want an error once the token has expired")
	}
	if calls != 3 {
		t.Fatalf("fetches = %d: the back-off outlived the token, so an expired credential was never re-attempted", calls)
	}
}

// An endpoint outage is noticed once per SASL session, so it warns once per
// tokenWarnEvery, and again after each interval so a long outage keeps saying so. The
// throttle must read the injected clock, or this test proves nothing.
func TestTokenFailureWarningsAreThrottled(t *testing.T) {
	log, dump := capturedLog()
	now := time.Unix(1000, 0)
	calls := 0
	ts := &tokenSource{
		log: log, what: "imds",
		now: func() time.Time { return now },
		fetch: func(context.Context) (string, time.Duration, error) {
			calls++
			return "", 0, errors.New("imds: connection refused")
		},
	}
	fail := func() {
		t.Helper()
		if _, err := ts.get(context.Background()); err == nil {
			t.Fatal("want an error")
		}
	}
	warns := func() int { return strings.Count(dump(), "level=WARN") }

	// Two fetches, since the back-off is shorter than tokenWarnEvery, but one line.
	fail()
	now = now.Add(tokenRetryBackoff)
	fail()
	if calls != 2 || warns() != 1 {
		t.Fatalf("fetches = %d, warnings = %d inside one warn interval, want 2 and 1:\n%s", calls, warns(), dump())
	}
	now = now.Add(tokenWarnEvery - tokenRetryBackoff)
	fail()
	if warns() != 2 {
		t.Fatalf("warnings = %d once tokenWarnEvery elapsed, want 2 — a long outage must keep saying so:\n%s", warns(), dump())
	}
	now = now.Add(tokenRetryBackoff)
	fail()
	if warns() != 2 {
		t.Fatalf("warnings = %d inside the second interval, want still 2", warns())
	}
}

// The stale-serve line has its own throttle, with the same cadence.
func TestTokenStaleServeWarningsAreThrottled(t *testing.T) {
	log, dump := capturedLog()
	now := time.Unix(1000, 0)
	calls := 0
	ts := &tokenSource{
		log: log, what: "imds",
		now: func() time.Time { return now },
		fetch: func(context.Context) (string, time.Duration, error) {
			calls++
			if calls == 1 {
				return "tok", time.Hour, nil
			}
			return "", 0, errors.New("imds: connection refused")
		},
	}
	serveStale := func() {
		t.Helper()
		if tok, err := ts.get(context.Background()); err != nil || tok != "tok" {
			t.Fatalf("want the stale token served, got %q, %v", tok, err)
		}
	}
	warns := func() int { return strings.Count(dump(), "level=WARN") }

	serveStale()                                           // the first acquisition
	now = now.Add(time.Hour - refreshMargin + time.Second) // inside the refresh margin
	serveStale()
	now = now.Add(tokenRetryBackoff)
	serveStale()
	if calls != 3 || warns() != 1 {
		t.Fatalf("fetches = %d, warnings = %d inside one warn interval, want 3 and 1:\n%s", calls, warns(), dump())
	}
	now = now.Add(tokenWarnEvery - tokenRetryBackoff)
	serveStale()
	if warns() != 2 {
		t.Fatalf("warnings = %d once tokenWarnEvery elapsed, want 2:\n%s", warns(), dump())
	}
}

// Both failure lines are throttled, so a silent recovery would read as a continuing
// outage.
func TestTokenRecoveryIsReported(t *testing.T) {
	log, dump := capturedLog()
	now := time.Unix(1000, 0)
	calls := 0
	ts := &tokenSource{
		log: log, what: "workload identity",
		now: func() time.Time { return now },
		fetch: func(context.Context) (string, time.Duration, error) {
			calls++
			if calls == 2 {
				return "", 0, errors.New("endpoint down")
			}
			return "tok", time.Hour, nil
		},
	}
	if _, err := ts.get(context.Background()); err != nil { // first acquisition
		t.Fatal(err)
	}
	now = now.Add(time.Hour - time.Minute) // inside the margin: refresh fails
	if _, err := ts.get(context.Background()); err != nil {
		t.Fatal(err)
	}
	now = now.Add(tokenRetryBackoff + time.Second)
	if _, err := ts.get(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(dump(), "recovered") {
		t.Errorf("no recovery line after the token endpoint came back:\n%s", dump())
	}
}

// The failure that opens an outage always warns, however soon after the previous one:
// otherwise a throttled second outage follows a "recovered" line in silence.
func TestASecondTokenOutageWarnsAtOnce(t *testing.T) {
	for _, tc := range []struct {
		name string
		// ttl is what a successful fetch grants. Still unexpired at the second
		// failure it selects the stale-serve line; already expired, the no-token
		// line.
		ttl, step time.Duration
		line      string
	}{
		{"stale", refreshMargin + 10*time.Second, 20 * time.Second, "serving the last good token"},
		{"no token", time.Second, 2 * time.Second, "the consumer cannot authenticate"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			log, dump := capturedLog()
			now := time.Unix(1000, 0)
			calls := 0
			ts := &tokenSource{
				log: log, what: "imds",
				now: func() time.Time { return now },
				fetch: func(context.Context) (string, time.Duration, error) {
					calls++
					if calls%2 == 1 {
						return "tok", tc.ttl, nil
					}
					return "", 0, errors.New("imds: connection refused")
				},
			}
			get := func() { _, _ = ts.get(context.Background()) }
			lines := func() int { return strings.Count(dump(), tc.line) }

			get() // 1: acquired
			now = now.Add(tc.step)
			get() // 2: the first outage opens
			if lines() != 1 {
				t.Fatalf("first outage logged %d %q lines, want 1:\n%s", lines(), tc.line, dump())
			}
			now = now.Add(tokenRetryBackoff)
			get() // 3: recovered
			if !strings.Contains(dump(), "recovered") {
				t.Fatalf("setup: no recovery line:\n%s", dump())
			}
			now = now.Add(tc.step)
			get() // 4: a second outage, well inside tokenWarnEvery of the first line
			if calls != 4 {
				t.Fatalf("setup: %d fetches, want 4", calls)
			}
			if lines() != 2 {
				t.Fatalf("second outage logged %d %q lines in total, want 2 — it opened %v after the first "+
					"outage's line and must announce itself:\n%s", lines(), tc.line, tokenRetryBackoff+tc.step, dump())
			}
		})
	}
}
