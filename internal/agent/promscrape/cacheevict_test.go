// SPDX-License-Identifier: MIT

package promscrape

// The bounded per-target caches lose nothing on eviction, so past the cap the only symptoms
// are a fresh TLS handshake or regex compilation per target per cycle. The eviction must
// therefore be reported.

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
	"github.com/JohanLindvall/kubescrape/pkg/metaclient"
)

// lockProbeHandler reports, on every record, whether the mutex a caller must NOT be holding
// was free. TryLock is exact here because the handler runs on the goroutine that would hold
// it.
type lockProbeHandler struct {
	slog.Handler
	mu   *sync.Mutex
	held *bool
}

func (h lockProbeHandler) Handle(ctx context.Context, r slog.Record) error {
	if h.mu.TryLock() {
		h.mu.Unlock()
	} else {
		*h.held = true
	}
	return h.Handler.Handle(ctx, r)
}

// Reporting an eviction writes a log record and closes idle connections: I/O that must not
// run while every scrape goroutine waits on the lock.
func TestTLSCacheEvictionIsReportedOutsideTheLock(t *testing.T) {
	var buf strings.Builder
	s := New(Config{Node: "n1", Interval: time.Hour, Timeout: time.Second})
	held := false
	s.log = slog.New(lockProbeHandler{
		Handler: slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}),
		mu:      &s.tlsMu, held: &held,
	})

	// TLSServerName alone needs a per-target client and no secret material, so each
	// iteration mints a distinct key.
	for i := 0; i <= maxTLSClients; i++ {
		tgt := testTarget("https://x/metrics")
		tgt.TLSServerName = fmt.Sprintf("host-%d.example", i)
		if _, err := s.clientFor(context.Background(), tgt); err != nil {
			t.Fatal(err)
		}
	}
	if held {
		t.Error("the eviction report ran while tlsMu was held: every scrape goroutine waits behind a slog write")
	}
	if got := len(s.tlsClients); got > maxTLSClients {
		t.Errorf("cache holds %d clients, want <= %d", got, maxTLSClients)
	}
	out := buf.String()
	for _, want := range []string{"bounded scrape cache", "cache=\"per-target TLS clients\"", "entries=" + strconv.Itoa(maxTLSClients)} {
		if !strings.Contains(out, want) {
			t.Errorf("the TLS cache eviction was not reported (%q missing):\n%s", want, out)
		}
	}
}

// A controller minting a templated regex per monitor makes every scrape recompile its
// chain, and this report is the only symptom besides CPU.
func TestRelabelCacheEvictionIsReported(t *testing.T) {
	srv := serveBody(t, "m 1\n")
	var buf strings.Builder
	tgt := testTarget(srv.URL)
	tgt.MetricRelabelings = []kubemeta.RelabelRule{
		{Action: "drop", SourceLabels: []string{"__name__"}, Regex: "the_one_that_evicts_.*"},
	}
	exp := &captureExporter{}
	s := New(Config{
		Node: "n1", Interval: time.Hour, Timeout: 5 * time.Second,
		Targets: staticTargets{tgt}, Exporter: exp, StartTime: time.Now(),
	})
	s.log = slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	// Fill the cache with chains this target does not use, so its own insert has to evict.
	for i := range maxRelabelChains {
		if _, _, err := s.relabels.session([]kubemeta.RelabelRule{
			{Action: "drop", SourceLabels: []string{"__name__"}, Regex: fmt.Sprintf("filler_%d_.*", i)},
		}); err != nil {
			t.Fatal(err)
		}
	}
	s.cycle(context.Background())
	if exp.points() != 1 {
		t.Fatalf("points = %d, want 1 (the scrape must still work — an eviction costs work, not data)", exp.points())
	}
	out := buf.String()
	for _, want := range []string{"bounded scrape cache", "cache=\"compiled metricRelabelings chains\"", "entries=" + strconv.Itoa(maxRelabelChains)} {
		if !strings.Contains(out, want) {
			t.Errorf("the relabel cache eviction was not reported (%q missing):\n%s", want, out)
		}
	}
}

// The two caches thrash for different reasons with different remedies, so one shared
// throttle would let the first silence the other for the whole window.
func TestTheTwoCacheEvictionGatesAreIndependent(t *testing.T) {
	var buf strings.Builder
	s := New(Config{Node: "n1", Interval: time.Hour, Timeout: time.Second})
	s.log = slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	s.warnCacheEviction(&s.tlsEvictWarn, "per-target TLS clients", maxTLSClients, "note")
	s.warnCacheEviction(&s.relabelEvictWarn, "compiled metricRelabelings chains", maxRelabelChains, "note")
	if n := strings.Count(buf.String(), "bounded scrape cache"); n != 2 {
		t.Fatalf("got %d eviction lines for two independent caches, want 2:\n%s", n, buf.String())
	}
	// Each gate still throttles its OWN condition.
	s.warnCacheEviction(&s.tlsEvictWarn, "per-target TLS clients", maxTLSClients, "note")
	if n := strings.Count(buf.String(), "bounded scrape cache"); n != 2 {
		t.Errorf("a repeat of the same condition was not throttled, got %d lines", n)
	}
}

// The resolved-secret cache holds bearer tokens and PRIVATE KEYS. Entries nothing asks for
// must be released by the cycle's sweep: a sweep on insert never runs once every ref has
// gone away.
func TestResolvedSecretsAreReleasedWhenNothingFetchesThemAgain(t *testing.T) {
	s := New(Config{
		Node: "n1", Interval: time.Hour, Timeout: time.Second,
		Targets: staticTargets{}, Exporter: &captureExporter{}, StartTime: time.Now(),
		Auth: &mapAuth{vals: map[string]string{"ns/creds/tls.key": "-----BEGIN PRIVATE KEY-----"}},
	})
	if _, err := s.authToken(context.Background(), "ns/creds/tls.key"); err != nil {
		t.Fatal(err)
	}
	if len(s.authCache) != 1 {
		t.Fatalf("cache holds %d entries, want 1", len(s.authCache))
	}
	// Nothing asks for this ref again; only the cycle runs. The USE stamp is what releases
	// it: a value still being asked for is kept past its freshness as authToken's fallback.
	ageAuthEntry(s, "ns/creds/tls.key", authIdleRelease, authIdleRelease)

	s.cycle(context.Background())
	if got := len(s.authCache); got != 0 {
		t.Fatalf("cache still holds %d entries after a cycle: aged-out secret material outlives every ref that could sweep it", got)
	}
}

// Expiry alone does not bound the cache under ref churn: every entry minted inside one TTL
// window survives the sweep.
func TestResolvedSecretCacheIsBounded(t *testing.T) {
	vals := map[string]string{}
	for i := range maxAuthCacheEntries * 2 {
		vals["ns/creds/key"+strconv.Itoa(i)] = "secret"
	}
	s := New(Config{
		Node: "n1", Interval: time.Hour, Timeout: time.Second,
		Targets: staticTargets{}, Exporter: &captureExporter{}, StartTime: time.Now(),
		Auth: &mapAuth{vals: vals},
	})
	for i := range maxAuthCacheEntries * 2 {
		if _, err := s.authToken(context.Background(), "ns/creds/key"+strconv.Itoa(i)); err != nil {
			t.Fatal(err)
		}
	}
	if got := len(s.authCache); got > maxAuthCacheEntries {
		t.Fatalf("cache holds %d entries, want <= %d", got, maxAuthCacheEntries)
	}
}

// The TLS client key includes the resolved PEM, so a rotation leaves a client holding the
// PREVIOUS private key. The cycle must retire it: after a rotation nothing new is inserted,
// so a sweep on insert would not run. Retirement is by LAST USE, so a client in use is
// never rebuilt on a timer.
func TestSupersededTLSClientsAreRetiredBeforeTheCap(t *testing.T) {
	auth := &mapAuth{vals: map[string]string{"ns/tls/ca.crt": otherCAPEM}}
	s := New(Config{
		Node: "n1", Interval: time.Hour, Timeout: time.Second,
		DisableTargets: true, Exporter: &captureExporter{}, StartTime: time.Now(),
		Auth: auth,
	})
	tgt := testTarget("https://x/metrics")
	tgt.TLSCA = "ns/tls/ca.crt"
	v1, err := s.clientFor(context.Background(), tgt)
	if err != nil {
		t.Fatal(err)
	}
	// The rotation: the same target, new material.
	auth.vals["ns/tls/ca.crt"] = rotatedCAPEM
	s.authMu.Lock()
	clear(s.authCache) // past the resolved-secret cache's freshness
	s.authMu.Unlock()
	v2, err := s.clientFor(context.Background(), tgt)
	if err != nil {
		t.Fatal(err)
	}
	if v1 == v2 {
		t.Fatal("the rotated material reused the old client")
	}

	// Time passes; only the rotated material is ever scraped again, and no
	// third material arrives.
	s.tlsMu.Lock()
	for k, e := range s.tlsClients {
		e.used = e.used.Add(-2 * tlsClientIdleTTL)
		s.tlsClients[k] = e
	}
	s.tlsMu.Unlock()
	if again, err := s.clientFor(context.Background(), tgt); err != nil || again != v2 {
		t.Fatalf("the still-used client was rebuilt (err %v): retirement must be by LAST USE, not by age", err)
	}
	s.cycle(context.Background())

	s.tlsMu.Lock()
	defer s.tlsMu.Unlock()
	if got := len(s.tlsClients); got != 1 {
		t.Fatalf("cache holds %d clients after a cycle, want 1 — the superseded client (and its key material) must be retired without waiting for a new insert", got)
	}
	for _, e := range s.tlsClients {
		if e.client != v2 {
			t.Error("the cycle retired the client still in use and kept the superseded one")
		}
	}
}

// A refresh that fails WITHOUT a verdict (metadata service unreachable, or answering 502)
// keeps serving the last resolved value: the credential is still valid, and refusing would
// fail every secret-ref target during a control-plane outage.
func TestAuthTokenServesLastGoodOnUpstreamFailure(t *testing.T) {
	var buf strings.Builder
	auth := &switchAuth{val: "tok-1"}
	s := debugScraper(Config{Node: "n1", Interval: time.Hour, Timeout: time.Second, Auth: auth}, &buf)
	if got, err := s.authToken(context.Background(), "ns/creds/token"); err != nil || got != "tok-1" {
		t.Fatalf("authToken = %q, %v", got, err)
	}
	ageAuthEntry(s, "ns/creds/token", 2*authCacheTTL, 0) // stale, but still in use

	auth.set("", &metaclient.StatusError{Code: http.StatusBadGateway, Body: "upstream"})
	got, err := s.authToken(context.Background(), "ns/creds/token")
	if err != nil || got != "tok-1" {
		t.Fatalf("authToken = %q, %v; want the retained value while the service cannot answer", got, err)
	}
	auth.set("", errors.New("dial tcp: connection refused"))
	if got, err := s.authToken(context.Background(), "ns/creds/token"); err != nil || got != "tok-1" {
		t.Fatalf("authToken = %q, %v; a transport failure is no verdict either", got, err)
	}
	if n := strings.Count(buf.String(), "could not refresh a scrape credential"); n != 1 {
		t.Errorf("warned %d times, want 1 (throttled):\n%s", n, buf.String())
	}
	// The grace is bounded: past it the value is gone whatever the service says.
	ageAuthEntry(s, "ns/creds/token", authStaleGrace, 0)
	if _, err := s.authToken(context.Background(), "ns/creds/token"); err == nil {
		t.Error("a value fetched longer ago than authStaleGrace was still served")
	}
}

// A refusal the service ANSWERS is a verdict, so revocation takes effect at once and not
// after the grace.
func TestAuthTokenDropsOnDefinitiveRefusal(t *testing.T) {
	for _, code := range []int{http.StatusUnauthorized, http.StatusForbidden, http.StatusNotFound} {
		auth := &switchAuth{val: "tok-1"}
		s := New(Config{Node: "n1", Interval: time.Hour, Timeout: time.Second, Auth: auth})
		if _, err := s.authToken(context.Background(), "ns/creds/token"); err != nil {
			t.Fatal(err)
		}
		ageAuthEntry(s, "ns/creds/token", 2*authCacheTTL, 0)
		auth.set("", &metaclient.StatusError{Code: code})
		if got, err := s.authToken(context.Background(), "ns/creds/token"); err == nil {
			t.Errorf("status %d: served %q after a definitive refusal", code, got)
		}
		s.authMu.Lock()
		_, held := s.authCache["ns/creds/token"]
		s.authMu.Unlock()
		if held {
			t.Errorf("status %d: the refused value is still cached", code)
		}
	}
}

// The fallback must survive BETWEEN two scrapes on a one-minute interval. The sweep runs
// before the scrape asks, so an idle release of exactly authCacheTTL would race it and
// discard the retained value.
func TestAuthFallbackSurvivesAOneMinuteCadence(t *testing.T) {
	var buf strings.Builder
	auth := &switchAuth{val: "tok-1"}
	s := debugScraper(Config{
		Node: "n1", Interval: time.Hour, Timeout: time.Second,
		DisableTargets: true, Exporter: &captureExporter{}, StartTime: time.Now(),
		Auth: auth,
	}, &buf)
	if _, err := s.authToken(context.Background(), "ns/creds/token"); err != nil {
		t.Fatal(err)
	}
	// One interval later, and a few seconds late: the next cycle sweeps first.
	ageAuthEntry(s, "ns/creds/token", 65*time.Second, 65*time.Second)
	s.cycle(context.Background())

	auth.set("", &metaclient.StatusError{Code: http.StatusBadGateway, Body: "upstream"})
	if got, err := s.authToken(context.Background(), "ns/creds/token"); err != nil || got != "tok-1" {
		t.Fatalf("authToken = %q, %v; a ref asked for once a minute lost its fallback to the idle sweep", got, err)
	}
}

// A refresh cut short by the SCRAPE's own context fails the scrape rather than serving the
// retained value: the value could not be used, and the stale-credential warning would blame
// the metadata service for a cancellation.
func TestAuthTokenDoesNotBridgeACancelledScrape(t *testing.T) {
	var buf strings.Builder
	auth := &switchAuth{val: "tok-1"}
	s := debugScraper(Config{Node: "n1", Interval: time.Hour, Timeout: time.Second, Auth: auth}, &buf)
	if _, err := s.authToken(context.Background(), "ns/creds/token"); err != nil {
		t.Fatal(err)
	}
	ageAuthEntry(s, "ns/creds/token", 2*authCacheTTL, 0)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	auth.set("", context.Canceled)
	if _, err := s.authToken(ctx, "ns/creds/token"); err == nil {
		t.Error("a cancelled scrape was handed the retained credential")
	}
	if strings.Contains(buf.String(), "could not refresh a scrape credential") {
		t.Errorf("a cancellation was reported as a metadata-service failure:\n%s", buf.String())
	}
}

// switchAuth resolves every ref to one value, or fails with one error, as set.
type switchAuth struct {
	mu  sync.Mutex
	val string
	err error
}

func (a *switchAuth) set(val string, err error) {
	a.mu.Lock()
	a.val, a.err = val, err
	a.mu.Unlock()
}

func (a *switchAuth) ScrapeAuth(context.Context, string) (string, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.val, a.err
}

// ageAuthEntry moves a resolved-secret entry's fetch and use stamps into the
// past by the given amounts.
func ageAuthEntry(s *Scraper, ref string, fetched, used time.Duration) {
	s.authMu.Lock()
	defer s.authMu.Unlock()
	e := s.authCache[ref]
	e.fetched = e.fetched.Add(-fetched)
	e.used = e.used.Add(-used)
	s.authCache[ref] = e
}

func TestPodMetadataIsRefetchedOnceExpired(t *testing.T) {
	src := &mirrorMetaSource{pod: kubemeta.Pod{Namespace: "ns", Name: "web", UID: "u1", PodIP: "10.0.0.1"}}
	r := NewResolver(ResolverConfig{Meta: src})
	ip := func() string {
		t.Helper()
		pod, _ := r.podMeta(context.Background(), "ns", "web", "u1", nil)
		if pod == nil {
			t.Fatal("pod not resolved")
		}
		return pod.PodIP
	}
	ip()
	src.pod.PodIP = "10.0.0.2"
	if got := ip(); got != "10.0.0.1" {
		t.Fatalf("a fresh entry was not served from the cache: %s", got)
	}
	key := podCacheKey("ns", "web", "u1")
	e := r.cache[key]
	e.fetched = e.fetched.Add(-podMetaCacheTTL)
	r.cache[key] = e
	if got := ip(); got != "10.0.0.2" {
		t.Errorf("pod IP = %s, want the expired entry refetched", got)
	}
}
