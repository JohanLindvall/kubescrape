// SPDX-License-Identifier: MIT

package server

// A client's mistake is a 404, a cluster failure a retryable 502, and a value
// that cannot survive JSON is refused rather than mangled.

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/JohanLindvall/kubescrape/internal/servicemonitors"
	"github.com/JohanLindvall/kubescrape/internal/services"
	"github.com/JohanLindvall/kubescrape/internal/store"
)

type erroringSecrets struct {
	value string
	err   error
}

func (s erroringSecrets) Get(_ context.Context, _, _, _ string) (string, error) {
	return s.value, s.err
}

func secretsServer(t *testing.T, sec SecretReader) *httptest.Server {
	t.Helper()
	monitors := servicemonitors.NewIndex()
	if err := monitors.Upsert(&unstructured.Unstructured{Object: map[string]any{
		"metadata": map[string]any{"namespace": "monitoring", "name": "web"},
		"spec": map[string]any{
			"selector": map[string]any{},
			"endpoints": []any{map[string]any{
				"port":              "http-metrics",
				"bearerTokenSecret": map[string]any{"name": "tok", "key": "token"},
			}},
		},
	}}); err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(New(Config{
		Store:            store.New(time.Minute),
		Services:         services.NewIndex(),
		Monitors:         monitors,
		Resolver:         stubResolver{},
		MaxWait:          500 * time.Millisecond,
		Ready:            closedChan(),
		Secrets:          sec,
		ScrapeAuthTokens: staticTokens(testScrapeToken),
	}).Handler())
	t.Cleanup(srv.Close)
	return srv
}

func authGet(t *testing.T, url string) *http.Response {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+testScrapeToken)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = res.Body.Close() })
	return res
}

func TestScrapeAuthClassifiesReadFailures(t *testing.T) {
	forbidden := apierrors.NewForbidden(
		schema.GroupResource{Resource: "secrets"}, "tok",
		errors.New("secrets is forbidden: User cannot get resource"))

	for _, tc := range []struct {
		name string
		err  error
		want int
	}{
		{"missing key", fmt.Errorf("%w: %q", ErrSecretKeyNotFound, "token"), http.StatusNotFound},
		{"missing secret", apierrors.NewNotFound(schema.GroupResource{Resource: "secrets"}, "tok"), http.StatusNotFound},
		// RBAC not granted, the likeliest failure, since the grant is added by
		// hand. It must not read as "no such secret" or count as not_found.
		{"forbidden", forbidden, http.StatusBadGateway},
		{"timeout", apierrors.NewTimeoutError("etcd", 1), http.StatusBadGateway},
		{"opaque", errors.New("connection refused"), http.StatusBadGateway},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := secretsServer(t, erroringSecrets{err: tc.err})
			res := authGet(t, srv.URL+"/v1/scrape-auth/monitoring/tok/token")
			if res.StatusCode != tc.want {
				t.Fatalf("status = %d, want %d", res.StatusCode, tc.want)
			}
			// Without Retry-After a client may treat the failure as final.
			ra := res.Header.Get("Retry-After")
			if tc.want == http.StatusBadGateway && ra == "" {
				t.Error("retryable failure carries no Retry-After")
			}
			if tc.want == http.StatusNotFound && ra != "" {
				t.Errorf("client-caused 404 carries Retry-After %q", ra)
			}
		})
	}
}

// Every response must be uncacheable: a cache may store a 404, which would then
// outlive the fix that resolved it.
func TestScrapeAuthNeverCacheable(t *testing.T) {
	keyMissing := fmt.Errorf("%w: %q", ErrSecretKeyNotFound, "token")
	for _, tc := range []struct {
		name string
		sec  SecretReader
		path string
		want int
	}{
		{"ok", erroringSecrets{value: "tok"}, "/v1/scrape-auth/monitoring/tok/token", http.StatusOK},
		{"not allowlisted", erroringSecrets{value: "tok"}, "/v1/scrape-auth/other/nope/key", http.StatusForbidden},
		{"missing key", erroringSecrets{err: keyMissing}, "/v1/scrape-auth/monitoring/tok/token", http.StatusNotFound},
		{"upstream", erroringSecrets{err: errors.New("boom")}, "/v1/scrape-auth/monitoring/tok/token", http.StatusBadGateway},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := secretsServer(t, tc.sec)
			res := authGet(t, srv.URL+tc.path)
			if res.StatusCode != tc.want {
				t.Fatalf("status = %d, want %d", res.StatusCode, tc.want)
			}
			if cc := res.Header.Get("Cache-Control"); cc != "no-store" {
				t.Errorf("Cache-Control = %q, want no-store", cc)
			}
		})
	}
}

// encoding/json silently replaces invalid UTF-8, so the agent would get a
// corrupted credential behind a 200.
func TestScrapeAuthRefusesNonUTF8Values(t *testing.T) {
	srv := secretsServer(t, erroringSecrets{value: string([]byte{0x01, 0xff, 0xfe, 0x41, 0x80})})
	res := authGet(t, srv.URL+"/v1/scrape-auth/monitoring/tok/token")
	if res.StatusCode != http.StatusUnprocessableEntity {
		t.Fatalf("status = %d, want 422", res.StatusCode)
	}
}

func TestScrapeAuthServesValidValues(t *testing.T) {
	const token = "eyJhbGciOi.J9-token_value"
	srv := secretsServer(t, erroringSecrets{value: token})
	res := authGet(t, srv.URL+"/v1/scrape-auth/monitoring/tok/token")
	if res.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", res.StatusCode)
	}
	buf := make([]byte, 1024)
	n, _ := res.Body.Read(buf)
	if body := string(buf[:n]); !strings.Contains(body, token) {
		t.Errorf("body %q does not carry the token", body)
	}
}

type countingHandler struct {
	mu sync.Mutex
	n  int
}

func (h *countingHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h *countingHandler) Handle(context.Context, slog.Record) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.n++
	return nil
}
func (h *countingHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *countingHandler) WithGroup(string) slog.Handler      { return h }
func (h *countingHandler) count() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.n
}

// A missing RBAC grant is a steady state that every agent re-asks about each
// cycle, so the warning is throttled. A full table must suppress, not clear:
// clearing re-warns every ref on every cycle.
func TestScrapeAuthWarnDoesNotStormAtTheCap(t *testing.T) {
	h := &countingHandler{}
	s := New(Config{Log: slog.New(h)})

	for cycle := range 4 {
		_ = cycle
		for i := range maxScrapeAuthWarnRefs + 1 {
			if s.allowKeyed(s.warnRefs, fmt.Sprintf("ns/name/key%d", i), "scrape-auth", "refs", maxScrapeAuthWarnRefs) {
				s.log().Warn("resolving scrape-auth secret")
			}
		}
	}
	// At most one line per distinct ref, plus the saturation notice.
	if got, max := h.count(), maxScrapeAuthWarnRefs+1; got > max {
		t.Errorf("logged %d lines for %d distinct refs over 4 cycles (max %d); the table is re-warning every cycle",
			got, maxScrapeAuthWarnRefs+1, max)
	}
	if h.count() == 0 {
		t.Error("no warning was logged at all")
	}
}

func TestScrapeAuthWarnThrottlesPerRef(t *testing.T) {
	h := &countingHandler{}
	s := New(Config{Log: slog.New(h)})
	for range 50 {
		if s.allowKeyed(s.warnRefs, "ns/tok/token", "scrape-auth", "refs", maxScrapeAuthWarnRefs) {
			s.log().Warn("x")
		}
	}
	if h.count() != 1 {
		t.Errorf("logged %d times for one ref, want 1", h.count())
	}
	if s.allowKeyed(s.warnRefs, "ns/other/key", "scrape-auth", "refs", maxScrapeAuthWarnRefs) {
		s.log().Warn("x")
	}
	if h.count() != 2 {
		t.Errorf("a second ref did not log: count=%d, want 2", h.count())
	}
}

// Every keyed table announces saturation through allowKeyed: once, naming the
// table, what a key is and the cap under one attribute name.
func TestKeyedWarningSaturationNoticeIsUniform(t *testing.T) {
	h := &recordingHandler{}
	s := New(Config{Log: slog.New(h)})
	allowed := 0
	for i := range maxRelabelCappedWarnKeys + 5 {
		if s.allowKeyed(s.warnRelabelCapped, fmt.Sprint(i), "relabel-ceiling", "monitors", maxRelabelCappedWarnKeys) {
			allowed++
		}
	}
	if allowed != maxRelabelCappedWarnKeys {
		t.Errorf("allowed %d distinct keys, want the table's cap %d", allowed, maxRelabelCappedWarnKeys)
	}
	lines := h.matching("dedupe table is full")
	want := fmt.Sprintf("relabel-ceiling warning dedupe table is full; further distinct monitors are suppressed keys=%d",
		maxRelabelCappedWarnKeys)
	if len(lines) != 1 || lines[0] != want {
		t.Fatalf("saturation notice = %q, want exactly [%q]", lines, want)
	}
}
