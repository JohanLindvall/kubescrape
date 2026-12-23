// SPDX-License-Identifier: MIT

package server

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/JohanLindvall/kubescrape/internal/servicemonitors"
	"github.com/JohanLindvall/kubescrape/internal/services"
	"github.com/JohanLindvall/kubescrape/internal/store"
)

type stubSecrets struct{ value string }

func (s stubSecrets) Get(_ context.Context, _, _, _ string) (string, error) { return s.value, nil }

const testScrapeToken = "s3cr3t-shared-token"

// staticTokens is a fixed accept set; "" means no token source, which Validate
// refuses and authorizedForScrapeAuth must fail closed on.
func staticTokens(tok string) func() []string {
	if tok == "" {
		return nil
	}
	return func() []string { return []string{tok} }
}

// scrapeAuthServer has -scrape-auth-secrets enabled and one monitor referencing
// monitoring/tok/token.
func scrapeAuthServer(t *testing.T, token string) *httptest.Server {
	t.Helper()
	monitors := servicemonitors.NewIndex()
	if err := monitors.Upsert(&unstructured.Unstructured{Object: map[string]any{
		"metadata": map[string]any{"namespace": "monitoring", "name": "web"},
		"spec": map[string]any{
			"selector": map[string]any{"matchLabels": map[string]any{"team": "obs"}},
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
		Secrets:          stubSecrets{value: "the-scrape-token"},
		ScrapeAuthTokens: staticTokens(token),
	}).Handler())
	t.Cleanup(srv.Close)
	return srv
}

func get(t *testing.T, url, authorization string) (int, string) {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	if authorization != "" {
		req.Header.Set("Authorization", authorization)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	buf := make([]byte, 4096)
	n, _ := resp.Body.Read(buf)
	return resp.StatusCode, string(buf[:n])
}

// An unauthenticated /v1/scrape-auth would hand every Secret key a monitor
// names to anything that can reach the service, so startup must fail.
func TestScrapeAuthSecretsRequireToken(t *testing.T) {
	if err := (Config{Secrets: stubSecrets{}}).Validate(); err == nil {
		t.Fatal("secrets enabled without a token must be a startup error")
	} else if !strings.Contains(err.Error(), "-scrape-auth-token-file") {
		t.Fatalf("error should name the missing flag: %v", err)
	}
	if err := (Config{Secrets: stubSecrets{}, ScrapeAuthTokens: staticTokens(testScrapeToken)}).Validate(); err != nil {
		t.Fatalf("secrets + token: %v", err)
	}
	if err := (Config{}).Validate(); err != nil {
		t.Fatalf("secrets disabled: %v", err)
	}
}

// Anything but `Authorization: Bearer <token>` is a 401 that never carries the
// secret.
func TestScrapeAuthRequiresBearerToken(t *testing.T) {
	srv := scrapeAuthServer(t, testScrapeToken)
	url := srv.URL + "/v1/scrape-auth/monitoring/tok/token"

	for _, tc := range []struct{ name, header string }{
		{"absent", ""},
		{"empty bearer", "Bearer "},
		{"wrong token", "Bearer wrong-token"},
		{"token prefix", "Bearer " + testScrapeToken[:5]},
		{"token with suffix", "Bearer " + testScrapeToken + "x"},
		{"wrong scheme", "Basic " + testScrapeToken},
		{"raw token, no scheme", testScrapeToken},
	} {
		code, body := get(t, url, tc.header)
		if code != http.StatusUnauthorized {
			t.Errorf("%s: status %d, want 401", tc.name, code)
		}
		if strings.Contains(body, "the-scrape-token") {
			t.Errorf("%s: secret leaked in a rejected response: %s", tc.name, body)
		}
	}

	// The scheme is case-insensitive (RFC 9110) and surrounding whitespace is
	// tolerated.
	for _, header := range []string{
		"Bearer " + testScrapeToken,
		"bearer " + testScrapeToken,
		"BEARER  " + testScrapeToken + " ",
	} {
		code, body := get(t, url, header)
		if code != http.StatusOK {
			t.Fatalf("%q: status %d, want 200 (%s)", header, code, body)
		}
		if !strings.Contains(body, "the-scrape-token") {
			t.Fatalf("%q: body = %s", header, body)
		}
	}
}

// An embedder that skips Validate must serve nothing, not everything.
func TestScrapeAuthWithoutConfiguredTokenDeniesAll(t *testing.T) {
	srv := scrapeAuthServer(t, "")
	for _, header := range []string{"", "Bearer ", "Bearer anything"} {
		if code, _ := get(t, srv.URL+"/v1/scrape-auth/monitoring/tok/token", header); code != http.StatusUnauthorized {
			t.Fatalf("header %q: status %d, want 401", header, code)
		}
	}
}

// Authentication comes before the allowlist check, so an unauthenticated client
// cannot probe which secrets monitors reference. With the feature disabled the
// route stays a 404, which agents rely on.
func TestScrapeAuthOrderingAndDisabled(t *testing.T) {
	srv := scrapeAuthServer(t, testScrapeToken)
	// Unreferenced, no token: indistinguishable from a referenced one.
	if code, _ := get(t, srv.URL+"/v1/scrape-auth/other/nope/key", ""); code != http.StatusUnauthorized {
		t.Fatalf("unreferenced secret without token: status %d, want 401", code)
	}
	if code, _ := get(t, srv.URL+"/v1/scrape-auth/other/nope/key", "Bearer "+testScrapeToken); code != http.StatusForbidden {
		t.Fatalf("unreferenced secret with token: status %d, want 403", code)
	}

	plain := testServer(t, store.New(time.Minute), closedChan())
	if code, _ := get(t, plain.URL+"/v1/scrape-auth/monitoring/tok/token", ""); code != http.StatusNotFound {
		t.Fatalf("disabled endpoint: status %d, want 404", code)
	}
}

// The other v1 routes must stay open: agents depend on them and they carry no
// secret material.
func TestOnlyScrapeAuthIsAuthenticated(t *testing.T) {
	st := store.New(time.Minute)
	addPod(st)
	srv := scrapeAuthServer(t, testScrapeToken)
	srv.Close()
	monitors := servicemonitors.NewIndex()
	srv = httptest.NewServer(New(Config{
		Store: st, Services: services.NewIndex(), Monitors: monitors,
		Resolver: stubResolver{}, MaxWait: 500 * time.Millisecond, Ready: closedChan(),
		Secrets: stubSecrets{value: "x"}, ScrapeAuthTokens: staticTokens(testScrapeToken),
	}).Handler())
	t.Cleanup(srv.Close)

	for _, path := range []string{
		"/v1/containers/cafe01",
		"/v1/pods/default/web-abc-xyz",
		"/v1/pod-uids/pod-uid",
		"/v1/pod-ips/10.1.2.3",
		"/v1/nodes/node1/targets",
		"/v1/nodes/node1/metadata",
		"/healthz",
		"/readyz",
	} {
		if code, _ := get(t, srv.URL+path, ""); code != http.StatusOK {
			t.Errorf("GET %s without a token = %d, want 200 (only /v1/scrape-auth is authenticated)", path, code)
		}
	}
}

// Any pod can reach the endpoint, so a compare that is not constant-time would
// be a timing oracle for the token. Checked in the source, since a timing test
// would be flaky: auth.go must delegate to internal/bearer, which must use the
// constant-time compare.
func TestScrapeAuthUsesConstantTimeCompare(t *testing.T) {
	src, err := os.ReadFile("auth.go")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(src), "bearer.Authorized(") {
		t.Fatal("the scrape-auth handler must compare tokens through internal/bearer.Authorized")
	}
	if strings.Contains(string(src), "got == tok") {
		t.Fatal("string equality on a scrape-auth token leaks it to a timing attack")
	}
	shared, err := os.ReadFile("../bearer/bearer.go")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(shared), "subtle.ConstantTimeCompare([]byte(got), []byte(tok))") {
		t.Fatal("bearer.Authorized must compare with crypto/subtle.ConstantTimeCompare")
	}
	if strings.Contains(string(shared), "got == tok") {
		t.Fatal("string equality on a bearer token leaks it to a timing attack")
	}
}

// During the grace window both tokens authorize, so agents and the service need
// not rotate in lockstep.
func TestScrapeAuthAcceptsRotationSet(t *testing.T) {
	tokens := []string{"new-token", "old-token"}
	s := New(Config{
		Secrets:          stubSecrets{},
		ScrapeAuthTokens: func() []string { return tokens },
	})
	req := func(tok string) bool {
		r := httptest.NewRequest("GET", "/v1/scrape-auth/ns/n/k", nil)
		if tok != "" {
			r.Header.Set("Authorization", "Bearer "+tok)
		}
		return s.authorizedForScrapeAuth(r)
	}
	if !req("new-token") || !req("old-token") {
		t.Fatal("both rotation-window tokens must authorize")
	}
	if req("wrong") || req("") {
		t.Fatal("non-window tokens must not authorize")
	}
	tokens = []string{"new-token"} // grace expired
	if req("old-token") {
		t.Fatal("the previous token must stop authorizing after the grace window")
	}
}
