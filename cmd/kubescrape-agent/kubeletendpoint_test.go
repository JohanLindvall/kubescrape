// SPDX-License-Identifier: MIT

package main

// The manifests use https://$(NODE_IP):10250, which on an IPv6 node expands to a
// bare literal that net/url refuses. A pre-bracketed value breaks IPv4, so the
// agent has to do the bracketing.

import (
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// Bracketing an IPv4 address or a DNS name would itself make an invalid literal.
func TestKubeletBaseBracketsOnlyAnIPv6Literal(t *testing.T) {
	for _, tc := range []struct{ name, in, want string }{
		{"bare IPv6, as $(NODE_IP) expands on an IPv6 node", "https://fd00:10::5:10250", "https://[fd00:10::5]:10250"},
		{"IPv6 already bracketed", "https://[fd00:10::5]:10250", "https://[fd00:10::5]:10250"},
		{"IPv4", "https://10.0.0.5:10250", "https://10.0.0.5:10250"},
		{"hostname", "https://node-1.example:10250", "https://node-1.example:10250"},
		{"bare IPv6 with no port", "https://fd00:10::5", "https://[fd00:10::5]"},
		{"bare IPv6 with a path", "https://fd00:10::5:10250/", "https://[fd00:10::5]:10250/"},
		{"empty disables the kubelet scrapes and stays empty", "", ""},
		// Ports of 1-4 digits are also legal hextets; see
		// TestKubeletBaseReadsAShortPortAsAPort.
		{"bare IPv6, 4-digit port", "https://fd00:10::5:8443", "https://[fd00:10::5]:8443"},
		{"bare IPv6, 3-digit port", "https://fd00::1:443", "https://[fd00::1]:443"},
		{"bare IPv6 loopback, 3-digit port", "https://::1:443", "https://[::1]:443"},
		{"bare IPv6, 4-digit port and a path", "https://fd00::1:4317/metrics", "https://[fd00::1]:4317/metrics"},
		{"upper-case scheme", "HTTPS://node-1.example:10250", "HTTPS://node-1.example:10250"},
		{"plain http", "http://10.0.0.5:10255", "http://10.0.0.5:10255"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := kubeletBase(tc.in)
			if err != nil {
				t.Fatalf("kubeletBase(%q) = %v", tc.in, err)
			}
			if got != tc.want {
				t.Fatalf("kubeletBase(%q) = %q, want %q", tc.in, got, tc.want)
			}
			if got == "" {
				return
			}
			// What the scraper builds from the base.
			if _, err := http.NewRequest(http.MethodGet, strings.TrimRight(got, "/")+"/metrics/cadvisor", nil); err != nil {
				t.Fatalf("the normalised base still does not make a request: %v", err)
			}
		})
	}
}

// An endpoint no request can be built from loses every kubelet metric, so
// -check-config must refuse it.
func TestValidateConfigParsesTheKubeletEndpoint(t *testing.T) {
	restoreKubeletFlags(t)

	// The shipped default on an IPv6 node.
	*kubeletEndpoint = "https://fd00:10::5:10250"
	if err := validateConfig(agentConfig{}, ""); err != nil {
		t.Fatalf("a bare IPv6 endpoint is what the manifests render on an IPv6 cluster and must be accepted: %v", err)
	}

	for _, bad := range []string{
		"10.0.0.5:10250",           // no scheme: url.Parse reads the host as one
		"https://[10.0.0.5]:10250", // bracketed IPv4 — the naive manifest "fix"
		// These parse with an authority, but every scrape would fail on the scheme.
		"//node:10250",
		"ftp://node:10250",
		"ftp://fd00:10::5:10250", // the bracketing repair must not launder it
	} {
		*kubeletEndpoint = bad
		err := validateConfig(agentConfig{}, "")
		if err == nil || !strings.Contains(err.Error(), "-kubelet-endpoint") {
			t.Fatalf("validateConfig(%q) = %v, want a refusal naming the flag", bad, err)
		}
	}
}

// The normalisation must survive from compileConfig to startScraper. The endpoint
// is built as the manifests build it, against a listener on ::1.
func TestKubeletScrapeReachesAnIPv6KubeletEndpoint(t *testing.T) {
	restoreKubeletFlags(t)

	l, err := net.Listen("tcp", "[::1]:0")
	if err != nil {
		t.Skipf("no IPv6 loopback on this machine: %v", err)
	}
	paths := make(chan string, 8)
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case paths <- r.URL.Path:
		default:
		}
		w.WriteHeader(http.StatusForbidden) // first-contact failure; the request is the evidence
	}))
	srv.Listener = l
	srv.Start()
	t.Cleanup(srv.Close)

	host, port, err := net.SplitHostPort(l.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	// As https://$(NODE_IP):10250 expands: no brackets.
	endpoint := "http://" + host + ":" + port
	if _, rerr := http.NewRequest(http.MethodGet, endpoint+"/metrics/cadvisor", nil); rerr == nil {
		t.Fatalf("%q already parses, so this test would pass without the normalisation", endpoint)
	}

	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte("token"), 0o600); err != nil {
		t.Fatal(err)
	}
	*kubeletEndpoint, *kubeletToken = endpoint, tokenFile
	*cadvisorOn, *nodeOn, *summaryOn = true, false, false
	*metricsOn, *logsOn = false, false
	*healthMetrics = false
	*scrapeInterval = time.Hour // one cycle, then park

	cc, err := compileConfig(agentConfig{}, "")
	if err != nil {
		t.Fatalf("compileConfig refused the manifest-shaped IPv6 endpoint %q: %v", endpoint, err)
	}
	var wg sync.WaitGroup
	p := &pipelines{wg: &wg, log: slog.New(slog.NewTextHandler(io.Discard, nil)), kubeletBase: cc.kubeletBase}
	ctx, cancel := context.WithCancel(context.Background())
	if sc := p.startScraper(ctx); sc == nil {
		cancel()
		t.Fatal("no Scraper was built for an agent whose only pipeline is -cadvisor")
	}
	defer func() {
		cancel()
		wg.Wait()
	}()

	select {
	case got := <-paths:
		if got != "/metrics/cadvisor" {
			t.Fatalf("the kubelet was asked for %q, want /metrics/cadvisor", got)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the IPv6 kubelet was never asked for anything: every request died in net/url before it was issued")
	}
}

// `fd00::1:8443` parses both as host and port and as one address. The address
// reading would dial a host that does not exist, so a trailing decimal group is
// a port.
func TestKubeletBaseReadsAShortPortAsAPort(t *testing.T) {
	for _, in := range []string{
		"https://fd00::1:8443", "https://fd00::1:9090", "https://fd00::1:4317",
		"https://fd00::1:443", "https://fd00:10::5:8443", "https://::1:443",
	} {
		got, err := kubeletBase(in)
		if err != nil {
			t.Fatalf("kubeletBase(%q) = %v", in, err)
		}
		host, port, err := net.SplitHostPort(strings.TrimPrefix(got, "https://"))
		if err != nil {
			t.Fatalf("kubeletBase(%q) = %q, which carries no port at all: %v", in, got, err)
		}
		wantPort := in[strings.LastIndex(in, ":")+1:]
		if port != wantPort {
			t.Errorf("kubeletBase(%q) = %q: port %q, want %q — the port was folded into the address", in, got, port, wantPort)
		}
		if net.ParseIP(host) == nil {
			t.Errorf("kubeletBase(%q) = %q: host %q is not an address", in, got, host)
		}
	}
}

// A trailing group that is not all decimal, or explicit brackets, still gives
// the port-less reading.
func TestKubeletBaseStillAcceptsAPortLessIPv6Address(t *testing.T) {
	for _, tc := range []struct{ in, want string }{
		{"https://fd00:10::5", "https://[fd00:10::5]"},
		{"https://fd00::abcd", "https://[fd00::abcd]"},
		{"https://[fd00::1:8443]", "https://[fd00::1:8443]"}, // the address really was meant
	} {
		got, err := kubeletBase(tc.in)
		if err != nil {
			t.Fatalf("kubeletBase(%q) = %v", tc.in, err)
		}
		if got != tc.want {
			t.Errorf("kubeletBase(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}
