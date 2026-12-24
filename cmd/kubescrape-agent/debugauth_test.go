// SPDX-License-Identifier: MIT

package main

// These tests act as a neighbour pod reading the node's exported telemetry from
// the agent's -listen port.

import (
	"bufio"
	"context"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/ptrace"

	"github.com/JohanLindvall/kubescrape/internal/agent/debugtap"
	"github.com/JohanLindvall/kubescrape/internal/agent/tailer"
	"github.com/JohanLindvall/kubescrape/internal/cli"
	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/internal/peerip"
)

// victimLine must never leave the process through an unauthenticated read.
const victimLine = "victim-tenant: db_password=hunter2 for finance"

type nopExporter struct{}

func (nopExporter) ExportLogs(context.Context, plog.Logs) error          { return nil }
func (nopExporter) ExportMetrics(context.Context, pmetric.Metrics) error { return nil }
func (nopExporter) ExportTraces(context.Context, ptrace.Traces) error    { return nil }

func victimLogs() plog.Logs {
	ld := plog.NewLogs()
	rl := ld.ResourceLogs().AppendEmpty()
	rl.Resource().Attributes().PutStr("k8s.namespace.name", "finance-prod")
	rl.ScopeLogs().AppendEmpty().LogRecords().AppendEmpty().Body().SetStr(victimLine)
	return ld
}

// remoteConn reports a pod IP as the peer. A sender cannot choose its TCP peer
// address, which is why the loopback exemption is safe and why the test fakes it
// at the listener.
type remoteConn struct{ net.Conn }

func (c remoteConn) RemoteAddr() net.Addr {
	return &net.TCPAddr{IP: net.IPv4(10, 244, 3, 7), Port: 34512}
}

type remoteListener struct{ net.Listener }

func (l remoteListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return remoteConn{c}, nil
}

// tapServer serves the real debugMux, since the gate is only as good as its
// registration. fromPod makes connections appear to come from another pod.
func tapServer(t *testing.T, tokenFile string, fromPod bool) (*httptest.Server, *debugtap.Tap) {
	t.Helper()
	tap := debugtap.New(nopExporter{})
	log := slog.New(cli.NewLogfmtHandler(os.Stderr, slog.LevelError))
	guard, err := newDebugGuard(context.Background(), tokenFile, log)
	if err != nil {
		t.Fatal(err)
	}
	p := &pipelines{log: log, ready: newReadiness(), debugTap: tap}
	srv := httptest.NewUnstartedServer(p.debugMux(guard, nil, nil))
	if fromPod {
		srv.Listener = remoteListener{srv.Listener}
	}
	srv.Start()
	t.Cleanup(srv.Close)
	return srv, tap
}

// streamRequest bounds the stream with a deadline. Only a client disconnect ends
// it, so without one a delivery regression would block until go test's timeout.
func streamRequest(t *testing.T, url string) *http.Request {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	t.Cleanup(cancel)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	return req
}

// streamCarriesTheVictimLine drives the tap until the payload arrives. resp must
// come from streamRequest, or a false return is never reached.
func streamCarriesTheVictimLine(t *testing.T, resp *http.Response, tap *debugtap.Tap) bool {
	t.Helper()
	sc := bufio.NewScanner(resp.Body)
	sc.Buffer(make([]byte, 0, 1<<20), 1<<20)
	if !sc.Scan() || !strings.HasPrefix(sc.Text(), "#") {
		t.Fatalf("no banner line: %q", sc.Text())
	}
	// The subscriber is registered before the banner, so exporting cannot race it.
	deadline := time.Now().Add(5 * time.Second)
	go func() {
		for time.Now().Before(deadline) {
			_ = tap.ExportLogs(context.Background(), victimLogs())
			time.Sleep(5 * time.Millisecond)
		}
	}()
	for sc.Scan() {
		if strings.Contains(sc.Text(), victimLine) {
			return true
		}
	}
	return false
}

// With no -debug-token-file, a request from another pod is refused, and the
// refusal carries none of the data.
func TestNeighbourPodCannotReadTheOtlpStream(t *testing.T) {
	before := obs.DebugRefused.WithLabelValues("no_token").Value()
	srv, _ := tapServer(t, "", true)

	resp, err := http.Get(srv.URL + "/debug/otlp?signal=logs&sample=100&attr=k8s.namespace.name%3Dfinance-*")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("an unauthenticated pod got %d from /debug/otlp, want 403: the node's whole log feed is readable",
			resp.StatusCode)
	}
	body := make([]byte, 4096)
	n, _ := resp.Body.Read(body)
	if strings.Contains(string(body[:n]), victimLine) {
		t.Fatalf("the refusal leaked the payload: %q", string(body[:n]))
	}
	if !strings.Contains(string(body[:n]), "-debug-token-file") {
		t.Errorf("the refusal does not name the flag that grants access, so it reads as a bug: %q", string(body[:n]))
	}
	if d := obs.DebugRefused.WithLabelValues("no_token").Value() - before; d != 1 {
		t.Errorf("kubescrape_debug_refused_total{reason=no_token} moved by %v, want 1: a refusal nobody can see gets configured away", d)
	}
}

// With a token configured the refusal is a 401 challenge, not a 403.
func TestNeighbourPodWithoutTheTokenIsChallenged(t *testing.T) {
	dir := t.TempDir()
	tokenFile := filepath.Join(dir, "token")
	if err := os.WriteFile(tokenFile, []byte("s3cret-debug-token\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	before := obs.DebugRefused.WithLabelValues("unauthenticated").Value()
	srv, _ := tapServer(t, tokenFile, true)

	for _, header := range []string{"", "Bearer wrong-token", "Basic s3cret-debug-token"} {
		req, _ := http.NewRequest(http.MethodGet, srv.URL+"/debug/otlp?signal=logs", nil)
		if header != "" {
			req.Header.Set("Authorization", header)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("Authorization %q got %d, want 401", header, resp.StatusCode)
		}
		if resp.Header.Get("WWW-Authenticate") == "" {
			t.Errorf("no challenge on the 401, so a client cannot tell wrong-credentials from wrong-URL")
		}
	}
	if d := obs.DebugRefused.WithLabelValues("unauthenticated").Value() - before; d != 3 {
		t.Errorf("kubescrape_debug_refused_total{reason=unauthenticated} moved by %v, want 3", d)
	}
}

// A pod holding the token may read the stream from anywhere.
func TestTheTokenGrantsTheStreamFromAnotherPod(t *testing.T) {
	dir := t.TempDir()
	tokenFile := filepath.Join(dir, "token")
	if err := os.WriteFile(tokenFile, []byte("s3cret-debug-token\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	srv, tap := tapServer(t, tokenFile, true)

	req := streamRequest(t, srv.URL+"/debug/otlp?signal=logs&sample=100")
	req.Header.Set("Authorization", "Bearer s3cret-debug-token")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("a token-bearing read got %d, want 200", resp.StatusCode)
	}
	if !streamCarriesTheVictimLine(t, resp, tap) {
		t.Error("the token-bearing client never received a payload: the fix broke the surface it was protecting")
	}
}

// The kubelet dials 127.0.0.1 inside the pod for a port-forward, so it arrives
// as loopback and must work with no flag set.
func TestPortForwardStillReadsTheStreamWithNoToken(t *testing.T) {
	srv, tap := tapServer(t, "", false)

	resp, err := http.DefaultClient.Do(streamRequest(t, srv.URL+"/debug/otlp?signal=logs&sample=100"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("a local (port-forward) read got %d, want 200", resp.StatusCode)
	}
	if !streamCarriesTheVictimLine(t, resp, tap) {
		t.Error("a local read never received a payload")
	}
}

// A forwarding header, even an empty one, means the loopback peer is a relay and
// proves nothing about the caller. Via matters most: RFC 9110 requires it, and a
// proxy may send nothing else.
func TestALocalButForwardedRequestIsRefused(t *testing.T) {
	before := obs.DebugRefused.WithLabelValues("forwarded").Value()
	srv, _ := tapServer(t, "", false)

	example := map[string]string{"Forwarded": "for=10.244.3.7", "Via": "1.1 envoy"}
	type hop struct{ header, value string }
	var cases []hop
	for _, h := range peerip.ForwardingHeaders() {
		v, ok := example[h]
		if !ok {
			v = "10.244.3.7"
		}
		cases = append(cases, hop{h, v})
	}
	cases = append(cases, hop{"X-Forwarded-For", ""})
	for _, tc := range cases {
		req, _ := http.NewRequest(http.MethodGet, srv.URL+"/debug/otlp?signal=logs", nil)
		req.Header[tc.header] = []string{tc.value}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusForbidden {
			t.Fatalf("%s: %q got %d, want 403: a relayed request wears the relay's address", tc.header, tc.value, resp.StatusCode)
		}
	}
	if d := obs.DebugRefused.WithLabelValues("forwarded").Value() - before; d != float64(len(cases)) {
		t.Errorf("kubescrape_debug_refused_total{reason=forwarded} moved by %v, want %d", d, len(cases))
	}
}

// Falling back to local-only would hide a wrong mount from an operator who asked
// for a token.
func TestAnUnreadableDebugTokenFileIsFatal(t *testing.T) {
	_, err := newDebugGuard(context.Background(), filepath.Join(t.TempDir(), "absent"),
		slog.New(cli.NewLogfmtHandler(os.Stderr, slog.LevelError)))
	if err == nil {
		t.Fatal("an unreadable -debug-token-file was accepted; the gate would fall back to local-only unannounced")
	}
}

// /debug/tailer enumerates every log file on the node and is gated. Kubelet
// probes and the homepage must keep answering unauthenticated callers.
func TestOnlyTheDataBearingSurfacesAreGated(t *testing.T) {
	tap := debugtap.New(nopExporter{})
	log := slog.New(cli.NewLogfmtHandler(os.Stderr, slog.LevelError))
	guard, err := newDebugGuard(context.Background(), "", log)
	if err != nil {
		t.Fatal(err)
	}
	p := &pipelines{log: log, ready: newReadiness(), debugTap: tap}
	srv := httptest.NewUnstartedServer(p.debugMux(guard, tailer.New(tailer.Config{}), nil))
	srv.Listener = remoteListener{srv.Listener}
	srv.Start()
	defer srv.Close()

	for path, want := range map[string]int{
		"/debug/tailer":  http.StatusForbidden,
		"/debug/otlp":    http.StatusForbidden,
		"/debug/otlp/ui": http.StatusForbidden,
		"/healthz":       http.StatusOK,
		"/readyz":        http.StatusOK,
		"/debug":         http.StatusOK,
	} {
		resp, err := http.Get(srv.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != want {
			t.Errorf("GET %s from a pod IP = %d, want %d", path, resp.StatusCode, want)
		}
	}
}

// Who may read the telemetry feed must be answerable from -check-config and the
// startup log.
func TestTheStartupSummaryNamesWhoMayReadTheDebugStream(t *testing.T) {
	restoreSummaryFlags(t)
	tok := *debugToken
	t.Cleanup(func() { *debugToken = tok })

	*debugToken = ""
	if got := summaryLines(t, agentConfig{})["effective listeners"]["debugAccess"]; got != "local-only" {
		t.Errorf("debugAccess = %q with no token file, want local-only", got)
	}
	*debugToken = "/var/run/secrets/kubescrape/debug-token"
	if got := summaryLines(t, agentConfig{})["effective listeners"]["debugAccess"]; got != "token" {
		t.Errorf("debugAccess = %q with a token file, want token", got)
	}
	// Without -listen there is no debug server and the token file is not read.
	addr := *listen
	t.Cleanup(func() { *listen = addr })
	*listen = ""
	if got := summaryLines(t, agentConfig{})["effective listeners"]["debugAccess"]; got != "(no -listen)" {
		t.Errorf("debugAccess = %q with -listen empty and a token file set, want (no -listen)", got)
	}
}

// DNS rebinding: during a port-forward, a web page whose name resolves to
// 127.0.0.1 opens a genuinely local connection and could read every log line.
// Only the Host header still carries the page's name, so refuse() checks it.
func TestARebindingBrowserPageCannotReadTheStream(t *testing.T) {
	before := obs.DebugRefused.WithLabelValues("host").Value()
	// Loopback, as the kubelet's port-forward delivers it.
	srv, _ := tapServer(t, "", false)

	for _, host := range []string{"evil.example.com", "evil.example.com:8081", "attacker.test"} {
		req, _ := http.NewRequest(http.MethodGet, srv.URL+"/debug/otlp?signal=logs&sample=100", nil)
		// Request.Host overrides the URL's authority on the wire, as rebinding does.
		req.Host = host
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		body := make([]byte, 4096)
		n, _ := resp.Body.Read(body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusForbidden {
			t.Fatalf("a loopback connection with Host %q got %d, want 403: a rebound browser page reads the "+
				"node's whole log feed", host, resp.StatusCode)
		}
		if strings.Contains(string(body[:n]), victimLine) {
			t.Fatalf("the refusal leaked the payload: %q", string(body[:n]))
		}
	}
	if d := obs.DebugRefused.WithLabelValues("host").Value() - before; d != 3 {
		t.Errorf("kubescrape_debug_refused_total{reason=host} moved by %v, want 3", d)
	}
}

// Every Host a direct loopback client can send must still work with no token.
func TestEveryLoopbackHostFormStillReadsTheStream(t *testing.T) {
	srv, tap := tapServer(t, "", false)
	_, port, err := net.SplitHostPort(strings.TrimPrefix(srv.URL, "http://"))
	if err != nil {
		t.Fatal(err)
	}

	for _, host := range []string{
		"localhost:" + port,
		"127.0.0.1:" + port,
		"[::1]:" + port,
		"127.0.0.7:" + port, // the whole 127/8
		"localhost",         // a client that omits the port
		"localhost.",        // fully qualified
	} {
		req, _ := http.NewRequest(http.MethodGet, srv.URL+"/debug/otlp?signal=logs", nil)
		req.Host = host
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Errorf("Host %q got %d, want 200: the rebinding fix broke a legitimate port-forward", host,
				resp.StatusCode)
		}
		// More streams than the subscriber cap: the server detaches a closed client
		// asynchronously, so wait or the next request may get a 503.
		waitForStreams(t, tap, 0)
	}
}

func waitForStreams(t *testing.T, tap *debugtap.Tap, n int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for tap.Streams() != n {
		if time.Now().After(deadline) {
			t.Fatalf("%d streams still attached after 5s, want %d", tap.Streams(), n)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// HTTP/1.0 may omit Host, which claims no name. Unit-level because Go's client
// always sends one.
func TestDebugLocalHostAcceptsOnlyLoopbackNames(t *testing.T) {
	for host, want := range map[string]bool{
		"":                    true,
		"localhost":           true,
		"LocalHost:8081":      true,
		"127.0.0.1:8081":      true,
		"[::1]:8081":          true,
		"::1":                 true,
		"[::ffff:127.0.0.1]":  true,
		"evil.example.com":    false,
		"kubescrape-agent":    false,
		"10.244.3.7:8081":     false,
		"localhost.evil.test": false,
		"notlocalhost":        false,
		"[::ffff:10.244.3.7]": false,
	} {
		if got := debugLocalHost(host); got != want {
			t.Errorf("debugLocalHost(%q) = %v, want %v", host, got, want)
		}
	}
}

// The token replaces the Host check: a proxied UI legitimately rewrites Host.
func TestTheTokenIsUnaffectedByTheHostCheck(t *testing.T) {
	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte("s3cret-debug-token\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	srv, tap := tapServer(t, tokenFile, false)

	req := streamRequest(t, srv.URL+"/debug/otlp?signal=logs&sample=100")
	req.Host = "debug.internal.example.com"
	req.Header.Set("Authorization", "Bearer s3cret-debug-token")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("a token-bearing read through a proxy that rewrote Host got %d, want 200", resp.StatusCode)
	}
	if !streamCarriesTheVictimLine(t, resp, tap) {
		t.Error("the token-bearing client never received a payload")
	}
}

// debugSurfaces classifies every route debugMux registers. The open ones are:
//   - /healthz and /readyz: kubelet probes, exposing only gate names.
//   - /debug/targets: scrape-target state, the class the metadata service's /v1
//     routes already serve. No telemetry bodies and no credentials.
//   - /debug/transforms: a content hash of the operator's script.
//   - /debug, /debug/{$} and /: the homepage and its redirect, static links.
var debugSurfaces = map[string]bool{ // pattern -> must be behind guard.protect
	"/healthz":          false,
	"/readyz":           false,
	"/debug/tailer":     true,
	"/debug/targets":    false,
	"/debug/otlp":       true,
	"/debug/otlp/ui":    true,
	"/debug/transforms": false,
	"/debug":            false,
	"/debug/{$}":        false,
	"/{$}":              false,
}

// Reads the routing table's source, since a runtime probe can only ask about
// paths the test already knows.
func TestEveryDebugRouteIsClassified(t *testing.T) {
	src, err := os.ReadFile("debugserver.go")
	if err != nil {
		t.Fatal(err)
	}
	body := string(src)
	start := strings.Index(body, "func (p *pipelines) debugMux(")
	if start < 0 {
		t.Fatal("debugMux is gone from debugserver.go; this test can no longer see the routing table it audits")
	}
	end := strings.Index(body[start:], "\n\treturn mux\n}")
	if end < 0 {
		t.Fatal("cannot find the end of debugMux")
	}
	body = body[start : start+end]

	re := regexp.MustCompile(`mux\.HandleFunc\("GET ([^"]+)",\s*(\S*)`)
	seen := map[string]bool{}
	for _, m := range re.FindAllStringSubmatch(body, -1) {
		pattern, handler := m[1], m[2]
		gated, known := debugSurfaces[pattern]
		if !known {
			t.Errorf("debugMux registers GET %s, which debugSurfaces does not classify: decide whether it is "+
				"data-bearing (guard.protect) or open, and say why here", pattern)
			continue
		}
		seen[pattern] = true
		if got := strings.HasPrefix(handler, "guard.protect("); got != gated {
			t.Errorf("GET %s behind guard.protect = %v, want %v", pattern, got, gated)
		}
	}
	for pattern := range debugSurfaces {
		if !seen[pattern] {
			t.Errorf("debugSurfaces classifies GET %s but debugMux no longer registers it", pattern)
		}
	}
}

// The refused caller chooses the Host, so its length is bounded before logging.
// Quoting is internal/cli's.
func TestARefusedHostIsCutBeforeItIsLogged(t *testing.T) {
	hostile := strings.Repeat("a", 64*1024) + ".evil.test"
	got := debugLogHost(hostile)
	if len(got) > maxLoggedHostBytes+len("...(truncated)") {
		t.Errorf("a %d-byte Host logged as %d bytes", len(hostile), len(got))
	}
	if !strings.HasSuffix(got, "...(truncated)") {
		t.Errorf("the cut is invisible in the log line: %q", got[max(0, len(got)-32):])
	}
	if short := "localhost:8081"; debugLogHost(short) != short {
		t.Errorf("an ordinary Host was rewritten: %q", debugLogHost(short))
	}
}
