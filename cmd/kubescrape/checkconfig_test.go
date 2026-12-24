// SPDX-License-Identifier: MIT

package main

import (
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"
)

func discardLog() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// restoreFlags restores every flag validateConfig reads; they are package
// globals.
func restoreFlags(t *testing.T) {
	t.Helper()
	old := struct {
		listen, metrics, pprof, namespaces, tokenFile string
		monitors, auth                                bool
		resync, probe, wait, cache, meta              time.Duration
		otlpEndpoint, otlpProtocol                    string
		selfMetrics                                   time.Duration
		otlpHeaders                                   map[string]string
	}{*listen, *metricsListen, *pprofListen, *monitorNamespaces, *scrapeAuthTokenFile,
		*monitorsOn, *scrapeAuthOn, *resync, *apiserverProbeInterval, *maxWait, *cacheTTL, *metaCacheTTL,
		*otlpEndpoint, *otlpProtocol, *selfMetricsIntv, otlpHeaders.m}
	t.Cleanup(func() {
		*listen, *metricsListen, *pprofListen = old.listen, old.metrics, old.pprof
		*monitorNamespaces, *scrapeAuthTokenFile = old.namespaces, old.tokenFile
		*monitorsOn, *scrapeAuthOn = old.monitors, old.auth
		*resync, *apiserverProbeInterval = old.resync, old.probe
		*maxWait, *cacheTTL, *metaCacheTTL = old.wait, old.cache, old.meta
		*otlpEndpoint, *otlpProtocol, *selfMetricsIntv = old.otlpEndpoint, old.otlpProtocol, old.selfMetrics
		otlpHeaders.m = old.otlpHeaders
	})
}

// Without the refusal each of these starts and silently does the wrong thing.
func TestValidateConfigRefusesWhatARealStartCannotHonour(t *testing.T) {
	for _, tc := range []struct {
		name string
		set  func()
		want string
	}{
		{"scrape auth without a token file", func() { *scrapeAuthOn = true }, "-scrape-auth-token-file"},
		{"monitor namespace glob", func() { *monitorNamespaces = "kube-*" }, "EXACT namespace list"},
		{"monitor namespace that is not a name", func() { *monitorNamespaces = "Prod" }, "not a Kubernetes namespace name"},
		{"negative resync", func() { *resync = -time.Second }, "-resync"},
		{"negative probe interval", func() { *apiserverProbeInterval = -time.Second }, "-apiserver-probe-interval"},
		{"negative wait timeout", func() { *maxWait = -time.Second }, "-wait-timeout"},
		{"negative cache ttl", func() { *cacheTTL = -time.Second }, "-cache-ttl"},
		{"negative metadata cache ttl", func() { *metaCacheTTL = -time.Second }, "-metadata-cache-ttl"},
		{"empty listen", func() { *listen = "" }, "-listen is empty"},
		{"unparseable listener", func() { *pprofListen = "nonsense" }, "-pprof-listen"},
		{"two listeners on one address", func() { *metricsListen = *listen }, "address already in use"},
		// One socket spelled two ways.
		{"wildcard beside a bare port", func() { *listen, *metricsListen = ":9090", "0.0.0.0:9090" }, "-metrics-listen"},
		{"zero-padded port", func() { *metricsListen, *pprofListen = ":9090", ":09090" }, "-pprof-listen"},
		// Checked when a start creates the OTLP exporter.
		{"otlp protocol typo", func() { *otlpProtocol = "grcp" }, `protocol "grcp"`},
		{"otlp header the transport owns", func() { otlpHeaders.m = map[string]string{"Content-Type": "x"} }, `header "Content-Type"`},
		{"otlp endpoint empty", func() { *otlpEndpoint = "" }, "no endpoint"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			restoreFlags(t)
			tc.set()
			err := validateConfig(discardLog())
			if err == nil {
				t.Fatal("accepted; a real start would serve, silently, the wrong thing")
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error %q does not name %q", err, tc.want)
			}
		})
	}
}

// An address that parses as host:port can still fail at bind, whose error does not
// name the flag.
func TestValidateConfigRefusesAddressesThatCannotBeBound(t *testing.T) {
	for name, addr := range map[string]*string{"-listen": listen, "-metrics-listen": metricsListen, "-pprof-listen": pprofListen} {
		for _, bad := range []string{" :9099", ":9099 ", " ", ":99999", ":-1", ":abc"} {
			t.Run(name+"="+bad, func(t *testing.T) {
				restoreFlags(t)
				*addr = bad
				err := validateConfig(discardLog())
				if err == nil || !strings.Contains(err.Error(), fmt.Sprintf("%s %q", name, bad)) {
					t.Fatalf("err = %v, want a refusal naming the flag and its value", err)
				}
			})
		}
	}
}

// The token file's readability is not checked: a dry run may run where the Secret
// is not mounted.
func TestValidateConfigAcceptsTheShippedShapes(t *testing.T) {
	for _, tc := range []struct {
		name string
		set  func()
	}{
		{"defaults", func() {}},
		{"namespace list", func() { *monitorNamespaces = "monitoring, kube-system" }},
		{"scrape auth with a token file that does not exist here", func() {
			*scrapeAuthOn, *monitorsOn = true, true
			*scrapeAuthTokenFile = "/var/run/secrets/kubescrape/scrape-auth-token"
		}},
		{"observability listeners disabled", func() { *metricsListen, *pprofListen = "", "" }},
		// With self-metrics off nothing reads the -otlp-* flags.
		{"otlp flags unread with the push off", func() {
			*selfMetricsIntv = 0
			*otlpProtocol, *otlpEndpoint = "grcp", ""
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			restoreFlags(t)
			tc.set()
			if err := validateConfig(discardLog()); err != nil {
				t.Fatalf("refused a legal configuration: %v", err)
			}
		})
	}
}

const checkConfigArgsEnv = "KUBESCRAPE_TEST_CHECK_CONFIG_ARGS"

// runChild runs the real run() in a child process and returns its output and
// whether it exited non-zero. Only a child has a real exit status and command
// line.
func runChild(t *testing.T, argv ...string) (string, bool) {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=TestCheckConfigChild")
	cmd.Env = append(os.Environ(),
		checkConfigArgsEnv+"="+strings.Join(argv, " "),
		// The dry run must work without a kubeconfig.
		"KUBECONFIG=/nonexistent",
		"HOME="+t.TempDir(),
	)
	out, err := cmd.CombinedOutput()
	return string(out), err != nil
}

// CI reads the exit status.
func TestCheckConfigExitStatus(t *testing.T) {
	for _, tc := range []struct {
		name    string
		args    []string
		wantErr bool
		want    string
	}{
		{"scrape auth without a token file", []string{"-scrape-auth-secrets"}, true, "-scrape-auth-token-file"},
		{"monitor namespace glob", []string{"-monitor-namespaces=kube-*"}, true, "EXACT namespace list"},
		{"negative resync", []string{"-resync=-1s"}, true, "-resync"},
		{"otlp protocol typo", []string{"-otlp-protocol=grcp"}, true, `protocol "grcp"`},
		{"otlp header the transport owns", []string{"-otlp-header", "Content-Type=x"}, true, `header "Content-Type"`},
		{"nothing typed", nil, false, "config is valid"},
		{"the summary is printed", nil, false, "effective configuration"},
		// A missing kubeconfig does not make the configuration invalid.
		{"no api server here", nil, false, "no API server could be resolved"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out, failed := runChild(t, append([]string{"-check-config"}, tc.args...)...)
			if tc.wantErr != failed {
				t.Fatalf("-check-config %v exited failed=%v, want %v:\n%s", tc.args, failed, tc.wantErr, out)
			}
			if !strings.Contains(out, tc.want) {
				t.Fatalf("-check-config output does not name %q:\n%s", tc.want, out)
			}
		})
	}
}

// A dry run acquires nothing, so it passes on an address already in use.
func TestCheckConfigBindsNothing(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	addr := ln.Addr().String()

	out, failed := runChild(t, "-check-config", "-listen="+addr)
	if failed {
		t.Fatalf("-check-config tried to bind %s, which this test already holds:\n%s", addr, out)
	}
	if !strings.Contains(out, "config is valid") {
		t.Fatalf("-check-config did not reach its verdict:\n%s", out)
	}
}

// A start must refuse the same value, before it reads a kubeconfig.
func TestARealStartRunsTheSameValidation(t *testing.T) {
	out, failed := runChild(t, "-resync=-1s")
	if !failed {
		t.Fatalf("a real start accepted -resync=-1s:\n%s", out)
	}
	if !strings.Contains(out, "-resync") {
		t.Fatalf("a real start's refusal does not name the flag:\n%s", out)
	}
	if strings.Contains(out, "building kubernetes client config") {
		t.Fatalf("a real start reached the kubeconfig before validating its flags, so -check-config is not the same path:\n%s", out)
	}
}

// TestCheckConfigChild is the child half of the tests above. It runs the real
// run().
func TestCheckConfigChild(t *testing.T) {
	argv := os.Getenv(checkConfigArgsEnv)
	if argv == "" {
		t.Skip("child half of TestCheckConfigExitStatus")
	}
	os.Args = append([]string{"kubescrape"}, strings.Fields(argv)...)
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	os.Exit(0)
}
