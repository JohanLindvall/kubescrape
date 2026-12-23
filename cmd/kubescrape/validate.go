// SPDX-License-Identifier: MIT

package main

// The pre-flight, which -check-config runs alone. It acquires nothing and stops at
// the environment: whether the token file is readable or the API server answers is
// the real start's to judge, since a dry run may be off-cluster.

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/util/validation"

	"github.com/JohanLindvall/kubescrape/internal/cli"
	"github.com/JohanLindvall/kubescrape/internal/server"
)

// validateConfig is every refusal made before anything is acquired, plus the
// warnings. run() and -check-config must both call it, or a dry run could pass a
// config the process then refuses.
func validateConfig(log *slog.Logger) error {
	if err := checkFlagValues(); err != nil {
		return err
	}
	if err := checkListenAddrs(); err != nil {
		return err
	}
	if err := checkMonitorNamespaces(*monitorNamespaces); err != nil {
		return err
	}
	// The server's own rule, shape only: newScrapeAuthTokens judges the file at
	// the real start.
	if err := scrapeAuthShape().Validate(); err != nil {
		return err
	}
	// The exporter's own shape check over the Config run() hands it. Skipped with
	// the push off, where nothing reads the -otlp-* flags.
	if *selfMetricsIntv > 0 {
		if err := selfExportConfig().Validate(); err != nil {
			return fmt.Errorf("-otlp-* (self-metrics exporter): %w", err)
		}
	}
	if err := checkWaiterCap(*maxWaiters, log); err != nil {
		return err
	}
	logConfigWarnings(log)
	return nil
}

// checkFlagValues refuses flag values that would start fine and then silently do
// the wrong thing.
func checkFlagValues() error {
	// client-go reads a negative period as a deadline always in the past, so every
	// informer would resync continuously.
	if *resync < 0 {
		return fmt.Errorf("-resync %v: must not be negative (0 disables periodic resync)", *resync)
	}
	// time.NewTicker panics on a negative interval, and reading it as "disabled"
	// would silently remove the one API-server outage signal.
	if *apiserverProbeInterval < 0 {
		return fmt.Errorf("-apiserver-probe-interval %v: must not be negative (0 disables the probe)", *apiserverProbeInterval)
	}
	for _, d := range []struct {
		flag        string
		value       time.Duration
		consequence string
	}{
		{"wait-timeout", *maxWait,
			"no container lookup would block at all, so the ~1s gap between a container starting and the kubelet posting its ID becomes a miss on the FIRST log line of every container on every node (0 says the same thing on purpose)"},
		{"cache-ttl", *cacheTTL,
			"a deleted pod's tombstone would expire before the sweeper's next pass, so a draining pod's last logs lose their attribution (0 says the same thing on purpose)"},
		{"metadata-cache-ttl", *metaCacheTTL,
			"the response cache headers are simply off — the handlers read any non-positive TTL that way — so every agent re-fetches every document each cycle instead of revalidating it with a 304 (0 is the documented spelling of that)"},
	} {
		if d.value < 0 {
			return fmt.Errorf("-%s %v: a negative duration is a typo rather than a mode — %s", d.flag, d.value, d.consequence)
		}
	}
	return nil
}

// checkListenAddrs refuses listener mistakes that leave a running pod unreachable,
// or that fail at bind without naming the flag (cli.CheckListeners).
func checkListenAddrs() error {
	// Empty means off for the observability listeners; -listen has no off.
	if strings.TrimSpace(*listen) == "" {
		return errors.New("-listen is empty: net/http reads an empty address as \":http\", so the metadata API would bind port 80 " +
			"while the manifests' probes, Service and agents all address the configured port. Pass a host:port (the default is :8080)")
	}
	return cli.CheckListeners([]cli.Listener{
		{Flag: "-listen", Addr: *listen},
		{Flag: "-metrics-listen", Addr: *metricsListen},
		{Flag: "-pprof-listen", Addr: *pprofListen, Note: cli.PprofNote},
	})
}

// checkMonitorNamespaces refuses an entry that can never match. The flag is an
// exact set, while `namespaces` in the agent's log-source config takes globs, so
// `kube-*` looks valid here but would silently drop the monitors it names.
func checkMonitorNamespaces(s string) error {
	for _, ns := range cli.SplitList(s) {
		if strings.ContainsAny(ns, "*?[") {
			return fmt.Errorf("-monitor-namespaces %q: this flag is an EXACT namespace list, not a glob — the entry would be compared literally and match nothing, "+
				"so every ServiceMonitor and PodMonitor it was meant to allow is silently never indexed. List the namespaces", ns)
		}
		if msgs := validation.IsDNS1123Label(ns); len(msgs) > 0 {
			return fmt.Errorf("-monitor-namespaces %q is not a Kubernetes namespace name (%s), so it can never match and the monitors it was meant to allow are silently never indexed",
				ns, strings.Join(msgs, "; "))
		}
	}
	return nil
}

// scrapeAuthShape builds the Config fields Validate reads from the two flags,
// with placeholders: the check is nil-ness, and a dry run acquires neither a client
// nor the token file.
func scrapeAuthShape() server.Config {
	var cfg server.Config
	if *scrapeAuthOn {
		cfg.Secrets = placeholderSecrets{}
	}
	if strings.TrimSpace(*scrapeAuthTokenFile) != "" {
		cfg.ScrapeAuthTokens = func() []string { return nil }
	}
	return cfg
}

// placeholderSecrets is a non-nil server.SecretReader that reads nothing.
type placeholderSecrets struct{}

func (placeholderSecrets) Get(context.Context, string, string, string) (string, error) {
	return "", errors.New("placeholder secret reader: -check-config acquires no Kubernetes client")
}

// logConfigWarnings names the combinations that start fine but are almost
// certainly not what was meant.
func logConfigWarnings(log *slog.Logger) {
	// Warned, not refused: -servicemonitors with the CRD absent legitimately
	// leaves no index either.
	if *scrapeAuthOn && !*monitorsOn {
		log.Warn("-scrape-auth-secrets has no effect without -servicemonitors: " +
			"the served allowlist is derived from indexed monitors, so every request will 404 — " +
			"the cluster-wide `secrets: get` grant it requires is unused")
	}
}
