// SPDX-License-Identifier: MIT

package main

import (
	"fmt"
	"strings"
	"testing"
)

// The tier binds up to four listeners from four flags. Two on one address pass
// every other check, and the loser of the bind race kills the process.
func TestValidateConfigRefusesCollidingTierListeners(t *testing.T) {
	defer restoreServiceGraphFlags(t)()
	*serviceGraphOn = true
	*serviceGraphToken = "/etc/kubescrape/service-graph/token"
	*serviceGraphEndpoint, *serviceGraphShards = "", 0
	*serviceGraphIngest = true
	*serviceGraphIngestGRPC, *serviceGraphIngestHTTP = ":4317", ":4318"

	// As the chart renders serviceGraph.port: 4317.
	*serviceGraphListen, *serviceGraphHTTPListen = ":4317", ""
	err := validateConfig(agentConfig{}, "")
	if err == nil {
		t.Fatal("-check-config accepted the internal receiver on an application port: the tier CrashLoops at bind")
	}
	if !strings.Contains(err.Error(), "-service-graph-listen") || !strings.Contains(err.Error(), "-service-graph-ingest-grpc") {
		t.Fatalf("error %q does not name both flags", err)
	}

	*serviceGraphListen = ":4319"
	if err := validateConfig(agentConfig{}, ""); err != nil {
		t.Fatalf("rejected the default port layout: %v", err)
	}

	// A listener the start never binds cannot collide.
	*serviceGraphIngest = false
	*serviceGraphListen = ":4317"
	if err := validateConfig(agentConfig{}, ""); err != nil {
		t.Fatalf("refused a collision with a listener -service-graph-ingest=false never binds: %v", err)
	}

	*serviceGraphIngest = true
	*serviceGraphListen, *serviceGraphHTTPListen = ":4319", ":4319"
	if err := validateConfig(agentConfig{}, ""); err == nil {
		t.Fatal("accepted the internal gRPC and HTTP receivers on one address")
	}

	// Off the tier, neither listener is bound.
	*serviceGraphOn = false
	if err := validateConfig(agentConfig{}, ""); err != nil {
		t.Fatalf("a colliding pair of tier listeners failed a workload that binds neither: %v", err)
	}
}

// Collisions are not limited to the tier: -ingest and -service-graph default to
// the same ports, and -pprof-listen can land on -metrics-listen.
func TestValidateConfigRefusesAnyTwoListenersOnOneAddress(t *testing.T) {
	defer restoreServiceGraphFlags(t)()
	ingest, igrpc, ihttp := *ingestOn, *ingestGRPC, *ingestHTTP
	lst, mtr, pprof := *listen, *metricsListen, *pprofListen
	defer func() {
		*ingestOn, *ingestGRPC, *ingestHTTP = ingest, igrpc, ihttp
		*listen, *metricsListen, *pprofListen = lst, mtr, pprof
	}()

	// The shipped DaemonSet defaults.
	*ingestOn, *serviceGraphOn = false, false
	*listen, *metricsListen, *pprofListen = ":8081", ":9090", ""
	if err := validateConfig(agentConfig{}, ""); err != nil {
		t.Fatalf("the default listener layout was refused: %v", err)
	}

	*ingestOn, *ingestGRPC, *ingestHTTP = true, ":4317", ":4318"
	if err := validateConfig(agentConfig{}, ""); err != nil {
		t.Fatalf("-ingest on its own default ports was refused: %v", err)
	}

	// The same flags with the tier on, where they collide.
	*serviceGraphOn = true
	*serviceGraphToken = "/etc/kubescrape/service-graph/token"
	*serviceGraphEndpoint, *serviceGraphShards = "", 0
	*serviceGraphListen, *serviceGraphHTTPListen = ":4319", ""
	*serviceGraphIngest = true
	*serviceGraphIngestGRPC, *serviceGraphIngestHTTP = ":4317", ":4318"
	err := validateConfig(agentConfig{}, "")
	if err == nil {
		t.Fatal("-check-config accepted -ingest beside -service-graph on one set of ports: both bind :4317 and the loser CrashLoops")
	}
	if !strings.Contains(err.Error(), "-ingest-grpc-endpoint") || !strings.Contains(err.Error(), "-service-graph-ingest-grpc") {
		t.Fatalf("error %q does not name both flags", err)
	}

	*ingestOn, *serviceGraphOn = false, false
	*pprofListen = ":9090"
	err = validateConfig(agentConfig{}, "")
	if err == nil {
		t.Fatal("-check-config accepted -pprof-listen on -metrics-listen's address")
	}
	if !strings.Contains(err.Error(), "-pprof-listen") || !strings.Contains(err.Error(), "-metrics-listen") {
		t.Fatalf("error %q does not name both flags", err)
	}

	// The same socket spelled another way (cli.SameListenAddr).
	*pprofListen = "0.0.0.0:9090"
	if err := validateConfig(agentConfig{}, ""); err == nil {
		t.Fatal("-check-config accepted -pprof-listen=0.0.0.0:9090 beside -metrics-listen=:9090")
	}

	// Refused here because net.Listen's error would not name the flag.
	*pprofListen = "9091"
	err = validateConfig(agentConfig{}, "")
	if err == nil || !strings.Contains(err.Error(), "-pprof-listen") {
		t.Fatalf("an unparseable -pprof-listen was not refused by name: %v", err)
	}

	// An empty listener is disabled and collides with nothing.
	*listen, *metricsListen, *pprofListen = "", "", ""
	if err := validateConfig(agentConfig{}, ""); err != nil {
		t.Fatalf("three disabled listeners were read as a collision: %v", err)
	}
}

// An address that parses as host:port can still fail at bind, whose error does not
// name the flag.
func TestValidateConfigRefusesAddressesThatCannotBeBound(t *testing.T) {
	defer restoreServiceGraphFlags(t)()
	on := *ingestOn
	defer func() { *ingestOn = on }()
	*ingestOn, *serviceGraphOn = true, false

	for name, addr := range map[string]*string{
		"-listen": listen, "-metrics-listen": metricsListen, "-pprof-listen": pprofListen,
		"-ingest-grpc-endpoint": ingestGRPC, "-ingest-http-endpoint": ingestHTTP,
	} {
		old := *addr
		for _, bad := range []string{" :9099", ":9099 ", " ", ":99999", ":-1", ":abc"} {
			*addr = bad
			err := validateConfig(agentConfig{}, "")
			if err == nil || !strings.Contains(err.Error(), fmt.Sprintf("%s %q", name, bad)) {
				t.Errorf("%s=%q: err = %v, want a refusal naming the flag and its value", name, bad, err)
			}
		}
		*addr = old
	}
}

// Without its own key a listener would print under "" or a sibling's key on the
// "effective listeners" startup line.
func TestEveryListenerHasADistinctSummaryKey(t *testing.T) {
	defer restoreServiceGraphFlags(t)()
	on := *ingestOn
	defer func() { *ingestOn = on }()
	*ingestOn, *serviceGraphOn, *serviceGraphIngest = true, true, true

	ls := processListeners()
	if len(ls) != 9 {
		t.Fatalf("expected all nine listeners with every toggle on, got %d", len(ls))
	}
	seen := map[string]string{}
	for _, l := range ls {
		if l.key == "" {
			t.Errorf("%s has no summary key", l.flag)
			continue
		}
		if prev, dup := seen[l.key]; dup {
			t.Errorf("%s and %s share the summary key %q", prev, l.flag, l.key)
		}
		seen[l.key] = l.flag
	}
}
