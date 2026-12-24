// SPDX-License-Identifier: MIT

package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JohanLindvall/logfmt"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes/fake"
	coretesting "k8s.io/client-go/testing"

	"github.com/JohanLindvall/kubescrape/internal/cli"
	"github.com/JohanLindvall/kubescrape/internal/logdedupe"
	"github.com/JohanLindvall/kubescrape/internal/services"
	"github.com/JohanLindvall/kubescrape/internal/store"
	"github.com/JohanLindvall/kubescrape/internal/testsupport"
)

// summaryLines renders the startup summary through the production handler and
// maps each line's pairs by its msg.
func summaryLines(t *testing.T, apiServer string) map[string]map[string]string {
	t.Helper()
	var buf bytes.Buffer
	logStartupSummary(slog.New(cli.NewLogfmtHandler(&buf, slog.LevelInfo)), apiServer)
	out := map[string]map[string]string{}
	for line := range bytes.SplitSeq(bytes.TrimSuffix(buf.Bytes(), []byte("\n")), []byte("\n")) {
		if err := logfmt.Validate(line); err != nil {
			t.Fatalf("summary line is not logfmt: %v\n%s", err, line)
		}
		pairs := map[string]string{}
		var msg string
		_ = logfmt.Iterate(line, func(k, v []byte) bool {
			if string(k) == "msg" {
				msg = string(v)
			} else {
				pairs[string(k)] = string(v)
			}
			return true
		})
		out[msg] = pairs
	}
	return out
}

// Nobody passes the API server explicitly, so the summary must name it.
func TestStartupSummaryNamesTheAPIServerListenersAndLimits(t *testing.T) {
	lines := summaryLines(t, "https://10.96.0.1:443")
	want := map[string][]string{
		"effective configuration": {"servicemonitors", "monitorNamespaces", "scrapeAuthSecrets", "selfAttributes", "logLevel"},
		"effective destinations": {"apiServer", "kubeconfig", "otlpEndpoint", "otlpProtocol", "otlpCompression",
			"otlpCompressionLevel", "otlpInsecure", "otlpTLSSkipVerify", "otlpCAFile", "otlpBearerTokenFile", "otlpTimeout"},
		"effective listeners": {"listen", "metricsListen", "pprofListen"},
		"effective identity":  {"namespace", "serviceName", "instance", "selfMetricsInterval"},
		"effective limits":    {"waitTimeout", "maxBlockedLookups", "cacheTTL", "metadataCacheTTL", "resync", "apiserverProbeInterval"},
	}
	for msg, keys := range want {
		pairs, ok := lines[msg]
		if !ok {
			t.Errorf("the summary has no %q line", msg)
			continue
		}
		for _, k := range keys {
			if _, ok := pairs[k]; !ok {
				t.Errorf("%q does not report %q: %v", msg, k, pairs)
			}
		}
	}
	if got := lines["effective destinations"]["apiServer"]; got != "https://10.96.0.1:443" {
		t.Errorf("apiServer = %q, want the resolved host", got)
	}
	if got := lines["effective identity"]["serviceName"]; got != "kubescrape" {
		t.Errorf("serviceName = %q, want the name serviceSelfResource stamps", got)
	}
}

// The namespace list keeps the flag's order, so summaries can be compared across
// restarts.
func TestStartupSummaryReportsPathsAndAStableNamespaceList(t *testing.T) {
	tokenFile, nss := *scrapeAuthTokenFile, *monitorNamespaces
	t.Cleanup(func() { *scrapeAuthTokenFile, *monitorNamespaces = tokenFile, nss })
	*scrapeAuthTokenFile = "/var/run/secrets/kubescrape/scrape-auth-token"
	*monitorNamespaces = "b, a ,c"

	cfg := summaryLines(t, "x")["effective configuration"]
	if cfg["scrapeAuthTokenFile"] != "/var/run/secrets/kubescrape/scrape-auth-token" {
		t.Errorf("scrapeAuthTokenFile = %q, want the path", cfg["scrapeAuthTokenFile"])
	}
	if cfg["monitorNamespaces"] != "b,a,c" {
		t.Errorf("monitorNamespaces = %q, want the flag's order preserved", cfg["monitorNamespaces"])
	}
	*monitorNamespaces = ""
	if got := summaryLines(t, "x")["effective configuration"]["monitorNamespaces"]; got != "(all)" {
		t.Errorf("monitorNamespaces = %q with the flag empty, want (all) — an empty value reads as 'none honoured'", got)
	}
}

// /readyz waits for every cache, so one that never syncs is a 503 for good. The
// gate's name tells the operator which RBAC rule is missing.
func TestWaitForCachesNamesTheCacheThatWillNotSync(t *testing.T) {
	grace, rewarn := cacheSyncGrace, cacheSyncReWarn
	cacheSyncGrace, cacheSyncReWarn = 10*time.Millisecond, 20*time.Millisecond
	t.Cleanup(func() { cacheSyncGrace, cacheSyncReWarn = grace, rewarn })

	var pods, replicasets atomic.Bool
	pods.Store(true)
	gates := []syncGate{{"pods", pods.Load}, {"replicasets", replicasets.Load}}
	var buf testsupport.LogBuffer
	ready := make(chan struct{})
	ctx := t.Context()
	go waitForCaches(ctx, gates, store.New(time.Minute), slog.New(cli.NewLogfmtHandler(&buf, slog.LevelInfo)), ready)

	deadline := time.After(2 * time.Second)
	for !strings.Contains(buf.String(), "replicasets") {
		select {
		case <-deadline:
			t.Fatalf("no warning naming the unsynced cache:\n%s", buf.String())
		case <-time.After(time.Millisecond):
		}
	}
	if strings.Contains(buf.String(), "gates=pods") {
		t.Errorf("a cache that HAS synced was reported as pending:\n%s", buf.String())
	}
	select {
	case <-ready:
		t.Fatal("readiness was announced with a cache still unsynced")
	default:
	}

	replicasets.Store(true)
	select {
	case <-ready:
	case <-time.After(2 * time.Second):
		t.Fatal("ready was never closed after every cache synced")
	}
	if !strings.Contains(buf.String(), "informer caches synced") {
		t.Errorf("the sync was not reported:\n%s", buf.String())
	}
}

// A replica stuck unready has no Service endpoints, so only a metric shows why.
func TestGateStatesReportEveryCache(t *testing.T) {
	var synced atomic.Bool
	states := gateStates([]syncGate{{"pods", synced.Load}, {"services", func() bool { return true }}})
	got := states()
	if len(got) != 2 || got["pods"] || !got["services"] {
		t.Fatalf("states = %v, want pods pending and services synced", got)
	}
	synced.Store(true)
	if got := states(); !got["pods"] {
		t.Errorf("states = %v, want pods synced once its informer is", got)
	}
}

// An object with unreadable metadata is cached untrimmed, whose only other
// symptom is growing memory.
func TestUntrimmableInformerObjectIsReportedOnce(t *testing.T) {
	var buf testsupport.LogBuffer
	old := slog.Default()
	slog.SetDefault(slog.New(cli.NewLogfmtHandler(&buf, slog.LevelInfo)))
	t.Cleanup(func() { slog.SetDefault(old) })
	transformWarn = logdedupe.Throttle{}
	t.Cleanup(func() { transformWarn = logdedupe.Throttle{} })

	for range 3 {
		got, err := stripManagedFields("not an api object")
		if err != nil || got != "not an api object" {
			t.Fatalf("stripManagedFields returned (%v, %v), want the object back unchanged", got, err)
		}
	}
	out := buf.String()
	if n := strings.Count(out, "cached untrimmed"); n != 1 {
		t.Errorf("logged %d lines for 3 failures, want exactly 1 (the throttle):\n%s", n, out)
	}
	if !strings.Contains(out, "type=string") {
		t.Errorf("the line does not name the type it could not read:\n%s", out)
	}
}

// The self-pod lookup waits for the pod gate, or it misses an empty store on
// every clean start. It must not wait for unrelated gates.
func TestSelfLookupWaitsOnlyForThePodGate(t *testing.T) {
	const nPods = 1000
	objs := make([]k8sruntime.Object, 0, nPods)
	for i := range nPods {
		objs = append(objs, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
			Namespace: "ns", Name: fmt.Sprintf("pod-%d", i), UID: types.UID(fmt.Sprintf("uid-%d", i)),
		}})
	}
	client := fake.NewSimpleClientset(objs...)
	// Pods wait for the test. Services never sync, like an informer without its RBAC rule.
	listing, listPods := make(chan struct{}, 1), make(chan struct{})
	client.PrependReactor("list", "pods", func(coretesting.Action) (bool, k8sruntime.Object, error) {
		select {
		case listing <- struct{}{}:
		default:
		}
		<-listPods
		return false, nil, nil
	})
	client.PrependReactor("list", "services", func(coretesting.Action) (bool, k8sruntime.Object, error) {
		return true, nil, errors.New("forbidden")
	})

	factory := informers.NewSharedInformerFactory(client, 0)
	st := store.New(time.Minute)
	gates, podsSynced, err := registerCoreInformers(factory, st, services.NewIndex())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(func() {
		cancel()
		factory.Shutdown()
	})
	factory.Start(ctx.Done())

	<-listing
	select {
	case <-podsSynced:
		t.Fatal("released before the pod gate synced: the first lookup would miss an empty store")
	default:
	}
	close(listPods)
	select {
	case <-podsSynced:
	case <-time.After(30 * time.Second):
		t.Fatal("not released after the pod gate synced: an unrelated pending gate is holding the self lookup")
	}
	// The informer's own checker would be done before the handler filled the store.
	if pods, _ := st.Stats(); pods != nPods {
		t.Errorf("released with %d of %d pods in the store", pods, nPods)
	}
	if got := pendingGates(gates); !slices.Equal(got, []string{"services"}) {
		t.Errorf("pending gates = %v, want only services", got)
	}
}

// A shutdown before the pods sync must not look like a sync.
func TestPodGateStaysPendingWhenStoppedBeforeTheSync(t *testing.T) {
	client := fake.NewSimpleClientset()
	client.PrependReactor("list", "pods", func(coretesting.Action) (bool, k8sruntime.Object, error) {
		return true, nil, errors.New("forbidden")
	})
	factory := informers.NewSharedInformerFactory(client, 0)
	_, podsSynced, err := registerCoreInformers(factory, store.New(time.Minute), services.NewIndex())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	factory.Start(ctx.Done())
	cancel()
	factory.Shutdown()
	select {
	case <-podsSynced:
		t.Fatal("a cancelled wait reported the gate synced")
	default:
	}
}
