// SPDX-License-Identifier: MIT

package main

import (
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/discovery"
	discoveryfake "k8s.io/client-go/discovery/fake"
	coretesting "k8s.io/client-go/testing"

	"github.com/JohanLindvall/kubescrape/internal/server"
	"github.com/JohanLindvall/kubescrape/internal/servicemonitors"
)

// The pre-check must look for the monitor resource and not just its group: an
// informer for a CRD that is not served never syncs and holds readiness down. It
// must also tell "absent" (disable the kind) from "could not ask" (fail startup),
// or one failed request would disable the feature for the process lifetime.
func TestMonitoringResources(t *testing.T) {
	disc := func(resources ...metav1.APIResource) *discoveryfake.FakeDiscovery {
		fake := &coretesting.Fake{}
		if resources != nil {
			fake.Resources = []*metav1.APIResourceList{{
				GroupVersion: "monitoring.coreos.com/v1",
				APIResources: resources,
			}}
		}
		return &discoveryfake.FakeDiscovery{Fake: fake}
	}

	for _, tc := range []struct {
		name        string
		d           discovery.DiscoveryInterface
		wantPresent bool
		wantErr     bool
	}{
		{"CRD served", disc(metav1.APIResource{Name: "servicemonitors"}), true, false},
		{"group served without servicemonitors", disc(metav1.APIResource{Name: "prometheusrules"}), false, false},
		{"group absent", disc(), false, false},
		{"api server unreachable", errDiscovery{err: errors.New("connection refused")}, false, true},
		{"api server 503", errDiscovery{err: apierrors.NewServiceUnavailable("rolling")}, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			served, err := monitoringResources(tc.d)
			if (err != nil) != tc.wantErr {
				t.Fatalf("err = %v, wantErr %v", err, tc.wantErr)
			}
			if present := served[servicemonitors.GVR.Resource]; present != tc.wantPresent {
				t.Errorf("served[%q] = %v, want %v", servicemonitors.GVR.Resource, present, tc.wantPresent)
			}
		})
	}
}

// errDiscovery fails ServerResourcesForGroupVersion, the only method called, so
// the nil embedded interface is never used.
type errDiscovery struct {
	discovery.DiscoveryInterface
	err error
}

func (e errDiscovery) ServerResourcesForGroupVersion(string) (*metav1.APIResourceList, error) {
	return nil, e.err
}

// /v1/scrape-auth serves Secret values, so a missing, unreadable or blank token
// file must fail startup. internal/bearer tests the rotation itself.
func TestLoadScrapeAuthToken(t *testing.T) {
	dir := t.TempDir()
	write := func(name, content string) string {
		t.Helper()
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	log := slog.New(slog.DiscardHandler)

	if _, err := newScrapeAuthTokens("", log); err == nil {
		t.Error("no -scrape-auth-token-file must be a startup error")
	} else if !strings.Contains(err.Error(), "-scrape-auth-token-file") {
		t.Errorf("error should name the flag: %v", err)
	}
	if _, err := newScrapeAuthTokens(filepath.Join(dir, "missing"), log); err == nil {
		t.Error("unreadable token file must be a startup error")
	} else if !strings.Contains(err.Error(), "-scrape-auth-token-file") {
		t.Errorf("error should name the flag: %v", err)
	}
	for _, blank := range []string{"", "\n", "   \n\t"} {
		if _, err := newScrapeAuthTokens(write("blank", blank), log); err == nil {
			t.Errorf("blank token file %q must be a startup error", blank)
		}
	}
	// A Secret-mounted token keeps its trailing newline.
	rt, err := newScrapeAuthTokens(write("token", "s3cr3t\n"), log)
	if err != nil {
		t.Fatalf("err = %v", err)
	}
	if got := rt.Tokens(); len(got) != 1 || got[0] != "s3cr3t" {
		t.Fatalf("tokens = %v, want [s3cr3t]", got)
	}
}

// A ServiceMonitor makes every node agent issue GETs, so -monitor-namespaces is
// what stops a tenant's monitor from selecting targets across the cluster.
func TestMonitorNamespaceGate(t *testing.T) {
	if got := parseNamespaceSet(""); got != nil {
		t.Errorf("empty flag = %v, want nil (no restriction)", got)
	}
	if got := parseNamespaceSet("  ,  "); got != nil {
		t.Errorf("blank-only flag = %v, want nil", got)
	}
	set := parseNamespaceSet(" monitoring , platform ")
	if !set["monitoring"] || !set["platform"] || len(set) != 2 {
		t.Fatalf("parseNamespaceSet = %v", set)
	}

	mon := func(ns string) *unstructured.Unstructured {
		return &unstructured.Unstructured{Object: map[string]any{
			"metadata": map[string]any{"namespace": ns, "name": "m"},
		}}
	}
	if !monitorAllowed(nil, newMonitorRefusals(), "servicemonitor", mon("team-a"), slog.New(slog.DiscardHandler)) {
		t.Error("nil set must allow everything (backward compatible default)")
	}
	if !monitorAllowed(set, newMonitorRefusals(), "servicemonitor", mon("monitoring"), slog.New(slog.DiscardHandler)) {
		t.Error("listed namespace must be allowed")
	}
	if monitorAllowed(set, newMonitorRefusals(), "servicemonitor", mon("team-a"), slog.New(slog.DiscardHandler)) {
		t.Error("unlisted namespace must be refused")
	}
}

// The service must use the rotating token: a single value would answer 401 to
// every agent that has not re-read the file yet. internal/bearer tests the grace
// window.
func TestScrapeAuthTokensRotate(t *testing.T) {
	path := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(path, []byte("old-token\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	rt, err := newScrapeAuthTokens(path, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	// Only a func() []string can carry two tokens during a rotation.
	accept := server.Config{ScrapeAuthTokens: rt.Tokens}.ScrapeAuthTokens
	if got := accept(); len(got) != 1 || got[0] != "old-token" {
		t.Fatalf("tokens = %v, want [old-token]", got)
	}
}
