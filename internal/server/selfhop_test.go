// SPDX-License-Identifier: MIT

package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/JohanLindvall/kubescrape/internal/peerip"
	"github.com/JohanLindvall/kubescrape/internal/services"
	"github.com/JohanLindvall/kubescrape/internal/store"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// /v1/self identifies the caller by its connection's address, so a proxy pod
// re-originating the request would silently give the caller the proxy's
// identity. A connection that carries a forwarding header is refused. The
// header is never read for an address.

// One case per forwarding header, including an empty value: presence is the
// whole signal, and Header.Get cannot tell an empty header from an absent one.
var selfHopCases = []struct{ header, value string }{
	{"X-Forwarded-For", "10.0.0.5"},
	{"Forwarded", "for=10.0.0.5"},
	{"X-Real-Ip", "10.0.0.5"},
	{"Via", "1.1 proxy"},
	{"X-Forwarded-For", ""},
	{"Via", ""},
}

func TestSelfRefusesAConnectionAHopDeclares(t *testing.T) {
	for _, tc := range selfHopCases {
		header := tc.header
		t.Run(header+"="+tc.value, func(t *testing.T) {
			st := store.New(time.Minute)
			addNamedPod(st, "real-caller", "uid-caller", "10.0.0.5")
			addNamedPod(st, "egress-proxy", "uid-proxy", "10.0.0.9")
			api := New(Config{
				Store: st, Services: services.NewIndex(), Resolver: stubResolver{},
				MaxWait: time.Second, CacheTTL: 10 * time.Second, Ready: closedChan(),
			})

			req := httptest.NewRequest(http.MethodGet, "/v1/self", nil)
			req.RemoteAddr = "10.0.0.9:41234" // the proxy re-originated it
			req.Header.Set(header, tc.value)
			w := httptest.NewRecorder()
			api.Handler().ServeHTTP(w, req)

			if w.Code == http.StatusOK {
				var pod kubemeta.Pod
				_ = json.Unmarshal(w.Body.Bytes(), &pod)
				t.Fatalf("a request forwarded by a proxy POD was answered 200 with %s/%s (uid %s), "+
					"Cache-Control %q: the caller now stamps the proxy's identity on its own telemetry, "+
					"and /v1/self promises a 404 instead of someone else's identity",
					pod.Namespace, pod.Name, pod.UID, w.Header().Get("Cache-Control"))
			}
			if w.Code != http.StatusNotFound {
				t.Fatalf("status %d, want 404 (metaclient's documented fallback to PodByName is keyed on it); "+
					"body %q", w.Code, w.Body.String())
			}
			if body := w.Body.String(); !strings.Contains(body, header) {
				t.Errorf("the refusal does not name the header that caused it: %q", body)
			}
			// The next request from this address may be a direct one.
			if cc := w.Header().Get("Cache-Control"); !strings.Contains(cc, "no-store") {
				t.Errorf("Cache-Control = %q on the refusal, want no-store", cc)
			}
		})
	}
}

// The header must never be used as an address to look up, whether or not the
// pod it names exists.
func TestSelfNeverResolvesTheForwardedForAddress(t *testing.T) {
	st := store.New(time.Minute)
	addNamedPod(st, "victim", "uid-victim", "10.0.0.5")
	api := New(Config{
		Store: st, Services: services.NewIndex(), Resolver: stubResolver{},
		MaxWait: time.Second, Ready: closedChan(),
	})
	req := httptest.NewRequest(http.MethodGet, "/v1/self", nil)
	req.RemoteAddr = "192.168.9.9:5000" // no pod owns this
	req.Header.Set("X-Forwarded-For", "10.0.0.5")
	w := httptest.NewRecorder()
	api.Handler().ServeHTTP(w, req)

	if w.Code != http.StatusNotFound {
		t.Fatalf("status %d, want 404", w.Code)
	}
	if strings.Contains(w.Body.String(), "victim") {
		t.Fatalf("the header was used as an address: %q", w.Body.String())
	}
}

// An accepted limit: a hop that does not declare itself cannot be told from the
// caller, so it is answered with the hop's own pod. Consumers of /v1/self must
// reach the service directly, as the agent does (metaclient sets Proxy: nil,
// pinned by pkg/metaclient's TestClientNeverUsesAnEnvironmentProxy).
func TestASilentReOriginatingHopIsAnsweredWithTheHopsOwnIdentity(t *testing.T) {
	st := store.New(time.Minute)
	addNamedPod(st, "egress-proxy", "uid-proxy", "10.0.0.9")
	api := New(Config{
		Store: st, Services: services.NewIndex(), Resolver: stubResolver{},
		MaxWait: time.Second, Ready: closedChan(),
	})
	req := httptest.NewRequest(http.MethodGet, "/v1/self", nil)
	req.RemoteAddr = "10.0.0.9:41234"
	w := httptest.NewRecorder()
	api.Handler().ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("status %d, want 200: a connection from a pod IP with nothing saying it is a hop is "+
			"served, and this test exists to say so out loud", w.Code)
	}
	var pod kubemeta.Pod
	if err := json.Unmarshal(w.Body.Bytes(), &pod); err != nil {
		t.Fatal(err)
	}
	if pod.Name != "egress-proxy" {
		t.Fatalf("pod = %s, want the hop's own pod", pod.Name)
	}
}

func addNamedPod(st *store.Store, name, uid, ip string) {
	st.UpsertPod(&corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: "default", UID: types.UID(uid), ResourceVersion: "1",
		},
		Spec:   corev1.PodSpec{NodeName: "node1", Containers: []corev1.Container{{Name: "c", Image: "img"}}},
		Status: corev1.PodStatus{Phase: corev1.PodRunning, PodIP: ip},
	})
}

// Every header in peerip's list needs a case above.
func TestForwardingHeadersAreExercisedBySelfHopCases(t *testing.T) {
	covered := map[string]bool{}
	for _, tc := range selfHopCases {
		covered[tc.header] = true
	}
	for _, h := range peerip.ForwardingHeaders() {
		if !covered[h] {
			t.Errorf("peerip.ForwardingHeaders names %q and selfHopCases does not exercise it", h)
		}
	}
}
