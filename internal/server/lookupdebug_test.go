// SPDX-License-Identifier: MIT

package server

import (
	"bytes"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/JohanLindvall/kubescrape/internal/services"
	"github.com/JohanLindvall/kubescrape/internal/store"
)

// A counter never says which lookup parked or was refused, so Debug lines name
// it. Every agent polls this route for every log file, so the warm path must
// stay silent and nothing may be evaluated below Debug.

// logBuf is written by handler goroutines while the test reads it.
type logBuf struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *logBuf) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *logBuf) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// loggedAPI is newAPI with a captured log and a chosen readiness channel.
func loggedAPI(st *store.Store, maxWait time.Duration, level slog.Level, ready <-chan struct{}) (*Server, *logBuf) {
	buf := &logBuf{}
	return New(Config{
		Store:    st,
		Services: services.NewIndex(),
		Resolver: stubResolver{},
		MaxWait:  maxWait,
		Ready:    ready,
		Log:      slog.New(slog.NewTextHandler(buf, &slog.HandlerOptions{Level: level})),
	}), buf
}

func getContainer(t *testing.T, srv *Server, path string) int {
	t.Helper()
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
	return rec.Code
}

func TestBlockedContainerLookupIsLoggedAtDebug(t *testing.T) {
	srv, buf := loggedAPI(store.New(time.Minute), time.Second, slog.LevelDebug, closedChan())
	if code := getContainer(t, srv, "/v1/containers/neverappears?wait=40ms"); code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", code)
	}
	line := buf.String()
	if !strings.Contains(line, "container lookup blocked and then woke") {
		t.Fatalf("no blocked-lookup line in %q", line)
	}
	for _, want := range []string{"id=neverappears", "found=false", "elapsed="} {
		if !strings.Contains(line, want) {
			t.Fatalf("log %q is missing %q", line, want)
		}
	}
}

// slog evaluates its arguments eagerly, so the clock read and the line must
// both sit behind the level check.
func TestBlockedContainerLookupIsSilentAtInfo(t *testing.T) {
	srv, buf := loggedAPI(store.New(time.Minute), time.Second, slog.LevelInfo, closedChan())
	if code := getContainer(t, srv, "/v1/containers/neverappears?wait=40ms"); code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", code)
	}
	// The throttled timeout warning is expected here; the per-request line is
	// not.
	if s := buf.String(); strings.Contains(s, "level=DEBUG") {
		t.Fatalf("Info level emitted a Debug line: %q", s)
	}
}

// A hit is the warm path, once per log file per agent per cycle.
func TestWarmContainerLookupIsSilentAtDebug(t *testing.T) {
	st := store.New(time.Minute)
	st.UpsertPod(podWithContainer("ns", "p1", "pod-uid", "containerd://abc123"))
	srv, buf := loggedAPI(st, time.Second, slog.LevelDebug, closedChan())
	if code := getContainer(t, srv, "/v1/containers/containerd:%2F%2Fabc123?wait=1s"); code != http.StatusOK {
		t.Fatalf("status = %d, want 200", code)
	}
	if s := buf.String(); s != "" {
		t.Fatalf("a warm lookup logged: %q", s)
	}
}

// The refusal's counter is shared with the readiness park, so only this line
// says which id was refused.
func TestShedContainerLookupIsLoggedAtDebug(t *testing.T) {
	st := store.New(time.Minute, store.WithMaxWaiters(0))
	srv, buf := loggedAPI(st, time.Second, slog.LevelDebug, closedChan())
	if code := getContainer(t, srv, "/v1/containers/neverappears?wait=1s"); code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", code)
	}
	line := buf.String()
	if !strings.Contains(line, "container lookup refused before it could wait") ||
		!strings.Contains(line, "id=neverappears") {
		t.Fatalf("shed line missing or unnamed in %q", line)
	}
}

// A lookup parked until its budget expires during the initial sync looks like a
// plain miss; only this line tells them apart.
func TestReadinessParkLogsExpiredOutcome(t *testing.T) {
	unready := make(chan struct{})
	srv, buf := loggedAPI(store.New(time.Minute), time.Second, slog.LevelDebug, unready)
	if code := getContainer(t, srv, "/v1/containers/neverappears?wait=40ms"); code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", code)
	}
	line := buf.String()
	if !strings.Contains(line, "container lookup left the readiness park") ||
		!strings.Contains(line, "outcome=expired") {
		t.Fatalf("readiness-park line missing or mislabelled in %q", line)
	}
}

// Draining and expired have different remedies, so the outcome must say which.
func TestReadinessParkLogsDrainingOutcome(t *testing.T) {
	st := store.New(time.Minute)
	unready := make(chan struct{})
	srv, buf := loggedAPI(st, 30*time.Second, slog.LevelDebug, unready)
	hsrv := httptest.NewServer(srv.Handler())
	defer hsrv.Close()

	done := make(chan int, 1)
	go func() {
		resp, err := http.Get(hsrv.URL + "/v1/containers/neverappears?wait=30s")
		if err != nil {
			done <- 0
			return
		}
		defer func() { _ = resp.Body.Close() }()
		done <- resp.StatusCode
	}()
	deadline := time.Now().Add(5 * time.Second)
	for st.BlockedLookups() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("lookup never reached the readiness park")
		}
		time.Sleep(time.Millisecond)
	}
	srv.Drain()

	select {
	case code := <-done:
		if code != http.StatusServiceUnavailable {
			t.Fatalf("status = %d, want 503", code)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("parked lookup was not answered")
	}
	if line := buf.String(); !strings.Contains(line, "outcome=draining") {
		t.Fatalf("drained park reported the wrong outcome: %q", line)
	}
}

// The readiness park shares the store's cap, so only this line says which spot
// refused.
func TestReadinessParkShedIsLoggedAtDebug(t *testing.T) {
	st := store.New(time.Minute, store.WithMaxWaiters(0))
	unready := make(chan struct{})
	srv, buf := loggedAPI(st, time.Second, slog.LevelDebug, unready)
	if code := getContainer(t, srv, "/v1/containers/neverappears?wait=1s"); code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", code)
	}
	if line := buf.String(); !strings.Contains(line, "shed while waiting for the initial informer sync") {
		t.Fatalf("readiness-park shed was not logged: %q", line)
	}
}

func podWithContainer(ns, name, uid, containerID string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name, UID: types.UID(uid)},
		Spec:       corev1.PodSpec{NodeName: "node-1", Containers: []corev1.Container{{Name: "app"}}},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			ContainerStatuses: []corev1.ContainerStatus{{
				Name: "app", ContainerID: containerID,
				State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
			}},
		},
	}
}
