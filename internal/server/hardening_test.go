// SPDX-License-Identifier: MIT

package server

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/JohanLindvall/kubescrape/internal/services"
	"github.com/JohanLindvall/kubescrape/internal/store"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// newAPI returns a bare Server, so tests can run HTTPServer on a real listener.
func newAPI(st *store.Store, maxWait time.Duration) *Server {
	return New(Config{
		Store:    st,
		Services: services.NewIndex(),
		Resolver: stubResolver{},
		MaxWait:  maxWait,
		Ready:    closedChan(),
	})
}

func listenAndServe(t *testing.T, srv *http.Server) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	})
	return "http://" + ln.Addr().String()
}

// Header trickling and idle keep-alives are bounded, and the request timeouts
// must exceed the wait budget, or they cut off a waiting lookup.
func TestHTTPServerTimeoutProfile(t *testing.T) {
	maxWait := 7 * time.Second
	srv := newAPI(store.New(time.Minute), maxWait).HTTPServer(":0")
	if srv.ReadHeaderTimeout != 10*time.Second {
		t.Errorf("ReadHeaderTimeout = %v, want 10s", srv.ReadHeaderTimeout)
	}
	if srv.IdleTimeout != 120*time.Second {
		t.Errorf("IdleTimeout = %v, want 120s", srv.IdleTimeout)
	}
	if srv.ReadTimeout <= maxWait {
		t.Errorf("ReadTimeout = %v must exceed MaxWait %v (background read deadline cancels in-flight waits)", srv.ReadTimeout, maxWait)
	}
	if srv.WriteTimeout <= maxWait {
		t.Errorf("WriteTimeout = %v must exceed MaxWait %v (wait responses are written after the hold)", srv.WriteTimeout, maxWait)
	}
}

// A lookup held for nearly its whole budget must survive the server timeouts
// and resolve.
func TestWaitSurvivesServerTimeouts(t *testing.T) {
	st := store.New(time.Minute)
	maxWait := 600 * time.Millisecond
	srv := newAPI(st, maxWait).HTTPServer(":0")
	// Timeouts stay above maxWait but small, so a violation fails quickly.
	srv.ReadTimeout = maxWait + 400*time.Millisecond
	srv.WriteTimeout = maxWait + 400*time.Millisecond
	base := listenAndServe(t, srv)

	go func() {
		time.Sleep(400 * time.Millisecond) // most of the budget
		addPod(st)
	}()
	start := time.Now()
	resp, err := http.Get(base + "/v1/containers/cafe01")
	if err != nil {
		t.Fatalf("wait request failed: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status %d after %v, want 200", resp.StatusCode, time.Since(start))
	}
	var got kubemeta.ContainerMetadata
	if err := json.NewDecoder(resp.Body).Decode(&got); err != nil {
		t.Fatal(err)
	}
	if got.Pod.Name != "web-abc-xyz" {
		t.Fatalf("pod %q", got.Pod.Name)
	}
	if d := time.Since(start); d < 300*time.Millisecond {
		t.Fatalf("resolved in %v; the request never actually waited", d)
	}
}

// Overlong container IDs are refused up front, never registered as waiter keys.
func TestContainerIDTooLong(t *testing.T) {
	st := store.New(time.Minute)
	srv := testServer(t, st, closedChan())

	start := time.Now()
	huge := strings.Repeat("a", 64<<10)
	resp, err := http.Get(srv.URL + "/v1/containers/" + huge)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status %d, want 400", resp.StatusCode)
	}
	if d := time.Since(start); d > time.Second {
		t.Fatalf("oversized ID burned %v of wait budget", d)
	}
}

// Waiter overflow is a retryable 503 with Retry-After, never a 404.
func TestContainerWaiterOverflow503(t *testing.T) {
	st := store.New(time.Minute, store.WithMaxWaiters(2))
	srv := httptest.NewServer(newAPI(st, 10*time.Second).Handler())
	defer srv.Close()

	// Fill the cap directly on the store: an HTTP filler would compete with the
	// requests below for slots.
	pctx, pcancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	for i := range 2 {
		wg.Go(func() {
			_, _, _ = st.GetContainer(pctx, fmt.Sprintf("park%d", i))
		})
	}
	defer func() {
		pcancel()
		wg.Wait()
	}()

	// Wait on the store's count, not by polling the route: a poll arriving
	// early takes a slot itself, the late filler is shed, and the cap is never
	// reached.
	deadline := time.Now().Add(10 * time.Second)
	for st.BlockedLookups() < 2 {
		if time.Now().After(deadline) {
			t.Fatalf("only %d of 2 fillers parked", st.BlockedLookups())
		}
		time.Sleep(time.Millisecond)
	}

	// At the cap a lookup is shed at once, whatever it asked to wait.
	resp, err := http.Get(srv.URL + "/v1/containers/overflow1?wait=50ms")
	if err != nil {
		t.Fatal(err)
	}
	retryAfter := resp.Header.Get("Retry-After")
	status := resp.StatusCode
	_ = resp.Body.Close()
	if status != http.StatusServiceUnavailable {
		t.Fatalf("status %d at the waiter cap, want 503 (a 404 there is an unretryable answer to a retryable condition)", status)
	}
	if retryAfter == "" {
		t.Error("503 without Retry-After")
	}
}

// Hostile paths and a chunked GET body must produce clean errors, never a hang
// or panic. The handlers never read bodies; ReadTimeout bounds net/http's
// drain.
func TestHostilePaths(t *testing.T) {
	st := store.New(time.Minute)
	addPod(st)
	srv := testServer(t, st, closedChan())

	cases := []struct {
		path string
		want []int
	}{
		{"/v1/pods/def%FFault/na%FEme", []int{http.StatusNotFound, http.StatusBadRequest}},
		{"/v1/pods/default/" + strings.Repeat("%00", 100), []int{http.StatusNotFound, http.StatusBadRequest}},
		{"/v1/pod-ips/" + strings.Repeat("9", 10000), []int{http.StatusNotFound}},
		{"/v1/nodes/" + strings.Repeat("x", 10000) + "/targets", []int{http.StatusOK, http.StatusNotFound}},
		{"/v1/containers/cafe01?wait=" + strings.Repeat("9", 5000), []int{http.StatusBadRequest, http.StatusOK}},
		{"/v1/containers/..%2F..%2Fetc%2Fpasswd", []int{http.StatusNotFound, http.StatusBadRequest, http.StatusMovedPermanently}},
	}
	client := &http.Client{
		Timeout: 5 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	for _, tc := range cases {
		resp, err := client.Get(srv.URL + tc.path)
		if err != nil {
			t.Errorf("GET %.60s...: %v", tc.path, err)
			continue
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		okStatus := false
		for _, w := range tc.want {
			if resp.StatusCode == w {
				okStatus = true
			}
		}
		if !okStatus {
			t.Errorf("GET %.60s...: status %d, want one of %v", tc.path, resp.StatusCode, tc.want)
		}
	}

}

// Under pod churn, every 200 must name the container's own pod and every
// targets response must parse.
func TestServerConcurrentLoad(t *testing.T) {
	st := store.New(time.Minute)
	srv := testServer(t, st, closedChan())
	duration := 2 * time.Second
	if testing.Short() {
		duration = 500 * time.Millisecond
	}

	const pods = 16
	podName := func(p int) string { return fmt.Sprintf("load-pod-%d", p) }
	contID := func(p int) string { return fmt.Sprintf("dead%04d", p) }
	upsert := func(p, rv int) {
		st.UpsertPod(&corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name: podName(p), Namespace: "default",
				UID: types.UID(fmt.Sprintf("load-uid-%d", p)), ResourceVersion: strconv.Itoa(rv),
				Annotations: map[string]string{"prometheus.io/scrape": "true", "prometheus.io/port": "8080"},
			},
			Spec: corev1.PodSpec{NodeName: "load-node", Containers: []corev1.Container{{Name: "app", Image: "img"}}},
			Status: corev1.PodStatus{
				Phase: corev1.PodRunning, PodIP: fmt.Sprintf("10.9.0.%d", p+1),
				ContainerStatuses: []corev1.ContainerStatus{{
					Name: "app", ContainerID: "containerd://" + contID(p),
					State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
				}},
			},
		})
	}
	for p := range pods {
		upsert(p, 1)
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		rv := 2
		for {
			for p := range pods {
				select {
				case <-stop:
					return
				default:
				}
				rv++
				if rv%5 == 0 {
					st.DeletePod(types.UID(fmt.Sprintf("load-uid-%d", p)))
				} else {
					upsert(p, rv)
				}
			}
		}
	})

	client := &http.Client{Timeout: 5 * time.Second}
	var requests atomic.Int64
	errCh := make(chan string, 1)
	fail := func(format string, args ...any) {
		select {
		case errCh <- fmt.Sprintf(format, args...):
		default:
		}
	}
	for r := range 32 {
		wg.Go(func() {
			i := r
			for {
				select {
				case <-stop:
					return
				default:
				}
				i++
				p := i % pods
				switch i % 4 {
				case 0:
					resp, err := client.Get(fmt.Sprintf("%s/v1/containers/%s?wait=0s", srv.URL, contID(p)))
					if err != nil {
						fail("containers: %v", err)
						return
					}
					if resp.StatusCode == http.StatusOK {
						var got kubemeta.ContainerMetadata
						if err := json.NewDecoder(resp.Body).Decode(&got); err != nil {
							fail("containers decode: %v", err)
						} else if got.Pod.Name != podName(p) {
							fail("container %s resolved to pod %q, want %q", contID(p), got.Pod.Name, podName(p))
						}
					} else if resp.StatusCode != http.StatusNotFound {
						fail("containers status %d", resp.StatusCode)
					}
					_, _ = io.Copy(io.Discard, resp.Body)
					_ = resp.Body.Close()
				case 1:
					resp, err := client.Get(fmt.Sprintf("%s/v1/pod-ips/10.9.0.%d", srv.URL, p+1))
					if err != nil {
						fail("pod-ips: %v", err)
						return
					}
					if resp.StatusCode == http.StatusOK {
						var got kubemeta.Pod
						if err := json.NewDecoder(resp.Body).Decode(&got); err != nil {
							fail("pod-ips decode: %v", err)
						} else if got.DeletedAt != nil {
							fail("pod-ips returned deleted pod %s", got.Name)
						}
					} else if resp.StatusCode != http.StatusNotFound {
						fail("pod-ips status %d", resp.StatusCode)
					}
					_, _ = io.Copy(io.Discard, resp.Body)
					_ = resp.Body.Close()
				case 2:
					resp, err := client.Get(srv.URL + "/v1/nodes/load-node/targets")
					if err != nil {
						fail("targets: %v", err)
						return
					}
					var got struct {
						Targets []kubemeta.ScrapeTarget `json:"targets"`
					}
					if resp.StatusCode != http.StatusOK {
						fail("targets status %d", resp.StatusCode)
					} else if err := json.NewDecoder(resp.Body).Decode(&got); err != nil {
						fail("targets decode: %v", err)
					}
					_, _ = io.Copy(io.Discard, resp.Body)
					_ = resp.Body.Close()
				case 3:
					resp, err := client.Get(fmt.Sprintf("%s/v1/pods/default/%s", srv.URL, podName(p)))
					if err != nil {
						fail("pods: %v", err)
						return
					}
					if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusNotFound {
						fail("pods status %d", resp.StatusCode)
					}
					_, _ = io.Copy(io.Discard, resp.Body)
					_ = resp.Body.Close()
				}
				requests.Add(1)
			}
		})
	}

	time.Sleep(duration)
	close(stop)
	wg.Wait()
	select {
	case msg := <-errCh:
		t.Fatal(msg)
	default:
	}
	t.Logf("HTTP load: %d requests in %v (%.0f req/s)", requests.Load(), duration, float64(requests.Load())/duration.Seconds())
	if requests.Load() == 0 {
		t.Fatal("load test did no work")
	}
}
