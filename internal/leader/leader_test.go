// SPDX-License-Identifier: MIT

package leader

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
)

// The fake clientset does not enforce write conflicts, so these tests cover the
// wiring. Mutual exclusion is client-go's to test.

func testConfig(work func(context.Context)) Config {
	return Config{
		Client:        fake.NewSimpleClientset(),
		Namespace:     "monitoring",
		Name:          "kubescrape-cluster-leader",
		Identity:      "pod-a",
		LeaseDuration: 300 * time.Millisecond,
		RenewDeadline: 200 * time.Millisecond,
		RetryPeriod:   40 * time.Millisecond,
		OnStarted:     work,
	}
}

func TestRunsWorkAndStopsOnCancel(t *testing.T) {
	started := make(chan struct{})
	var stopped atomic.Bool
	cfg := testConfig(func(ctx context.Context) {
		close(started)
		<-ctx.Done()
		stopped.Store(true)
	})
	var leading []bool
	var mu sync.Mutex
	cfg.OnLeading = func(v bool) { mu.Lock(); leading = append(leading, v); mu.Unlock() }

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- Run(ctx, cfg) }()

	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("never acquired the lease")
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return after cancellation")
	}
	if !stopped.Load() {
		t.Fatal("the work's context was not cancelled")
	}
	mu.Lock()
	defer mu.Unlock()
	// Down is published before competing, then up, then down on the stop.
	want := []bool{false, true, false}
	if len(leading) != len(want) {
		t.Fatalf("leadership reports = %v, want %v", leading, want)
	}
	for i := range want {
		if leading[i] != want[i] {
			t.Fatalf("leadership reports = %v, want %v", leading, want)
		}
	}
}

// Run must report work that ignores its context, and not re-enter the election
// while it is still running.
func TestWorkThatIgnoresContextIsReported(t *testing.T) {
	release := make(chan struct{})
	defer close(release)
	started := make(chan struct{})
	cfg := testConfig(func(context.Context) { close(started); <-release })

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- Run(ctx, cfg) }()
	// Cancelled before the lease is acquired, Run correctly returns nil, so wait for
	// the work and not for a delay.
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("never acquired the lease")
	}
	cancel()

	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "did not stop") {
			t.Fatalf("err = %v, want a did-not-stop error", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run neither returned nor reported the stuck work")
	}
}

// client-go calls OnStoppedLeading even if the lease was never acquired, which
// must not be reported as a loss.
func TestNeverLedReportsNoLoss(t *testing.T) {
	client := fake.NewSimpleClientset(&coordinationv1.Lease{
		ObjectMeta: metav1.ObjectMeta{Name: "kubescrape-cluster-leader", Namespace: "monitoring"},
		Spec: coordinationv1.LeaseSpec{
			HolderIdentity:       new("pod-b"),
			LeaseDurationSeconds: new(int32(3600)),
			RenewTime:            &metav1.MicroTime{Time: time.Now()},
			AcquireTime:          &metav1.MicroTime{Time: time.Now()},
		},
	})
	var ledReports, lostReports atomic.Int32
	var ranWork atomic.Bool
	cfg := Config{
		Client: client, Namespace: "monitoring", Name: "kubescrape-cluster-leader",
		Identity: "pod-a",
		// Long enough that the held lease never looks expired during the test.
		LeaseDuration: 30 * time.Second, RenewDeadline: 20 * time.Second, RetryPeriod: 100 * time.Millisecond,
		OnStarted: func(ctx context.Context) { ranWork.Store(true); <-ctx.Done() },
		OnLeading: func(v bool) {
			if v {
				ledReports.Add(1)
			} else {
				lostReports.Add(1)
			}
		},
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- Run(ctx, cfg) }()
	// Two lease GETs show that the elector has competed. A cancel before that would
	// pass every assertion without OnStoppedLeading having run.
	deadline := time.Now().Add(10 * time.Second)
	for leaseGets(client) < 2 {
		if time.Now().After(deadline) {
			t.Fatal("the elector never tried to acquire the lease")
		}
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return")
	}

	if ranWork.Load() {
		t.Fatal("leader-only work ran without the lease")
	}
	if got := ledReports.Load(); got != 0 {
		t.Fatalf("a replica that never led reported leading=true %d times, want 0", got)
	}
	// Down is reported once, at the start; a repeat would be a loss that never
	// happened.
	if got := lostReports.Load(); got != 1 {
		t.Fatalf("a replica that never led reported leading=false %d times, want exactly the one initial publication", got)
	}
}

// Alerting on "nobody leads" needs the series from every replica, so the down
// state must be published before the first lease operation.
func TestLeadingStateIsPublishedBeforeCompeting(t *testing.T) {
	client := fake.NewSimpleClientset()
	var published, publishedAtFirstLeaseOp, firstReport atomic.Bool
	var once sync.Once
	client.PrependReactor("*", "leases", func(ktesting.Action) (bool, runtime.Object, error) {
		once.Do(func() { publishedAtFirstLeaseOp.Store(published.Load()) })
		return false, nil, nil // fall through to the default reactor
	})

	started := make(chan struct{})
	cfg := testConfig(func(ctx context.Context) { close(started); <-ctx.Done() })
	cfg.Client = client
	var reportOnce sync.Once
	cfg.OnLeading = func(v bool) {
		reportOnce.Do(func() { firstReport.Store(v) })
		published.Store(true)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- Run(ctx, cfg) }()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		cancel()
		t.Fatal("never acquired the lease")
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return")
	}

	if !publishedAtFirstLeaseOp.Load() {
		t.Fatal("the leadership state was not published before the first lease operation: a replica that never wins " +
			"the election exports no series at all, and 'nobody is leading' is then indistinguishable from 'nobody is deployed'")
	}
	if firstReport.Load() {
		t.Fatal("the first report was leading=true; the pre-election publication must be the DOWN state")
	}
}

// A cancel during the acquiring write makes client-go's Run return before the work
// goroutine is scheduled. Run must still join the work, or its flush is cut and
// the gauge stays at 1. The reactor opens that window deterministically; which
// side the scheduler then picks is up to chance.
func TestCancelDuringAcquireStillJoinsWork(t *testing.T) {
	client := fake.NewSimpleClientset()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var once sync.Once
	// The first acquisition is a create; update is hooked in case client-go changes.
	hook := func(ktesting.Action) (bool, runtime.Object, error) {
		once.Do(cancel)
		return false, nil, nil // continue to the default reactor: the write succeeds
	}
	client.PrependReactor("create", "leases", hook)
	client.PrependReactor("update", "leases", hook)

	var flushed atomic.Bool
	cfg := testConfig(func(ctx context.Context) {
		<-ctx.Done()
		time.Sleep(20 * time.Millisecond) // a shutdown flush, unwinding after cancel
		flushed.Store(true)
	})
	cfg.Client = client
	var mu sync.Mutex
	var leading []bool
	cfg.OnLeading = func(v bool) { mu.Lock(); leading = append(leading, v); mu.Unlock() }

	done := make(chan error, 1)
	go func() { done <- Run(ctx, cfg) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return")
	}

	if !flushed.Load() {
		t.Fatal("Run returned before the leader work finished unwinding")
	}
	mu.Lock()
	defer mu.Unlock()
	if len(leading) == 0 || leading[len(leading)-1] {
		t.Fatalf("leadership transitions = %v, want them to end leading=false (gauge must not latch at 1)", leading)
	}
}

// The latch must fire exactly when client-go's acquire succeeds: on a successful
// write of our own identity. release() writes an empty one.
func TestAcquireLatch(t *testing.T) {
	for name, tt := range map[string]struct {
		holder string
		err    error
		want   bool
	}{
		"own identity write":       {holder: "pod-a", want: true},
		"failed write":             {holder: "pod-a", err: context.DeadlineExceeded, want: false},
		"release writes no holder": {holder: "", want: false},
		"other holder":             {holder: "pod-b", want: false},
	} {
		t.Run(name, func(t *testing.T) {
			for _, op := range []string{"create", "update"} {
				var acquired atomic.Bool
				l := &acquireLatch{Interface: &fakeLock{identity: "pod-a", err: tt.err}, acquired: &acquired}
				rec := resourcelock.LeaderElectionRecord{HolderIdentity: tt.holder}
				var err error
				if op == "create" {
					err = l.Create(context.Background(), rec)
				} else {
					err = l.Update(context.Background(), rec)
				}
				if (err != nil) != (tt.err != nil) {
					t.Fatalf("%s: err = %v, want %v (the wrapper must pass errors through)", op, err, tt.err)
				}
				if acquired.Load() != tt.want {
					t.Errorf("%s: acquired = %v, want %v", op, acquired.Load(), tt.want)
				}
			}
		})
	}
}

type fakeLock struct {
	identity string
	err      error
}

func (f *fakeLock) Get(context.Context) (*resourcelock.LeaderElectionRecord, []byte, error) {
	return nil, nil, f.err
}
func (f *fakeLock) Create(context.Context, resourcelock.LeaderElectionRecord) error { return f.err }
func (f *fakeLock) Update(context.Context, resourcelock.LeaderElectionRecord) error { return f.err }
func (f *fakeLock) RecordEvent(string)                                              {}
func (f *fakeLock) Identity() string                                                { return f.identity }
func (f *fakeLock) Describe() string                                                { return "fake" }

func leaseGets(client *fake.Clientset) int {
	n := 0
	for _, a := range client.Actions() {
		if a.GetVerb() == "get" && a.GetResource().Resource == "leases" {
			n++
		}
	}
	return n
}

func TestConfigValidation(t *testing.T) {
	for name, cfg := range map[string]Config{
		"no client":    {Namespace: "n", Name: "l", OnStarted: func(context.Context) {}},
		"no namespace": {Client: fake.NewSimpleClientset(), Name: "l", OnStarted: func(context.Context) {}},
		"no name":      {Client: fake.NewSimpleClientset(), Namespace: "n", OnStarted: func(context.Context) {}},
		"no work":      {Client: fake.NewSimpleClientset(), Namespace: "n", Name: "l"},
	} {
		if err := Run(context.Background(), cfg); err == nil {
			t.Errorf("%s: want an error", name)
		}
	}
	// client-go requires LeaseDuration > RenewDeadline > RetryPeriod*1.2.
	bad := testConfig(func(context.Context) {})
	bad.LeaseDuration, bad.RenewDeadline = time.Second, 2*time.Second
	if err := Run(context.Background(), bad); err == nil {
		t.Error("inverted durations must be rejected")
	}
}

func TestNamespaceFromEnv(t *testing.T) {
	t.Setenv("POD_NAMESPACE", " monitoring ")
	if got := Namespace(); got != "monitoring" {
		t.Fatalf("Namespace() = %q, want the trimmed env value", got)
	}
}
