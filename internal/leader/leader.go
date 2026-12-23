// SPDX-License-Identifier: MIT

// Package leader runs cluster-singleton work under a coordination.k8s.io
// Lease, so exactly one replica does it at a time.
//
// Losing the lease must not take the process down: it also serves work that is not
// leader-only. Hence a re-entry loop around client-go's elector rather than the
// usual os.Exit in OnStoppedLeading.
package leader

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sync/atomic"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/leaderelection"
	"k8s.io/client-go/tools/leaderelection/resourcelock"

	"github.com/JohanLindvall/kubescrape/internal/selfmeta"
)

// Default timings. leaderelection requires
// LeaseDuration > RenewDeadline > RetryPeriod*1.2. Failover costs up to
// LeaseDuration after a hard kill, and about RetryPeriod after a graceful stop.
const (
	DefaultLeaseDuration = 15 * time.Second
	DefaultRenewDeadline = 10 * time.Second
	DefaultRetryPeriod   = 2 * time.Second
)

// Config configures one election.
type Config struct {
	Client    kubernetes.Interface
	Namespace string // where the Lease lives (the pod's own namespace)
	Name      string // Lease name
	// Identity must be unique per replica; DefaultIdentity uses the pod name.
	Identity string

	LeaseDuration time.Duration
	RenewDeadline time.Duration
	RetryPeriod   time.Duration

	// OnStarted does the leader-only work. It must return when ctx is done: Run
	// waits for it before competing again, so that two never overlap.
	OnStarted func(ctx context.Context)
	// OnLeading reports leadership state: false once as soon as Run starts
	// competing, then on each transition.
	OnLeading func(bool)

	Log *slog.Logger
}

// DefaultIdentity is the pod name, unique per replica of a Deployment. A restarted
// pod with the same name takes over an existing Lease without waiting it out,
// which risks an overlap under a StatefulSet's stable names.
func DefaultIdentity() string {
	if h, err := os.Hostname(); err == nil && h != "" {
		return h
	}
	return fmt.Sprintf("unknown-%d", os.Getpid())
}

// Namespace resolves the pod's own namespace. Callers must treat empty as a
// configuration error: a Lease in the wrong namespace elects a second leader.
func Namespace() string { return selfmeta.Namespace() }

func (c *Config) defaults() error {
	if c.Client == nil {
		return errors.New("leader: no Kubernetes client")
	}
	if c.Namespace == "" {
		return errors.New("leader: no namespace (set POD_NAMESPACE via the downward API)")
	}
	if c.Name == "" {
		return errors.New("leader: no lease name")
	}
	if c.OnStarted == nil {
		return errors.New("leader: no work to run")
	}
	if c.Identity == "" {
		c.Identity = DefaultIdentity()
	}
	if c.LeaseDuration <= 0 {
		c.LeaseDuration = DefaultLeaseDuration
	}
	if c.RenewDeadline <= 0 {
		c.RenewDeadline = DefaultRenewDeadline
	}
	if c.RetryPeriod <= 0 {
		c.RetryPeriod = DefaultRetryPeriod
	}
	if c.Log == nil {
		c.Log = slog.Default()
	}
	if c.OnLeading == nil {
		c.OnLeading = func(bool) {}
	}
	return nil
}

// Run competes for the lease until ctx is done, running OnStarted whenever
// this replica holds it. It returns only on ctx cancellation or a
// configuration error.
func Run(ctx context.Context, cfg Config) error {
	if err := cfg.defaults(); err != nil {
		return err
	}
	// Report false before competing: a gauge that only ever sees winners exports
	// nothing when nobody leads, so an alert on "sum != 1" could not fire.
	// It happens before le.Run, so it cannot overtake a true.
	cfg.OnLeading(false)
	cfg.Log.Info("competing for leadership", "lease", cfg.Name, "namespace", cfg.Namespace, "identity", cfg.Identity)
	for ctx.Err() == nil {
		if err := elect(ctx, &cfg); err != nil {
			return err
		}
		// So a persistently failing acquire does not spin.
		select {
		case <-ctx.Done():
		case <-time.After(cfg.RetryPeriod):
		}
	}
	return nil
}

// acquireLatch wraps the resource lock to latch that this replica's identity was
// written to the lease, which is exactly when client-go spawns the
// OnStartedLeading goroutine. The callbacks cannot tell: if ctx is cancelled
// between acquire and renew, none may have been scheduled when Run returns.
// release()'s write is excluded because its HolderIdentity is empty.
type acquireLatch struct {
	resourcelock.Interface
	acquired *atomic.Bool
}

func (l *acquireLatch) Create(ctx context.Context, ler resourcelock.LeaderElectionRecord) error {
	err := l.Interface.Create(ctx, ler)
	l.latch(&ler, err)
	return err
}

func (l *acquireLatch) Update(ctx context.Context, ler resourcelock.LeaderElectionRecord) error {
	err := l.Interface.Update(ctx, ler)
	l.latch(&ler, err)
	return err
}

func (l *acquireLatch) latch(ler *resourcelock.LeaderElectionRecord, err error) {
	if err == nil && ler.HolderIdentity == l.Identity() {
		l.acquired.Store(true)
	}
}

// elect runs one election round. It needs a fresh elector each time: re-running one
// is not a documented use of the API.
func elect(ctx context.Context, cfg *Config) error {
	var acquired atomic.Bool
	work := make(chan struct{})
	// For the "held" figure, which tells a flap from a long-held lease that ended.
	startedLeading := time.Now()

	le, err := leaderelection.NewLeaderElector(leaderelection.LeaderElectionConfig{
		Lock: &acquireLatch{
			Interface: &resourcelock.LeaseLock{
				LeaseMeta:  metav1.ObjectMeta{Name: cfg.Name, Namespace: cfg.Namespace},
				Client:     cfg.Client.CoordinationV1(),
				LockConfig: resourcelock.ResourceLockConfig{Identity: cfg.Identity},
			},
			acquired: &acquired,
		},
		// Lets a successor start in RetryPeriod instead of LeaseDuration. It only
		// works if Run returns before the process exits, so keep the goroutine
		// calling it in the process WaitGroup.
		ReleaseOnCancel: true,
		LeaseDuration:   cfg.LeaseDuration,
		RenewDeadline:   cfg.RenewDeadline,
		RetryPeriod:     cfg.RetryPeriod,
		Callbacks: leaderelection.LeaderCallbacks{
			OnStartedLeading: func(lctx context.Context) {
				defer close(work)
				cfg.OnLeading(true)
				// No synchronisation: elect reads it only after <-work.
				startedLeading = time.Now()
				cfg.Log.Info("acquired leadership", "lease", cfg.Name, "identity", cfg.Identity)
				cfg.OnStarted(lctx)
			},
			OnStoppedLeading: func() {
				// Report nothing here: this also fires for a replica that never led,
				// and can run before OnStartedLeading is scheduled, racing
				// OnLeading(true). elect reports after the work join.
			},
			OnNewLeader: func(id string) {
				if id != cfg.Identity {
					cfg.Log.Info("another replica is leading", "lease", cfg.Name, "leader", id)
				}
			},
		},
	})
	if err != nil {
		return fmt.Errorf("leader: %w", err)
	}

	le.Run(ctx) // returns on ctx done or on a lost lease; never re-acquires

	if !acquired.Load() {
		return nil // OnStartedLeading was never spawned
	}
	// OnStartedLeading was spawned, even if not yet scheduled. Join it: otherwise a
	// second leader-only worker could start in this process, or main could exit
	// during the first one's shutdown flush.
	select {
	case <-work:
		// After the join, so a late OnLeading(true) cannot latch the gauge at 1.
		cfg.OnLeading(false)
		// A cancelled ctx is a graceful stop; only a loss without one is unexpected
		// and worth a Warn.
		if ctx.Err() != nil {
			cfg.Log.Info("released leadership on shutdown; a successor may acquire the lease immediately",
				"lease", cfg.Name, "identity", cfg.Identity, "held", time.Since(startedLeading).Round(time.Second))
			return nil
		}
		cfg.Log.Warn("lost leadership; the leader-only work has stopped and this replica goes back to competing",
			"lease", cfg.Name, "identity", cfg.Identity, "held", time.Since(startedLeading).Round(time.Second))
		return nil
	case <-time.After(cfg.RenewDeadline):
		// The work ignored its context and still runs, so the gauge honestly stays
		// up. The error is fatal to Run's caller.
		cfg.Log.Error("the leader-only work did not stop within the renew deadline, so this process cannot safely re-enter the election and will exit; another replica may already have taken the lease",
			"lease", cfg.Name, "identity", cfg.Identity, "timeout", cfg.RenewDeadline)
		return errors.New("leader: leader work did not stop within the renew deadline")
	}
}
