// SPDX-License-Identifier: MIT

//go:build events

package main

// Only this file may name internal/agent/events and internal/leader: they link
// k8s.io/client-go, which the tag exists to leave out (see buildtags.go).

import (
	"context"
	"errors"
	"fmt"

	"k8s.io/client-go/kubernetes"

	"github.com/JohanLindvall/kubescrape/internal/agent/events"
	"github.com/JohanLindvall/kubescrape/internal/cli/kubecfg"
	"github.com/JohanLindvall/kubescrape/internal/leader"
	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/internal/selfmeta"
)

const eventsBuilt = true

// validateEventsFlags checks the -events-* flags that can be judged without a
// cluster.
func validateEventsFlags() error { return events.ValidateStartMode(*eventsStart) }

// startEvents starts the Kubernetes events reader under a leader election: N
// watchers would emit N copies of every event.
func (p *pipelines) startEvents() error {
	if !*eventsOn {
		return nil
	}
	cfg, err := kubecfg.KubeConfig(*kubeconfig)
	if err != nil {
		return fmt.Errorf("events: building the kubernetes client config: %w", err)
	}
	cfg.UserAgent = "kubescrape-agent"
	client, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return fmt.Errorf("events: creating the kubernetes client: %w", err)
	}
	ns := *eventsLeaseNS
	if ns == "" {
		ns = selfmeta.Namespace()
	}
	if ns == "" {
		// Never guess one: a Lease in the wrong namespace elects a second leader.
		return errors.New("events: no namespace for the lease and position ConfigMap; set -events-lease-namespace or $POD_NAMESPACE (downward API)")
	}
	// One renew deadline for both: the reader's final flush and position write must
	// finish inside the window the election gives leader work to stop in.
	renew := leader.DefaultRenewDeadline
	reader := events.New(events.Config{
		Client:          client,
		Positions:       &events.ConfigMapStore{Client: client, Namespace: ns, Name: *eventsConfigMap},
		StartMode:       *eventsStart,
		Namespace:       *eventsNamespace,
		BatchSize:       *eventsBatch,
		FlushInterval:   *eventsFlush,
		PersistInterval: *eventsPersist,
		StopBudget:      renew / 2,
		Meta:            p.meta,
		Chain:           p.logChain(),
		// The ingest attribute pipeline: a pipelines.logs override does not
		// reach the events about a pod.
		Attrs:    p.attrBuilders.Ingest,
		Exporter: p.out,
		Logger:   p.log,
	})
	p.spawn("kubernetes events", func(ctx context.Context) {
		// Waited for: ReleaseOnCancel hands the lease back only if Run returns before
		// the process exits.
		err := leader.Run(ctx, leader.Config{
			Client:        client,
			Namespace:     ns,
			Name:          *eventsLease,
			RenewDeadline: renew,
			OnStarted:     reader.Run,
			OnLeading: func(leading bool) {
				if leading {
					obs.Leader.Set(1)
				} else {
					obs.Leader.Set(0)
				}
			},
			Log: p.log,
		})
		if err != nil {
			p.lc.Fail("events leader election", err)
		}
	})
	p.log.Info("kubernetes events enabled", "lease", *eventsLease, "namespace", ns,
		"positionConfigMap", *eventsConfigMap, "start", *eventsStart)
	return nil
}
