// SPDX-License-Identifier: MIT

package main

// Self-metadata (internal/selfmeta) for the agent: how it finds its own pod, and
// the attribute build for its self-metrics and span metrics.

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"strings"

	"go.opentelemetry.io/collector/pdata/pcommon"

	"github.com/JohanLindvall/kubescrape/internal/agent/attrs"
	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/internal/selfmeta"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
	"github.com/JohanLindvall/kubescrape/pkg/metaclient"
)

// selfResolve resolves the pod this agent runs in: by its connection's source
// address first, which needs no deployment wiring, then by name. The address is
// not always the pod's own: hostNetwork, NAT, or a dual-stack family that
// status.podIP does not carry. With no name available the first error stands.
func selfResolve(meta *metaclient.Client) func(context.Context) (*kubemeta.Pod, error) {
	return func(ctx context.Context) (*kubemeta.Pod, error) {
		pod, err := meta.Self(ctx)
		if err == nil {
			obs.SelfMetadataLookups.WithLabelValues(obs.SelfLookupSelf).Inc()
			return pod, nil
		}
		ns, name := selfmeta.Namespace(), selfPodName()
		if ns == "" || name == "" {
			obs.SelfMetadataLookups.WithLabelValues(obs.SelfLookupError).Inc()
			return nil, err
		}
		byName, nameErr := meta.PodByName(ctx, ns, name)
		if nameErr != nil {
			obs.SelfMetadataLookups.WithLabelValues(obs.SelfLookupError).Inc()
			return nil, fmt.Errorf("peer-address lookup: %w; by name %s/%s: %w", err, ns, name, nameErr)
		}
		obs.SelfMetadataLookups.WithLabelValues(obs.SelfLookupByName).Inc()
		return byName, nil
	}
}

// startSelfPod returns the pod source the self-attribute stamp (selfmeta.Wrap)
// reads:
//
//   - nil when nothing is stamped (-self-attributes=false, or nothing
//     self-describing is exported).
//   - a source that always returns nil when -self-attributes-refresh=0. A nil
//     source would instead unwrap the sink and drop the `self` pipeline's static
//     attributes.
//   - otherwise the polled lookup. Only then is
//     kubescrape_self_metadata_resolved registered, so 0 always means unresolved.
func startSelfPod(ctx context.Context, rt http.RoundTripper, log *slog.Logger) func() *kubemeta.Pod {
	if !*selfAttrsOn || !selfDescribing() {
		return nil
	}
	if *selfAttrsRefresh <= 0 {
		return func() *kubemeta.Pod { return nil }
	}
	// Its own client, without the Observe hook: a lookup that can never resolve
	// would add a permanent not_found floor to kubescrape_metadata_requests_total
	// and bury the container-attribution failures. It shares the transport, to
	// reuse the open connection.
	selfMeta := metaclient.New(metaclient.Config{
		Base:      *metadataURL,
		Timeout:   metaTimeout(),
		Transport: rt,
	})
	pod := selfmeta.StartPod(ctx, selfResolve(selfMeta), *selfAttrsRefresh, log)
	obs.RegisterSelfMetadata(func() bool { return pod() != nil })
	return pod
}

// selfInstanceName is the pod name agentSelfResource uses as a singleton's or
// shard's service.instance.id; a var so a test can drive the empty case.
var selfInstanceName = selfPodName

// selfPodName is this pod's name: $POD_NAME when the deployment sets it, else the
// hostname, except on hostNetwork (podHostname).
func selfPodName() string {
	if n := strings.TrimSpace(os.Getenv("POD_NAME")); n != "" {
		return n
	}
	h, err := os.Hostname()
	if err != nil {
		return ""
	}
	return podHostname(h, *nodeName)
}

// podHostname returns the hostname, or "" when it is the node's name: that pod
// shares the host's UTS namespace, so the hostname is no pod name.
//
// A mismatch keeps the hostname, the safe direction: a wrong "" would skip the
// by-name lookup and let a singleton's service.instance.id fall back to the node,
// colliding with that node's DaemonSet agent.
func podHostname(hostname, node string) string {
	if node != "" && strings.EqualFold(strings.TrimSpace(hostname), strings.TrimSpace(node)) {
		return ""
	}
	return hostname
}

// selfBuild runs the `self` attribute pipeline over the agent's own pod. The result
// is applied fill-if-absent, so it can only add attributes.
//
// pod is nil until the lookup succeeds, and the build must still run for the static
// attributes. Container stays nil: which container is this process is unknown, and
// a guess would put a wrong k8s.container.name on every self-metric.
func selfBuild(b *attrs.Builder, node func() *attrs.NodeInfo) selfmeta.Build {
	return func(res pcommon.Resource, pod *kubemeta.Pod) {
		actx := attrs.Context{Pod: pod}
		if node != nil {
			actx.Node = node()
		}
		b.Build(res, actx) // nil-receiver safe: defaults, no filter
	}
}
