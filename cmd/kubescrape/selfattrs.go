// SPDX-License-Identifier: MIT

package main

// Self-metadata (internal/selfmeta) for the metadata service: its own pod comes
// from its own store, named by the hostname and $POD_NAMESPACE or the
// ServiceAccount projection.

import (
	"context"
	"errors"
	"fmt"
	"os"

	"go.opentelemetry.io/collector/pdata/pcommon"

	"github.com/JohanLindvall/kubescrape/internal/agent/attrs"
	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/internal/selfmeta"
	"github.com/JohanLindvall/kubescrape/internal/server"
	"github.com/JohanLindvall/kubescrape/internal/store"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// selfResolver looks the service's own pod up in its own store and enriches it as
// the HTTP handlers do. It keeps failing, harmlessly, when the process is not a
// pod whose name is its hostname.
func selfResolver(st *store.Store, resolver server.MetadataResolver) func(context.Context) (*kubemeta.Pod, error) {
	return func(context.Context) (*kubemeta.Pod, error) {
		// Every failure branch counts, or a process that can never resolve (run
		// off-cluster, or without a ServiceAccount token) shows no
		// kubescrape_self_metadata_lookups_total series to explain why.
		ns := selfmeta.Namespace()
		if ns == "" {
			obs.SelfMetadataLookups.WithLabelValues(obs.SelfLookupError).Inc()
			return nil, errors.New("no namespace ($POD_NAMESPACE or the ServiceAccount projection)")
		}
		host, err := os.Hostname()
		if err != nil {
			obs.SelfMetadataLookups.WithLabelValues(obs.SelfLookupError).Inc()
			return nil, fmt.Errorf("hostname: %w", err)
		}
		np, ok := st.GetPodByName(ns, host)
		if !ok {
			obs.SelfMetadataLookups.WithLabelValues(obs.SelfLookupError).Inc()
			return nil, fmt.Errorf("pod %s/%s not in the store", ns, host)
		}
		obs.SelfMetadataLookups.WithLabelValues(obs.SelfLookupByName).Inc()
		pod := np.Pod
		server.Enrich(resolver, &pod, np.OwnerRefs)
		return &pod, nil
	}
}

// selfBuild applies the built-in k8s attribute mapping and the derived Mimir
// identity. The caller applies it fill-if-absent, so service.name and
// service.instance.id keep their values.
func selfBuild(res pcommon.Resource, pod *kubemeta.Pod) {
	// pod is nil until the store has this process's own pod, possibly forever.
	if pod != nil {
		attrs.Pod(res, *pod)
	}
	attrs.Identity(res)
}
