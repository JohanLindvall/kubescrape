// SPDX-License-Identifier: MIT

// Package kubecfg builds a *rest.Config with this repo's kubeconfig
// precedence: an explicit path, then in-cluster credentials, then the default
// loading rules.
//
// It is a subpackage of internal/cli because clientcmd links k8s.io/client-go,
// which an agent built without the `events` tag must not do.
package kubecfg

import (
	"errors"
	"fmt"

	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

// KubeConfig prefers an explicit kubeconfig path, then in-cluster config, then
// the default kubeconfig loading rules ($KUBECONFIG, ~/.kube/config).
//
// When both the in-cluster attempt and the fallback fail, the error carries both:
// in a pod without a ServiceAccount token the first is the diagnosis.
func KubeConfig(path string) (*rest.Config, error) {
	var inClusterErr error
	if path == "" {
		cfg, err := rest.InClusterConfig()
		if err == nil {
			return cfg, nil
		}
		inClusterErr = err
	}
	rules := clientcmd.NewDefaultClientConfigLoadingRules()
	rules.ExplicitPath = path
	cfg, err := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(rules, nil).ClientConfig()
	if err != nil && inClusterErr != nil && !errors.Is(inClusterErr, rest.ErrNotInCluster) {
		return nil, fmt.Errorf("in-cluster config: %w (and the kubeconfig fallback found none: %w)", inClusterErr, err)
	}
	return cfg, err
}
