// SPDX-License-Identifier: MIT

package kubecfg

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"k8s.io/client-go/rest"
)

// In a pod without a mounted ServiceAccount token the error must name that cause,
// not only clientcmd's advice. KUBECONFIG and not HOME is set, because client-go
// reads ~/.kube/config's path at package init.
func TestInClusterFailureIsReportedWhenTheFallbackFindsNothing(t *testing.T) {
	if _, err := os.Stat("/var/run/secrets/kubernetes.io/serviceaccount/token"); err == nil {
		t.Skip("running in a pod with a ServiceAccount token mounted: the in-cluster config would succeed")
	}
	t.Setenv("KUBERNETES_SERVICE_HOST", "10.96.0.1")
	t.Setenv("KUBERNETES_SERVICE_PORT", "443")
	t.Setenv("KUBECONFIG", filepath.Join(t.TempDir(), "none"))

	_, err := KubeConfig("")
	if err == nil {
		t.Fatal("KubeConfig succeeded with no token and no kubeconfig")
	}
	if !strings.Contains(err.Error(), "in-cluster config") || !strings.Contains(err.Error(), "serviceaccount/token") {
		t.Errorf("error %q does not name the in-cluster failure (the missing token file)", err)
	}
}

// Outside a cluster the in-cluster failure is expected, not the cause.
func TestNotInClusterLeavesTheKubeconfigErrorAlone(t *testing.T) {
	t.Setenv("KUBERNETES_SERVICE_HOST", "")
	t.Setenv("KUBERNETES_SERVICE_PORT", "")
	t.Setenv("KUBECONFIG", filepath.Join(t.TempDir(), "none"))

	_, err := KubeConfig("")
	if err == nil {
		t.Fatal("KubeConfig succeeded with no cluster and no kubeconfig")
	}
	if strings.Contains(err.Error(), "in-cluster") || strings.Contains(err.Error(), rest.ErrNotInCluster.Error()) {
		t.Errorf("error %q blames the in-cluster path for a process that is not in a cluster", err)
	}
}
