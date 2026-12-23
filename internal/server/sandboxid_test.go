// SPDX-License-Identifier: MIT

package server

import (
	"context"
	"errors"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/JohanLindvall/kubescrape/internal/store"
	"github.com/JohanLindvall/kubescrape/pkg/metaclient"
)

// A pod's sandbox (pause) container id must not resolve. The agent's cgroup
// sampler sees the sandbox as an ordinary cgroup and exports only what
// resolves, so indexing sandbox ids would add a phantom resource to every pod.
// Tested through the real store, handler and metaclient.
func TestSandboxContainerIDDoesNotResolve(t *testing.T) {
	const (
		appID     = "1111111111111111111111111111111111111111111111111111111111111111"
		sandboxID = "9999999999999999999999999999999999999999999999999999999999999999"
	)
	st := store.New(time.Minute)
	st.UpsertPod(&corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "web-1", Namespace: "default", UID: types.UID("pod-uid"), ResourceVersion: "1",
		},
		Spec: corev1.PodSpec{NodeName: "node1", Containers: []corev1.Container{{Name: "app", Image: "img"}}},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			// The kubelet reports workload containers here, never the sandbox.
			ContainerStatuses: []corev1.ContainerStatus{{
				Name:        "app",
				ContainerID: "containerd://" + appID,
				State:       corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
			}},
		},
	})
	srv := testServer(t, st, closedChan())
	cl := metaclient.New(metaclient.Config{Base: srv.URL, Timeout: 5 * time.Second})
	ctx := context.Background()

	if md, err := cl.Container(ctx, appID, 0); err != nil || md == nil {
		t.Fatalf("Container(app) = %v, %v; want the workload container to resolve", md, err)
	}
	// A plain not-found, which the sampler treats as "do not export".
	md, err := cl.Container(ctx, sandboxID, 0)
	if err == nil {
		t.Fatalf("the pod sandbox resolved to %+v; every pod would then export a phantom second resource carrying the pause container's numbers", md)
	}
	var se *metaclient.StatusError
	if !errors.As(err, &se) || se.Code != 404 {
		t.Fatalf("Container(sandbox) failed with %v, want a 404 (the sampler retries a transport failure and declines a miss)", err)
	}
}
