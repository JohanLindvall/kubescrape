// SPDX-License-Identifier: MIT

package main

// Informer transforms: the caches keep only what a response can use.

import (
	"fmt"
	"log/slog"
	"time"

	corev1 "k8s.io/api/core/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"

	"github.com/JohanLindvall/kubescrape/internal/logdedupe"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// stripManagedFields drops managedFields, and the annotations this API never
// serves (kubemeta.FilterAnnotations), before an object is cached. Both are
// otherwise resident for the process lifetime. Every informer must use it, or
// trimPod.
func stripManagedFields(obj any) (any, error) {
	acc, err := apimeta.Accessor(obj)
	if err != nil {
		// The object is cached untrimmed, which otherwise shows only as RSS.
		// Throttled: this would repeat per object per resync. Log the type, never
		// the object.
		if transformWarn.Allow(transformWarnEvery) {
			slog.Default().Warn("informer transform could not read an object's metadata; it is cached untrimmed",
				"error", err, "type", fmt.Sprintf("%T", obj))
		}
		return obj, nil
	}
	acc.SetManagedFields(nil)
	// Set only on a change: the unstructured accessor rebuilds the whole map.
	if ann := acc.GetAnnotations(); kubemeta.StripDroppedAnnotations(ann) {
		acc.SetAnnotations(ann)
	}
	return obj, nil
}

var transformWarn logdedupe.Throttle

const transformWarnEvery = 5 * time.Minute

// trimPod is the pod informer's transform: it drops managedFields and the spec and
// status fields kubeconvert.FromPod does not read. The pod cache is the service's
// dominant memory cost.
//
// The Service informer shares this factory, and services.Index reads Service
// specs, so anything but a pod gets only stripManagedFields. Trimming must be
// idempotent: client-go may apply a transform to an object more than once.
func trimPod(obj any) (any, error) {
	pod, ok := obj.(*corev1.Pod)
	if !ok {
		return stripManagedFields(obj)
	}
	pod.ManagedFields = nil
	kubemeta.StripDroppedAnnotations(pod.Annotations)

	trimPodSpec(&pod.Spec)
	trimPodStatus(&pod.Status)
	return pod, nil
}

// trimPodSpec drops the spec fields kubeconvert.FromPod does not read.
//
// A keep-list, like trimPodStatus: Kubernetes keeps adding fields, and a drop-list
// would silently cache each new one. TestTrimPodPreservesEverythingFromPodReads
// guards both lists.
func trimPodSpec(sp *corev1.PodSpec) {
	trimContainers(sp.Containers)
	trimContainers(sp.InitContainers)
	for i := range sp.EphemeralContainers {
		c := &sp.EphemeralContainers[i]
		*c = corev1.EphemeralContainer{EphemeralContainerCommon: corev1.EphemeralContainerCommon{
			Name: c.Name, Image: c.Image, Ports: c.Ports,
		}}
	}
	*sp = corev1.PodSpec{
		NodeName:            sp.NodeName,
		HostNetwork:         sp.HostNetwork,
		Containers:          sp.Containers,
		InitContainers:      sp.InitContainers,
		EphemeralContainers: sp.EphemeralContainers,
	}
}

func trimContainers(cs []corev1.Container) {
	for i := range cs {
		c := &cs[i]
		*c = corev1.Container{Name: c.Name, Image: c.Image, Ports: c.Ports}
	}
}

// trimPodStatus drops the status fields kubeconvert.FromPod does not read, which
// on a current kubelet are nearly half of the spec-trimmed pod.
func trimPodStatus(st *corev1.PodStatus) {
	trimContainerStatuses(st.InitContainerStatuses)
	trimContainerStatuses(st.ContainerStatuses)
	trimContainerStatuses(st.EphemeralContainerStatuses)
	*st = corev1.PodStatus{
		Phase:                      st.Phase,
		Conditions:                 readyConditionOnly(st.Conditions),
		HostIP:                     st.HostIP,
		PodIP:                      st.PodIP,
		PodIPs:                     st.PodIPs,
		StartTime:                  st.StartTime,
		InitContainerStatuses:      st.InitContainerStatuses,
		ContainerStatuses:          st.ContainerStatuses,
		EphemeralContainerStatuses: st.EphemeralContainerStatuses,
	}
}

// readyConditionOnly keeps the one condition kubemeta.Pod.Ready is derived from.
// It copies rather than reslices, which would keep the whole array alive.
func readyConditionOnly(cs []corev1.PodCondition) []corev1.PodCondition {
	for i := range cs {
		if cs[i].Type == corev1.PodReady {
			return []corev1.PodCondition{{Type: cs[i].Type, Status: cs[i].Status}}
		}
	}
	return nil
}

func trimContainerStatuses(cs []corev1.ContainerStatus) {
	for i := range cs {
		trimContainerStatus(&cs[i])
	}
}

// trimContainerStatus keeps the fields kubemeta.Container is built from. Image is
// not one: the model takes it from the spec container.
func trimContainerStatus(c *corev1.ContainerStatus) {
	trimContainerState(&c.State)
	trimContainerState(&c.LastTerminationState)
	*c = corev1.ContainerStatus{
		Name:                 c.Name,
		State:                c.State,
		LastTerminationState: c.LastTerminationState,
		Ready:                c.Ready,
		RestartCount:         c.RestartCount,
		ImageID:              c.ImageID,
		ContainerID:          c.ContainerID,
	}
}

// trimContainerState clears the unread fields in place; replacing the arms would
// allocate on every event. The Messages are the large ones (a termination message is
// up to 4 KiB). Terminated.ContainerID is read only from LastTerminationState.
func trimContainerState(s *corev1.ContainerState) {
	if s.Waiting != nil {
		*s.Waiting = corev1.ContainerStateWaiting{Reason: s.Waiting.Reason}
	}
	if s.Terminated != nil {
		*s.Terminated = corev1.ContainerStateTerminated{
			ExitCode:    s.Terminated.ExitCode,
			StartedAt:   s.Terminated.StartedAt,
			FinishedAt:  s.Terminated.FinishedAt,
			ContainerID: s.Terminated.ContainerID,
		}
	}
}
