// SPDX-License-Identifier: MIT

// Package kubeconvert converts Kubernetes API objects into the kubemeta wire
// model. It lives apart from kubemeta so that clients which only decode the
// model (pkg/metaclient and anything like it) do not compile k8s.io/api and
// its dependency tree; only the service side, which watches real Kubernetes
// objects, needs this package.
package kubeconvert

import (
	"time"

	corev1 "k8s.io/api/core/v1"

	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// podIPs copies status.podIPs, falling back to the single status.podIP for
// clusters (and fakes) that only populate that one.
func podIPs(p *corev1.Pod) []string {
	if len(p.Status.PodIPs) == 0 {
		if p.Status.PodIP == "" {
			return nil
		}
		return []string{p.Status.PodIP}
	}
	out := make([]string, 0, len(p.Status.PodIPs))
	for _, ip := range p.Status.PodIPs {
		if ip.IP != "" {
			out = append(out, ip.IP)
		}
	}
	return out
}

// FromPod converts an API pod into the served metadata model. It returns the
// pod plus an index of all known container runtime IDs (normalized) to their
// container metadata, including the previous incarnation of restarted
// containers when the kubelet still reports it in lastState.
//
// The result shares no memory with p, so p may be an informer cache object, and
// the pod and the index share none with each other.
func FromPod(p *corev1.Pod) (kubemeta.Pod, map[string]kubemeta.Container) {
	labels, annotations := kubemeta.CopyMeta(p.Labels, p.Annotations)
	pod := kubemeta.Pod{
		Name:        p.Name,
		Namespace:   p.Namespace,
		UID:         string(p.UID),
		NodeName:    p.Spec.NodeName,
		PodIP:       p.Status.PodIP,
		PodIPs:      podIPs(p),
		HostIP:      p.Status.HostIP,
		HostNetwork: p.Spec.HostNetwork,
		Phase:       string(p.Status.Phase),
		Labels:      labels,
		Annotations: annotations,
		CreatedAt:   p.CreationTimestamp.Time,
	}
	if p.Status.StartTime != nil {
		t := p.Status.StartTime.Time
		pod.StartedAt = &t
	}
	if p.DeletionTimestamp != nil {
		// The only sign that the pod is going away: its phase stays Running for the
		// whole grace period.
		t := p.DeletionTimestamp.Time
		pod.DeletionTimestamp = &t
	}
	for _, c := range p.Status.Conditions {
		if c.Type == corev1.PodReady {
			pod.Ready = c.Status == corev1.ConditionTrue
			break
		}
	}

	statuses := make(map[string]*corev1.ContainerStatus)
	collect := func(list []corev1.ContainerStatus) {
		for i := range list {
			statuses[list[i].Name] = &list[i]
		}
	}
	// Container names are unique across all three lists in the pod spec.
	collect(p.Status.InitContainerStatuses)
	collect(p.Status.ContainerStatuses)
	collect(p.Status.EphemeralContainerStatuses)

	byID := make(map[string]kubemeta.Container)
	add := func(name, image string, ports []corev1.ContainerPort, typ string) {
		st := statuses[name]
		c := convertContainer(name, image, ports, typ, st)
		pod.Containers = append(pod.Containers, c)
		if c.ID != "" {
			byID[c.ID] = cloneContainer(c) // shares nothing: the model is self-contained
		}
		if prev, ok := previousIncarnation(c, st); ok {
			byID[prev.ID] = prev
		}
	}

	for _, c := range p.Spec.InitContainers {
		add(c.Name, c.Image, c.Ports, "init")
	}
	for _, c := range p.Spec.Containers {
		add(c.Name, c.Image, c.Ports, "container")
	}
	for _, ec := range p.Spec.EphemeralContainers {
		add(ec.Name, ec.Image, ec.Ports, "ephemeral")
	}
	return pod, byID
}

// convertContainer models one declared container. st is nil until the kubelet
// has reported a status.
func convertContainer(name, image string, ports []corev1.ContainerPort, typ string, st *corev1.ContainerStatus) kubemeta.Container {
	c := kubemeta.Container{Name: name, Type: typ, Image: image}
	for _, pt := range ports {
		c.Ports = append(c.Ports, kubemeta.ContainerPort{
			Name:     pt.Name,
			Port:     pt.ContainerPort,
			Protocol: string(pt.Protocol),
		})
	}
	if st == nil {
		return c
	}
	c.RuntimeID = st.ContainerID
	c.ID = kubemeta.NormalizeContainerID(st.ContainerID)
	c.ImageID = st.ImageID
	c.RestartCount = st.RestartCount
	c.Ready = st.Ready
	switch {
	case st.State.Running != nil:
		c.State = "running"
		t := st.State.Running.StartedAt.Time
		c.StartedAt = &t
	case st.State.Terminated != nil:
		c.State = "terminated"
		fillTerminated(&c, st.State.Terminated)
	case st.State.Waiting != nil:
		c.State = "waiting"
		c.WaitingReason = st.State.Waiting.Reason
	}
	return c
}

// previousIncarnation models the run before the current one, from lastState. A
// restart gives the container a new runtime ID, and lookups by the old one must
// keep resolving while the pod is alive.
func previousIncarnation(c kubemeta.Container, st *corev1.ContainerStatus) (kubemeta.Container, bool) {
	if st == nil || st.LastTerminationState.Terminated == nil || st.LastTerminationState.Terminated.ContainerID == "" {
		return kubemeta.Container{}, false
	}
	term := st.LastTerminationState.Terminated
	prevID := kubemeta.NormalizeContainerID(term.ContainerID)
	// During CrashLoopBackOff the kubelet reports the crashed container's ID as the
	// current one too. The current status must win, or one response would give one
	// ID two states. The cost is that the crashed run's exit code and times are not
	// served until the next incarnation starts.
	if prevID == c.ID {
		return kubemeta.Container{}, false
	}
	// A literal, not a cleared copy of c: a status field added to the model would
	// otherwise carry the live container's value into the previous run.
	//
	// Image and ImageID stay empty because lastState has neither. The spec's image
	// may have changed since that run (kubectl set image restarts the container), and
	// the crashed run's logs would then name the image that replaced it.
	//
	// The kubelet increments RestartCount when the new container starts, hence -1;
	// lastState can come with a count of 0.
	prev := kubemeta.Container{
		Name:         c.Name,
		Type:         c.Type,
		Ports:        clonePorts(c.Ports),
		ID:           prevID,
		RuntimeID:    term.ContainerID,
		State:        "terminated",
		RestartCount: max(st.RestartCount-1, 0),
	}
	fillTerminated(&prev, term)
	return prev, true
}

// cloneContainer returns a copy of c that shares no memory with it. A new slice
// or pointer field in kubemeta.Container must be cloned here too.
func cloneContainer(c kubemeta.Container) kubemeta.Container {
	c.Ports = clonePorts(c.Ports)
	c.StartedAt = cloneTime(c.StartedAt)
	c.FinishedAt = cloneTime(c.FinishedAt)
	if c.ExitCode != nil {
		code := *c.ExitCode
		c.ExitCode = &code
	}
	return c
}

// clonePorts keeps nil as nil, so that an absent list stays absent.
func clonePorts(ports []kubemeta.ContainerPort) []kubemeta.ContainerPort {
	if ports == nil {
		return nil
	}
	return append([]kubemeta.ContainerPort(nil), ports...)
}

func cloneTime(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	v := *t
	return &v
}

func fillTerminated(c *kubemeta.Container, t *corev1.ContainerStateTerminated) {
	exit := t.ExitCode
	c.ExitCode = &exit
	if !t.StartedAt.IsZero() {
		st := t.StartedAt.Time
		c.StartedAt = &st
	}
	if !t.FinishedAt.IsZero() {
		ft := t.FinishedAt.Time
		c.FinishedAt = &ft
	}
}
