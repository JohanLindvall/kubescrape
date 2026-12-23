// SPDX-License-Identifier: MIT

// Package cgroupid extracts Kubernetes pod and container identity from cgroup paths,
// for both the cgroupfs and the systemd cgroup driver layouts.
package cgroupid

import "strings"

// Identity extracts the pod UID and container ID from a cgroup path, such as cadvisor's
// "id" label. Both driver layouts are understood:
//
//	/kubepods/burstable/pod<uid>/<containerID>
//	/kubepods.slice/kubepods-burstable.slice/kubepods-burstable-pod<uid_with_underscores>.slice/cri-containerd-<containerID>.scope
//
// The QoS segment is absent for Guaranteed pods; container scopes may be prefixed
// cri-containerd-, crio- or docker-. Unrecognized segments yield empty results. <uid> is
// either form IsPodUID takes.
func Identity(id string) (podUID, containerID string) {
	podUID, containerID, _ = Parse(id)
	return podUID, containerID
}

// Parse is Identity plus the SHAPE of the path: podContainer reports that the container
// segment is the pod segment's IMMEDIATE child and the path's LAST segment, the layout
// every runtime uses for a container of that pod.
//
// Two non-empty IDs do not imply it, because a deeper cgroup below a pod slice can carry
// a hex tail too. The prefix is not vetted: CRI-O's crio-conmon-<containerID>.scope, a
// helper's cgroup, still reports true.
//
// It walks the path in place, without allocating a segment slice, because it is called per
// scraped row.
func Parse(id string) (podUID, containerID string, podContainer bool) {
	segs, podSeg, cidSeg := 0, -1, -1
	for start := 0; start < len(id); {
		var seg string
		if i := strings.IndexByte(id[start:], '/'); i >= 0 {
			seg = id[start : start+i]
			start += i + 1
		} else {
			seg = id[start:]
			start = len(id)
		}
		if seg == "" {
			continue
		}
		// Empty segments are not counted, or a doubled slash would break "immediate
		// child".
		idx := segs
		segs++
		seg = strings.TrimSuffix(seg, ".slice")
		seg = strings.TrimSuffix(seg, ".scope")

		// Pod segment: "pod<uid>" (cgroupfs) or
		// "kubepods-<qos>-pod<uid_with_underscores>" (systemd).
		if i := strings.LastIndex(seg, "pod"); i >= 0 {
			if uid := strings.ReplaceAll(seg[i+3:], "_", "-"); IsPodUID(uid) {
				podUID, podSeg = uid, idx
				continue
			}
		}
		// Container segment: a bare hex ID (cgroupfs) or
		// "<runtime>-<hexID>" (systemd scope).
		cand := seg
		if i := strings.LastIndexByte(cand, '-'); i >= 0 {
			cand = cand[i+1:]
		}
		if IsContainerID(cand) {
			containerID, cidSeg = cand, idx
		}
	}
	return podUID, containerID, podSeg >= 0 && cidSeg == podSeg+1 && cidSeg == segs-1
}

// IsPodUID matches either form of pod UID a kubelet names a cgroup after: the canonical
// 8-4-4-4-12 of an API-server UID, and the 32 bare hex digits of a STATIC pod's.
//
// The latter is a different UID, not another spelling: the kubelet derives it from the
// manifest and records it on the mirror pod as the annotations
// kubernetes.io/config.mirror and kubernetes.io/config.hash. Without it, a caller could
// not tell a static pod from an unrelated pod of the same name.
func IsPodUID(s string) bool {
	switch len(s) {
	case 32:
		for i := 0; i < len(s); i++ {
			if !isHexByte(s[i]) {
				return false
			}
		}
		return true
	case 36:
		for i := 0; i < len(s); i++ {
			switch i {
			case 8, 13, 18, 23:
				if s[i] != '-' {
					return false
				}
			default:
				if !isHexByte(s[i]) {
					return false
				}
			}
		}
		return true
	}
	return false
}

// IsContainerID matches a 64-character hex runtime container ID.
func IsContainerID(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		if !isHexByte(s[i]) {
			return false
		}
	}
	return true
}

func isHexByte(c byte) bool {
	return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')
}
