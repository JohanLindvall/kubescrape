// SPDX-License-Identifier: MIT

package kubemeta

// The kubelet writes a static pod's own UID into both annotations of its mirror
// pod, from different code, so either one is proof.
const (
	annConfigMirror = "kubernetes.io/config.mirror"
	annConfigHash   = "kubernetes.io/config.hash"
)

// AnswersFor reports whether p, found by namespace and name, is the pod a
// kubelet described under uid.
//
// A static pod's UID is minted by the kubelet from its manifest, and its
// statistics and events carry that UID, while the API server holds a mirror pod
// under another. Any other UID mismatch is a different pod that shares the name.
//
// An empty uid matches: the caller had none to check the name against.
func (p *Pod) AnswersFor(uid string) bool {
	return uid == "" || p.UID == uid ||
		p.Annotations[annConfigMirror] == uid || p.Annotations[annConfigHash] == uid
}
