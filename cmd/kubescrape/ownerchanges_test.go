// SPDX-License-Identifier: MIT

package main

// The owner change token is shared by every node's targets ETag memo, so one
// spurious bump invalidates every agent's memo.

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/JohanLindvall/kubescrape/internal/owners"
)

func partial(rv string, labels, annotations map[string]string) *metav1.PartialObjectMetadata {
	return &metav1.PartialObjectMetadata{ObjectMeta: metav1.ObjectMeta{
		Name: "obj", Namespace: "prod", UID: "uid-1", ResourceVersion: rv,
		Labels: labels, Annotations: annotations,
	}}
}

// owned is partial() plus the object's own owner references, which owners.Resolve
// follows to a pod's grandparent.
func owned(rv string, refs ...metav1.OwnerReference) *metav1.PartialObjectMetadata {
	p := partial(rv, map[string]string{"app": "web"}, nil)
	p.OwnerReferences = refs
	return p
}

func ownerRef(kind, name, uid string, controller bool) metav1.OwnerReference {
	return metav1.OwnerReference{
		APIVersion: "apps/v1", Kind: kind, Name: name, UID: types.UID(uid),
		Controller: &controller,
	}
}

func withAPIVersion(ref metav1.OwnerReference, apiVersion string) metav1.OwnerReference {
	ref.APIVersion = apiVersion
	return ref
}

// Only UID, labels, annotations and owner references are served, so no other
// update may advance the token. Comparing resourceVersions is not enough: status
// writes change them constantly, and the memo would never validate on a live
// cluster.
func TestStatusOnlyUpdatesDoNotAdvanceTheOwnerToken(t *testing.T) {
	var c owners.Changes
	h := ownerChangeHandler(&c, func() {})

	for _, tc := range []struct {
		name     string
		old, new *metav1.PartialObjectMetadata
	}{
		{
			// A status write: a new resourceVersion, identical metadata.
			name: "status write bumps the resourceVersion only",
			old:  partial("100", map[string]string{"app": "web"}, map[string]string{"team": "obs"}),
			new:  partial("101", map[string]string{"app": "web"}, map[string]string{"team": "obs"}),
		},
		{
			name: "resync re-delivers an identical object",
			old:  partial("100", map[string]string{"app": "web"}, nil),
			new:  partial("100", map[string]string{"app": "web"}, nil),
		},
		{
			name: "both maps empty, spelled two ways",
			old:  partial("100", nil, nil),
			new:  partial("101", map[string]string{}, map[string]string{}),
		},
		{
			// Not a resourceVersion comparison in disguise.
			name: "an unchanged owner chain",
			old:  owned("100", ownerRef("Deployment", "web", "dep-uid", true)),
			new:  owned("101", ownerRef("Deployment", "web", "dep-uid", true)),
		},
		{
			// Nothing serves blockOwnerDeletion.
			name: "blockOwnerDeletion flipped",
			old:  owned("100", withBlock(ownerRef("Deployment", "web", "dep-uid", true), false)),
			new:  owned("101", withBlock(ownerRef("Deployment", "web", "dep-uid", true), true)),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := c.Generation()
			h.UpdateFunc(tc.old, tc.new)
			if got := c.Generation(); got != before {
				t.Errorf("the token advanced (%d -> %d) for an update that changes nothing "+
					"this package serves. Every node's targets memo is invalidated by that, "+
					"cluster-wide, on every such write.", before, got)
			}
		})
	}
}

// A change that can alter a response must advance the token, or a stale target
// list is served.
func TestServedChangesAdvanceTheOwnerToken(t *testing.T) {
	for _, tc := range []struct {
		name     string
		old, new *metav1.PartialObjectMetadata
	}{
		{"a label changed", partial("100", map[string]string{"app": "web"}, nil),
			partial("101", map[string]string{"app": "api"}, nil)},
		{"a label added", partial("100", map[string]string{"app": "web"}, nil),
			partial("101", map[string]string{"app": "web", "tier": "fe"}, nil)},
		{"a label removed", partial("100", map[string]string{"app": "web", "tier": "fe"}, nil),
			partial("101", map[string]string{"app": "web"}, nil)},
		{"an annotation changed", partial("100", nil, map[string]string{"team": "obs"}),
			partial("101", nil, map[string]string{"team": "sre"})},
		{"an annotation added", partial("100", nil, nil),
			partial("101", nil, map[string]string{"team": "obs"})},
		// The informer is keyed by namespace/name, so an owner recreated within a relist
		// gap arrives as an update with a new UID and possibly identical maps.
		{"the object itself was recreated under its name (new UID only)",
			partial("100", map[string]string{"app": "web"}, nil),
			withUID(partial("101", map[string]string{"app": "web"}, nil), "uid-2")},
		// owners.Resolve follows the cached owner's references, so these change the owner
		// chain of its pods, and with it attrs.ServiceName, although no pod changes.
		{"an owner reference removed", owned("100", ownerRef("Deployment", "web", "dep-uid", true)),
			owned("101")},
		{"an owner reference added (re-adoption)", owned("100"),
			owned("101", ownerRef("Deployment", "web", "dep-uid", true))},
		{"the owner was recreated under its old name (new UID)",
			owned("100", ownerRef("Deployment", "web", "dep-uid", true)),
			owned("101", ownerRef("Deployment", "web", "dep-uid-2", true))},
		{"the owner reference was renamed",
			owned("100", ownerRef("Deployment", "web", "dep-uid", true)),
			owned("101", ownerRef("Deployment", "api", "dep-uid", true))},
		{"the owner reference changed kind",
			owned("100", ownerRef("Deployment", "web", "dep-uid", true)),
			owned("101", ownerRef("StatefulSet", "web", "dep-uid", true))},
		{"the controller flag was cleared",
			owned("100", ownerRef("Deployment", "web", "dep-uid", true)),
			owned("101", ownerRef("Deployment", "web", "dep-uid", false))},
		// The apiVersion is served, and its group decides whether Resolve recognises the
		// reference at all.
		{"the owner reference changed apiVersion",
			owned("100", ownerRef("Deployment", "web", "dep-uid", true)),
			owned("101", withAPIVersion(ownerRef("Deployment", "web", "dep-uid", true), "example.com/v1"))},
		{"the owner reference changed version within its group",
			owned("100", ownerRef("Deployment", "web", "dep-uid", true)),
			owned("101", withAPIVersion(ownerRef("Deployment", "web", "dep-uid", true), "apps/v1beta2"))},
		{"two references were reordered (the chain is emitted in their order)",
			owned("100", ownerRef("Deployment", "web", "a", true), ownerRef("Deployment", "api", "b", false)),
			owned("101", ownerRef("Deployment", "api", "b", false), ownerRef("Deployment", "web", "a", true))},
		{
			// An unrecognised type is no evidence that nothing changed.
			name: "an unexpected object type",
			old:  nil, new: nil,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var c owners.Changes
			h := ownerChangeHandler(&c, func() {})
			var oldObj, newObj any = tc.old, tc.new
			if tc.old == nil {
				oldObj, newObj = "not-metadata", "not-metadata either"
			}
			h.UpdateFunc(oldObj, newObj)
			if c.Generation() == 0 {
				t.Errorf("the token did not advance for %q — a change this package serves "+
					"went unnoticed, which is how the targets memo serves a stale list", tc.name)
			}
		})
	}

	// An object appearing or disappearing changes what its pods resolve to.
	var c owners.Changes
	h := ownerChangeHandler(&c, func() {})
	h.AddFunc(partial("1", nil, nil))
	if c.Generation() == 0 {
		t.Error("add did not advance the token")
	}
	before := c.Generation()
	h.DeleteFunc(partial("1", nil, nil))
	if c.Generation() == before {
		t.Error("delete did not advance the token")
	}
}

func withBlock(ref metav1.OwnerReference, block bool) metav1.OwnerReference {
	ref.BlockOwnerDeletion = &block
	return ref
}

func withUID(p *metav1.PartialObjectMetadata, uid string) *metav1.PartialObjectMetadata {
	p.UID = types.UID(uid)
	return p
}

// No targets document depends on Node metadata, so routine node churn must not
// invalidate the memos. Every other watched resource must feed the token.
func TestNodeInformerFeedsNoOwnerToken(t *testing.T) {
	var c owners.Changes
	for _, gvr := range owners.AllGVRs {
		got := ownerTokenFor(gvr, &c)
		switch {
		case gvr == owners.NodeGVR && got != nil:
			t.Errorf("%s feeds the owner token: every node's targets memo lapses on node churn, "+
				"which no targets document can show", gvr.Resource)
		case gvr != owners.NodeGVR && got != &c:
			t.Errorf("%s does not feed the owner token: a change to it would leave the targets memo stale", gvr.Resource)
		}
	}
	// A nil token accepts Bump.
	h := ownerChangeHandler(ownerTokenFor(owners.NodeGVR, &c), func() {})
	h.AddFunc(partial("1", nil, nil))
	h.UpdateFunc(partial("1", nil, nil), partial("2", map[string]string{"a": "b"}, nil))
	h.DeleteFunc(partial("2", nil, nil))
	if c.Generation() != 0 {
		t.Fatalf("Node events moved the shared owner token to %d", c.Generation())
	}
}
