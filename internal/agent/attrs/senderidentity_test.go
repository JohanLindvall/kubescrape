// SPDX-License-Identifier: MIT

package attrs

// SenderIdentityKeys is security-relevant: the ingest splitter strips it before
// re-labelling a resource as a described object's. It must hold everything the builder
// can emit, and otherwise only the documented sender-only siblings.

import (
	"slices"
	"testing"
)

func TestSenderIdentityKeysCoverEveryBuilderIdentityKey(t *testing.T) {
	sender := SenderIdentityKeys()
	if !slices.IsSorted(sender) {
		t.Errorf("SenderIdentityKeys is not sorted: %v", sender)
	}
	for _, k := range IdentityKeys() {
		if !slices.Contains(sender, k) {
			t.Errorf("the builder emits %q and SenderIdentityKeys lacks it: a sender's %q would survive "+
				"onto every object the ingest splitter re-labels", k, k)
		}
	}
	for _, k := range sender {
		if slices.Contains(IdentityKeys(), k) || slices.Contains(senderOnlyIdentityKeys, k) {
			continue
		}
		t.Errorf("SenderIdentityKeys lists %q, which the builder never emits and senderOnlyIdentityKeys "+
			"does not document: add it there with the reason, or remove it", k)
	}
}

// Otherwise the receipt-time strip, keyed on the reserved set, and the split-time strip,
// keyed on this one, disagree about what an identity attribute is.
func TestReservedIdentityIsASubsetOfSenderIdentity(t *testing.T) {
	sender := SenderIdentityKeys()
	for _, k := range ReservedIdentityKeys() {
		if !slices.Contains(sender, k) {
			t.Errorf("%q is reserved identity but is not in SenderIdentityKeys: the two strips disagree "+
				"about whether it names the resource's own object", k)
		}
	}
}

// senderIdentityAttrs in otlpingest appends to it.
func TestSenderIdentityKeysReturnsACopy(t *testing.T) {
	a := SenderIdentityKeys()
	a[0] = "mutated"
	if b := SenderIdentityKeys(); b[0] == "mutated" {
		t.Fatalf("mutating the result leaked into the package list: %v", b)
	}
}
