// SPDX-License-Identifier: MIT

package owners

import (
	"strconv"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// The API server bounds labels only by object size, and an owner's are copied into
// every pod document, so a few fat owners could push the node-targets response past
// the agent's read cap. Nothing selects on an owner's labels, so they are bounded.
func TestLabelFatOwnersAreBoundedInThePodDocument(t *testing.T) {
	objects := map[string]*metav1.PartialObjectMetadata{}
	refs := make([]metav1.OwnerReference, 0, MaxOwners)
	for i := range MaxOwners {
		name := "rs-" + strconv.Itoa(i)
		labels := make(map[string]string, 15000)
		for j := range 15000 {
			labels["tenant.example.com/l"+strconv.Itoa(j)] = strings.Repeat("v", 63)
		}
		objects["replicasets/default/"+name] = obj("uid-"+name, labels)
		refs = append(refs, metav1.OwnerReference{
			APIVersion: "apps/v1", Kind: "ReplicaSet", Name: name, UID: types.UID("uid-" + name),
		})
	}
	before := obs.MetadataLabelsOmitted.WithLabelValues("ReplicaSet").Value()

	got, _ := fakeResolver(objects).Resolve("default", refs)

	if len(got) != MaxOwners {
		t.Fatalf("resolved %d owners, want %d", len(got), MaxOwners)
	}
	total := 0
	for _, o := range got {
		for k, v := range o.Labels {
			total += len(k) + len(v)
		}
		if !kubemeta.LabelsOmitted(o.Annotations) {
			t.Errorf("owner %s serves a short label set and does not say so: %v", o.Name, o.Annotations)
		}
	}
	if ceiling := MaxOwners * kubemeta.MaxOwnerLabelBytes; total > ceiling {
		t.Fatalf("the pod document carries %d bytes of owner labels, over the %d-byte ceiling "+
			"(MaxOwners x MaxOwnerLabelBytes)", total, ceiling)
	}
	if delta := obs.MetadataLabelsOmitted.WithLabelValues("ReplicaSet").Value() - before; delta != MaxOwners {
		t.Errorf("counted %v label-short owners, want %d", delta, MaxOwners)
	}
}
