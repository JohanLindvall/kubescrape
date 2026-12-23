// SPDX-License-Identifier: MIT

package services

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

func nsService(ns, name, uid string) *corev1.Service {
	return &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name, UID: types.UID(uid)},
		Spec:       corev1.ServiceSpec{Selector: map[string]string{"app": name}},
	}
}

// matchNames reaches All verbatim and the CRD does not make it unique, so a
// repeated namespace must not multiply the Services returned.
func TestAllDedupesRepeatedNamespaces(t *testing.T) {
	ix := NewIndex()
	ix.Upsert(nsService("prod", "a", "uid-a"))
	ix.Upsert(nsService("prod", "b", "uid-b"))
	ix.Upsert(nsService("stage", "c", "uid-c"))

	got := ix.All([]string{"prod", "prod", "stage", "prod"})
	if len(got) != 3 {
		t.Fatalf("All returned %d services for a namespace list repeating %q, want 3", len(got), "prod")
	}
	seen := map[string]bool{}
	for _, s := range got {
		if seen[s.UID] {
			t.Errorf("service %s/%s returned twice", s.Namespace, s.Name)
		}
		seen[s.UID] = true
	}
	if n := len(ix.All([]string{"prod", "stage"})); n != 3 {
		t.Errorf("All over distinct namespaces returned %d, want 3", n)
	}
}
