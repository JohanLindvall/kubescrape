// SPDX-License-Identifier: MIT

package servicemonitors

import (
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// The bool gates the metadata service's WARN and counter. A rejected monitor is
// not in the index, so without its own record either the first rejection is silent
// or every resync re-reports it.
func TestARejectedMonitorIsNewsOncePerVersion(t *testing.T) {
	ix := NewIndex()
	upsert := func(what string, u *unstructured.Unstructured, wantNews, wantErr bool) {
		t.Helper()
		_, news, err := ix.UpsertChanged(u)
		if (err != nil) != wantErr {
			t.Fatalf("%s: err = %v, wantErr %v", what, err, wantErr)
		}
		if news != wantNews {
			t.Fatalf("%s: news = %v, want %v", what, news, wantNews)
		}
	}

	upsert("the first delivery of a monitor that does not parse", brokenMonitor("1"), true, true)
	upsert("a resync re-delivering it byte-identical", brokenMonitor("1"), false, true)
	upsert("another resync", brokenMonitor("1"), false, true)
	upsert("an EDIT that is still broken", brokenMonitor("2"), true, true)
	upsert("that edit re-delivered", brokenMonitor("2"), false, true)

	// The successful parse must clear the rejection record, or the operator's
	// second mistake is silent.
	upsert("a fix", monitorWithSecret("sm", 0), true, false)
	upsert("broken again at the same version the last rejection used", brokenMonitor("2"), true, true)

	// Deleted while broken, then re-created identically. A rejected key is never in
	// the monitor map, so the record must be cleared before deleteMonitor's early
	// return.
	ix.Delete("sm-0", "mon")
	upsert("a re-created monitor, broken the same way", brokenMonitor("2"), true, true)

	// Without a resourceVersion the version says nothing about the content, so
	// every delivery is news.
	upsert("an unversioned broken object", brokenMonitor(""), true, true)
	upsert("the same unversioned broken object again", brokenMonitor(""), true, true)
}

// The two kinds share a key space ("namespace/name") and must not share
// rejection state.
func TestRejectionStateIsPerMonitorKind(t *testing.T) {
	ix := NewIndex()
	if _, news, err := ix.UpsertChanged(brokenMonitor("1")); err == nil || !news {
		t.Fatalf("ServiceMonitor: news=%v err=%v; want the first rejection reported", news, err)
	}
	_, news, err := ix.UpsertPodMonitorChanged(brokenMonitor("1"))
	if err == nil {
		t.Fatal("the broken fixture parsed as a PodMonitor")
	}
	if !news {
		t.Fatal("a broken PodMonitor was treated as already reported because a ServiceMonitor of the same " +
			"namespace/name had been rejected: the two kinds share a key space, not a rejection table")
	}
}

// brokenMonitor is monitorWithSecret's shape with a selector that cannot parse,
// at resourceVersion rv.
func brokenMonitor(rv string) *unstructured.Unstructured {
	u := monitorWithSecret("sm", 0)
	u.SetResourceVersion(rv)
	if err := unstructured.SetNestedField(u.Object, "not-a-selector", "spec", "selector"); err != nil {
		panic(err)
	}
	return u
}
