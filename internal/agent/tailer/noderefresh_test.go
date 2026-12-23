// SPDX-License-Identifier: MIT

package tailer

// Node metadata in a file's resource is rendered from what the provider yields now, not
// fixed when the file resolves.

import (
	"context"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/agent/attrs"
)

// zoneBuilder is the documented template for lifting a node label onto every record.
func zoneBuilder(t *testing.T) *attrs.Builder {
	t.Helper()
	b, err := attrs.NewBuilder(&attrs.Config{
		Attributes: map[string]string{
			"k8s.node.zone": `{{ with .Node }}{{ index .Labels "topology.kubernetes.io/zone" }}{{ end }}`,
		},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// nodeProvider behaves like selfmeta.Poll: a placeholder without labels first, then a
// freshly allocated value on every resolve.
type nodeProvider struct {
	v atomic.Pointer[attrs.NodeInfo]
}

func (p *nodeProvider) set(labels map[string]string) {
	p.v.Store(&attrs.NodeInfo{Name: "node1", Labels: labels})
}

func (p *nodeProvider) get() *attrs.NodeInfo { return p.v.Load() }

// lastZone is the k8s.node.zone of the last exported batch.
func lastZone(exp *fakeExporter) any {
	exp.mu.Lock()
	defer exp.mu.Unlock()
	return exp.resAttrs["k8s.node.zone"]
}

// The agent starts with a placeholder, so files discovered before the first node fetch
// resolve against it. They must pick up the real labels.
func TestPlaceholderNodeMetadataDoesNotLatchAResolvedFile(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	prov := &nodeProvider{}
	prov.set(nil) // the placeholder: no labels

	tl := New(Config{
		Dir:           dir,
		PollInterval:  20 * time.Millisecond,
		FlushInterval: time.Millisecond,
		BatchSize:     1 << 20,
		MetadataWait:  time.Second,
		Metadata:      fakeMeta{},
		Attrs:         zoneBuilder(t),
		NodeInfo:      prov.get,
		Exporter:      exp,
	})
	tl.retryBackoff = time.Millisecond
	tl.scanDir(tl.loadCheckpoints(), true)

	writeLog(t, dir, timeNowCRI()+" stdout F early")
	tl.scanDir(nil, false)
	tl.sweep(ctx, true)
	tl.flush(ctx)
	if got := lastZone(exp); got != nil {
		t.Fatalf("setup: expected no zone before the node fetch landed, got %v", got)
	}

	// The node fetch lands.
	prov.set(map[string]string{"topology.kubernetes.io/zone": "eu-1a"})

	writeLog(t, dir, timeNowCRI()+" stdout F late")
	driveUntil(t, ctx, tl, func() bool {
		return slices.Contains(exp.get(), "late")
	}, "the second line of the SAME file to export")

	if got := lastZone(exp); got != "eu-1a" {
		t.Fatalf("the file resolved before the node metadata landed still exports zone=%v; "+
			"one node would export two resource shapes for the rest of the process's life", got)
	}
}

// Plain sources take no metadata lookup, so they resolve on the first sweep and must still
// follow -node-metadata-refresh.
func TestNodeRelabelReachesAnAlreadyResolvedPlainFile(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	prov := &nodeProvider{}
	prov.set(map[string]string{"topology.kubernetes.io/zone": "eu-1a"})

	tl := New(Config{
		Sources: []Source{{
			Name:    "host",
			Include: []string{filepath.Join(dir, "*.log")},
		}},
		PollInterval:  20 * time.Millisecond,
		FlushInterval: time.Millisecond,
		BatchSize:     1 << 20,
		MetadataWait:  time.Second,
		Metadata:      fakeMeta{},
		Attrs:         zoneBuilder(t),
		NodeInfo:      prov.get,
		Exporter:      exp,
	})
	tl.retryBackoff = time.Millisecond
	tl.scanDir(tl.loadCheckpoints(), true)

	path := filepath.Join(dir, "host.log")
	writeLines(t, path, "before relabel")
	tl.scanDir(nil, false)
	driveUntil(t, ctx, tl, func() bool {
		return slices.Contains(exp.get(), "before relabel")
	}, "the first line to export")
	if got := lastZone(exp); got != "eu-1a" {
		t.Fatalf("setup: want zone eu-1a on the first export, got %v", got)
	}

	// The node is relabelled.
	prov.set(map[string]string{"topology.kubernetes.io/zone": "eu-1b"})

	writeLines(t, path, "after relabel")
	driveUntil(t, ctx, tl, func() bool {
		return slices.Contains(exp.get(), "after relabel")
	}, "the post-relabel line to export")

	if got := lastZone(exp); got != "eu-1b" {
		t.Fatalf("node relabelled to eu-1b, an already-tailed file still exports zone=%v", got)
	}
}

// The renderer must apply everything that shapes the resource: a pod annotation's
// attributes must outlive a node relabel.
func TestPodAnnotationAttributesSurviveANodeMetadataRefresh(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	exp := &fakeExporter{}
	prov := &nodeProvider{}
	prov.set(map[string]string{"topology.kubernetes.io/zone": "eu-1a"})

	tl := New(Config{
		Dir:           dir,
		PollInterval:  20 * time.Millisecond,
		FlushInterval: time.Millisecond,
		BatchSize:     1 << 20,
		MetadataWait:  time.Second,
		Metadata:      annotatedMeta{`{"serviceName":"checkout","attributes":{"team":"payments"}}`},
		Attrs:         zoneBuilder(t),
		NodeInfo:      prov.get,
		Exporter:      exp,
	})
	tl.retryBackoff = time.Millisecond
	tl.scanDir(tl.loadCheckpoints(), true)

	writeLog(t, dir, timeNowCRI()+" stdout F first")
	tl.scanDir(nil, false)
	driveUntil(t, ctx, tl, func() bool {
		return slices.Contains(exp.get(), "first")
	}, "the first line to export")

	prov.set(map[string]string{"topology.kubernetes.io/zone": "eu-1b"})
	writeLog(t, dir, timeNowCRI()+" stdout F second")
	driveUntil(t, ctx, tl, func() bool {
		return slices.Contains(exp.get(), "second")
	}, "the post-relabel line to export")

	exp.mu.Lock()
	got := exp.resAttrs
	exp.mu.Unlock()
	if got["k8s.node.zone"] != "eu-1b" {
		t.Fatalf("the re-render did not pick up the relabel: zone=%v", got["k8s.node.zone"])
	}
	if got["service.name"] != "checkout" || got["team"] != "payments" {
		t.Fatalf("the pod annotation's overrides did not survive the re-render: service.name=%v team=%v",
			got["service.name"], got["team"])
	}
}
