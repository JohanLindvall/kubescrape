// SPDX-License-Identifier: MIT

package tailer

// Metadata resolution: attributing a file before any of its data is read, and
// rendering its resource.

import (
	"context"
	"math/rand/v2"
	"time"

	"github.com/JohanLindvall/kubescrape/internal/agent/attrs"
	"github.com/JohanLindvall/kubescrape/pkg/metaclient"
	"go.opentelemetry.io/collector/pdata/pcommon"
)

// Metadata resolution backoff bounds. The first retry is quick for a container
// racing the API server; the cap limits an unresolvable file to about one
// blocking call a minute.
const (
	minMetaBackoff = 2 * time.Second
	maxMetaBackoff = time.Minute
)

func nextMetaBackoff(cur time.Duration) time.Duration {
	if cur <= 0 {
		return minMetaBackoff
	}
	if cur >= maxMetaBackoff {
		return maxMetaBackoff
	}
	return min(cur*2, maxMetaBackoff)
}

// jitterMetaBackoff spreads the retry over [d, 1.25d], so that files which failed
// together do not hit a recovered metadata service together.
func jitterMetaBackoff(d time.Duration) time.Duration {
	if d <= 0 {
		return d
	}
	return d + time.Duration(rand.Int64N(int64(d/4)+1))
}

// resolveMetadata builds the file's resource attributes, reporting whether the
// file is resolved. Until it is, nothing is read and the data waits on disk.
func (t *Tailer) resolveMetadata(ctx context.Context, f *file) bool {
	if !f.source.containerd {
		return t.resolvePlain(f)
	}
	if time.Now().Before(f.nextMetaTry) {
		return false
	}
	md, err := t.cfg.Metadata.Container(ctx, f.containerID, t.cfg.MetadataWait)
	if err != nil {
		// Exponential, because the lookup BLOCKS for -metadata-wait on the one
		// sweep goroutine: a flat retry would let a few unresolvable files stall
		// every other file, and rotations would be missed.
		f.metaBackoff = nextMetaBackoff(f.metaBackoff)
		f.nextMetaTry = time.Now().Add(jitterMetaBackoff(f.metaBackoff))
		if metaclient.IsNotFound(err) {
			t.log.Debug("container metadata not found yet", "path", f.path, "id", f.containerID)
		} else if t.metaWarn.Allow(metaWarnEvery) {
			// unresolvedFiles walks every tracked file, so it stays inside the
			// throttled branch.
			t.log.Warn("fetching container metadata failed; these files are tracked but nothing is read from them until it resolves",
				"path", f.path, "id", f.containerID, "error", err,
				"files", t.unresolvedFiles(), "backoff", f.metaBackoff)
		}
		return false
	}
	f.metaBackoff = 0
	// Retained so refreshNodeAttrs can re-render without a lookup. Shared with
	// metaclient's cache: treat as immutable.
	f.meta = md
	t.buildResource(f, t.nodeInfo())
	f.resolved = true
	if !f.source.wantLabels(md.Pod.Labels) {
		// Labels are known only now, so the file stays tracked but is never read.
		f.excluded = true
		t.log.Debug("pod does not match the source selector; not collecting",
			"path", f.path, "source", f.source.name)
		return true
	}
	t.applyPodConfig(f, md.Pod.Annotations)
	return true
}

// unresolvedFiles counts tracked files that have not been attributed yet. It walks
// every file: never call it per file or per line.
func (t *Tailer) unresolvedFiles() int {
	n := 0
	for _, f := range t.files {
		if !f.resolved && !f.excluded {
			n++
		}
	}
	return n
}

// resolvePlain resolves a non-containerd file, which needs no lookup.
func (t *Tailer) resolvePlain(f *file) bool {
	ni := t.nodeInfo()
	if t.cfg.NodeInfo != nil && ni == nil {
		// Configured but nothing produced yet: retry next sweep. Later changes,
		// including from the agent's label-less placeholder to the real node, are
		// refreshNodeAttrs's job.
		return false
	}
	t.buildResource(f, ni)
	f.resolved = true
	return true
}

// nodeInfo reads the configured node-metadata provider, or nil without one. The
// provider must return a new pointer for a new value: refreshNodeAttrs compares
// pointers.
func (t *Tailer) nodeInfo() *attrs.NodeInfo {
	if t.cfg.NodeInfo == nil {
		return nil
	}
	return t.cfg.NodeInfo()
}

// buildResource renders f.resource from the file's metadata or source statics plus
// ni. It runs again whenever the node metadata changes, so everything that shapes
// the resource must live HERE: an override applied at the resolve call site would
// be dropped by the next render.
func (t *Tailer) buildResource(f *file, ni *attrs.NodeInfo) {
	res := pcommon.NewResource()
	actx := attrs.Context{Node: ni}
	if f.source.containerd {
		if f.meta == nil {
			return // nothing to build from; resolveMetadata has not run
		}
		actx.Pod, actx.Container = &f.meta.Pod, &f.meta.Container
		t.cfg.Attrs.Build(res, actx)
	} else {
		t.cfg.Attrs.Build(res, actx)
		a := res.Attributes()
		if _, ok := f.source.attributes["service.name"]; !ok && f.source.name != "" {
			if _, set := a.Get("service.name"); !set {
				a.PutStr("service.name", f.source.name)
			}
		}
		for k, v := range f.source.attributes {
			a.PutStr(k, v)
		}
		// After the statics: a per-file capture is more specific.
		for i := range f.source.pathAttrs {
			f.source.pathAttrs[i].apply(f.path, a)
		}
		// The source's attributes land after Build so they beat its defaults, so
		// identity must be re-derived and the operator's attribute filter
		// re-applied over the FINAL set.
		attrs.Identity(res)
		t.cfg.Attrs.FilterResource(res)
	}
	f.resource = res
	f.nodeInfo = ni
	f.applyPodResource(t.cfg.Attrs)
}

// refreshNodeAttrs re-renders a resolved file's resource when the node metadata
// has changed since it was built: the agent starts with a placeholder without
// labels, and nodes get relabeled. Resolution does not wait for the real value
// instead, because a plain source must keep collecting while the metadata service
// is unreachable. Records already flushed are unaffected: flush copies f.resource.
func (t *Tailer) refreshNodeAttrs(f *file) {
	if t.cfg.NodeInfo == nil || f.excluded {
		return
	}
	ni := t.cfg.NodeInfo()
	// nil means the provider has nothing to say: keep the attributes we have.
	if ni == nil || ni == f.nodeInfo {
		return
	}
	t.buildResource(f, ni)
}
