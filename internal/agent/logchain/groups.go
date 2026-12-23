// SPDX-License-Identifier: MIT

package logchain

// Flush-time grouping for the cold producers (journald, events, azurediag). The
// tailer keeps its own: its per-line path must not allocate, so it keys on a
// struct rather than a concatenated string.

import (
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"

	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/pkg/logattrs"
)

// GroupKey is one record's grouping key: base plus fingerprints of the line's
// lifted resource and scope attributes, which split records into their own
// ResourceLogs/ScopeLogs.
func (c *Chain[K]) GroupKey(base string, extracted logattrs.Result) string {
	if c.cfg.LogAttrs == nil {
		return base
	}
	return base + "\x01" + logattrs.Key(extracted.Resource) + "\x01" + logattrs.Key(extracted.Scope)
}

// Group is one destination: the scope a kept record lands in, and the resource
// attributes, which plog does not expose back from a ScopeLogs.
type Group struct {
	SL  plog.ScopeLogs
	Res pcommon.Map
}

// ResourceFiller fills a fresh group's resource. An interface, not a func: a
// literal capturing loop variables would allocate per record, hit or miss.
type ResourceFiller interface {
	FillResource(pcommon.Resource)
}

// Groups is one flush's group map.
type Groups struct {
	ld    plog.Logs
	name  string
	byKey map[string]Group
}

// NewGroups prepares grouping into ld; scopeName names every created scope.
func NewGroups(ld plog.Logs, scopeName string, hint int) Groups {
	return Groups{ld: ld, name: scopeName, byKey: make(map[string]Group, hint)}
}

// Get returns key's group, creating it on first sight. Call it before Emit, which
// resolves against the group's resource, and Prune the batch afterwards.
func (g *Groups) Get(key string, extracted logattrs.Result, fill ResourceFiller) Group {
	ent, ok := g.byKey[key]
	if !ok {
		rl := g.ld.ResourceLogs().AppendEmpty()
		res := rl.Resource()
		fill.FillResource(res)
		logattrs.Put(res.Attributes(), extracted.Resource)
		sl := rl.ScopeLogs().AppendEmpty()
		sl.Scope().SetName(g.name)
		sl.Scope().SetVersion(obs.ScopeVersion)
		logattrs.Put(sl.Scope().Attributes(), extracted.Scope)
		ent = Group{SL: sl, Res: res.Attributes()}
		g.byKey[key] = ent
	}
	return ent
}
