// SPDX-License-Identifier: MIT

package route

import (
	"maps"
	"path"
	"strings"
	"sync"
	"sync/atomic"
)

// maxNamespaceMemo bounds the namespace→destination memo. Past it the memo stops
// LEARNING and a new name takes the glob scan, so the bound costs speed, never an
// answer. Each new name publishes a copy of the map, so it also bounds the cost of
// learning.
const maxNamespaceMemo = 512

// maxMemoNamespaceBytes is the longest name the memo keeps: a Kubernetes namespace is
// at most 63 bytes, and the attribute can hold anything a sender chose.
const maxMemoNamespaceBytes = 63

// nsMemo remembers match's namespace verdicts, which are a pure function of the name
// because a Router's destinations are fixed in New.
//
// Readers take one atomic load and no lock, so a published map is never written: a miss
// publishes a copy under mu.
type nsMemo struct {
	m  atomic.Pointer[map[string]int32]
	mu sync.Mutex
}

func (c *nsMemo) get(name string) (int, bool) {
	m := c.m.Load()
	if m == nil {
		return 0, false
	}
	idx, ok := (*m)[name]
	return int(idx), ok
}

func (c *nsMemo) put(name string, idx int) {
	if len(name) > maxMemoNamespaceBytes {
		return
	}
	if m := c.m.Load(); m != nil && len(*m) >= maxNamespaceMemo {
		return // checked before the lock, so a saturated memo costs a load
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	cur := c.m.Load()
	var next map[string]int32
	if cur != nil {
		if _, ok := (*cur)[name]; ok || len(*cur) >= maxNamespaceMemo {
			return // a racing miss published it first, or it filled meanwhile
		}
		next = make(map[string]int32, len(*cur)+1)
		maps.Copy(next, *cur)
	} else {
		next = make(map[string]int32, 1)
	}
	// Cloned: name aliases the payload's attribute value, and a retained substring
	// would pin the payload's buffer.
	next[strings.Clone(name)] = int32(idx)
	c.m.Store(&next)
}

// namespaceDest returns the first route with a glob matching name, or -1 for the
// default chain.
func (r *Router) namespaceDest(name string) int {
	if idx, ok := r.nsMemo.get(name); ok {
		return idx
	}
	idx, _ := r.globNamespace(name)
	r.nsMemo.put(name, idx)
	return idx
}

// globNamespace returns the first route, and its glob, that claims name (-1 and "" for
// none).
func (r *Router) globNamespace(name string) (idx int, pat string) {
	for i, d := range r.dests {
		for _, p := range d.Namespaces {
			if ok, _ := path.Match(p, name); ok {
				return i, p
			}
		}
	}
	return -1, ""
}
