// SPDX-License-Identifier: MIT

package servicemonitors

import (
	"cmp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// Index is the thread-safe monitor store fed by the informer.
type Index struct {
	mu          sync.RWMutex
	monitors    map[string]*Monitor
	podMonitors map[string]*PodMonitor
	// The resourceVersion of the object last REJECTED under each
	// "namespace/name", so upsertMonitor can tell a newly broken monitor from a
	// resync of the same one. Per kind, since both kinds may carry the same
	// key.
	rejectedMonitors    map[string]string
	rejectedPodMonitors map[string]string
	// gen changes on every mutation, so that consumers can hold what they
	// derive from the index until it changes.
	gen atomic.Uint64

	// The AuthSecretRefs memo, keyed on gen. Its own mutex, not mu: taking mu
	// for writing would serialise every /v1/scrape-auth request against the
	// informer. authBuilds counts full harvests, for tests.
	authMu     sync.Mutex
	authRefs   AuthRefs
	authGen    uint64
	authValid  bool
	authBuilds atomic.Int64
}

// Generation changes whenever the indexed monitors change. It is a token to
// compare for equality, not a count.
func (ix *Index) Generation() uint64 { return ix.gen.Load() }

// NewIndex creates an empty index.
func NewIndex() *Index {
	return &Index{
		monitors:            make(map[string]*Monitor),
		podMonitors:         make(map[string]*PodMonitor),
		rejectedMonitors:    make(map[string]string),
		rejectedPodMonitors: make(map[string]string),
	}
}

// upsertMonitor stores a parsed monitor, or removes the key when the parse
// failed. Keeping the previous version would diverge from the manifest and
// leave /v1/scrape-auth willing to serve a Secret the live spec no longer
// names.
//
// The change token moves only on a real change. An informer resync re-delivers
// every monitor, and bumping for those would rebuild the server's
// monitor→Service cross product on nearly every poll. An empty resourceVersion
// (hand-built objects) counts as changed.
//
// news reports whether the delivery is worth logging and counting: false for a
// re-delivery, including one of an object that still does not parse. "Not
// indexed" cannot stand in for "already reported", because a broken monitor is
// never indexed; the rejected tables tell the first sighting from later ones.
func upsertMonitor[M any, P interface {
	*M
	version() string
}](ix *Index, monitors map[string]P, rejected map[string]string, key, resourceVersion string, m P, err error) (news bool, _ error) {
	ix.mu.Lock()
	defer ix.mu.Unlock()
	if err != nil {
		_, had := monitors[key]
		if had {
			delete(monitors, key)
			ix.gen.Add(1)
		}
		previous, seen := rejected[key]
		rejected[key] = resourceVersion
		return had || !seen || resourceVersion == "" || previous != resourceVersion, err
	}
	// It parses now, so a later failure is news again.
	delete(rejected, key)
	if cur, ok := monitors[key]; ok && m.version() != "" && cur.version() == m.version() {
		return false, nil // re-delivery of the object already indexed
	}
	monitors[key] = m
	ix.gen.Add(1)
	return true, nil
}

// Upsert parses and stores a ServiceMonitor. An update that does not parse
// removes it.
func (ix *Index) Upsert(u *unstructured.Unstructured) error {
	_, _, err := ix.UpsertChanged(u)
	return err
}

// UpsertChanged is Upsert, also returning the parsed endpoints (nil on error)
// and whether the delivery was news. Gate per-event logs and metrics on news,
// or every informer resync repeats them; see upsertMonitor.
func (ix *Index) UpsertChanged(u *unstructured.Unstructured) (eps []Endpoint, news bool, err error) {
	m, err := Parse(u)
	news, err = upsertMonitor(ix, ix.monitors, ix.rejectedMonitors,
		u.GetNamespace()+"/"+u.GetName(), u.GetResourceVersion(), m, err)
	if err != nil {
		return nil, news, err
	}
	return m.Endpoints, news, nil
}

// Delete removes a monitor.
func (ix *Index) Delete(namespace, name string) {
	ix.mu.Lock()
	defer ix.mu.Unlock()
	deleteMonitor(ix, ix.monitors, ix.rejectedMonitors, namespace+"/"+name)
}

// deleteMonitor removes a key and moves the change token only if it was
// indexed. Caller holds the write lock. The rejection record goes first: a
// rejected key is not in the monitor map, so clearing it after the early return
// would leak it and silence a re-created broken monitor.
func deleteMonitor[M any](ix *Index, monitors map[string]*M, rejected map[string]string, key string) {
	delete(rejected, key)
	if _, had := monitors[key]; !had {
		return
	}
	delete(monitors, key)
	ix.gen.Add(1)
}

type keyedMonitor interface {
	key() (namespace, name string)
}

// sortedMonitors returns a monitor map's values ordered by (namespace, name):
// map order must not decide which monitor a URL-deduped target is attributed
// to. It compares the two fields, not the "ns/name" key, because '/' sorts
// after '-'. Caller holds at least the read lock.
func sortedMonitors[P keyedMonitor](monitors map[string]P) []P {
	out := make([]P, 0, len(monitors))
	for _, m := range monitors {
		out = append(out, m)
	}
	slices.SortFunc(out, func(a, b P) int {
		na, nma := a.key()
		nb, nmb := b.key()
		return cmp.Or(strings.Compare(na, nb), strings.Compare(nma, nmb))
	})
	return out
}

// All returns the current monitors, ordered by namespace and name.
func (ix *Index) All() []*Monitor {
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	return sortedMonitors(ix.monitors)
}

// Rejected counts, by kind, the monitors whose current object does not parse.
// Unlike the kubescrape_monitor_parse_errors_total event counter it goes back
// down when a monitor is fixed or deleted.
func (ix *Index) Rejected() (serviceMonitors, podMonitors int) {
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	return len(ix.rejectedMonitors), len(ix.rejectedPodMonitors)
}

// Endpoints returns a stored ServiceMonitor's endpoints (nil when absent).
func (ix *Index) Endpoints(namespace, name string) []Endpoint {
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	if m := ix.monitors[namespace+"/"+name]; m != nil {
		return m.Endpoints
	}
	return nil
}
