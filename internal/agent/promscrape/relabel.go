// SPDX-License-Identifier: MIT

package promscrape

// The keep/drop subset of Prometheus metric_relabel_configs, applied per sample
// for monitor endpoints that declare metricRelabelings. sourceLabels values are
// joined with ";" and matched against the anchored regex, as in Prometheus. Other
// actions are not interpreted.

import (
	"fmt"
	"regexp"
	"strconv"
	"sync"

	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

type compiledRelabel struct {
	keep bool
	src  []string
	re   *regexp.Regexp
}

// relabelFilter is one endpoint's compiled rule chain plus scratch state: one per
// scrape, not shared.
type relabelFilter struct {
	rules []compiledRelabel
	buf   []byte
	// last holds each rule's last-seen join and verdict: an exposition is
	// family-ordered, so joins repeat on consecutive samples. Not a map, which
	// for a high-cardinality label costs thousands of allocations for no hits.
	last []relabelLast
}

type relabelLast struct {
	val     []byte
	ok      bool // val holds a join this rule evaluated
	matched bool
}

// maxRelabelMemoBytes bounds the join a rule's memo remembers; a longer one is
// re-evaluated each time.
const maxRelabelMemoBytes = 256

// relabelCache caches compiled chains by rule fingerprint, shared across the
// concurrent scrape goroutines.
type relabelCache struct {
	mu sync.Mutex
	m  map[string][]compiledRelabel
}

// maxRelabelChains bounds the cache against a controller minting templated
// regexes. It evicts one entry rather than clearing, so a steady population above
// the cap does not recompile every chain each cycle.
const maxRelabelChains = 1024

// session compiles (or reuses) a target's chain and returns a fresh session
// around it, nil without rules. A compile error fails the scrape: ignoring the
// filter would export what the user asked to drop.
//
// evicted reports that this call made room at the cap. The caller logs it, since
// that must not happen under the cache's mutex.
func (c *relabelCache) session(rules []kubemeta.RelabelRule) (f *relabelFilter, evicted bool, err error) {
	if len(rules) == 0 {
		return nil, false, nil
	}
	key := relabelFingerprint(rules)
	c.mu.Lock()
	compiled, ok := c.m[key]
	c.mu.Unlock()
	if !ok {
		for _, r := range rules {
			if r.Action != "keep" && r.Action != "drop" {
				continue // the metadata service's parse already restricts to keep/drop
			}
			// Shared with the metadata service's parse door, so the two cannot
			// disagree on which regexes compile.
			re, err := kubemeta.CompileRelabelRegex(r.Regex)
			if err != nil {
				return nil, false, fmt.Errorf("metricRelabelings regex %q: %w", r.Regex, err)
			}
			compiled = append(compiled, compiledRelabel{keep: r.Action == "keep", src: r.SourceLabels, re: re})
		}
		c.mu.Lock()
		if c.m == nil {
			c.m = map[string][]compiledRelabel{}
		}
		if _, present := c.m[key]; !present && len(c.m) >= maxRelabelChains {
			for k := range c.m {
				delete(c.m, k)
				break
			}
			evicted = true
		}
		c.m[key] = compiled
		c.mu.Unlock()
	}
	return &relabelFilter{rules: compiled, last: make([]relabelLast, len(compiled))}, evicted, nil
}

// relabelFingerprint is a rule chain's cache key. It must be injective: two
// chains sharing a key would export series one of them asked to drop. The
// source-label count is part of it because rule boundaries are not self-delimiting.
func relabelFingerprint(rules []kubemeta.RelabelRule) string {
	fp := make([]byte, 0, 128)
	for _, r := range rules {
		fp = appendLP(fp, r.Action)
		fp = strconv.AppendInt(fp, int64(len(r.SourceLabels)), 10)
		fp = append(fp, ';')
		for _, src := range r.SourceLabels {
			fp = appendLP(fp, src)
		}
		fp = appendLP(fp, r.Regex)
	}
	return string(fp)
}

func (f *relabelFilter) Keep(name string, labels []Label) bool {
	for i := range f.rules {
		r := &f.rules[i]
		f.buf = f.buf[:0]
		for j, src := range r.src {
			if j > 0 {
				f.buf = append(f.buf, ';')
			}
			f.buf = append(f.buf, labelOrName(name, labels, src)...)
		}
		var matched bool
		if l := &f.last[i]; l.ok && string(l.val) == string(f.buf) {
			matched = l.matched
		} else {
			matched = r.re.Match(f.buf)
			if len(f.buf) <= maxRelabelMemoBytes {
				l.val = append(l.val[:0], f.buf...)
				l.ok, l.matched = true, matched
			} else {
				l.ok = false
			}
		}
		if r.keep && !matched {
			return false
		}
		if !r.keep && matched {
			return false
		}
	}
	return true
}
