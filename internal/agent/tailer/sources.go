// SPDX-License-Identifier: MIT

package tailer

import (
	"fmt"
	"maps"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"time"

	"github.com/bmatcuk/doublestar/v4"
	"go.opentelemetry.io/collector/pdata/pcommon"

	"github.com/JohanLindvall/kubescrape/internal/config"
	"github.com/JohanLindvall/kubescrape/internal/logline"
)

// Source selects a set of log files by glob and declares how to handle them.
type Source struct {
	// Name labels the source in logs (optional).
	Name string `json:"name,omitempty"`
	// Include lists doublestar globs (`**` supported, e.g. /var/log/**/*.log).
	Include []string `json:"include"`
	// Exclude removes matches (e.g. /var/log/azure/*.log). A file matching any
	// Exclude glob is skipped even if it matches Include.
	Exclude []string `json:"exclude,omitempty"`
	// Containerd tails CRI container logs: the filename gives the container ID,
	// and metadata is resolved from the service.
	Containerd bool `json:"containerd,omitempty"`
	// Compressed reads matched files as gzip; files ending in .gz are treated so
	// automatically. They are archives, read once to completion, so pre-existing
	// ones ARE ingested: scope Include to avoid unwanted history.
	Compressed bool `json:"compressed,omitempty"`
	// Namespaces, when set, restricts a containerd source to these namespaces
	// (path.Match globs, e.g. "team-*"); ExcludeNamespaces removes matches. Both
	// are read from the CRI FILENAME, so a non-matching file is never opened.
	// Ignored for non-containerd sources.
	Namespaces        []string `json:"namespaces,omitempty"`
	ExcludeNamespaces []string `json:"excludeNamespaces,omitempty"`
	// Selector, when set, restricts a containerd source to pods whose LABELS
	// match every key=value here. Labels are known only once the metadata
	// resolves, so the file is tracked but never read.
	Selector map[string]string `json:"selector,omitempty"`
	// IgnoreOlder skips files whose mtime is older than this Go duration (e.g.
	// "24h") at DISCOVERY. A file already tailed or with a stored offset is
	// never ignored. Unset (or 0) reads every matched file.
	IgnoreOlder string `json:"ignoreOlder,omitempty"`
	// Multiline overrides the tailer default for this source (nil = default).
	Multiline *bool `json:"multiline,omitempty"`
	// Attributes are static resource attributes for non-containerd files
	// (ignored for containerd sources). Node attributes are added too.
	Attributes map[string]string `json:"attributes,omitempty"`
	// ParseScript runs the transforms file's parse: hook on every line of this
	// source before the shared chain. Per source because it costs one Starlark
	// call per line; refused on containerd sources, whose lines are CRI.
	ParseScript bool `json:"parseScript,omitempty"`
	// PathAttributes derive per-file resource attributes from the file's PATH,
	// evaluated once at resolve time, in order; they win over Attributes.
	// Refused on containerd sources, whose path encodes pod identity that
	// arrives as metadata.
	PathAttributes []PathAttribute `json:"pathAttributes,omitempty"`
}

// PathAttribute is one path-derivation rule: a regexp matched (unanchored)
// against the file's full path. A non-matching rule contributes nothing.
type PathAttribute struct {
	// Regexp is the pattern; a bad one fails startup.
	Regexp string `json:"regexp"`
	// Attributes maps attribute key → capture group (a name, or a number as a
	// string). Empty: every NAMED group becomes an attribute of that name, which
	// cannot express dotted keys. A missing group fails startup; a group that
	// matched empty is skipped.
	Attributes map[string]string `json:"attributes,omitempty"`
}

// SourcesConfig is the shape of the `logs` section of the agent config.
type SourcesConfig struct {
	Sources []Source `json:"sources"`
	// Rules are ordered first-match-wins keep/drop/sample rules applied to every
	// exported log record of every pipeline, not just the tailer's. No match
	// keeps. Keys resolve as in the logMetrics selectors, plus the synthetic
	// __severity__ key.
	Rules []logline.LineRule `json:"rules,omitempty"`
}

// ValidateSources is the startup refusal of invalid sources, returning them
// unchanged on success. compileSources relies on it and ignores pattern errors.
func ValidateSources(sources []Source) ([]Source, error) {
	for i, s := range sources {
		if len(s.Include) == 0 {
			return nil, fmt.Errorf("source %d (%q): no include patterns", i, s.Name)
		}
		for _, g := range slices.Concat(s.Include, s.Exclude) {
			if !doublestar.ValidatePattern(g) {
				return nil, fmt.Errorf("source %d (%q): invalid glob %q", i, s.Name, g)
			}
		}
		// A malformed pattern reads as a silent no-match at runtime, so an
		// allowlist typo would collect nothing.
		for _, g := range slices.Concat(s.Namespaces, s.ExcludeNamespaces) {
			if err := config.Glob(g); err != nil {
				return nil, fmt.Errorf("source %d (%q): invalid namespace pattern %q: %w", i, s.Name, g, err)
			}
		}
		if _, err := parseIgnoreOlder(s.IgnoreOlder); err != nil {
			return nil, fmt.Errorf("source %d (%q): %w", i, s.Name, err)
		}
		// Refused rather than ignored: configs are never partially applied in
		// silence.
		if len(s.PathAttributes) > 0 && s.Containerd {
			return nil, fmt.Errorf("source %d (%q): pathAttributes is not supported on containerd sources", i, s.Name)
		}
		if s.ParseScript && s.Containerd {
			return nil, fmt.Errorf("source %d (%q): parseScript is not supported on containerd sources (CRI lines are already parsed)", i, s.Name)
		}
		if _, err := compilePathAttributes(s.PathAttributes); err != nil {
			return nil, fmt.Errorf("source %d (%q): %w", i, s.Name, err)
		}
	}
	return sources, nil
}

// parseIgnoreOlder resolves the source's mtime cutoff; empty and zero mean none.
func parseIgnoreOlder(v string) (time.Duration, error) {
	return config.Duration("ignoreOlder", v, 0, config.ZeroDisables())
}

// compiledSource is a Source with its per-source options resolved.
type compiledSource struct {
	name       string
	include    []string
	exclude    []string
	containerd bool
	compressed bool
	multiline  bool
	// 0 = read everything.
	ignoreOlder time.Duration
	attributes  map[string]string
	pathAttrs   []compiledPathAttr
	parseScript bool
	// namespaces/excludeNamespaces apply at discovery, selector at resolve time.
	namespaces        []string
	excludeNamespaces []string
	selector          map[string]string
	// startingUp reports that THIS source has produced no listing yet, so
	// -logs-unknown-files governs the files it discovers. Per source: one stuck
	// on a failing glob must not have a healthy source's new files skipped to
	// their end as history.
	//
	// Raised by the initial scan and not here, so the zero value is the
	// fail-safe one: read the file whole.
	startingUp bool
}

// compiledPathAttr is one PathAttribute with its regexp compiled and its groups
// resolved to submatch indexes.
type compiledPathAttr struct {
	re   *regexp.Regexp
	maps []pathAttrMapping
}

// pathAttrMapping is one attribute the rule produces, in deterministic order.
type pathAttrMapping struct {
	key   string
	group int
}

// apply stamps the rule's captures onto the attribute map.
func (c *compiledPathAttr) apply(path string, a pcommon.Map) {
	m := c.re.FindStringSubmatch(path)
	if m == nil {
		return
	}
	for _, pm := range c.maps {
		if v := m[pm.group]; v != "" {
			a.PutStr(pm.key, v)
		}
	}
}

// compilePathAttributes resolves each rule's group references at startup, so a
// typo'd group name fails there rather than as a silently absent attribute.
func compilePathAttributes(rules []PathAttribute) ([]compiledPathAttr, error) {
	if len(rules) == 0 {
		return nil, nil
	}
	out := make([]compiledPathAttr, 0, len(rules))
	for i, r := range rules {
		re, err := regexp.Compile(r.Regexp)
		if err != nil {
			return nil, fmt.Errorf("pathAttributes[%d]: %w", i, err)
		}
		var ms []pathAttrMapping
		if len(r.Attributes) == 0 {
			for idx, name := range re.SubexpNames() {
				if name != "" {
					ms = append(ms, pathAttrMapping{key: name, group: idx})
				}
			}
			if len(ms) == 0 {
				return nil, fmt.Errorf("pathAttributes[%d] (%q): no named capture groups and no attributes mapping — the rule can produce nothing", i, r.Regexp)
			}
		} else {
			for _, key := range slices.Sorted(maps.Keys(r.Attributes)) {
				idx, err := subexpIndex(re, r.Attributes[key])
				if err != nil {
					return nil, fmt.Errorf("pathAttributes[%d] (%q): attribute %q: %w", i, r.Regexp, key, err)
				}
				ms = append(ms, pathAttrMapping{key: key, group: idx})
			}
		}
		out = append(out, compiledPathAttr{re: re, maps: ms})
	}
	return out, nil
}

// subexpIndex resolves a capture-group reference: a name, or a 1-based group
// number spelled as a string.
func subexpIndex(re *regexp.Regexp, ref string) (int, error) {
	if n, err := strconv.Atoi(ref); err == nil {
		if n < 1 || n > re.NumSubexp() {
			return 0, fmt.Errorf("capture group %d out of range (the regexp has %d)", n, re.NumSubexp())
		}
		return n, nil
	}
	if idx := re.SubexpIndex(ref); idx >= 0 {
		return idx, nil
	}
	return 0, fmt.Errorf("no capture group named %q", ref)
}

// deniesNamespace is the DENY half of the source's namespace selection. It wins
// over allowsNamespace and is kept apart because claimPath treats them
// differently: a deny claims the file so no later source tails it, an allowlist
// miss leaves it for one.
func (s *compiledSource) deniesNamespace(ns string) bool {
	for _, pat := range s.excludeNamespaces {
		if ok, _ := path.Match(pat, ns); ok {
			return true
		}
	}
	return false
}

// allowsNamespace is the ALLOW half; an empty allowlist accepts everything.
func (s *compiledSource) allowsNamespace(ns string) bool {
	if len(s.namespaces) == 0 {
		return true
	}
	for _, pat := range s.namespaces {
		if ok, _ := path.Match(pat, ns); ok {
			return true
		}
	}
	return false
}

// wantLabels reports whether a pod's labels satisfy the source's selector.
// Kubernetes semantics: the key must be PRESENT and equal, so an empty selector
// value does not match a pod lacking the label.
// The metadata service's services.selects applies the same rule; keep them equal.
func (s *compiledSource) wantLabels(lbls map[string]string) bool {
	for k, v := range s.selector {
		got, ok := lbls[k]
		if !ok || got != v {
			return false
		}
	}
	return true
}

// compileSources resolves the per-source options. An empty list yields the default
// containerd source over dir.
func compileSources(sources []Source, dir string, defaultMultiline bool) []*compiledSource {
	if len(sources) == 0 {
		sources = []Source{{
			Name:       "containerd",
			Include:    []string{filepath.Join(dir, "*.log")},
			Containerd: true,
		}}
	}
	out := make([]*compiledSource, 0, len(sources))
	for _, s := range sources {
		ml := defaultMultiline
		if s.Multiline != nil {
			ml = *s.Multiline
		}
		// Validated by ValidateSources, so errors cannot happen here.
		ignoreOlder, _ := parseIgnoreOlder(s.IgnoreOlder)
		pathAttrs, _ := compilePathAttributes(s.PathAttributes)
		out = append(out, &compiledSource{
			name:        s.Name,
			include:     s.Include,
			exclude:     s.Exclude,
			containerd:  s.Containerd,
			compressed:  s.Compressed,
			multiline:   ml,
			ignoreOlder: ignoreOlder,
			attributes:  s.Attributes,
			pathAttrs:   pathAttrs,
			parseScript: s.ParseScript,

			namespaces:        s.Namespaces,
			excludeNamespaces: s.ExcludeNamespaces,
			selector:          s.Selector,
		})
	}
	return out
}

// excluded reports whether path hits one of the source's exclude globs. Includes
// are not re-checked: glob's output already satisfies them.
func (s *compiledSource) excluded(path string) bool {
	for _, g := range s.exclude {
		if ok, _ := doublestar.PathMatch(g, path); ok {
			return true
		}
	}
	return false
}

// glob returns the paths matching the include patterns, before exclude filtering
// and including non-regular files. ok=false means the listing is incomplete, so a
// missing path is not proven absent.
func (s *compiledSource) glob() ([]string, bool) {
	var out []string
	ok := true
	for _, g := range s.include {
		// FilepathGlob reports a missing base as a successful EMPTY result, even
		// with WithFailOnIOErrors, which would mark every file gone. Stat the base
		// rather than set WithFailOnPatternNotExist: that also fails for a
		// wildcard-free include whose file is merely absent.
		if base, fixed := includeBase(g); fixed {
			if _, serr := os.Stat(base); serr != nil {
				ok = false
				continue
			}
		}
		m, err := doublestar.FilepathGlob(g, doublestar.WithFailOnIOErrors())
		if err != nil {
			// WithFailOnIOErrors aborts the WHOLE walk on one unreadable
			// subdirectory. Re-glob without it to still collect what is readable.
			ok = false
			if partial, perr := doublestar.FilepathGlob(g); perr == nil {
				out = append(out, partial...)
			}
			continue
		}
		out = append(out, m...)
	}
	return out, ok
}

// includeBase is an include glob's fixed directory prefix, and whether it has one.
// Shared by glob, which stats it, and scanBaseDirs, whose result is watched.
func includeBase(g string) (string, bool) {
	base, _ := doublestar.SplitPattern(g)
	return base, base != "" && base != "."
}

// scanBaseDirs returns the directories to watch for newly appearing files.
func (s *compiledSource) scanBaseDirs() []string {
	var out []string
	for _, g := range s.include {
		if base, fixed := includeBase(g); fixed {
			out = append(out, base)
		}
	}
	return out
}
