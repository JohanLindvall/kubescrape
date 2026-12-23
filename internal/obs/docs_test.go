// SPDX-License-Identifier: MIT

package obs

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// Users write dashboards and alerts against these names, and a rule that selects a
// nonexistent series silently matches nothing. The reverse, an undocumented metric, is
// not an error.
func TestDocumentedMetricsExist(t *testing.T) {
	docs, err := ParseMetricDocs(".")
	if err != nil {
		t.Fatalf("ParseMetricDocs: %v", err)
	}
	if len(docs) == 0 {
		t.Fatal("parsed no metric registrations — the extractor is broken, not the docs")
	}
	registered := map[string]bool{}
	labels := map[string]map[string]bool{}
	for _, d := range docs {
		registered[d.Name] = true
		labels[d.Name] = map[string]bool{}
		for _, l := range d.Labels {
			labels[d.Name][l] = true
		}
	}

	nameRE := regexp.MustCompile(`kubescrape_[a-z0-9_]+`)
	// A documented selector, e.g. kubescrape_transform_reloads_total{outcome}.
	selectorRE := regexp.MustCompile(`(kubescrape_[a-z0-9_]+)\{([^}]*)\}`)
	labelNameRE := regexp.MustCompile(`[a-z_][a-z0-9_]*`)

	// Every doc, found by glob rather than listed.
	files := []string{"../../README.md", "../../AGENTS.md"}
	found, err := filepath.Glob("../../docs/*.md")
	if err != nil {
		t.Fatal(err)
	}
	if len(found) == 0 {
		t.Fatal("no docs/*.md found — the scan would pass vacuously")
	}
	files = append(files, found...)

	for _, doc := range files {
		b, err := os.ReadFile(doc)
		if err != nil {
			t.Fatalf("reading %s: %v", doc, err)
		}
		text := string(b)

		for _, name := range nameRE.FindAllString(text, -1) {
			if !registered[name] {
				t.Errorf("%s documents metric %q, which is not registered in internal/obs", doc, name)
			}
		}

		for _, m := range selectorRE.FindAllStringSubmatch(text, -1) {
			name, inner := m[1], m[2]
			if !registered[name] {
				continue // already reported above
			}
			for part := range strings.SplitSeq(inner, ",") {
				part = strings.TrimSpace(part)
				if part == "" {
					continue
				}
				if i := strings.IndexAny(part, "=!~"); i >= 0 {
					part = part[:i]
				}
				part = strings.TrimSpace(part)
				if !labelNameRE.MatchString(part) {
					continue
				}
				if !labels[name][part] {
					t.Errorf("%s documents %s{%s}, but that metric has labels %v",
						doc, name, part, keys(labels[name]))
				}
			}
		}
	}
}

func keys(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}
