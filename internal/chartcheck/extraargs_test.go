// SPDX-License-Identifier: MIT

package chartcheck

import (
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"sigs.k8s.io/yaml"

	"github.com/JohanLindvall/kubescrape/internal/manifestcheck"
)

// A plain scalar in a YAML flow sequence ends at the comma, so
// `extraArgs: [-monitor-namespaces=a,b]` renders a stray `b`, and Go's flag
// package stops parsing there: every later extraArgs entry is silently ignored.
// Operators copy the documented snippets, so each element in one must be a flag.
func TestFlowSequenceExtraArgsExamplesDoNotSplitAtAComma(t *testing.T) {
	t.Parallel()
	manifests, err := manifestcheck.ManifestFiles(
		chartDir,
		filepath.Join("..", "..", "deploy"),
	)
	if err != nil {
		t.Fatal(err)
	}
	docs, err := markdownDocs(filepath.Join("..", "..", "README.md"), filepath.Join("..", "..", "docs"))
	if err != nil {
		t.Fatal(err)
	}

	for _, corpus := range []struct {
		name  string
		files []string
	}{
		{"chart and deploy manifests", manifests},
		{"markdown docs", docs},
	} {
		if len(corpus.files) == 0 {
			t.Errorf("no %s found to scan", corpus.name)
			continue
		}
		problems, examples, err := extraArgsSplitProblems(corpus.files)
		if err != nil {
			t.Fatal(err)
		}
		for _, p := range problems {
			t.Error(p)
		}
		// The shipped values are all `extraArgs: []`, so finding no example means the scan
		// stopped matching.
		if examples == 0 {
			t.Errorf("found no non-empty flow-sequence extraArgs example in the %s; the scan has stopped matching the documented form", corpus.name)
		}
	}
}

// In the docs the snippet sits in inline backticks, or in a table cell beside
// other backticked text.
func TestExtraArgsScanReadsMarkdownSnippets(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	write := func(name, body string) string {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	good := write("good.md", "Quote it: `extraArgs: [\"-monitor-namespaces=monitoring,platform\"]`, or it splits.\n"+
		"| `-monitor-namespaces` | — | via `extraArgs`, QUOTED: `extraArgs: [\"-monitor-namespaces=a,b\"]` — a plain scalar ends at the comma |\n")
	bad := write("bad.md", "| `-monitor-namespaces` | — | via `extraArgs: [-monitor-namespaces=monitoring,platform]` |\n")

	problems, examples, err := extraArgsSplitProblems([]string{good})
	if err != nil {
		t.Fatal(err)
	}
	if len(problems) != 0 || examples != 2 {
		t.Errorf("quoted markdown snippets: %d problems, %d examples, want 0 and 2: %v", len(problems), examples, problems)
	}
	problems, _, err = extraArgsSplitProblems([]string{bad})
	if err != nil {
		t.Fatal(err)
	}
	if len(problems) != 1 || !strings.Contains(problems[0], `"platform"`) {
		t.Errorf("an unquoted markdown snippet must be reported naming the split-off element, got %v", problems)
	}
}

// extraArgsSplitProblems returns one problem per example element that is not a
// flag, and the number of non-empty single-line examples found.
func extraArgsSplitProblems(files []string) (problems []string, examples int, err error) {
	for _, path := range files {
		b, err := os.ReadFile(path)
		if err != nil {
			return nil, 0, fmt.Errorf("reading %s: %w", path, err)
		}
		for i, line := range strings.Split(string(b), "\n") {
			seq, ok := flowSequenceAfter(line, "extraArgs:")
			if !ok {
				continue
			}
			var args []string
			if err := yaml.Unmarshal([]byte("args: "+seq), &struct {
				Args *[]string `json:"args"`
			}{Args: &args}); err != nil {
				problems = append(problems, fmt.Sprintf("%s:%d: extraArgs example %s is not a YAML string list: %v", path, i+1, seq, err))
				continue
			}
			if len(args) > 0 {
				examples++
			}
			for _, arg := range args {
				if !strings.HasPrefix(arg, "-") {
					problems = append(problems, fmt.Sprintf("%s:%d: extraArgs example %s parses to %q, whose element %q is not a flag — "+
						"a plain scalar in a flow sequence ends at the comma, so this renders an extra "+
						"container arg that flag.Parse treats as a positional and stops at, silently "+
						"dropping every later entry. Quote the element or write the example block style.",
						path, i+1, seq, args, arg))
				}
			}
		}
	}
	return problems, examples, nil
}

// markdownDocs returns readme and every *.md file below docsDir.
func markdownDocs(readme, docsDir string) ([]string, error) {
	out := []string{readme}
	err := filepath.WalkDir(docsDir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() && filepath.Ext(path) == ".md" {
			out = append(out, path)
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("walking %s: %w", docsDir, err)
	}
	sort.Strings(out[1:])
	return out, nil
}

// flowSequenceAfter returns the single-line `[...]` that follows key.
func flowSequenceAfter(line, key string) (string, bool) {
	_, after, ok := strings.Cut(line, key)
	if !ok {
		return "", false
	}
	rest := strings.TrimSpace(after)
	if !strings.HasPrefix(rest, "[") {
		return "", false
	}
	end := strings.Index(rest, "]")
	if end < 0 {
		return "", false
	}
	return rest[:end+1], true
}
