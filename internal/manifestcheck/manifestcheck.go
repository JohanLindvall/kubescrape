// SPDX-License-Identifier: MIT

// Package manifestcheck extracts the command-line flags that the shipped manifests
// (the Helm chart templates and deploy/) pass to each binary, so each binary's
// tests can assert that they exist. A manifest passing an unknown flag is a
// fleet-wide CrashLoopBackOff, and e2e does not deploy the chart.
//
// The manifests are read as text, so this needs no helm: a flag name never comes
// from a template expression. Helpers are spliced in first (helpers.go).
package manifestcheck

import (
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
)

// argEntry matches an argument list entry, live or commented out:
//
//	args:
//	  - -log-level={{ .Values.logLevel }}
//	  - --log-level={{ .Values.logLevel }}
//	  - "-log-level={{ .Values.logLevel }}"
//	  - '--journald'
//	  - -journald
//	  #- -journald
//	  # - --journald
//
// Group 1 is the comment marker (empty on a live entry), group 2 the opening quote,
// group 3 the flag name and group 4 the text after its `=`. The second dash and the
// quote are optional because both spellings reach the binary as the same flag.
//
// Every reader shares this pattern, so none can miss a spelling another knows.
var argEntry = regexp.MustCompile(`(?m)^[ \t]*(#[ \t]*)?-[ \t]+(["']?)--?([A-Za-z0-9][A-Za-z0-9-]*)(?:=(.*))?`)

// ArgEntry parses one line as an argument list entry: the flag's name, the text
// after its `=` without the closing quote of a quoted list item, and whether the
// entry is commented out. ok is false for any other line.
func ArgEntry(line string) (name, value string, commented, ok bool) {
	m := argEntry.FindStringSubmatch(line)
	if m == nil {
		return "", "", false, false
	}
	value = strings.TrimSpace(m[4])
	if q := m[2]; q != "" {
		value = strings.TrimSpace(strings.TrimSuffix(value, q))
	}
	return m[3], value, m[1] != "", true
}

var docSeparator = regexp.MustCompile(`(?m)^---[ \t]*$`)

// Documents splits a multi-document YAML stream at its separator lines. An element
// may be empty or carry the newlines around a separator.
//
// Manifests are classified per document, not per file: a file holding both a
// service and an agent workload would otherwise have all its flags checked against
// one binary.
func Documents(s string) []string { return docSeparator.Split(s, -1) }

// AgentCommand identifies the manifests that run the agent: it overrides the image
// entrypoint. Manifests without it run the metadata service.
const AgentCommand = "/kubescrape-agent"

// agentBinary matches AgentCommand as a whole path: as a substring it would also
// match the agent's state directory, /var/lib/kubescrape-agent.
var agentBinary = regexp.MustCompile(`(?:^|[^A-Za-z0-9_./-])` + regexp.QuoteMeta(AgentCommand) + `(?:$|[^A-Za-z0-9_./-])`)

// isAgentDoc reports whether one manifest document runs the agent binary. Strip
// template comments first, so prose cannot classify it.
func isAgentDoc(doc string) bool { return agentBinary.MatchString(doc) }

// templateComment matches a Go-template comment, `{{/* ... */}}` or
// `{{- /* ... */ -}}`, across lines.
var templateComment = regexp.MustCompile(`\{\{-?\s*/\*[\s\S]*?\*/\s*-?\}\}`)

// stripTemplateComments blanks every Go-template comment, keeping its newlines so
// line numbers hold. helm never renders one, but its lines do not start with `#`,
// so the text scans would read them as live.
func stripTemplateComments(src string) string {
	return templateComment.ReplaceAllStringFunc(src, func(c string) string {
		return strings.Repeat("\n", strings.Count(c, "\n"))
	})
}

// IsManifest reports whether a file name is one of the shipped manifests. helm and
// kubectl accept both extensions, and a file missed here goes unchecked silently.
func IsManifest(name string) bool {
	switch filepath.Ext(name) {
	case ".yaml", ".yml":
		return true
	}
	return false
}

// ManifestFiles returns every manifest under dirs, sorted. It walks subdirectories
// because helm renders templates in them too. Every guard over the manifests must
// use it: one that reads fewer files passes for a file it never opened.
func ManifestFiles(dirs ...string) ([]string, error) {
	return filesUnder(dirs, IsManifest)
}

// filesUnder returns every file under dirs whose base name match accepts, sorted.
func filesUnder(dirs []string, match func(name string) bool) ([]string, error) {
	var out []string
	for _, dir := range dirs {
		err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if !d.IsDir() && match(d.Name()) {
				out = append(out, path)
			}
			return nil
		})
		if err != nil {
			return nil, fmt.Errorf("reading %s: %w", dir, err)
		}
	}
	slices.Sort(out)
	return out, nil
}

// Flags returns the flag names each manifest under dirs passes to a binary, keyed
// by manifest path: those running the agent when agent is true, otherwise those
// running the metadata service. Commented-out entries are excluded: an offer must
// not count as a passed flag (see OfferedFlags).
func Flags(dirs []string, agent bool) (map[string][]string, error) {
	return scanArgs(dirs, agent, false)
}

// OfferedFlags is Flags for the commented-out entries (`#- -journald`), which are
// how deploy/ offers an opt-in pipeline. Callers may assert only that the flag
// exists; that is safe in every build, since optional-pipeline flags are always
// registered.
func OfferedFlags(dirs []string, agent bool) (map[string][]string, error) {
	return scanArgs(dirs, agent, true)
}

func scanArgs(dirs []string, agent, offered bool) (map[string][]string, error) {
	paths, err := ManifestFiles(dirs...)
	if err != nil {
		return nil, err
	}
	helpers, err := Helpers(dirs...)
	if err != nil {
		return nil, err
	}
	out := map[string][]string{}
	for _, path := range paths {
		b, err := os.ReadFile(path)
		if err != nil {
			return nil, fmt.Errorf("reading %s: %w", path, err)
		}
		lines, err := ExpandIncludes(path, string(b), helpers)
		if err != nil {
			return nil, err
		}
		var names []string
		for _, doc := range Documents(joinLines(lines)) {
			// Only container specs carry flags; skip RBAC, Services, CRDs.
			if !strings.Contains(doc, "args:") && !strings.Contains(doc, "command:") {
				continue
			}
			if isAgentDoc(doc) != agent {
				continue
			}
			for _, m := range argEntry.FindAllStringSubmatch(doc, -1) {
				if commented := m[1] != ""; commented == offered {
					names = append(names, m[3])
				}
			}
		}
		if len(names) > 0 {
			out[path] = names
		}
	}
	return out, nil
}

// Dirs are the shipped manifest directories, relative to a cmd/<binary> package.
var Dirs = []string{"../../charts/kubescrape/templates", "../../deploy"}

// RenderedDirs are the chart's golden renders, relative to a cmd/<binary> package.
// They show arguments a template computes, which the source scan cannot see.
// TestChartGolden in internal/chartcheck keeps them current.
var RenderedDirs = []string{"../../internal/chartcheck/testdata/golden"}
