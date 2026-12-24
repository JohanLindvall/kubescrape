// SPDX-License-Identifier: MIT

// Package docscheck keeps the configuration documentation and the code in step:
//
//   - docs/FLAGS.md is generated from each binary's registered flags (FlagTable
//     and ReplaceSection, run by flagsdoc_test.go in each cmd package with
//     -update-flags-doc).
//   - Every flag in a table row of the hand-written docs must exist in
//     docs/FLAGS.md (TableFlags, asserted by this package's test).
//   - docs/agent-config.schema.json is generated from the agent's config structs
//     (ConfigSchema, run by cmd/kubescrape-agent's configschema_test.go with
//     -update-config-schema).
//
// The docs are read as text, so the test needs no build tags and covers both
// binaries.
package docscheck

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
)

// tableFlagPattern matches a markdown table row whose first cell names a flag:
//
//	| `-scrape-interval` | `30s` | ... |
//
// Only the first cell is read: flags in description cells are cross-references.
var tableFlagPattern = regexp.MustCompile("(?m)^\\|\\s*\\(?`--?([A-Za-z0-9][A-Za-z0-9-]*)")

// TableFlags returns the flag names documented in markdown table rows of the
// given files, deduplicated, with the file and line of the first occurrence.
func TableFlags(paths ...string) (map[string]string, error) {
	out := map[string]string{}
	for _, path := range paths {
		b, err := os.ReadFile(path)
		if err != nil {
			return nil, err
		}
		for _, loc := range tableFlagPattern.FindAllSubmatchIndex(b, -1) {
			name := string(b[loc[2]:loc[3]])
			// `-otlp-*`-style rows cross-reference a flag FAMILY documented
			// elsewhere; the trailing dash is the wildcard's stem, not a flag.
			if strings.HasSuffix(name, "-") {
				continue
			}
			if _, seen := out[name]; !seen {
				line := 1 + strings.Count(string(b[:loc[0]]), "\n")
				out[name] = fmt.Sprintf("%s:%d", path, line)
			}
		}
	}
	return out, nil
}

// FlagMentioned reports whether doc names the flag anywhere, as a whole word after
// a dash: `-scrape-interval` matches, `-scrape-interval-x` and
// `-logs-scrape-interval` do not.
func FlagMentioned(doc, name string) bool {
	re := regexp.MustCompile(`(^|[^A-Za-z0-9-])--?` + regexp.QuoteMeta(name) + `($|[^A-Za-z0-9-])`)
	return re.MatchString(doc)
}

// ConfigurationGuide returns the text of docs/CONFIGURATION.md and every
// docs/CONFIGURATION-*.md page.
func ConfigurationGuide(docsDir string) (string, error) {
	pages, err := filepath.Glob(filepath.Join(docsDir, "CONFIGURATION*.md"))
	if err != nil {
		return "", err
	}
	if len(pages) == 0 {
		return "", fmt.Errorf("no CONFIGURATION*.md under %s", docsDir)
	}
	var b strings.Builder
	for _, page := range pages {
		text, err := os.ReadFile(page)
		if err != nil {
			return "", err
		}
		b.Write(text)
		b.WriteByte('\n')
	}
	return b.String(), nil
}

// DocumentedFlags returns the flags of fs that the documentation covers, in
// lexical order: all but those named in skip and the "test." flags `go test`
// registers. FlagTable and each binary's mention test both use it, so they cannot
// disagree about which flags exist.
func DocumentedFlags(fs *flag.FlagSet, skip ...string) []*flag.Flag {
	var out []*flag.Flag
	fs.VisitAll(func(f *flag.Flag) {
		if slices.Contains(skip, f.Name) || strings.HasPrefix(f.Name, "test.") {
			return
		}
		out = append(out, f)
	})
	return out
}

// FlagTable renders the markdown table for every flag DocumentedFlags returns,
// sorted by row. ParseFlagRow reads a row back.
func FlagTable(fs *flag.FlagSet, skip ...string) string {
	var rows []string
	for _, f := range DocumentedFlags(fs, skip...) {
		def := "—"
		// "map[]" is how a flag.Var over a map renders its zero value.
		if f.DefValue != "" && f.DefValue != "map[]" {
			def = "`" + escapeCell(f.DefValue) + "`"
		}
		rows = append(rows, fmt.Sprintf("| `-%s` | %s | %s |", f.Name, def, escapeCell(f.Usage)))
	}
	slices.Sort(rows)
	return "| Flag | Default | Description |\n|---|---|---|\n" + strings.Join(rows, "\n") + "\n"
}

// escapeCell makes an arbitrary usage string safe inside one table cell.
func escapeCell(s string) string {
	s = strings.ReplaceAll(s, "\n", " ")
	return strings.ReplaceAll(s, "|", "\\|")
}

// FlagRow is the name and documented default of one FlagTable row.
type FlagRow struct {
	Name string
	// Default is the default cell unescaped, or "" for the `—` placeholder
	// (no default, or a map's `map[]` zero value).
	Default string
}

// flagRowPattern matches one row as FlagTable renders it.
var flagRowPattern = regexp.MustCompile("^\\|\\s*`-([A-Za-z0-9][A-Za-z0-9-]*)`\\s*\\|\\s*(?:`([^`]*)`|—)\\s*\\|")

// ParseFlagRow reads one line of docs/FLAGS.md back as the row FlagTable rendered,
// and reports whether it is one.
func ParseFlagRow(line string) (FlagRow, bool) {
	m := flagRowPattern.FindStringSubmatch(line)
	if m == nil {
		return FlagRow{}, false
	}
	return FlagRow{Name: m[1], Default: strings.ReplaceAll(m[2], "\\|", "|")}, true
}

// ParseFlagTable returns every FlagTable row in doc, in document order. A flag
// both binaries register has a row in each binary's section.
func ParseFlagTable(doc string) []FlagRow {
	var out []FlagRow
	for line := range strings.SplitSeq(doc, "\n") {
		if r, ok := ParseFlagRow(line); ok {
			out = append(out, r)
		}
	}
	return out
}

// ReplaceSection substitutes the region between the begin and end markers
// (exclusive) with content. A missing marker is an error, so that a lost one
// cannot make the generator overwrite the rest of the file.
func ReplaceSection(doc, begin, end, content string) (string, error) {
	bi := strings.Index(doc, begin)
	if bi < 0 {
		return "", fmt.Errorf("marker %q not found", begin)
	}
	rest := doc[bi+len(begin):]
	ei := strings.Index(rest, end)
	if ei < 0 {
		return "", fmt.Errorf("marker %q not found after %q", end, begin)
	}
	return doc[:bi+len(begin)] + "\n\n" + content + "\n" + rest[ei:], nil
}
