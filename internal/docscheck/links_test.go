// SPDX-License-Identifier: MIT

package docscheck

import (
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

var (
	fencePattern      = regexp.MustCompile("(?ms)^[ >]*```.*?^[ >]*```[^\n]*$")
	inlineCodePattern = regexp.MustCompile("`[^`\n]*`")
	headingPattern    = regexp.MustCompile(`(?m)^#{1,6} +(.+?) *$`)
	linkPattern       = regexp.MustCompile(`\]\(([^()\s]+)\)`)
	slugDropPattern   = regexp.MustCompile(`[^\p{L}\p{N}_ -]`)

	// A comment that names a page, with the quoted section title if it has one:
	//	docs/CONFIGURATION.md, "Accepted security residuals"
	pageMentionPattern = regexp.MustCompile(`docs/([A-Za-z0-9-]+\.md)(?:,? "([^"]+)")?`)
	commentWrapPattern = regexp.MustCompile(`\n[ \t]*(?://|#)?[ \t]*`)
)

// anchors returns the fragment GitHub gives each heading of a markdown text.
func anchors(md string) map[string]bool {
	out := map[string]bool{}
	for _, m := range headingPattern.FindAllStringSubmatch(fencePattern.ReplaceAllString(md, ""), -1) {
		slug := slugDropPattern.ReplaceAllString(strings.ToLower(m[1]), "")
		out[strings.ReplaceAll(slug, " ", "-")] = true
	}
	return out
}

// brokenLinks returns the relative links of the markdown file at path whose
// file or #fragment does not exist.
func brokenLinks(path string) ([]string, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	text := inlineCodePattern.ReplaceAllString(fencePattern.ReplaceAllString(string(b), ""), "")
	var broken []string
	for _, m := range linkPattern.FindAllStringSubmatch(text, -1) {
		if strings.Contains(m[1], ":") { // a URL
			continue
		}
		file, fragment, _ := strings.Cut(m[1], "#")
		target := path
		if file != "" {
			target = filepath.Join(filepath.Dir(path), file)
		}
		if _, err := os.Stat(target); err != nil {
			broken = append(broken, m[1])
			continue
		}
		if fragment == "" || filepath.Ext(target) != ".md" {
			continue
		}
		t, err := os.ReadFile(target)
		if err != nil {
			return nil, err
		}
		if !anchors(string(t))[fragment] {
			broken = append(broken, m[1])
		}
	}
	return broken, nil
}

// Every relative link in the documentation resolves, fragment included, so a
// section cannot move to another page and leave its readers behind.
func TestMarkdownLinksResolve(t *testing.T) {
	files := docFiles(t)
	root, err := filepath.Glob(filepath.Join("..", "..", "*.md"))
	if err != nil {
		t.Fatal(err)
	}
	files = append(files, root...)
	slices.Sort(files)
	for _, path := range slices.Compact(files) {
		broken, err := brokenLinks(path)
		if err != nil {
			t.Fatal(err)
		}
		for _, link := range broken {
			t.Errorf("%s links to %s, which does not exist", path, link)
		}
	}
}

func TestBrokenLinksReadsFragments(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, filepath.Join(dir, "b.md"), "# Top\n\n### `/stats/summary` — volumes\n\n```sh\n# not a heading\n```\n")
	a := filepath.Join(dir, "a.md")
	writeFile(t, a, "## Here\n[1](#here) [2](b.md#statssummary--volumes) [3](https://x/#y) `[4](gone.md)`\n"+
		"[5](#gone) [6](gone.md) [7](b.md#not-a-heading)\n")
	got, err := brokenLinks(a)
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"#gone", "gone.md", "b.md#not-a-heading"}; !slices.Equal(got, want) {
		t.Errorf("brokenLinks = %q, want %q", got, want)
	}
}

// Source comments, manifests, flag help and error messages name documentation
// pages, some with a quoted section title. Both must exist: an operator
// follows them from a file no markdown link check reads.
func TestPagesNamedInSourceExist(t *testing.T) {
	root := filepath.Join("..", "..")
	named := 0
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			// .git, .claude (other worktrees) and bootstrapped tools.
			if path != root && (strings.HasPrefix(d.Name(), ".") && d.Name() != ".github" || d.Name() == "bin") {
				return filepath.SkipDir
			}
			return nil
		}
		// This file quotes page names that need not exist.
		if d.Name() == "links_test.go" || !slices.Contains([]string{".go", ".yaml", ".yml", ".sh", ".py", ".json", ".tpl", ".txt"}, filepath.Ext(path)) {
			return nil
		}
		b, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		text := commentWrapPattern.ReplaceAllString(string(b), " ")
		for _, m := range pageMentionPattern.FindAllStringSubmatch(text, -1) {
			named++
			page, err := os.ReadFile(filepath.Join(root, "docs", m[1]))
			if err != nil {
				t.Errorf("%s names docs/%s, which does not exist", path, m[1])
				continue
			}
			if !strings.Contains(string(page), m[2]) {
				t.Errorf("%s names the section %q of docs/%s, which has no such text", path, m[2], m[1])
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if named == 0 {
		t.Fatal("no source file names a documentation page — the scan is broken")
	}
}
