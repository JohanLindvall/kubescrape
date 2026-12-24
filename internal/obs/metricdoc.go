// SPDX-License-Identifier: MIT

package obs

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
)

// MetricDoc describes one registered metric, as declared in this package.
type MetricDoc struct {
	Name   string
	Kind   string // Counter, CounterVec, Gauge, GaugeFunc, GaugeFuncVec, HistogramVec, CounterFunc
	Help   string
	Labels []string
}

// ParseMetricDocs extracts every Registry.* registration from path, which is this
// package's directory (every non-test Go file) or one Go source file. It is the
// source behind docs/METRICS.md and the test that keeps the prose honest.
func ParseMetricDocs(path string) ([]MetricDoc, error) {
	files, err := sourceFiles(path)
	if err != nil {
		return nil, err
	}
	var out []MetricDoc
	for _, filename := range files {
		docs, err := parseMetricDocsFile(filename)
		if err != nil {
			return nil, err
		}
		out = append(out, docs...)
	}
	slices.SortFunc(out, func(a, b MetricDoc) int { return strings.Compare(a.Name, b.Name) })
	return out, nil
}

// sourceFiles resolves path to a directory's non-test Go files in name order, or
// to the one file named.
func sourceFiles(path string) ([]string, error) {
	fi, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if !fi.IsDir() {
		return []string{path}, nil
	}
	entries, err := os.ReadDir(path)
	if err != nil {
		return nil, err
	}
	var files []string
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		files = append(files, filepath.Join(path, name))
	}
	return files, nil
}

// parseMetricDocsFile is ParseMetricDocs for one file, unsorted.
func parseMetricDocsFile(filename string) ([]MetricDoc, error) {
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, filename, nil, parser.ParseComments)
	if err != nil {
		return nil, fmt.Errorf("parsing %s: %w", filename, err)
	}

	var out []MetricDoc
	ast.Inspect(f, func(n ast.Node) bool {
		call, ok := n.(*ast.CallExpr)
		if !ok {
			return true
		}
		sel, ok := call.Fun.(*ast.SelectorExpr)
		if !ok {
			return true
		}
		if id, ok := sel.X.(*ast.Ident); !ok || id.Name != "Registry" {
			return true
		}
		if len(call.Args) < 2 {
			return true
		}
		name, ok := stringLit(call.Args[0])
		if !ok || !strings.HasPrefix(name, "kubescrape_") {
			return true
		}
		help, _ := stringLit(call.Args[1])

		md := MetricDoc{Name: name, Kind: sel.Sel.Name, Help: help}
		// The remaining string literals are the label names: buckets and funcs are
		// not literals.
		for _, a := range call.Args[2:] {
			if v, ok := stringLit(a); ok {
				md.Labels = append(md.Labels, v)
			}
		}
		out = append(out, md)
		return true
	})
	return out, nil
}

// stringLit evaluates a string literal, or literals joined with `+` as a long help
// is written. Refusing the joined form would leave its help blank in
// docs/METRICS.md.
func stringLit(e ast.Expr) (string, bool) {
	switch v := e.(type) {
	case *ast.BasicLit:
		if v.Kind != token.STRING {
			return "", false
		}
		s, err := strconv.Unquote(v.Value)
		if err != nil {
			return "", false
		}
		return s, true
	case *ast.BinaryExpr:
		if v.Op != token.ADD {
			return "", false
		}
		l, ok := stringLit(v.X)
		if !ok {
			return "", false
		}
		r, ok := stringLit(v.Y)
		if !ok {
			return "", false
		}
		return l + r, true
	case *ast.ParenExpr:
		return stringLit(v.X)
	}
	return "", false
}
