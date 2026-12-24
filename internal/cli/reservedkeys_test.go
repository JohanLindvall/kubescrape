// SPDX-License-Identifier: MIT

package cli_test

// slog writes time, level and msg itself and does not dedupe, so a call that logs
// "level" renders two level= pairs, and a consumer that builds a map keeps the
// wrong one: its severity filter then drops the line. "source" is not reserved,
// since NewLogfmtHandler does not set AddSource.

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

var reserved = map[string]bool{"time": true, "level": true, "msg": true}

// keyStart is where the attribute arguments begin, per logging method.
var keyStart = map[string]int{
	// (msg, args...)
	"Debug": 1, "Info": 1, "Warn": 1, "Error": 1,
	// (ctx, msg, args...)
	"DebugContext": 2, "InfoContext": 2, "WarnContext": 2, "ErrorContext": 2,
	// (ctx, level, msg, args...)
	"Log": 3,
	// (ctx, level, msg, attrs ...slog.Attr) — every argument is one Attr.
	"LogAttrs": 3,
	// (args...)
	"With": 0,
}

// attrsOnly are the methods that take only slog.Attr values.
var attrsOnly = map[string]bool{"LogAttrs": true}

// attrCtors are the slog constructors whose first argument is the key. Each call
// is one argument, where a bare string key takes two.
var attrCtors = map[string]bool{
	"String": true, "Int": true, "Int64": true, "Uint64": true, "Float64": true,
	"Bool": true, "Duration": true, "Time": true, "Any": true, "Group": true,
}

type reservedUse struct {
	pos token.Pos
	key string
}

// reservedKeyUses returns every argument of call that puts a reserved key at the
// top level of the record. It consumes the arguments as slog does. A group with an
// empty key is inlined, so its arguments count as top-level; other groups' keys
// cannot collide. An argument that cannot be classified without types is taken as
// an unchecked key.
func reservedKeyUses(call *ast.CallExpr) []reservedUse { return keyUses(call, reserved) }

// keyUses is reservedKeyUses for any key set.
func keyUses(call *ast.CallExpr, bad map[string]bool) []reservedUse {
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok {
		return nil
	}
	start, ok := keyStart[sel.Sel.Name]
	if !ok || start > len(call.Args) {
		return nil
	}
	return scanAttrArgs(call.Args[start:], attrsOnly[sel.Sel.Name], bad)
}

func scanAttrArgs(args []ast.Expr, onlyAttrs bool, bad map[string]bool) []reservedUse {
	var out []reservedUse
	check := func(e ast.Expr) {
		if key, ok := stringLit(e); ok && bad[key] {
			out = append(out, reservedUse{e.Pos(), key})
		}
	}
	for i := 0; i < len(args); {
		arg := args[i]
		if key, ok := stringLit(arg); ok && !onlyAttrs {
			if bad[key] {
				out = append(out, reservedUse{arg.Pos(), key})
			}
			i += 2
			continue
		}
		if c, ok := arg.(*ast.CallExpr); ok && isSlogCtor(c) {
			if len(c.Args) > 0 {
				if name := c.Fun.(*ast.SelectorExpr).Sel.Name; name == "Group" {
					if key, ok := stringLit(c.Args[0]); ok && key == "" {
						out = append(out, scanAttrArgs(c.Args[1:], false, bad)...)
					}
				} else {
					check(c.Args[0])
				}
			}
			i++
			continue
		}
		if lit, ok := arg.(*ast.CompositeLit); ok && isSlogAttrType(lit.Type) {
			for _, el := range lit.Elts {
				if kv, ok := el.(*ast.KeyValueExpr); ok {
					if id, ok := kv.Key.(*ast.Ident); ok && id.Name == "Key" {
						check(kv.Value)
					}
				}
			}
			i++
			continue
		}
		if onlyAttrs {
			i++
		} else {
			i += 2
		}
	}
	return out
}

func stringLit(e ast.Expr) (string, bool) {
	lit, ok := e.(*ast.BasicLit)
	if !ok || lit.Kind != token.STRING {
		return "", false
	}
	s, err := strconv.Unquote(lit.Value)
	return s, err == nil
}

func isSlogCtor(c *ast.CallExpr) bool {
	sel, ok := c.Fun.(*ast.SelectorExpr)
	if !ok || !attrCtors[sel.Sel.Name] {
		return false
	}
	pkg, ok := sel.X.(*ast.Ident)
	return ok && pkg.Name == "slog"
}

func isSlogAttrType(t ast.Expr) bool {
	sel, ok := t.(*ast.SelectorExpr)
	if !ok || sel.Sel.Name != "Attr" {
		return false
	}
	pkg, ok := sel.X.(*ast.Ident)
	return ok && pkg.Name == "slog"
}

// A positional Attr takes one slot, so it shifts every later key.
func TestReservedKeyScannerFollowsSlogArgumentRules(t *testing.T) {
	for _, tc := range []struct {
		src  string
		want []string // reserved keys found, in order
	}{
		{`log.Info("m", "level", x)`, []string{"level"}},
		{`log.Info("m", slog.Int("n", 1), "level", x)`, []string{"level"}},
		{`log.Info("m", slog.String("msg", v))`, []string{"msg"}},
		{`log.Info("m", slog.Attr{Key: "time", Value: v})`, []string{"time"}},
		{`log.LogAttrs(ctx, lvl, "m", slog.Int("n", 1), slog.Any("level", v))`, []string{"level"}},
		{`log.Info("m", slog.Group("", "msg", x))`, []string{"msg"}},
		{`log.Info("m", slog.Group("g", "msg", x))`, nil}, // renders g.msg
		{`log.With(slog.Bool("ok", true), "time", x)`, []string{"time"}},
		{`log.Info("m", "a", "level", "b", x)`, nil},             // "level" is a VALUE here
		{`log.Info("m", k, "level", "msg", x)`, []string{"msg"}}, // unknown k taken as a key: "level" is its value
	} {
		expr, err := parser.ParseExpr(tc.src)
		if err != nil {
			t.Fatalf("%s: %v", tc.src, err)
		}
		var got []string
		for _, u := range reservedKeyUses(expr.(*ast.CallExpr)) {
			got = append(got, u.key)
		}
		if strings.Join(got, ",") != strings.Join(tc.want, ",") {
			t.Errorf("%s: found %q, want %q", tc.src, got, tc.want)
		}
	}
}

func TestNoLogCallUsesASlogReservedKey(t *testing.T) {
	forEachLogCall(t, func(fset *token.FileSet, call *ast.CallExpr) {
		for _, u := range reservedKeyUses(call) {
			t.Errorf("%s: %s(..., %q, ...) uses a key slog writes itself.\n"+
				"  Both pairs render, and which one a consumer keeps depends on its reader (this repo's\n"+
				"  logfmt.Get keeps the first, a map-building consumer typically the last), so the\n"+
				"  record's own %s is lost to one of them.\n"+
				"  Rename the attribute (e.g. %q -> %q). A METRIC label of this name is fine.",
				fset.Position(u.pos), call.Fun.(*ast.SelectorExpr).Sel.Name, u.key, u.key, u.key,
				"object"+strings.ToUpper(u.key[:1])+u.key[1:])
		}
	})
}

// neverSpellings are the synonyms that the vocabulary in cli.go rules out, each
// with the key to use: a grep for `path=` misses a line that says `file=`.
// "reason" cannot be listed, as it is a real key for a metric-label classification.
var neverSpellings = map[string]string{
	"err":          "error",
	"cause":        "error",
	"file":         "path",
	"ns":           "namespace",
	"podNamespace": "namespace",
	"podUID":       "uid",
	"remoteAddr":   "peer",
	"took":         "elapsed",
	"waited":       "elapsed",
}

func TestNoLogCallUsesANeverSpelling(t *testing.T) {
	bad := make(map[string]bool, len(neverSpellings))
	for k := range neverSpellings {
		bad[k] = true
	}
	forEachLogCall(t, func(fset *token.FileSet, call *ast.CallExpr) {
		for _, u := range keyUses(call, bad) {
			t.Errorf("%s: %s(..., %q, ...) uses a spelling internal/cli's key vocabulary names NEVER; use %q",
				fset.Position(u.pos), call.Fun.(*ast.SelectorExpr).Sel.Name, u.key, neverSpellings[u.key])
		}
	})
}

// forEachLogCall hands fn every call expression in the repo's non-test Go files.
func forEachLogCall(t *testing.T, fn func(*token.FileSet, *ast.CallExpr)) {
	t.Helper()
	root := filepath.Join("..", "..")
	fset := token.NewFileSet()

	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			// Dot-directories hold .git and nested worktrees.
			if n := d.Name(); n == "bin" || n == "testdata" || path != root && strings.HasPrefix(n, ".") {
				return fs.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		f, perr := parser.ParseFile(fset, path, nil, 0)
		if perr != nil {
			// A syntax error fails the build anyway.
			return nil
		}
		ast.Inspect(f, func(n ast.Node) bool {
			if call, ok := n.(*ast.CallExpr); ok {
				fn(fset, call)
			}
			return true
		})
		return nil
	})
	if err != nil {
		t.Fatalf("walking the repo: %v", err)
	}
}
