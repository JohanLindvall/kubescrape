// SPDX-License-Identifier: MIT

package main

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"strings"
	"testing"
)

// Defers run LIFO, so a Close registered after the producer drain would run
// before the goroutines using it have stopped. Source order is the property, so
// the test reads the source.
func TestEveryCloseIsRegisteredBeforeTheProducerDrain(t *testing.T) {
	const file = "main.go"
	src, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	parsed, err := parser.ParseFile(fset, file, src, 0)
	if err != nil {
		t.Fatal(err)
	}
	var run *ast.FuncDecl
	for _, d := range parsed.Decls {
		if fn, ok := d.(*ast.FuncDecl); ok && fn.Recv == nil && fn.Name.Name == "run" {
			run = fn
		}
	}
	if run == nil {
		t.Fatalf("no run() in %s", file)
	}

	text := func(n ast.Node) string {
		return string(src[fset.Position(n.Pos()).Offset:fset.Position(n.End()).Offset])
	}
	var drain ast.Node
	var closes []ast.Node
	ast.Inspect(run.Body, func(n ast.Node) bool {
		d, ok := n.(*ast.DeferStmt)
		if !ok {
			return true
		}
		switch s := text(d); {
		case strings.Contains(s, "cli.WaitFor(&wg"):
			drain = d
		case strings.Contains(s, ".Close()"):
			closes = append(closes, d)
		}
		return true
	})
	if drain == nil {
		t.Fatal("no producer-drain defer (cli.WaitFor(&wg, ...)) in run()")
	}
	if len(closes) == 0 {
		t.Fatal("no Close defers found in run(); the check would pass vacuously")
	}
	// The drain is for early returns. After a normal shutdown it must not wait a
	// second time for a wedged producer.
	if d := text(drain); !strings.Contains(d, "shutdown.Begun()") ||
		strings.Index(d, "shutdown.Begun()") > strings.Index(d, "cli.WaitFor(&wg") {
		t.Errorf("%s: the producer drain does not stand down once the shutdown sequence has begun:\n%s",
			fset.Position(drain.Pos()), d)
	}
	for _, c := range closes {
		if c.Pos() > drain.Pos() {
			t.Errorf("%s: registered after the producer drain, so LIFO closes it BEFORE the goroutines using it stop:\n%s",
				fset.Position(c.Pos()), text(c))
		}
	}
}

// Nothing may start above the drain either: an early return below it would close
// the exporter and spools under a live goroutine. A start is a `go` statement, a
// WaitGroup.Go, a p.spawn, a wg.Add, or a helper given &wg.
func TestNoGoroutineIsStartedBeforeTheProducerDrainIsRegistered(t *testing.T) {
	const file = "main.go"
	src, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	parsed, err := parser.ParseFile(fset, file, src, 0)
	if err != nil {
		t.Fatal(err)
	}
	var run *ast.FuncDecl
	for _, d := range parsed.Decls {
		if fn, ok := d.(*ast.FuncDecl); ok && fn.Recv == nil && fn.Name.Name == "run" {
			run = fn
		}
	}
	if run == nil {
		t.Fatalf("no run() in %s", file)
	}

	text := func(n ast.Node) string {
		return string(src[fset.Position(n.Pos()).Offset:fset.Position(n.End()).Offset])
	}
	// isWG reports whether e names the producer WaitGroup.
	isWG := func(e ast.Expr) bool {
		switch x := e.(type) {
		case *ast.Ident:
			return x.Name == "wg"
		case *ast.SelectorExpr:
			return x.Sel.Name == "wg"
		}
		return false
	}
	var drain ast.Node
	var starts []ast.Node
	ast.Inspect(run.Body, func(n ast.Node) bool {
		switch s := n.(type) {
		case *ast.DeferStmt:
			if strings.Contains(text(s), "cli.WaitFor(&wg") {
				drain = s
			}
		case *ast.GoStmt:
			starts = append(starts, s)
		case *ast.CallExpr:
			if sel, ok := s.Fun.(*ast.SelectorExpr); ok {
				switch {
				case sel.Sel.Name == "Go" || sel.Sel.Name == "spawn":
					starts = append(starts, s)
					return true
				case sel.Sel.Name == "Add" && isWG(sel.X):
					// Not time.Now().Add(...).
					starts = append(starts, s)
					return true
				}
			}
			for _, arg := range s.Args {
				if u, ok := arg.(*ast.UnaryExpr); ok && u.Op == token.AND && isWG(u.X) {
					starts = append(starts, s) // helper(&wg): joins the producer group
					break
				}
			}
		}
		return true
	})
	if drain == nil {
		t.Fatal("no producer-drain defer (cli.WaitFor(&wg, ...)) in run()")
	}
	if len(starts) == 0 {
		t.Fatal("no goroutine starts (`go`, `wg.Go(...)`, `p.spawn(...)`) found in run(); the check would pass vacuously")
	}
	for _, g := range starts {
		if g.Pos() < drain.Pos() {
			t.Errorf("%s: started before the producer drain is registered, so an early `return err` below closes its exporter and spools under it:\n%s",
				fset.Position(g.Pos()), text(g))
		}
	}
}

// The debug token's read is fatal, so it must come before any pipeline acks a
// push: a return from run() skips the shutdown Flush of the tail buffer. See also
// TestServiceGraphReceiverIsNotServedWhenTheResharderFails.
func TestDebugGuardIsAcquiredBeforeAnyPipelineStarts(t *testing.T) {
	const file = "main.go"
	src, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	parsed, err := parser.ParseFile(fset, file, src, 0)
	if err != nil {
		t.Fatal(err)
	}
	var run *ast.FuncDecl
	for _, d := range parsed.Decls {
		if fn, ok := d.(*ast.FuncDecl); ok && fn.Recv == nil && fn.Name.Name == "run" {
			run = fn
		}
	}
	if run == nil {
		t.Fatalf("no run() in %s", file)
	}

	var guard ast.Node
	var starts []*ast.CallExpr
	ast.Inspect(run.Body, func(n ast.Node) bool {
		call, ok := n.(*ast.CallExpr)
		if !ok {
			return true
		}
		switch fn := call.Fun.(type) {
		case *ast.Ident:
			if fn.Name == "newDebugGuard" {
				guard = call
			}
		case *ast.SelectorExpr:
			if x, ok := fn.X.(*ast.Ident); ok && x.Name == "p" &&
				strings.HasPrefix(fn.Sel.Name, "start") && fn.Sel.Name != "startDebugServer" {
				starts = append(starts, call)
			}
		}
		return true
	})
	if guard == nil {
		t.Fatal("run() does not build the debug guard itself: its fatal token read must happen before any pipeline starts serving")
	}
	if len(starts) == 0 {
		t.Fatal("no p.start* calls found in run(); the check would pass vacuously")
	}
	for _, s := range starts {
		if s.Pos() < guard.Pos() {
			t.Errorf("%s: a pipeline starts before the debug guard's fatal token read, so an unreadable -debug-token-file returns out of run() after it may have acked data",
				fset.Position(s.Pos()))
		}
	}
}
