// SPDX-License-Identifier: MIT

package transform

// Bounding the amplifiers that are OPERATORS.
//
// A builtin is bounded by shadowing it (limits.go), but `*` and `+` compile to bytecode
// that calls starlark.Binary directly, and one instruction can allocate gigabytes (`[0]
// * ((1<<30)-1)`). A watchdog cannot help: thread.Cancel is only observed BETWEEN
// steps.
//
// So the parse tree is rewritten before it is resolved: `x * y` becomes
// __kubescrape_mul__(x, y), `x + y` becomes __kubescrape_add__(x, y), and the augmented
// forms rewrite to the same kind of call. The guards bound the result and delegate to
// starlark.Binary, so the semantics stay the library's. A slice copies at most its
// operand, so it is charged once built.
//
// An augmented assignment's target appears TWICE in the rewritten tree, so it is
// duplicated (dupTarget). That is faithful for names, fields and indexes because every
// read of a host object is pure: no Attr, Get or Has in this package may mutate
// anything. A target containing a CALL would run it twice and is refused.
//
// `x += y` has its own guard (iaddGuard) because for a list it EXTENDS the receiver,
// which an aliasing script must keep seeing.
//
// One difference from the library remains: the target is evaluated again for the store,
// so `d[a[0]] += f()` where f writes a[0] stores under the new key, as the hand-written
// `d[a[0]] = d[a[0]] + f()` does (TestTargetIsReEvaluatedForTheStore).
//
// A node type the rewriter forgets would leave that operator unguarded, so
// verifyRewritten re-walks the tree and refuses the script if one survived.

import (
	"fmt"

	"go.starlark.net/syntax"
)

// The guard names. Reserved: a script global of that name would shadow the predeclared
// guard and redefine every operator it bounds.
const (
	addGuard  = "__kubescrape_add__"
	iaddGuard = "__kubescrape_iadd__"
	mulGuard  = "__kubescrape_mul__"

	sliceGuard = "__kubescrape_slice__"
	stepGuard  = "__kubescrape_step__"
)

func isGuardName(s string) bool {
	return s == addGuard || s == iaddGuard || s == mulGuard || s == sliceGuard || s == stepGuard
}

func guardedSlice(n *syntax.CallExpr) *syntax.SliceExpr {
	if id, ok := n.Fn.(*syntax.Ident); ok && (id.Name == sliceGuard || id.Name == stepGuard) {
		return n.Args[0].(*syntax.SliceExpr)
	}
	return nil
}

// rewriteAmplifiers rewrites f in place. The file must not be resolved yet.
func rewriteAmplifiers(f *syntax.File) error {
	if err := checkReservedNames(f); err != nil {
		return err
	}
	var err error
	fail := func(pos syntax.Position, format string, args ...any) {
		if err == nil {
			err = fmt.Errorf("%s: "+format, append([]any{pos}, args...)...)
		}
	}
	syntax.Walk(f, func(n syntax.Node) bool {
		if err != nil {
			return false
		}
		switch n := n.(type) {
		case *syntax.ExprStmt:
			n.X = guarded(n.X)
		case *syntax.IfStmt:
			n.Cond = guarded(n.Cond)
		case *syntax.AssignStmt:
			rewriteAssign(n, fail)
			n.RHS = guarded(n.RHS)
		case *syntax.ForStmt:
			n.X = guarded(n.X)
		case *syntax.WhileStmt:
			n.Cond = guarded(n.Cond)
		case *syntax.ReturnStmt:
			if n.Result != nil {
				n.Result = guarded(n.Result)
			}
		case *syntax.ListExpr:
			guardAll(n.List)
		case *syntax.TupleExpr:
			guardAll(n.List)
		case *syntax.ParenExpr:
			n.X = guarded(n.X)
		case *syntax.CondExpr:
			n.Cond, n.True, n.False = guarded(n.Cond), guarded(n.True), guarded(n.False)
		case *syntax.IndexExpr:
			n.X, n.Y = guarded(n.X), guarded(n.Y)
		case *syntax.DictEntry:
			n.Key, n.Value = guarded(n.Key), guarded(n.Value)
		case *syntax.SliceExpr:
			n.X = guarded(n.X)
			if n.Lo != nil {
				n.Lo = guarded(n.Lo)
			}
			if n.Hi != nil {
				n.Hi = guarded(n.Hi)
			}
			if n.Step != nil {
				n.Step = guarded(n.Step)
			}
		case *syntax.Comprehension:
			// A DICT comprehension's body is a *DictEntry, which has its own case.
			n.Body = guarded(n.Body)
		case *syntax.IfClause:
			n.Cond = guarded(n.Cond)
		case *syntax.ForClause:
			n.X = guarded(n.X)
		case *syntax.UnaryExpr:
			if n.X != nil { // nil for the bare * of `def f(a, *, b)`
				n.X = guarded(n.X)
			}
		case *syntax.BinaryExpr:
			n.X, n.Y = guarded(n.X), guarded(n.Y)
		case *syntax.DotExpr:
			n.X = guarded(n.X) // never n.Name: that is the attribute, not an operand
		case *syntax.CallExpr:
			if guardedSlice(n) != nil {
				break // guarding the argument again would never end
			}
			n.Fn = guarded(n.Fn)
			guardAll(n.Args)
		case *syntax.LambdaExpr:
			n.Body = guarded(n.Body)
		}
		return true
	})
	if err != nil {
		return err
	}
	return verifyRewritten(f)
}

// checkReservedNames refuses a script that uses a guard name AS A NAME (a global, a
// parameter or a def).
//
// An attribute (`r.__kubescrape_add__`) and a keyword argument's label
// (`f(__kubescrape_add__=1)`) cannot shadow anything and are skipped. The skip is keyed
// on the parent being a CallExpr because a parameter default, which does bind, has the
// same BinaryExpr{EQ} shape. It relies on syntax.Walk visiting parents first.
func checkReservedNames(f *syntax.File) error {
	notNames := map[*syntax.Ident]bool{}
	var bad error
	syntax.Walk(f, func(n syntax.Node) bool {
		if bad != nil {
			return false
		}
		switch n := n.(type) {
		case *syntax.DotExpr:
			notNames[n.Name] = true
		case *syntax.CallExpr:
			for _, arg := range n.Args {
				if kw, ok := arg.(*syntax.BinaryExpr); ok && kw.Op == syntax.EQ {
					if id, ok := kw.X.(*syntax.Ident); ok {
						notNames[id] = true
					}
				}
			}
		case *syntax.Ident:
			if isGuardName(n.Name) && !notNames[n] {
				bad = fmt.Errorf("%s: %s is a reserved identifier: the *, + and slice operators compile to calls to it", n.NamePos, n.Name)
			}
		}
		return true
	})
	return bad
}

func guardAll(es []syntax.Expr) {
	for i := range es {
		es[i] = guarded(es[i])
	}
}

// guarded replaces `x * y`, `x + y` and a slice with a call to the bounding builtin,
// and returns everything else untouched. The walk descends into the new call, so nested
// operands are rewritten in turn.
func guarded(e syntax.Expr) syntax.Expr {
	if s, ok := e.(*syntax.SliceExpr); ok {
		if s.Step != nil {
			return guardCall(stepGuard, s.Lbrack, s)
		}
		return guardCall(sliceGuard, s.Lbrack, s)
	}
	b, ok := e.(*syntax.BinaryExpr)
	if !ok {
		return e
	}
	switch b.Op {
	case syntax.STAR:
		return guardCall(mulGuard, b.OpPos, b.X, b.Y)
	case syntax.PLUS:
		return guardCall(addGuard, b.OpPos, b.X, b.Y)
	}
	return e
}

func guardCall(name string, pos syntax.Position, args ...syntax.Expr) syntax.Expr {
	return &syntax.CallExpr{
		Fn:     &syntax.Ident{NamePos: pos, Name: name},
		Lparen: pos,
		Args:   args,
		Rparen: pos,
	}
}

// rewriteAssign turns `t *= y` into `t = __kubescrape_mul__(t, y)` in place, and `t +=
// y` into `t = __kubescrape_iadd__(t, y)`.
func rewriteAssign(n *syntax.AssignStmt, fail func(syntax.Position, string, ...any)) {
	var guard string
	switch n.Op {
	case syntax.STAR_EQ:
		guard = mulGuard
	case syntax.PLUS_EQ:
		guard = iaddGuard
	default:
		return
	}
	op := "*"
	if n.Op == syntax.PLUS_EQ {
		op = "+"
	}
	target := unparen(n.LHS)
	switch target.(type) {
	case *syntax.Ident, *syntax.DotExpr, *syntax.IndexExpr:
	default:
		// The resolver would refuse this target too, but later and less clearly.
		pos, _ := n.LHS.Span()
		fail(pos, "%s is not supported on a %s target: only a name (`x %s= 1`), a field (`r.body %s= \" tag\"`) or an index (`d[k] %s= 1`) can be assigned to",
			n.Op, targetKind(target), op, op, op)
		return
	}
	read, bad := dupTarget(n.LHS)
	if bad != nil {
		pos, _ := bad.Span()
		if _, isCall := bad.(*syntax.CallExpr); isCall {
			fail(pos, "%s is not supported on a target that contains a call: bounding the operator rewrites `t %s= x` into `t = t %s x`, which evaluates the target twice — the call would run twice. Assign its result to a name first: `k = f()` then `d[k] %s= x`",
				n.Op, op, op, op)
			return
		}
		fail(pos, "%s is not supported on a target containing a %s: bounding the operator evaluates the target twice, and a second evaluation would build a second one. Assign it to a name first, or write `t = t %s x` — a target that is a name, a field or an index of names, literals and fields is supported",
			n.Op, targetKind(bad), op)
		return
	}
	n.RHS = guardCall(guard, n.OpPos, read, n.RHS)
	n.Op = syntax.EQ
}

// unparen strips parentheses, as starlark's compiler does before it classifies an
// assignment target.
func unparen(e syntax.Expr) syntax.Expr {
	for {
		p, ok := e.(*syntax.ParenExpr)
		if !ok {
			return e
		}
		e = p.X
	}
}

// dupTarget deep-copies an assignment target so the rewrite can READ it in the
// right-hand side, or reports the node that makes the copy unfaithful. A copy, because
// an Ident cannot resolve to two binding sites and the operator rewrite mutates nodes
// in place.
//
// The switch is the allowlist. A call would run twice, and a comprehension, lambda or
// dict literal would build a second value; an unknown node type is refused too.
func dupTarget(e syntax.Expr) (syntax.Expr, syntax.Expr) {
	switch e := e.(type) {
	case *syntax.Ident:
		return &syntax.Ident{NamePos: e.NamePos, Name: e.Name}, nil
	case *syntax.Literal:
		return &syntax.Literal{Token: e.Token, TokenPos: e.TokenPos, Raw: e.Raw, Value: e.Value}, nil
	case *syntax.ParenExpr:
		x, bad := dupTarget(e.X)
		if bad != nil {
			return nil, bad
		}
		return &syntax.ParenExpr{Lparen: e.Lparen, X: x, Rparen: e.Rparen}, nil
	case *syntax.DotExpr:
		x, bad := dupTarget(e.X)
		if bad != nil {
			return nil, bad
		}
		return &syntax.DotExpr{X: x, Dot: e.Dot, NamePos: e.NamePos, Name: &syntax.Ident{NamePos: e.Name.NamePos, Name: e.Name.Name}}, nil
	case *syntax.IndexExpr:
		x, bad := dupTarget(e.X)
		if bad != nil {
			return nil, bad
		}
		y, bad := dupTarget(e.Y)
		if bad != nil {
			return nil, bad
		}
		return &syntax.IndexExpr{X: x, Lbrack: e.Lbrack, Y: y, Rbrack: e.Rbrack}, nil
	case *syntax.UnaryExpr: // d[-1] += 1
		if e.X == nil {
			return nil, e // the bare * of a parameter list: never a target
		}
		x, bad := dupTarget(e.X)
		if bad != nil {
			return nil, bad
		}
		return &syntax.UnaryExpr{OpPos: e.OpPos, Op: e.Op, X: x}, nil
	case *syntax.BinaryExpr: // d[i + 1] += 1 — both copies are rewritten in turn
		x, bad := dupTarget(e.X)
		if bad != nil {
			return nil, bad
		}
		y, bad := dupTarget(e.Y)
		if bad != nil {
			return nil, bad
		}
		return &syntax.BinaryExpr{X: x, OpPos: e.OpPos, Op: e.Op, Y: y}, nil
	case *syntax.CondExpr: // d[a if c else b] += 1
		cond, bad := dupTarget(e.Cond)
		if bad != nil {
			return nil, bad
		}
		yes, bad := dupTarget(e.True)
		if bad != nil {
			return nil, bad
		}
		no, bad := dupTarget(e.False)
		if bad != nil {
			return nil, bad
		}
		return &syntax.CondExpr{If: e.If, Cond: cond, True: yes, ElsePos: e.ElsePos, False: no}, nil
	case *syntax.SliceExpr: // d[s[1:3]] += 1
		x, bad := dupTarget(e.X)
		if bad != nil {
			return nil, bad
		}
		lo, bad := dupOptional(e.Lo)
		if bad != nil {
			return nil, bad
		}
		hi, bad := dupOptional(e.Hi)
		if bad != nil {
			return nil, bad
		}
		step, bad := dupOptional(e.Step)
		if bad != nil {
			return nil, bad
		}
		return &syntax.SliceExpr{X: x, Lbrack: e.Lbrack, Lo: lo, Hi: hi, Step: step, Rbrack: e.Rbrack}, nil
	case *syntax.ListExpr: // d[[a, b][0]] += 1
		list, bad := dupList(e.List)
		if bad != nil {
			return nil, bad
		}
		return &syntax.ListExpr{Lbrack: e.Lbrack, List: list, Rbrack: e.Rbrack}, nil
	case *syntax.TupleExpr: // d[(a, b)] += 1 — a tuple key is an ordinary dict key
		list, bad := dupList(e.List)
		if bad != nil {
			return nil, bad
		}
		return &syntax.TupleExpr{Lparen: e.Lparen, List: list, Rparen: e.Rparen}, nil
	}
	return nil, e
}

func dupOptional(e syntax.Expr) (syntax.Expr, syntax.Expr) {
	if e == nil {
		return nil, nil
	}
	return dupTarget(e)
}

func dupList(es []syntax.Expr) ([]syntax.Expr, syntax.Expr) {
	out := make([]syntax.Expr, len(es))
	for i, e := range es {
		c, bad := dupTarget(e)
		if bad != nil {
			return nil, bad
		}
		out[i] = c
	}
	return out, nil
}

// targetKind names a construct for a refusal message.
func targetKind(e syntax.Expr) string {
	switch e.(type) {
	case *syntax.CallExpr:
		return "call"
	case *syntax.TupleExpr:
		return "tuple"
	case *syntax.ListExpr:
		return "list"
	case *syntax.DictExpr, *syntax.DictEntry:
		return "dict literal"
	case *syntax.SliceExpr:
		return "slice"
	case *syntax.Comprehension:
		return "comprehension"
	case *syntax.LambdaExpr:
		return "lambda"
	case *syntax.Literal:
		return "literal"
	}
	return "expression"
}

// verifyRewritten is the fail-closed half: it walks with the library's own visitor,
// which knows every node type, and refuses a script in which the rewriter missed an
// operator.
func verifyRewritten(f *syntax.File) error {
	var bad error
	charged := map[*syntax.SliceExpr]bool{} // filled from the parent, visited first
	syntax.Walk(f, func(n syntax.Node) bool {
		if bad != nil {
			return false
		}
		switch n := n.(type) {
		case *syntax.CallExpr:
			if s := guardedSlice(n); s != nil {
				charged[s] = true
			}
		case *syntax.SliceExpr:
			if !charged[n] {
				bad = fmt.Errorf("%s: this slice cannot be bounded: a slice is not an assignment target, and anywhere else transform/rewrite.go is missing a node type; refusing the script rather than running it unbounded",
					n.Lbrack)
			}
		case *syntax.BinaryExpr:
			if n.Op == syntax.STAR || n.Op == syntax.PLUS {
				bad = fmt.Errorf("%s: internal: the %s operator was not bounded (transform/rewrite.go is missing a node type); refusing the script rather than running it unbounded",
					n.OpPos, n.Op)
			}
		case *syntax.AssignStmt:
			if n.Op == syntax.STAR_EQ || n.Op == syntax.PLUS_EQ {
				bad = fmt.Errorf("%s: internal: the %s operator was not bounded (transform/rewrite.go is missing a node type); refusing the script rather than running it unbounded",
					n.OpPos, n.Op)
			}
		}
		return true
	})
	return bad
}
