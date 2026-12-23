// SPDX-License-Identifier: MIT

package transform

// Augmented assignment to a field or index (`r.body += " tag"`) is ordinary
// script, but the amplifier rewrite needs the target twice in the tree. A
// compile failure is fatal at startup, so each supported shape must compile,
// run and stay bounded, and each refused one must name the reason and a
// spelling that works.

import (
	"fmt"
	"strings"
	"testing"

	"go.starlark.net/starlark"
	"go.starlark.net/syntax"
)

func TestAugmentedAssignmentOnFieldAndIndexTargets(t *testing.T) {
	for _, tc := range []struct{ name, body, want string }{
		{"host-object-field", `r.body += " tag"
out = r.body`, "hello tag"},
		{"record-attribute", `r.attributes["n"] = 1
r.attributes["n"] += 2
out = r.attributes["n"]`, "3"},
		{"resource-attribute", `r.resource["env"] = "pr"
r.resource["env"] += "od"
out = r.resource["env"]`, "prod"},
		{"dict-key", `d = {"k": 1}
d["k"] += 2
out = d["k"]`, "3"},
		{"list-index-multiply", `a = [1, 2]
i = 1
a[i] *= 3
out = a`, "[1, 6]"},
		{"negative-index", `a = [1, 2]
a[-1] += 5
out = a`, "[1, 7]"},
		{"nested-index", `d = {"a": {"b": 1}}
d["a"]["b"] += 1
out = d["a"]["b"]`, "2"},
		{"parenthesised-target", `d = {"k": 1}
(d["k"]) += 1
out = d["k"]`, "2"},
		{"tuple-key", `d = {(1, 2): 1}
d[(1, 2)] += 1
out = d[(1, 2)]`, "2"},
		// The key holds an operator, so both copies of the target must be
		// rewritten.
		{"computed-key", `d = {"x1": 1}
i = "1"
d["x" + i] += 1
out = d["x1"]`, "2"},
		// A key that is itself read from a host object.
		{"key-read-from-the-record", `d = {"info": 5}
d[r.attributes["level"]] += 1
out = d["info"]`, "6"},
		{"field-multiply-through-a-number", `d = {"n": 2}
d["n"] *= 3
out = d["n"]`, "6"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := evalToAttr(t, augBody(tc.body)); got != tc.want {
				t.Fatalf("got %q, want %q", got, tc.want)
			}
		})
	}
}

// `t op= x` and `t = t op x` must be the same program for these targets. The
// oracle is starlark itself, running the snippet unrewritten; it has no host
// objects, so the cases above cover those.
func TestAugmentedAssignmentMatchesUnrewrittenStarlark(t *testing.T) {
	for _, tc := range []struct{ name, snippet string }{
		{"plain-name", `x = 1
x += 2
out = x`},
		{"parenthesised-name", `x = 1
(x) += 2
out = x`},
		{"dict-key", `d = {"k": 1}
d["k"] += 2
out = d["k"]`},
		{"list-index", `a = [1, 2]
a[1] *= 3
out = a`},
		// A naive `t = t + x` would change this one: INPLACE_ADD extends the
		// list the container already holds, so an alias sees the append.
		{"index-target-extends-in-place", `d = {"l": [1]}
b = d["l"]
d["l"] += [2]
out = b`},
		{"index-target-self-extend", `a = [[1], [2]]
a[0] += a[1]
out = a`},
		{"string-concat", `s = {"x": "a"}
s["x"] += "b"
out = s["x"]`},
		{"negative-index", `a = [1, 2, 3]
a[-1] += 10
out = a`},
		{"tuple-key", `d = {(1, 2): 1}
d[(1, 2)] += 1
out = d[(1, 2)]`},
		{"computed-key", `d = {"x1": 1}
i = "1"
d["x" + i] += 1
out = d`},
		{"nested-index", `d = {"a": [0, 1]}
d["a"][1] += 41
out = d`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			want := unrewritten(t, tc.snippet)
			if got := evalToAttr(t, augBody(tc.snippet)); got != want {
				t.Fatalf("rewritten = %q, unrewritten starlark = %q", got, want)
			}
		})
	}
}

// The bound applies at run time: a script that never builds anything huge must
// not fail to start.
func TestAugmentedAssignmentOnFieldAndIndexIsStillBounded(t *testing.T) {
	half := fmt.Sprintf(`s = "x" * %d`, maxStringBytes/2+1)
	for _, tc := range []struct{ name, body, want string }{
		{"field-concat", half + `
r.body = s
r.body += s`, "byte limit"},
		{"attribute-concat", half + `
r.attributes["big"] = s
r.attributes["big"] += s`, "byte limit"},
		// Refused on the arithmetic, before anything is allocated.
		{"dict-value-repeat", fmt.Sprintf(`d = {"a": [0, 0, 0, 0]}
d["a"] *= %d`, maxSeqElems), "element limit"},
		{"list-element-repeat", fmt.Sprintf(`a = [[0, 0, 0, 0]]
a[0] *= %d`, maxSeqElems), "element limit"},
		// Squaring doubles the bit length per step, so only the bit cap can
		// stop it.
		{"bignum-through-an-index", `d = {"n": 1 << 500}
for _i in range(16):
    d["n"] *= d["n"]`, "bit limit"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := recordBody(tc.body)
			// Compile on its own: a bound must be a script error, not a startup
			// failure.
			prog, err := Compile(logsScript(body))
			if err != nil {
				t.Fatalf("the script did not compile — a bound must fire at run time, not refuse the config: %v", err)
			}
			_, err = prog.logs.runLogs(logsPayload("hello"), nil)
			mustContain(t, err, tc.want)
		})
	}
}

// A call in the target would run twice, so it is refused. The script is legal
// starlark, so the message must give the reason and a spelling that works.
func TestAugmentedAssignmentRefusesACallInTheTarget(t *testing.T) {
	for _, tc := range []struct{ name, src string }{
		{"call-in-the-key", "def f():\n    return \"k\"\ndef transform(batch):\n    d = {\"k\": 1}\n    d[f()] += 1\n"},
		{"call-as-the-receiver", "def f():\n    return {\"k\": 1}\ndef transform(batch):\n    f()[\"k\"] += 1\n"},
		{"method-call-in-the-key", "def transform(batch):\n    d = {\"K\": 1}\n    s = \"k\"\n    d[s.upper()] *= 2\n"},
		{"call-under-a-field", "def f():\n    return None\ndef transform(batch):\n    f().x += 1\n"},
		{"call-inside-parentheses", "def f():\n    return \"k\"\ndef transform(batch):\n    d = {\"k\": 1}\n    (d[f()]) += 1\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Compile(script(tc.src))
			mustContain(t, err, "contains a call")
			mustContain(t, err, "evaluates the target twice")
			mustContain(t, err, "k = f()") // the spelling that works
		})
	}
}

// Only the target is duplicated, so a call on the right-hand side must work.
func TestACallOnTheRightHandSideIsNotRefused(t *testing.T) {
	src := "def two():\n    return 2\ndef transform(batch):\n    d = {\"k\": 1}\n    d[\"k\"] += two()\n    for r in batch:\n        r.attributes[\"out\"] = str(d[\"k\"])\n"
	if got := runScriptOut(t, src); got != "3" {
		t.Fatalf("out = %q, want \"3\"", got)
	}
}

// Starlark evaluates a target's address once; the rewrite evaluates the target
// again for the store. That shows only when the right-hand side mutates a
// container the target's key is read from, and it then matches the explicit `t
// = t + x`. Both are pinned so the behaviour cannot move quietly.
func TestTargetIsReEvaluatedForTheStore(t *testing.T) {
	const preamble = `def f(a):
    a[0] = "k2"
    return 5
`
	const setup = `a = ["k1"]
d = {"k1": 1, "k2": 0}
`
	ours := runScriptOut(t, preamble+"def transform(batch):\n    "+
		strings.ReplaceAll(setup+"d[a[0]] += f(a)\n", "\n", "\n    ")+
		"\n    for r in batch:\n        r.attributes[\"out\"] = str(d)\n")

	explicit := unrewritten(t, preamble+setup+"d[a[0]] = d[a[0]] + f(a)\nout = d")
	if ours != explicit {
		t.Fatalf("rewritten `+=` = %s, hand-written `t = t + x` = %s: the rewrite must be the explicit form", ours, explicit)
	}
	augmented := unrewritten(t, preamble+setup+"d[a[0]] += f(a)\nout = d")
	if ours == augmented {
		t.Skip("starlark now evaluates an augmented target's address the way the rewrite does; the caveat in rewrite.go can go")
	}
	t.Logf("documented divergence: rewritten %s, starlark's own `+=` %s", ours, augmented)
}

// Starlark cannot assign to these either; the message must be about the target
// and list the supported shapes.
func TestAugmentedAssignmentRefusesAnUnassignableTarget(t *testing.T) {
	for _, tc := range []struct{ name, body, kind string }{
		{"tuple", "a = 1\nb = 2\na, b += 1\n", "tuple"},
		{"list", "a = [1]\n[a] += [2]\n", "list"},
		{"slice", "a = [1, 2, 3]\na[0:2] += [4]\n", "slice"},
		{"literal", "\"s\" += \"t\"\n", "literal"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := runBody(t, tc.body)
			mustContain(t, err, "not supported on a "+tc.kind+" target")
			mustContain(t, err, "`r.body += \" tag\"`") // a supported spelling
		})
	}
}

// A second evaluation would rebuild this operand rather than read it again, so
// it is refused.
func TestAugmentedAssignmentRefusesARebuiltTargetOperand(t *testing.T) {
	for _, body := range []string{
		"y = [0]\nd = {0: 1}\nd[[x for x in y][0]] += 1\n", // in the key
		"y = [1]\n[x for x in y][0] += 1\n",                // as the receiver
	} {
		err := runBody(t, body)
		mustContain(t, err, "target containing a comprehension")
		mustContain(t, err, "evaluates the target twice")
	}
}

// Duplicating a target is safe only because every read of a host object is
// pure. The verbs (`drop`, `route`, `emit_metric`) act only when called, so
// reading one twice must mark nothing.
func TestReadingAVerbTwiceDoesNotInvokeIt(t *testing.T) {
	prog, err := Compile(logsScript(recordBody("r.drop += 1")))
	if err != nil {
		t.Fatalf("compile: %v", err)
	}
	ld := logsPayload("hello")
	if _, err := prog.logs.runLogs(ld, nil); err == nil {
		t.Fatal("adding to a builtin should be a type error")
	}
	if _, marked := ld.ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(0).Attributes().Get(DropMarker); marked {
		t.Fatal("reading r.drop marked the record: a target read is not pure, and duplicating it is unsafe")
	}
}

// A global, parameter or def with a guard's name resolves before the
// predeclared guard and would redefine every operator in the file.
func TestGuardNamesAreReservedForEveryBindingForm(t *testing.T) {
	for _, tc := range []struct{ name, src string }{
		{"global", "__kubescrape_mul__ = 1\ndef transform(batch): pass\n"},
		{"slice-global", "__kubescrape_slice__ = 1\ndef transform(batch): pass\n"},
		{"step-global", "__kubescrape_step__ = 1\ndef transform(batch): pass\n"},
		{"direct-use", "def transform(batch):\n    return __kubescrape_add__(1, 2)\n"},
		{"def-name", "def __kubescrape_iadd__(a, b): return a\ndef transform(batch): pass\n"},
		// A parameter default has the same BinaryExpr{EQ} shape as a keyword
		// argument, but it binds, so it must be refused.
		{"param-default", "def f(__kubescrape_mul__ = 1): return 1\ndef transform(batch): pass\n"},
		{"param", "def f(__kubescrape_add__): return 1\ndef transform(batch): pass\n"},
		{"lambda-param", "f = lambda __kubescrape_mul__: 1\ndef transform(batch): pass\n"},
		{"loop-variable", "def transform(batch):\n    for __kubescrape_add__ in []:\n        pass\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Compile(script(tc.src))
			mustContain(t, err, "reserved identifier")
		})
	}
}

// An attribute or keyword label cannot bind, so it cannot shadow a guard, and
// refusing it would fail startup for no reason. Strings and dict keys are here
// for completeness.
func TestGuardNameInAnAttributeOrKeywordIsNotRefused(t *testing.T) {
	for _, tc := range []struct{ name, src string }{
		{"attribute-selector", "def transform(batch):\n    for r in batch:\n        if False:\n            r.attributes[\"x\"] = r.__kubescrape_add__\n"},
		{"keyword-argument", "def f(**kw):\n    return len(kw)\n_x = f(__kubescrape_add__ = 1)\ndef transform(batch): pass\n"},
		{"string-literal", "def transform(batch):\n    for r in batch:\n        r.attributes[\"__kubescrape_mul__\"] = \"__kubescrape_add__\"\n"},
		{"dict-key", "_d = {\"__kubescrape_iadd__\": 1}\ndef transform(batch): pass\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := Compile(script(tc.src)); err != nil {
				t.Fatalf("an incidental mention of a guard name was refused: %v", err)
			}
		})
	}
}

// script wraps a whole module as the transforms file's logs section.
func script(src string) []byte {
	return []byte("logs: |\n  " + strings.ReplaceAll(strings.TrimRight(src, "\n"), "\n", "\n  ") + "\n")
}

// recordBody runs a snippet once per record, bound to r.
func recordBody(snippet string) string {
	var b strings.Builder
	b.WriteString("for r in batch:\n")
	for line := range strings.SplitSeq(strings.TrimRight(snippet, "\n"), "\n") {
		b.WriteString("    " + line + "\n")
	}
	return b.String()
}

// augBody turns a snippet that sets out into a body that evalToAttr can read.
func augBody(snippet string) string {
	return recordBody(snippet + "\nr.attributes[\"out\"] = str(out)")
}

// runScriptOut runs a whole logs module and returns the "out" attribute it left
// on the batch's one record.
func runScriptOut(t *testing.T, src string) string {
	t.Helper()
	prog, err := Compile(script(src))
	if err != nil {
		t.Fatalf("compile: %v", err)
	}
	ld := logsPayload("hello")
	if _, err := prog.logs.runLogs(ld, nil); err != nil {
		t.Fatalf("run: %v", err)
	}
	v, ok := ld.ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(0).Attributes().Get("out")
	if !ok {
		t.Fatal(`the script did not set r.attributes["out"]`)
	}
	return v.Str()
}

// unrewritten runs a snippet through the starlark library itself, without the
// rewrite or bounded builtins, and returns str(out).
func unrewritten(t *testing.T, snippet string) string {
	t.Helper()
	opts := &syntax.FileOptions{Set: true, While: true, GlobalReassign: true}
	th := &starlark.Thread{Name: "oracle"}
	globals, err := starlark.ExecFileOptions(opts, th, "oracle.star", snippet+"\nout = str(out)\n", nil)
	if err != nil {
		t.Fatalf("the oracle snippet is not valid starlark: %v", err)
	}
	s, ok := globals["out"].(starlark.String)
	if !ok {
		t.Fatalf("the oracle snippet did not leave a string in out")
	}
	return string(s)
}
