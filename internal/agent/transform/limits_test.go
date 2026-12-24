// SPDX-License-Identifier: MIT

package transform

// A transforms file is an operator-edited ConfigMap, and the step limit counts
// only instructions: `list(range(1<<26))` is eleven of them. Every case here
// would spend far more memory or time than its steps suggest.

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.starlark.net/starlark"
	"go.starlark.net/syntax"

	"github.com/JohanLindvall/kubescrape/internal/agent/tailsample"
	"github.com/JohanLindvall/kubescrape/internal/logdedupe"
	"github.com/JohanLindvall/kubescrape/internal/obs"
	"github.com/JohanLindvall/kubescrape/internal/testrace"
	"github.com/JohanLindvall/kubescrape/internal/testsupport"
)

// logsScript wraps a transform() body as the transforms file's logs section.
func logsScript(body string) []byte {
	var b strings.Builder
	b.WriteString("logs: |\n  def transform(batch):\n")
	for line := range strings.SplitSeq(strings.TrimRight(body, "\n"), "\n") {
		b.WriteString("      " + line + "\n")
	}
	return []byte(b.String())
}

// runBody runs a transform() body over a one-record batch and returns the
// compile or run error.
func runBody(t *testing.T, body string) error {
	t.Helper()
	prog, err := Compile(logsScript(body))
	if err != nil {
		return err
	}
	_, err = prog.logs.runLogs(logsPayload("hello"), nil)
	return err
}

// evalToAttr returns the "out" attribute the body set, so a case can assert on
// a value.
func evalToAttr(t *testing.T, body string) string {
	t.Helper()
	prog, err := Compile(logsScript(body))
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

func mustContain(t *testing.T, err error, want string) {
	t.Helper()
	if err == nil {
		t.Fatalf("no error; want one mentioning %q", want)
	}
	if msg := err.Error(); !strings.Contains(msg, want) {
		// Clipped: the failure guarded against is a huge error text.
		if len(msg) > 1024 {
			msg = fmt.Sprintf("%s…(%d bytes)", msg[:1024], len(msg))
		}
		t.Fatalf("error %q does not mention %q", msg, want)
	}
}

// Each is a few steps and hundreds of megabytes or more. They run at module
// level, which every startup evaluates before there is a last good program, so
// dying there is a CrashLoop.
func TestModuleLevelHogsAreRefusedNotFatal(t *testing.T) {
	for _, tc := range []struct{ name, src, want string }{
		{"list-of-range", "_hog = list(range(1<<26))", "range of 67108864 values"},
		{"list-repeat", "_hog = [0] * ((1<<30)-1)", "element limit"},
		{"string-repeat", `_hog = "x" * (1<<30)`, "byte limit"},
		{"comprehension", "_hog = [x for x in range(1<<26)]", "range of 67108864 values"},
		{"sorted-of-range", "_hog = sorted(range(1<<26))", "range of 67108864 values"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			done := make(chan error, 1)
			go func() {
				_, err := Compile([]byte("logs: |\n  " + tc.src + "\n  def transform(batch): pass\n"))
				done <- err
			}()
			select {
			case err := <-done:
				mustContain(t, err, tc.want)
			case <-time.After(30 * time.Second):
				t.Fatal("compile did not return: the module hog is unbounded")
			}
		})
	}
}

// Doubling reaches 2 GiB in 74 steps, so the step budget does not notice. The
// refusal must name the string limit.
func TestStringDoublingIsBounded(t *testing.T) {
	err := runBody(t, "s = \"x\"\nfor _i in range(64):\n    s = s + s\n")
	mustContain(t, err, "byte limit")
	mustContain(t, err, "+ would build")
}

// A hog in a new file must leave the last good program running, like a syntax
// error does.
func TestLastGoodProgramSurvivesAHogEdit(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "transforms.yaml")
	good := "logs: |\n  def transform(batch):\n      for r in batch:\n          r.attributes[\"v\"] = \"1\"\n"
	hog := "logs: |\n  _hog = list(range(1<<26))\n  def transform(batch): pass\n"
	writeAtomic(t, path, good)
	prog, err := CompileFile(path)
	if err != nil {
		t.Fatal(err)
	}
	next := &capExp{}
	w := Wrap(next, next, prog)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() { defer close(done); Reload(ctx, w, path, 20*time.Millisecond, testLogger()) }()

	failed := obs.TransformReloads.WithLabelValues("failed")
	before := failed.Value()
	writeAtomic(t, path, hog)
	testsupport.WaitFor(t, "the hog edit to be read and rejected", func() bool { return failed.Value() > before })
	cancel()
	<-done
	if got, want := w.Active().Hash, contentHash([]byte(good)); got != want {
		t.Fatalf("hog edit displaced the last good program: active %s, want %s", got, want)
	}
}

// Shadowing is the whole mechanism, so check it directly: every wrapper must be
// what a script's call reaches, and every wrapped name must still exist in the
// universe, or a starlark-go rename would silently undo the shadow.
func TestBoundedBuiltinsShadowTheUniverse(t *testing.T) {
	pre := predeclared("logs")
	// print and fail render their arguments like str(), so they are shadowed
	// too.
	for _, name := range append([]string{"range", "print", "fail"}, materialisers...) {
		if _, ok := starlark.Universe[name]; !ok {
			t.Errorf("universe has no %q: the shadow no longer shadows anything", name)
		}
		got, ok := pre[name].(*starlark.Builtin)
		if !ok {
			t.Errorf("%s is not predeclared: scripts get the unbounded universe one", name)
			continue
		}
		if got == starlark.Universe[name] {
			t.Errorf("%s is predeclared as the universe builtin itself, unbounded", name)
		}
	}
	// A bounded call still works.
	if got := evalToAttr(t, "for r in batch:\n    r.attributes[\"out\"] = str(list(range(3)))\n"); got != "[0, 1, 2]" {
		t.Fatalf("bounded list(range(3)) = %s; the wrapper broke delegation", got)
	}
}

// Over-limit cases go through range, the universe's one lazy unbounded source.
func TestBoundedBuiltinsAtAndOverTheLimit(t *testing.T) {
	for _, name := range materialisers {
		call := name + "(range(%d))"
		switch name {
		case "dict", "bytes":
			// dict() wants pairs and bytes() wants ints in 0..255, so go
			// through a list.
			call = name + "(list(range(%d)))"
			if name == "dict" {
				continue // no cheap over-limit pair sequence exists; the input check below covers it
			}
		}
		t.Run(name, func(t *testing.T) {
			small := fmt.Sprintf("_x = "+call+"\n", 8)
			if _, err := Compile([]byte("logs: |\n  " + small + "  def transform(batch): pass\n")); err != nil {
				t.Fatalf("%s at a legal size was refused: %v", name, err)
			}
			big := fmt.Sprintf("_x = "+call+"\n", maxSeqElems+1)
			_, err := Compile([]byte("logs: |\n  " + big + "  def transform(batch): pass\n"))
			mustContain(t, err, "limit")
		})
	}
}

// A range at the cap is legal, since it is lazy; one past it is refused by
// name.
func TestRangeIsCappedAtItsLength(t *testing.T) {
	if err := runBody(t, fmt.Sprintf("_r = range(%d)\n", maxSeqElems)); err != nil {
		t.Fatalf("range at the cap was refused: %v", err)
	}
	err := runBody(t, fmt.Sprintf("_r = range(%d)\n", maxSeqElems+1))
	mustContain(t, err, "range of 1048577 values")
	// A three-argument range is bounded by its length, not by its bounds.
	if err := runBody(t, "_r = range(0, 1<<40, 1<<30)\n"); err != nil {
		t.Fatalf("a long-but-short-strided range was refused: %v", err)
	}
}

func TestRepeatOperatorIsBounded(t *testing.T) {
	for _, tc := range []struct{ name, body, want string }{
		{"list-at-limit", fmt.Sprintf("_x = [0] * %d\n", maxSeqElems), ""},
		{"list-over-limit", fmt.Sprintf("_x = [0] * %d\n", maxSeqElems+1), "element limit"},
		{"list-huge", "_x = [0] * ((1<<30)-1)", "element limit"},
		{"tuple-over-limit", fmt.Sprintf("_x = (0,) * %d\n", maxSeqElems+1), "element limit"},
		{"string-over-limit", fmt.Sprintf("_x = \"ab\" * %d\n", maxStringBytes), "byte limit"},
		{"count-on-the-left", fmt.Sprintf("_x = %d * [0]\n", maxSeqElems+1), "element limit"},
		{"bignum-square", "_x = 1 << 511\nfor _i in range(64):\n    _x = _x * _x\n", "bit limit"},
		{"plain-arithmetic", "_x = 6 * 7\n", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := runBody(t, tc.body)
			if tc.want == "" {
				if err != nil {
					t.Fatalf("legal repeat refused: %v", err)
				}
				return
			}
			mustContain(t, err, tc.want)
		})
	}
}

func TestConcatOperatorIsBounded(t *testing.T) {
	for _, tc := range []struct{ name, body, want string }{
		{"list-over-limit", fmt.Sprintf("a = [0] * %d\n_x = a + a\n", maxSeqElems/2+1), "element limit"},
		{"string-over-limit", fmt.Sprintf("a = \"x\" * %d\n_x = a + a\n", maxStringBytes/2+1), "byte limit"},
		{"legal", "_x = [1] + [2]\n", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := runBody(t, tc.body)
			if tc.want == "" {
				if err != nil {
					t.Fatalf("legal concat refused: %v", err)
				}
				return
			}
			mustContain(t, err, tc.want)
		})
	}
}

// The augmented forms are bounded too, and `+=` on a list must stay an in-place
// extend, which a naive `x = x + y` rewrite would change.
func TestAugmentedAssignmentIsBoundedAndKeepsItsSemantics(t *testing.T) {
	t.Run("bounded", func(t *testing.T) {
		mustContain(t, runBody(t, "s = \"x\"\nfor _i in range(64):\n    s += s\n"), "byte limit")
		mustContain(t, runBody(t, "a = [0]\nfor _i in range(64):\n    a *= 2\n"), "element limit")
	})
	t.Run("list-alias-still-sees-the-extend", func(t *testing.T) {
		got := evalToAttr(t, "a = [1]\nb = a\na += [2]\nfor r in batch:\n    r.attributes[\"out\"] = str(b)\n")
		if got != "[1, 2]" {
			t.Fatalf("b = %s, want [1, 2]: += on a list must extend in place, not rebind", got)
		}
	})
	t.Run("self-extend", func(t *testing.T) {
		if got := evalToAttr(t, "a = [1, 2]\na += a\nfor r in batch:\n    r.attributes[\"out\"] = str(a)\n"); got != "[1, 2, 1, 2]" {
			t.Fatalf("a += a = %s, want [1, 2, 1, 2]", got)
		}
	})
	t.Run("non-list-shapes", func(t *testing.T) {
		if got := evalToAttr(t, "s = \"a\"\ns += \"b\"\nn = 1\nn += 2\nfor r in batch:\n    r.attributes[\"out\"] = s + str(n)\n"); got != "ab3" {
			t.Fatalf("got %q, want \"ab3\"", got)
		}
	})
	// Field and index targets are bounded by the same guards; augassign_test.go
	// has the whole class.
	t.Run("bounded-on-a-field-or-index-target", func(t *testing.T) {
		mustContain(t, runBody(t, "d = {\"k\": [0]}\nfor _i in range(64):\n    d[\"k\"] *= 2\n"), "element limit")
		mustContain(t, runBody(t, "for r in batch:\n    for _i in range(64):\n        r.body += r.body\n"), "byte limit")
	})
}

// Values, types and the library's own error text must survive the rewrite.
func TestBoundOperatorsPreserveSemantics(t *testing.T) {
	for _, tc := range []struct{ expr, want string }{
		{"6 * 7", "42"},
		{"1.5 * 2", "3.0"},
		{"2 * 1.5", "3.0"},
		{`"ab" * 3`, "ababab"},
		{`3 * "ab"`, "ababab"},
		{"str([1, 2] * 2)", "[1, 2, 1, 2]"},
		{"str((1,) * 2)", "(1, 1)"},
		{"1 + 2", "3"},
		{"1 + 2.5", "3.5"},
		{`"a" + "b"`, "ab"},
		{"str([1] + [2])", "[1, 2]"},
		{"str((1,) + (2,))", "(1, 2)"},
		{"str(1 << 70)", "1180591620717411303424"},
		{"str((1 << 70) + 1)", "1180591620717411303425"},
		{"str((1 << 70) * 2)", "2361183241434822606848"},
		{"str([x * 2 for x in range(3)])", "[0, 2, 4]"},
		{`"%s-%d" % ("a", 2)`, "a-2"},
	} {
		t.Run(tc.expr, func(t *testing.T) {
			body := "for r in batch:\n    r.attributes[\"out\"] = str(" + tc.expr + ")\n"
			if got := evalToAttr(t, body); got != tc.want {
				t.Fatalf("%s = %q, want %q", tc.expr, got, tc.want)
			}
		})
	}
	mustContain(t, runBody(t, "_x = \"a\" * \"b\"\n"), "unknown binary op: string * string")
}

// A node type the rewriter forgets would leave that position unbounded with no
// symptom. verifyRewritten walks with the library's own visitor: each snippet
// must contain an operator before the rewrite, so no case passes vacuously, and
// none after.
func TestRewriteReachesEveryOperandPosition(t *testing.T) {
	positions := []struct{ name, src string }{
		{"expr-stmt", "def f():\n  [0] * 2\n"},
		{"if-cond", "def f():\n  if 1 * 2:\n    pass\n"},
		{"assign-rhs", "x = 1 * 2\n"},
		{"augmented", "def f(n):\n  n *= 2\n  n += 1\n  return n\n"},
		{"augmented-field", "def f(o):\n  o.f *= 2\n  o.f += 1\n"},
		{"augmented-index", "def f(d, k):\n  d[k] *= 2\n  d[k] += 1\n"},
		// The target holds an operator, so the duplicated read must be
		// rewritten too.
		{"augmented-index-computed-key", "def f(d, i):\n  d[i + 1] *= 2\n"},
		{"for-x", "def f():\n  for v in [0] * 2:\n    pass\n"},
		{"while-cond", "def f():\n  while 0 * 1:\n    break\n"},
		{"return", "def f():\n  return 1 * 2\n"},
		{"list-elem", "x = [1 * 2]\n"},
		{"tuple-elem", "x = (1 * 2, 3)\n"},
		{"paren", "x = (1 * 2)\n"},
		{"cond-expr", "x = (1 * 2) if (3 * 4) else (5 * 6)\n"},
		{"index-x", "x = ([1, 2] * 2)[0]\n"},
		{"index-y", "x = [1, 2, 3][1 * 2]\n"},
		{"dict-key", "x = {1 * 2: 3}\n"},
		{"dict-value", "x = {1: 2 * 3}\n"},
		{"slice", "x = [1, 2, 3][0 * 1:1 * 2:1 + 0]\n"},
		{"comprehension-body", "x = [v * 2 for v in range(3)]\n"},
		{"comprehension-dict-body", "x = {v: v * 2 for v in range(3)}\n"},
		{"comprehension-for-x", "x = [v for v in [1] * 2]\n"},
		{"comprehension-if", "x = [v for v in range(3) if v * 2]\n"},
		{"unary", "x = -(1 * 2)\n"},
		{"binary-operand", "x = (1 * 2) - (3 + 4)\n"},
		{"dot-x", "x = (\"a\" * 2).upper()\n"},
		{"call-fn", "def f():\n  return len\nx = [f][0 * 0]([1])\n"},
		{"call-arg", "x = len([1] * 2)\n"},
		{"lambda-body", "f = lambda v: v * 2\n"},
		{"param-default", "def f(v = 1 * 2):\n  return v\n"},
		{"slice/expr-stmt", "def f(a):\n  a[:]\n"},
		{"slice/if-cond", "def f(a):\n  if a[:]:\n    pass\n"},
		{"slice/assign-rhs", "def f(a):\n  x = a[::2]\n"},
		{"slice/assign-target-key", "def f(a, d):\n  d[a[1:]] = 1\n"},
		{"slice/augmented-rhs", "def f(a, x):\n  x -= a[1:]\n"},
		{"slice/augmented-index-key", "def f(a, d):\n  d[a[1:]] += 1\n"},
		{"slice/for-x", "def f(a):\n  for v in a[:]:\n    pass\n"},
		{"slice/while-cond", "def f(a):\n  while a[:]:\n    break\n"},
		{"slice/return", "def f(a):\n  return a[:]\n"},
		{"slice/list-elem", "def f(a):\n  return [a[:]]\n"},
		{"slice/tuple-elem", "def f(a):\n  return (a[:], 3)\n"},
		{"slice/paren", "def f(a):\n  return (a[:])\n"},
		{"slice/cond-expr", "def f(a):\n  return a[:] if a[1:] else a[::2]\n"},
		{"slice/index", "def f(a):\n  return a[:][a[1:]]\n"},
		{"slice/dict-entry", "def f(a):\n  return {a[1:]: a[:]}\n"},
		{"slice/of-slice", "def f(a):\n  return a[:][1:][::2]\n"},
		{"slice/in-bounds", "def f(a):\n  return a[a[1:][0]:a[2:][0]:a[3:][0]]\n"},
		{"slice/comprehension", "def f(a):\n  return [v[:] for v in a[:] if v[1:]]\n"},
		{"slice/comprehension-dict", "def f(a):\n  return {v[1:]: v[:] for v in a}\n"},
		{"slice/unary", "def f(a):\n  return not a[:]\n"},
		{"slice/binary-operand", "def f(a):\n  return a[:] == a[1:]\n"},
		{"slice/operator-operand", "def f(a):\n  return a[:] + a[1:] * 2\n"},
		{"slice/dot-x", "def f(a):\n  return a[1:].upper()\n"},
		{"slice/call-fn", "def f(a):\n  return a[:]()\n"},
		{"slice/call-arg", "def f(a):\n  return len(a[:], k = a[1:], *a[2:], **a[3:])\n"},
		{"slice/lambda-body", "f = lambda a: a[:]\n"},
		{"slice/param-default", "def f(v = \"ab\"[1:]):\n  return v\n"},
	}
	opts := &syntax.FileOptions{Set: true, While: true, GlobalReassign: true}
	for _, tc := range positions {
		t.Run(tc.name, func(t *testing.T) {
			f, err := opts.Parse("t.star", tc.src, 0)
			if err != nil {
				t.Fatalf("parse: %v", err)
			}
			if verifyRewritten(f) == nil {
				t.Fatal("the snippet holds no +, * or slice before the rewrite: this case proves nothing")
			}
			if err := rewriteAmplifiers(f); err != nil {
				t.Fatalf("rewrite: %v", err)
			}
			if err := verifyRewritten(f); err != nil {
				t.Fatalf("an operand position is unbounded: %v", err)
			}
		})
	}
}

// `n + 1` goes through guardBinary, whose check on entry is what this pins. A
// `while`, because range() would fire its own check first. The clock is fake:
// racing a real one against the allocation budget depends on the machine.
func TestWallClockBudgetFires(t *testing.T) {
	withWallClock(t, 25*time.Millisecond)
	withFakeClock(t, time.Second)
	mustContain(t, runBody(t, "n = 0\nwhile True:\n    n = n + 1\n"), "over the 25ms budget")
}

// The clock never advances, so only the allocation budget can stop this.
func TestQuadraticConcatenationIsRefusedByTheAllocationBudget(t *testing.T) {
	withFakeClock(t, 0)
	mustContain(t, runBody(t, "s = \"\"\nfor _i in range(200000):\n    s = s + \"0123456789abcdef\"\n"), "in one invocation")
}

// A loop that allocates nothing and calls no builtin must still be cancelled,
// from OnMaxSteps. The clock is fake, so the first checkpoint is over budget on
// any hardware.
func TestWallClockBudgetFiresInAPureLoop(t *testing.T) {
	withWallClock(t, 25*time.Millisecond)
	withFakeClock(t, time.Second)
	// Not `for _i in range(...)`: range checks the clock itself, so the test
	// would pass with the checkpoint removed. This body calls nothing.
	mustContain(t, runBody(t, "n = 0\nwhile True:\n    n = n\n"), "over the 25ms budget")
}

// CompileFile is synchronous at startup and in the reloader, so a slow
// top-level loop would hang either.
func TestWallClockBudgetBoundsTheCompileToo(t *testing.T) {
	withWallClock(t, 25*time.Millisecond)
	_, err := Compile([]byte("logs: |\n  _x = [i for i in range(1000000)]\n  def transform(batch): pass\n"))
	mustContain(t, err, "over the 25ms budget")
}

// At module level too, when each value on its own passes the per-value caps.
func TestAllocationBudgetBoundsTheCompileToo(t *testing.T) {
	_, err := Compile([]byte("logs: |\n  _x = [\"x\" * (1<<20) for i in range(200)]\n  def transform(batch): pass\n"))
	mustContain(t, err, "in one invocation")
}

func TestFastScriptIsUnaffected(t *testing.T) {
	withWallClock(t, time.Second)
	if err := runBody(t, "n = 0\nfor _i in range(10000):\n    n = n\n"); err != nil {
		t.Fatalf("a legal script was refused: %v", err)
	}
}

func TestStepBudgetStillBounds(t *testing.T) {
	// The clock is out of the way so that the step bound is what fires: steps
	// cost about 15 times more under -race.
	withWallClock(t, time.Minute)
	err := runBody(t, "n = 0\nwhile True:\n    n = n\n")
	mustContain(t, err, "step budget")
}

// Per-value caps cannot bound a loop that keeps building bounded values, so the
// invocation has a cumulative charge too.
func TestCumulativeAllocationBudget(t *testing.T) {
	err := runBody(t, "s = \"x\" * (1<<20)\nfor _i in range(1000):\n    _t = s + s\n")
	mustContain(t, err, "in one invocation")
}

// enumerate() and zip() build a tuple per element, so charging them like a
// plain list would let retained results pass the cumulative budget several
// times over.
func TestMaterialisedTuplesAreChargedAtWhatTheyBuild(t *testing.T) {
	for _, tc := range []struct{ name, call string }{
		{"enumerate", "enumerate(range(1<<20))"},
		{"zip", "zip(range(1<<20), range(1<<20))"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var err error
			grew, measured := allocatedBy(func() {
				err = runBody(t, "l = []\nfor _i in range(9):\n    l.append("+tc.call+")\n")
			})
			mustContain(t, err, "in one invocation")
			if measured && grew > 200<<20 {
				t.Fatalf("refused only after allocating %d MiB — each result must be charged what it built", grew>>20)
			}
		})
	}
	if got := evalToAttr(t, "for r in batch:\n    r.attributes[\"out\"] = str(len(zip([1, 2, 3], \"abc\".elems())) + len(enumerate(range(1000))))\n"); got != "1003" {
		t.Fatalf("got %q", got)
	}
}

// Threads are pooled, so a spend or a cancellation must not leak into the next
// batch.
func TestBudgetResetsBetweenInvocations(t *testing.T) {
	// Half the allocation budget per run: runs on one pooled thread trip the
	// cumulative cap unless it is reset.
	withWallClock(t, time.Minute) // the charge is the subject; the clock must not decide
	prog, err := Compile(logsScript(fmt.Sprintf("s = \"x\" * (1<<20)\nfor _i in range(%d):\n    _t = s + s\n", maxAllocBytes/(4<<20))))
	if err != nil {
		t.Fatal(err)
	}
	for i := range 3 {
		if _, err := prog.logs.runLogs(logsPayload("hello"), nil); err != nil {
			t.Fatalf("invocation %d: %v", i, err)
		}
	}
}

// Steps accumulate on a thread, so a pooled one must have its counter zeroed,
// or the per-invocation budget becomes a per-process quota.
func TestPooledThreadResetsItsStepCounter(t *testing.T) {
	withWallClock(t, time.Minute) // steps are the subject; the clock must not decide
	// About 2.1M steps each, so six runs on one thread exceed the 10M budget if
	// the counter carries over.
	prog, err := Compile(logsScript("n = 0\nfor _i in range(700000):\n    n = n\n"))
	if err != nil {
		t.Fatal(err)
	}
	for i := range 6 {
		if _, err := prog.logs.runLogs(logsPayload("hello"), nil); err != nil {
			t.Fatalf("invocation %d: %v", i, err)
		}
	}
}

// starlark-go's cancellation is a latch: without Uncancel, one runaway batch
// would fail every later batch on its thread.
func TestPooledThreadSurvivesACancellation(t *testing.T) {
	withWallClock(t, time.Minute) // the latch is the subject; the clock must not decide
	// One program, so the second batch gets the thread the first one's
	// cancellation latched. The script runs away only on a marked record.
	prog, err := Compile(logsScript("for r in batch:\n    if r.body == \"spin\":\n        n = 0\n        while True:\n            n = n\n    r.attributes[\"out\"] = \"done\"\n"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := prog.logs.runLogs(logsPayload("spin"), nil); err == nil {
		t.Fatal("the runaway batch was not stopped")
	} else if !strings.Contains(err.Error(), "step budget") {
		t.Fatalf("unexpected refusal: %v", err)
	}
	ld := logsPayload("hello")
	if _, err := prog.logs.runLogs(ld, nil); err != nil {
		t.Fatalf("the batch after a cancellation inherited it: %v", err)
	}
	if _, ok := ld.ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(0).Attributes().Get("out"); !ok {
		t.Fatal("the batch after a cancellation was not transformed at all")
	}
}

// Concurrent exports share one compiled program, so the budget must belong to
// the thread, or busy pipelines would share and race on one ceiling.
func TestConcurrentInvocationsHaveIndependentBudgets(t *testing.T) {
	// A third of the allocation budget each, so runs sharing one counter would
	// trip it.
	prog, err := Compile(logsScript(fmt.Sprintf("s = \"x\" * (1<<20)\nfor _i in range(%d):\n    _t = s + s\n", maxAllocBytes/(6<<20))))
	if err != nil {
		t.Fatal(err)
	}
	errs := make(chan error, 24)
	for range 8 {
		go func() {
			for range 3 {
				_, err := prog.logs.runLogs(logsPayload("hello"), nil)
				errs <- err
			}
		}()
	}
	for i := range 24 {
		if err := <-errs; err != nil {
			t.Fatalf("concurrent invocation %d: %v", i, err)
		}
	}
}

func withWallClock(t *testing.T, d time.Duration) {
	t.Helper()
	old := wallClock
	wallClock = d
	t.Cleanup(func() { wallClock = old })
}

// withFakeClock makes the budget's clock advance by step on every reading.
// budget.reset takes the first one, so with step above the budget the first
// check cancels. Package-global: nothing in this package may call t.Parallel.
func withFakeClock(t *testing.T, step time.Duration) {
	t.Helper()
	base := time.Unix(1_700_000_000, 0)
	var readings int64
	old := now
	now = func() time.Time {
		cur := base.Add(time.Duration(readings) * step)
		readings++
		return cur
	}
	t.Cleanup(func() { now = old })
}

// With Thread.Print unset, starlark-go writes print() to stderr: raw,
// unthrottled lines in the agent's own log stream, which the agent collects
// again.
func TestPrintGoesToTheThrottledScriptLog(t *testing.T) {
	var logged bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logged, nil)))
	t.Cleanup(func() { slog.SetDefault(old) })
	// The gate is per signal and process-wide, so a sibling test may have spent
	// it.
	scriptLogGates.logs = logdedupe.Throttle{}
	t.Cleanup(func() { scriptLogGates.logs = logdedupe.Throttle{} })

	r, wpipe, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	oldErr := os.Stderr
	os.Stderr = wpipe
	t.Cleanup(func() { os.Stderr = oldErr })

	if err := runBody(t, "for r in batch:\n    print(\"from-print\")\n"); err != nil {
		t.Fatal(err)
	}
	_ = wpipe.Close()
	var raw bytes.Buffer
	_, _ = raw.ReadFrom(r)
	if raw.Len() != 0 {
		t.Fatalf("print reached the raw stderr fallback: %q", raw.String())
	}
	if !strings.Contains(logged.String(), "from-print") {
		t.Fatalf("print did not reach the script log: %q", logged.String())
	}
	if !strings.Contains(logged.String(), "signal=logs") {
		t.Fatalf("the script log line lost its signal: %q", logged.String())
	}
}

// print() and log() share one throttle: the flood matters, not the spelling.
func TestPrintIsThrottledTogetherWithLog(t *testing.T) {
	var logged bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logged, nil)))
	t.Cleanup(func() { slog.SetDefault(old) })
	scriptLogGates.logs = logdedupe.Throttle{}
	t.Cleanup(func() { scriptLogGates.logs = logdedupe.Throttle{} })

	if err := runBody(t, "for _i in range(50):\n    print(\"p\")\n    log(\"l\")\n"); err != nil {
		t.Fatal(err)
	}
	if n := strings.Count(logged.String(), "transform script log"); n != 1 {
		t.Fatalf("100 script log calls in one second produced %d lines, want 1", n)
	}
	// print came first and took the gate, so the one line must be its.
	if !strings.Contains(logged.String(), "output=p") {
		t.Fatalf("the throttled line is not print's: %q", logged.String())
	}
}

// The compile-time thread must route print too: it runs module evaluation.
func TestCompileTimePrintIsAlsoRouted(t *testing.T) {
	var logged bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logged, nil)))
	t.Cleanup(func() { slog.SetDefault(old) })
	scriptLogGates.logs = logdedupe.Throttle{}
	t.Cleanup(func() { scriptLogGates.logs = logdedupe.Throttle{} })

	r, wpipe, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	oldErr := os.Stderr
	os.Stderr = wpipe
	t.Cleanup(func() { os.Stderr = oldErr })

	if _, err := Compile([]byte("logs: |\n  print(\"at-module-level\")\n  def transform(batch): pass\n")); err != nil {
		t.Fatal(err)
	}
	_ = wpipe.Close()
	var raw bytes.Buffer
	_, _ = raw.ReadFrom(r)
	if raw.Len() != 0 {
		t.Fatalf("a module-level print reached the raw stderr fallback: %q", raw.String())
	}
	if !strings.Contains(logged.String(), "at-module-level") {
		t.Fatalf("a module-level print did not reach the script log: %q", logged.String())
	}
}

// The script log is throttled in how often it writes, so it must also be
// clipped in how much: `log(r.body)` could write a whole body into the agent's
// own collected log. Every way out for script text is clipped: log(), print()
// and the error fail() raises.
func TestScriptTextInTheAgentLogIsClipped(t *testing.T) {
	var logged bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logged, nil)))
	t.Cleanup(func() { slog.SetDefault(old) })
	// The clip and its mark, plus slack for the text handler's quoting.
	const limit = maxScriptLogBytes + len("…") + len(`output=""`) + 16
	outputOf := func(t *testing.T) string {
		t.Helper()
		line := logged.String()
		i := strings.Index(line, "output=")
		if i < 0 {
			t.Fatalf("no output attribute in %q", line)
		}
		return strings.TrimRight(line[i:], "\n")
	}
	for _, body := range []string{
		`log("x" * (1<<20))`,
		`log(["x" * (1<<19)])`, // a render, not a string
		`print("x" * (1<<19), "y" * (1<<19))`,
		`print("a", "b", sep="-" * (1<<20))`,
	} {
		t.Run(body, func(t *testing.T) {
			logged.Reset()
			scriptLogGates.logs = logdedupe.Throttle{}
			t.Cleanup(func() { scriptLogGates.logs = logdedupe.Throttle{} })
			if err := runBody(t, "for r in batch:\n    "+body+"\n"); err != nil {
				t.Fatal(err)
			}
			out := outputOf(t)
			if len(out) > limit {
				t.Fatalf("the script log line carried %d bytes of script output, over the %d-byte clip", len(out), limit)
			}
			if !strings.Contains(out, "…") {
				t.Fatalf("a clipped line must say so: %q", out[:min(len(out), 64)])
			}
		})
	}
	logged.Reset()
	scriptLogGates.logs = logdedupe.Throttle{}
	if err := runBody(t, "for r in batch:\n    log(\"short\")\n"); err != nil {
		t.Fatal(err)
	}
	if out := outputOf(t); out != "output=short" {
		t.Fatalf("got %q", out)
	}

	t.Run("a runtime error", func(t *testing.T) {
		logged.Reset()
		runWarnGates.logs = logdedupe.Throttle{}
		err := runBody(t, "for r in batch:\n    fail(\"x\" * (1<<20))\n")
		if err == nil {
			t.Fatal("fail() must fail the run")
		}
		if n := len(err.Error()); n > maxScriptLogBytes+256 {
			t.Fatalf("the error handed to the producer is %d bytes — it lands in the producer's log and a sender's gRPC status", n)
		}
		if _, ok := errors.AsType[*starlark.EvalError](err); !ok {
			t.Fatal("the clipped error must still unwrap to the *starlark.EvalError (scriptPos reads the position from it)")
		}
		if !strings.Contains(logged.String(), "script=logs.star:") {
			t.Fatalf("the runtime Warn lost the script position: %q", logged.String()[:min(logged.Len(), 256)])
		}
		if n := logged.Len(); n > maxScriptLogBytes+1024 {
			t.Fatalf("the runtime Warn is %d bytes", n)
		}
	})
	t.Run("a hook error", func(t *testing.T) {
		logged.Reset()
		hookWarnGates.parse = logdedupe.Throttle{}
		w := hookWrapper(t, "parse: |\n  def parse(line):\n      fail(line * 64)\n")
		if _, ok := w.ParseLine(strings.Repeat("y", 1<<14)); ok {
			t.Fatal("a failing parse hook must leave the line unparsed")
		}
		if n := logged.Len(); n == 0 || n > maxScriptLogBytes+1024 {
			t.Fatalf("the hook Warn is %d bytes", n)
		}
	})
	t.Run("a module-level error", func(t *testing.T) {
		_, err := Compile([]byte("logs: |\n  fail(\"z\" * (1<<20))\n  def transform(batch): pass\n"))
		if err == nil {
			t.Fatal("a module-level fail() must fail the compile")
		}
		if n := len(err.Error()); n > maxScriptLogBytes+256 {
			t.Fatalf("the compile error (logged by the reloader) is %d bytes", n)
		}
	})
}

// allocatedBy reports how many bytes f allocated, and whether that means
// anything: under -race the detector's own bookkeeping swamps it. The cases
// differ by orders of magnitude, so a coarse ceiling is stable.
func allocatedBy(f func()) (uint64, bool) {
	if testrace.Enabled {
		f()
		return 0, false
	}
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	f()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc, true
}

// str() and repr() render their input, so an element count does not bound the
// result: `str([body] * 200)` is 200 copies of the body. The refusal must come
// before the render.
func TestRenderingMaterialisersRefuseBeforeTheyAllocate(t *testing.T) {
	for _, name := range []string{"str", "repr"} {
		t.Run(name, func(t *testing.T) {
			var err error
			grew, measured := allocatedBy(func() {
				err = runBody(t, fmt.Sprintf("s = \"x\" * (1<<20)\nl = [s] * 200\n_x = %s(l)\n", name))
			})
			mustContain(t, err, "limit for one value")
			// The operands are about 1 MiB; near 200 MiB the refusal came after
			// the render.
			if measured && grew > 64<<20 {
				t.Fatalf("refused only after allocating %d MiB — the bound must be predictive, not a charge", grew>>20)
			}
		})
	}
}

// Wrapping the operands one level deeper must not get past the projection.
func TestNestedRenderIsBoundedToo(t *testing.T) {
	mustContain(t, runBody(t, "s = \"x\" * (1<<20)\ninner = [s] * 32\nouter = [inner] * 32\n_x = str(outer)\n"), "limit for one value")
}

// The projection must terminate on a cyclic value; starlark renders the cycle
// as [...].
func TestRenderProjectionTerminatesOnACycle(t *testing.T) {
	if got := evalToAttr(t, "a = []\na.append(a)\nfor r in batch:\n    r.attributes[\"out\"] = str(a)\n"); got != "[[...]]" {
		t.Fatalf("str(cyclic list) = %q, want \"[[...]]\"", got)
	}
}

func TestOrdinaryRendersAreNotRefused(t *testing.T) {
	for _, tc := range []struct{ expr, want string }{
		{`str([1, 2, 3])`, "[1, 2, 3]"},
		{`str({"a": 1})`, `{"a": 1}`},
		{`repr("hi")`, `"hi"`},
		{`str(["x" * 1024] * 64)[:5]`, `["xxx`},
	} {
		if got := evalToAttr(t, "for r in batch:\n    r.attributes[\"out\"] = "+tc.expr+"\n"); got != tc.want {
			t.Errorf("%s = %q, want %q", tc.expr, got, tc.want)
		}
	}
}

// A builtin that ignores its *starlark.Thread escapes both the wall clock and
// the allocation budget.
func TestEveryBuiltinChecksTheWallClockOnEntry(t *testing.T) {
	withWallClock(t, 25*time.Millisecond)
	for _, tc := range []struct{ name, body string }{
		{"route", "for r in batch:\n    r.route(\"tenant-a\")\n"},
		{"emit_metric", "for r in batch:\n    r.emit_metric(\"m\", 1)\n"},
		{"log", "log(\"hello\")\n"},
		// Covered by the shared helper, so a regression there shows here too.
		{"re", "for r in batch:\n    r.attributes[\"m\"] = str(re.match(\"x\", r.body))\n"},
		{"range", "for _i in range(1):\n    pass\n"},
		{"str", "_x = str(1)\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			withFakeClock(t, time.Second)
			mustContain(t, runBody(t, tc.body), "over the 25ms budget")
		})
	}
}

// The labels dict is built by uncharged setitem and its non-string values are
// rendered, so it needs the same bound as str().
func TestEmitMetricLabelsAreCharged(t *testing.T) {
	mustContain(t, runBody(t,
		"s = \"x\" * (1<<20)\nl = [s] * 200\nfor r in batch:\n    r.emit_metric(\"m\", 1, {\"k\": l})\n"),
		"limit for one value")
}

// The projection's walk stops at the budget that is left, so its truncated
// figure passes the per-value check. emit_metric must then refuse on the budget
// before rendering, as str() and log() do.
func TestEmitMetricLabelIsProjectedAgainstTheBudgetLeft(t *testing.T) {
	// 120 MiB of the 128 MiB budget spent and kept alive, then a label that
	// renders about 100 MiB.
	const prelude = "pad = [\"x\" * (15<<20) for _i in range(8)]\nl = [\"y\" * (256<<10)] * 400\n"
	for _, tc := range []struct{ name, call string }{
		{"emit_metric", "for r in batch:\n    r.emit_metric(\"m\", 1, {\"k\": l})\n"},
		{"str", "_x = str(l)\n"},
		{"log", "log(l)\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			scriptLogGates.logs = logdedupe.Throttle{} // log() must reach its projection, not the throttle
			t.Cleanup(func() { scriptLogGates.logs = logdedupe.Throttle{} })
			var err error
			grew, measured := allocatedBy(func() { err = runBody(t, prelude+tc.call) })
			mustContain(t, err, "in one invocation")
			if measured && grew > 200<<20 {
				t.Fatalf("refused only after allocating %d MiB — the label was rendered before the budget was asked", grew>>20)
			}
		})
	}
}

// print() and fail() render their arguments as str() does, into the agent's log
// and into an error text, so they need the same projection. Module level
// matters most: it runs at every startup, before there is a last good program.
func TestPrintAndFailRendersAreProjected(t *testing.T) {
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(io.Discard, nil)))
	t.Cleanup(func() { slog.SetDefault(old) })
	for _, name := range []string{"print", "fail"} {
		for _, level := range []string{"transform()", "module level"} {
			t.Run(name+" at "+level, func(t *testing.T) {
				// Open the gate, or print() is suppressed before there is
				// anything to project.
				scriptLogGates.logs = logdedupe.Throttle{}
				t.Cleanup(func() { scriptLogGates.logs = logdedupe.Throttle{} })
				body := "s = \"x\" * (1<<20)\nl = [s] * 64\n" + name + "(\"prefix\", l)\n"
				var err error
				grew, measured := allocatedBy(func() {
					if level == "module level" {
						_, err = Compile([]byte("logs: |\n  " + strings.ReplaceAll(body, "\n", "\n  ") + "def transform(batch): pass\n"))
					} else {
						err = runBody(t, body)
					}
				})
				mustContain(t, err, "limit for one value")
				if measured && grew > 64<<20 {
					t.Fatalf("refused only after allocating %d MiB — the bound must be predictive", grew>>20)
				}
			})
		}
	}
	// Legal calls are unaffected: fail's text is the universe builtin's, byte
	// for byte.
	mustContain(t, runBody(t, "fail(\"boom\", [1, \"x\"], sep=\"|\")\n"), `fail: boom|[1, "x"]`)
	if err := runBody(t, "print(\"a\", [1], b\"z\", sep=\"-\")\n"); err != nil {
		t.Fatalf("an ordinary print was refused: %v", err)
	}
}

// The projection must follow a value all the way down, or a few extra brackets
// take an amplified list past every check. Past maxRenderDepth it refuses
// rather than guesses.
func TestDeeplyNestedRenderIsBounded(t *testing.T) {
	for _, call := range []string{"_x = str(x)\n", "_x = repr(x)\n", "log(x)\n", "for r in batch:\n    r.emit_metric(\"m\", 1, {\"k\": x})\n"} {
		t.Run(call, func(t *testing.T) {
			scriptLogGates.logs = logdedupe.Throttle{}
			t.Cleanup(func() { scriptLogGates.logs = logdedupe.Throttle{} })
			var err error
			grew, measured := allocatedBy(func() {
				err = runBody(t, "s = \"x\" * (1<<20)\nl = [s] * 100\nx = [[[[l]]]]\n"+call)
			})
			mustContain(t, err, "limit for one value")
			if measured && grew > 64<<20 {
				t.Fatalf("refused only after allocating %d MiB — the bound must be predictive", grew>>20)
			}
		})
	}
	// Past the depth ceiling the render is refused whatever the leaves hold;
	// below it a deep but small value renders.
	deep := func(n int) string {
		return fmt.Sprintf("x = 1\nfor _i in range(%d):\n    x = [x]\n", n)
	}
	mustContain(t, runBody(t, deep(maxRenderDepth+1)+"_x = str(x)\n"), "nests containers more than")
	if got := evalToAttr(t, deep(maxRenderDepth-1)+"for r in batch:\n    r.attributes[\"out\"] = str(len(str(x)))\n"); got != fmt.Sprint(2*(maxRenderDepth-1)+1) {
		t.Fatalf("a %d-deep one-element list rendered to %s bytes", maxRenderDepth-1, got)
	}
}

// A bignum must be projected as its decimal digits: rendering one is slow and
// happens inside a single step the wall clock cannot interrupt.
func TestBignumRenderIsProjected(t *testing.T) {
	var err error
	grew, measured := allocatedBy(func() {
		err = runBody(t, "a = 1 << 500\nfor _i in range(11):\n    a = a * a\n_x = str([a] * 64)\n")
	})
	mustContain(t, err, "limit for one value")
	if measured && grew > 64<<20 {
		t.Fatalf("refused only after allocating %d MiB", grew>>20)
	}
}

// repr() writes a control or invalid byte as \xNN, four bytes for one, so the
// projection must not charge len(s).
func TestReprOfEscapedBytesIsProjectedAtItsQuotedSize(t *testing.T) {
	mustContain(t, runBody(t, "for r in batch:\n    r.body = \"\\x01\" * (5<<20)\n    _x = repr(r.body)\n"), "limit for one value")
	// str() of a string is the string itself, so the same body is legal there.
	if err := runBody(t, "for r in batch:\n    r.body = \"\\x01\" * (5<<20)\n    _x = str(r.body)\n"); err != nil {
		t.Fatalf("str() of a 5 MiB string was refused: %v", err)
	}
}

// renderSize must agree exactly with the real render: below it an over-limit
// value gets through, above it a value that fits is refused. The exception is a
// bignum, whose digit count is a lower bound.
func TestRenderSizeIsExact(t *testing.T) {
	cyclic := starlark.NewList(nil)
	_ = cyclic.Append(cyclic)
	selfDict := starlark.NewDict(1)
	_ = selfDict.SetKey(starlark.String("me"), selfDict)
	set := new(starlark.Set)
	_ = set.Insert(starlark.MakeInt(1))
	_ = set.Insert(starlark.String("é\x00"))
	dict := starlark.NewDict(2)
	_ = dict.SetKey(starlark.String("k\"\\"), starlark.NewList([]starlark.Value{starlark.None, starlark.True}))
	_ = dict.SetKey(starlark.MakeInt(-7), starlark.Float(1e21))
	inner := starlark.NewList(nil)
	tupleCycle := starlark.Tuple{inner}
	_ = inner.Append(tupleCycle)
	values := []starlark.Value{
		starlark.None, starlark.True, starlark.False,
		starlark.MakeInt(0), starlark.MakeInt(-1), starlark.MakeInt64(math.MinInt64), starlark.MakeInt64(math.MaxInt64),
		starlark.Float(0), starlark.Float(-1.5), starlark.Float(3), starlark.Float(1e-7), starlark.Float(math.Inf(-1)), starlark.Float(math.NaN()),
		starlark.String(""), starlark.String("plain"), starlark.String("q\"b\\\a\b\f\n\r\t\v\x00\x1f\x7f"),
		starlark.String("\xff\xfe invalid"), starlark.String("ü€😀"), starlark.String("\u200b\u2028\U000e0001"),
		starlark.Bytes("\x00\xffab\"c"),
		starlark.NewList([]starlark.Value{starlark.String("a\n"), starlark.MakeInt(12), starlark.Tuple{starlark.String("t")}}),
		starlark.Tuple{}, starlark.Tuple{starlark.MakeInt(1)}, starlark.Tuple{starlark.MakeInt(1), starlark.None},
		cyclic, selfDict, set, new(starlark.Set), dict, starlark.NewDict(0), inner, tupleCycle,
		starlark.Universe["len"], &logRecord{},
	}
	for _, v := range values {
		want := len(v.String())
		if got, deep := renderSize(v, math.MaxInt64); deep || got != int64(want) {
			t.Errorf("renderSize(%s) = %d (tooDeep=%v), the render is %d bytes", v.String(), got, deep, want)
		}
		strV, err := starlark.Call(new(starlark.Thread), starlark.Universe["str"], starlark.Tuple{v}, nil)
		if err != nil {
			t.Fatal(err)
		}
		if got, _ := materialisedRenderSize("str", v, math.MaxInt64); got != int64(len(strV.(starlark.String))) {
			t.Errorf("str() projection of %s = %d, str() is %d bytes", v.String(), got, len(strV.(starlark.String)))
		}
	}
	for _, bits := range []uint{63, 64, 65, 100, 1000, 12345, 1 << 16} {
		for _, sign := range []int64{1, -1} {
			for _, delta := range []int64{-1, 0, 1} {
				x := starlark.MakeInt64(sign).Mul(starlark.MakeInt(1).Lsh(bits)).Add(starlark.MakeInt64(delta))
				real := int64(len(x.String()))
				if got := intRenderLen(x); got > real || got < real-1 {
					t.Errorf("intRenderLen(±2^%d%+d) = %d, the render is %d bytes", bits, delta, got, real)
				}
			}
		}
	}
}

// Only starlark's own containers render their elements. A host sequence or a
// range renders as its String(), so walking it would refuse a value that
// renders to a few bytes, and mint a view per point.
func TestHostSequencesRenderAsTheirOwnString(t *testing.T) {
	rng, err := starlark.Call(new(starlark.Thread), starlark.Universe["range"], starlark.Tuple{starlark.MakeInt(1 << 20)}, nil)
	if err != nil {
		t.Fatal(err)
	}
	m := pmetric.NewMetric()
	pts := m.SetEmptyGauge().DataPoints()
	for i := range 10000 {
		pts.AppendEmpty().SetIntValue(int64(i))
	}
	dp := &datapoints{m: m}
	spans := &sampleSpans{spans: make([]tailsample.Span, 1000)}
	views := []starlark.Value{
		rng, dp, spans,
		&logBatch{ld: logsPayload("hello")},
		&metricBatch{md: pmetric.NewMetrics()},
		&traceBatch{td: ptrace.NewTraces()},
		starlark.NewList([]starlark.Value{rng, dp, spans}),
	}
	for _, v := range views {
		if got, deep := renderSize(v, math.MaxInt64); deep || got != int64(len(v.String())) {
			t.Errorf("renderSize(%s) = %d (tooDeep=%v), the render is %d bytes", v.String(), got, deep, len(v.String()))
		}
	}
	// Measuring a view must not mint a view per point.
	if !testrace.Enabled {
		if allocs := testing.AllocsPerRun(20, func() { renderSize(dp, math.MaxInt64) }); allocs != 0 {
			t.Errorf("renderSize of a 10000-point datapoints view allocated %v times; it must not walk the points", allocs)
		}
	}
	// The same at the script level.
	if got := evalToAttr(t, "for r in batch:\n    r.attributes[\"out\"] = str(len(str([range(1<<20)] * 6)))\n"); got != fmt.Sprint(len("[]")+6*len("range(1048576)")+5*len(", ")) {
		t.Fatalf("str([range(1<<20)] * 6) rendered to %s bytes", got)
	}
}
