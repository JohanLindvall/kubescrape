// SPDX-License-Identifier: MIT

package transform

// What these pin: a transforms file is an operator-edited ConfigMap, and
// before limits.go/rewrite.go one line of it — `_hog = list(range(1<<26))` —
// OOM-killed a whole agent fleet within ~75s of one kubectl apply and then
// CrashLooped it, because the step limit counts bytecode instructions and that
// line is eleven of them. Every case below is a shape that was measured to
// spend megabytes-to-gigabytes, or minutes, against a budget it barely
// touched.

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
)

// logsScript wraps a transform() body as the transforms file's logs: section.
func logsScript(body string) []byte {
	var b strings.Builder
	b.WriteString("logs: |\n  def transform(batch):\n")
	for line := range strings.SplitSeq(strings.TrimRight(body, "\n"), "\n") {
		b.WriteString("      " + line + "\n")
	}
	return []byte(b.String())
}

// runBody compiles a transform() body and runs it over a one-record batch,
// reporting whichever of the two stages failed.
func runBody(t *testing.T, body string) error {
	t.Helper()
	prog, err := Compile(logsScript(body))
	if err != nil {
		return err
	}
	_, err = prog.logs.runLogs(logsPayload("hello"), nil)
	return err
}

// evalToAttr runs `expr` and returns str(expr) as the script saw it, so a
// semantics case can assert on a VALUE rather than on the absence of an error.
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
		// Clipped: the failure this file guards against is an error text the
		// size of an amplified render, and printing it whole buries the log.
		if len(msg) > 1024 {
			msg = fmt.Sprintf("%s…(%d bytes)", msg[:1024], len(msg))
		}
		t.Fatalf("error %q does not mention %q", msg, want)
	}
}

// --- the incident, and the promise it broke ---

// The exact ConfigMap line that killed the fleet, plus its siblings: each is a
// handful of interpreter steps and hundreds of megabytes to gigabytes. They
// run at MODULE level, which is the CrashLoop half — CompileFile re-evaluates
// the module at every startup, so a process that dies here dies before there
// is a last-good program to fall back to.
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

// Doubling: 74 steps to 2 GiB, so the step budget never notices. The refusal
// must name the string limit, since "concatenate less" is the operator's fix.
func TestStringDoublingIsBounded(t *testing.T) {
	err := runBody(t, "s = \"x\"\nfor _i in range(64):\n    s = s + s\n")
	mustContain(t, err, "byte limit")
	mustContain(t, err, "+ would build")
}

// The reload guarantee the incident disproved: a hog in a NEW file must leave
// the last good program running, exactly like a syntax error, instead of
// taking the process with it.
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
	waitFor(t, "the hog edit to be read and rejected", func() bool { return failed.Value() > before })
	cancel()
	<-done
	if got, want := w.Active().Hash, contentHash([]byte(good)); got != want {
		t.Fatalf("hog edit displaced the last good program: active %s, want %s", got, want)
	}
}

// --- the bounded builtins ---

// The shadowing is the whole mechanism (name resolution consults predeclared
// before the universe), so it gets a direct proof rather than an inference
// from a refusal: every wrapper must be what the script's call reaches, and
// every wrapped name must still EXIST in the universe — a starlark-go upgrade
// that renamed one would otherwise silently un-shadow it.
func TestBoundedBuiltinsShadowTheUniverse(t *testing.T) {
	pre := predeclared("logs")
	// print and fail are not materialisers but render exactly like str() —
	// into a log line and an error text — so they are shadowed the same way.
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
	// And the wrapper really is what runs: a bounded call still WORKS (the
	// delegation is intact) while the over-limit one is refused by name.
	if got := evalToAttr(t, "for r in batch:\n    r.attributes[\"out\"] = str(list(range(3)))\n"); got != "[0, 1, 2]" {
		t.Fatalf("bounded list(range(3)) = %s; the wrapper broke delegation", got)
	}
}

// Each materialising builtin at its limit and one past it. range is the choke
// point — it is the universe's one lazy unbounded source — so the over-limit
// cases go through it, which is also the shape an operator actually writes.
func TestBoundedBuiltinsAtAndOverTheLimit(t *testing.T) {
	for _, name := range materialisers {
		call := name + "(range(%d))"
		switch name {
		case "dict", "bytes":
			// dict() wants pairs and bytes() wants ints in 0..255: neither
			// takes a bare range, so they are exercised through a list.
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

// range() itself: at the cap it is a legal (lazy, allocation-free) value, one
// past it names the range rather than whatever would have materialised it.
func TestRangeIsCappedAtItsLength(t *testing.T) {
	if err := runBody(t, fmt.Sprintf("_r = range(%d)\n", maxSeqElems)); err != nil {
		t.Fatalf("range at the cap was refused: %v", err)
	}
	err := runBody(t, fmt.Sprintf("_r = range(%d)\n", maxSeqElems+1))
	mustContain(t, err, "range of 1048577 values")
	// A three-argument range is bounded by its LENGTH, not by its bounds.
	if err := runBody(t, "_r = range(0, 1<<40, 1<<30)\n"); err != nil {
		t.Fatalf("a long-but-short-strided range was refused: %v", err)
	}
}

// --- the bounded operators ---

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

// The augmented forms are the natural way to write the doubling loop, so they
// are bounded too — and `+=` on a list must stay an in-place EXTEND, which is
// what a naive `x = x + y` rewrite would have silently changed.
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
	// A field and an index target are bounded through the same guards, and
	// they are ordinary scripts rather than a refusal — see augassign_test.go
	// for the whole class, including the shapes duplication cannot express.
	t.Run("bounded-on-a-field-or-index-target", func(t *testing.T) {
		mustContain(t, runBody(t, "d = {\"k\": [0]}\nfor _i in range(64):\n    d[\"k\"] *= 2\n"), "element limit")
		mustContain(t, runBody(t, "for r in batch:\n    for _i in range(64):\n        r.body += r.body\n"), "byte limit")
	})
}

// Delegating to starlark.Binary is what keeps the rewrite invisible: the
// values, the types and the library's own error text all have to survive it.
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
	// An unsupported operand pair still reports the library's own message.
	mustContain(t, runBody(t, "_x = \"a\" * \"b\"\n"), "unknown binary op: string * string")
}

// --- the rewriter's coverage ---

// The rewriter enumerates the node types that hold operands, and a forgotten
// one would leave that position unbounded with no symptom until a script used
// it. verifyRewritten is the fail-closed oracle (it walks with the library's
// own exhaustive visitor), so the coverage test is: for an operator in every
// syntactic position, the snippet must contain one BEFORE the rewrite — which
// is what keeps a case from passing vacuously — and none after.
func TestRewriteReachesEveryOperandPosition(t *testing.T) {
	positions := []struct{ name, src string }{
		{"expr-stmt", "def f():\n  [0] * 2\n"},
		{"if-cond", "def f():\n  if 1 * 2:\n    pass\n"},
		{"assign-rhs", "x = 1 * 2\n"},
		{"augmented", "def f(n):\n  n *= 2\n  n += 1\n  return n\n"},
		{"augmented-field", "def f(o):\n  o.f *= 2\n  o.f += 1\n"},
		{"augmented-index", "def f(d, k):\n  d[k] *= 2\n  d[k] += 1\n"},
		// The target itself holds an operator, so the DUPLICATED read has to be
		// rewritten too — verifyRewritten walks both copies.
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

// The guard names cannot be script-visible AS NAMES (a global of one resolves
// before the predeclared guard and would redefine every operator in the file),
// and an Ident that cannot bind — an attribute, a keyword-argument label — must
// not be refused for merely being spelled that way. Both halves live in
// augassign_test.go's TestGuardNamesAreReservedForEveryBindingForm and
// TestGuardNameInAnAttributeOrKeywordIsNotRefused, which is where the rest of
// the rewriter's refusals are pinned.

// --- wall clock, steps, cumulative allocation ---

// The measured pathology: `s = s + "0123456789abcdef"` is O(n) per step, so
// 200,000 iterations took 1m51.8s while spending 20% of the step budget, and
// through the real seam it held Wrapper.ExportLogs for 31.3s — before the
// cumulative allocation budget existed. That budget now refuses the same loop
// on its own (within ~4,000 iterations), so this test no longer uses it: it
// raced a real 25ms clock against the allocation budget, passed only while the
// allocation refusal took longer than 25ms, and failed with the allocation
// message on hardware a few times faster — the machine-dependent bet
// TestWallClockBudgetFiresInAPureLoop's comment already rejects.
//
// So the clock is fake, and the body reaches the budget through the binary-op
// guard: `n + 1` on ints goes through guardBinary, whose overtime check on
// entry is what this pins (the sibling's `n = n` calls nothing, so it pins
// OnMaxSteps). A `while`, because range() would fire its own check first.
func TestWallClockBudgetFires(t *testing.T) {
	withWallClock(t, 25*time.Millisecond)
	withFakeClock(t, time.Second)
	mustContain(t, runBody(t, "n = 0\nwhile True:\n    n = n + 1\n"), "over the 25ms budget")
}

// ...and the concatenation loop the clock was once the only bound on is now
// refused by the allocation budget, whatever the hardware: with a clock that
// never advances, the only thing that can stop it is the budget.
func TestQuadraticConcatenationIsRefusedByTheAllocationBudget(t *testing.T) {
	withFakeClock(t, 0)
	mustContain(t, runBody(t, "s = \"\"\nfor _i in range(200000):\n    s = s + \"0123456789abcdef\"\n"), "in one invocation")
}

// The checkpoint has to fire from inside a tight loop that allocates nothing
// at all, i.e. from OnMaxSteps rather than from a guard.
//
// The clock is FAKE here, and that is the point. This test used to run a
// 1,000,000-iteration loop against a lowered 25ms budget and assert the budget
// won that race — which is a claim about the machine, not about this package.
// It failed on fast hardware ("no error": the loop finished inside 25ms),
// passed on slow, and flapped under load. With a clock that jumps a second per
// reading, the first checkpoint the loop reaches is unambiguously over budget
// on any hardware, and what is being asserted is the thing the test is named
// for: that a loop touching no builtin and allocating nothing still gets
// cancelled, i.e. that OnMaxSteps consults the clock.
func TestWallClockBudgetFiresInAPureLoop(t *testing.T) {
	withWallClock(t, 25*time.Millisecond)
	withFakeClock(t, time.Second)
	// A `while` loop, NOT `for _i in range(...)`: range is a guarded builtin,
	// so its own overtime check would fire before the loop body ever ran and
	// the test would pass with the checkpoint entirely removed. This body calls
	// nothing, so OnMaxSteps is the only thing that can cancel it — which is
	// what the test is for. If the checkpoint stops consulting the clock, the
	// loop runs to the STEP budget and the assertion fails on the message.
	mustContain(t, runBody(t, "n = 0\nwhile True:\n    n = n\n"), "over the 25ms budget")
}

// The MODULE evaluation is on the same clock: CompileFile is synchronous in
// the agent's startup and in the reloader, so a slow top-level loop hangs the
// process before it serves anything (or wedges the reload goroutine, which is
// the other half of the keep-the-last-good-program promise).
func TestWallClockBudgetBoundsTheCompileToo(t *testing.T) {
	withWallClock(t, 25*time.Millisecond)
	_, err := Compile([]byte("logs: |\n  _x = [i for i in range(1000000)]\n  def transform(batch): pass\n"))
	mustContain(t, err, "over the 25ms budget")
}

// The cumulative charge covers module level too: this is the incident's exact
// shape once each individual value is small enough to pass the per-value caps.
func TestAllocationBudgetBoundsTheCompileToo(t *testing.T) {
	_, err := Compile([]byte("logs: |\n  _x = [\"x\" * (1<<20) for i in range(200)]\n  def transform(batch): pass\n"))
	mustContain(t, err, "in one invocation")
}

// A script that finishes inside its budget must not be disturbed by the
// checkpoint machinery.
func TestFastScriptIsUnaffected(t *testing.T) {
	withWallClock(t, time.Second)
	if err := runBody(t, "n = 0\nfor _i in range(10000):\n    n = n\n"); err != nil {
		t.Fatalf("a legal script was refused: %v", err)
	}
}

// The step budget is still a budget: an unbounded loop that never allocates
// and finishes each step instantly ends on steps, not on the clock.
func TestStepBudgetStillBounds(t *testing.T) {
	// The clock is raised out of the way so the STEP bound is unambiguously
	// what fires: under -race an interpreter step costs ~15x more, and the
	// default budget would otherwise stop this on time instead.
	withWallClock(t, time.Minute)
	err := runBody(t, "n = 0\nwhile True:\n    n = n\n")
	mustContain(t, err, "step budget")
}

// Per-value caps cannot bound a loop that keeps building bounded values, so
// the invocation carries a cumulative charge as well.
func TestCumulativeAllocationBudget(t *testing.T) {
	err := runBody(t, "s = \"x\" * (1<<20)\nfor _i in range(1000):\n    _t = s + s\n")
	mustContain(t, err, "in one invocation")
}

// enumerate() and zip() BUILD a tuple per element — a list word, the tuple's
// slots and a boxed slice header, ~72 bytes an element for enumerate — and
// were charged as a plain list's 16. Retained results walked straight past the
// cumulative budget: nine million-element enumerates allocated ~650 MiB before
// the charge caught up, against a 128 MiB budget a plain list() loop cannot get
// past.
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
	// An ordinary one still passes.
	if got := evalToAttr(t, "for r in batch:\n    r.attributes[\"out\"] = str(len(zip([1, 2, 3], \"abc\".elems())) + len(enumerate(range(1000))))\n"); got != "1003" {
		t.Fatalf("got %q", got)
	}
}

// The budget is per INVOCATION, and threads are pooled: a spend (or a
// cancellation) must not leak into the next batch.
func TestBudgetResetsBetweenInvocations(t *testing.T) {
	// Half the allocation budget per run, so two runs on one pooled thread
	// would trip the cumulative cap if it were not reset. No wall-clock
	// override here: this is about the CHARGE, and a lowered clock would make
	// the case fail for the other reason on a loaded machine.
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

// Steps accumulate on a thread for its lifetime, so a pooled one has to have
// its counter zeroed: otherwise the Nth batch inherits N-1 batches' steps and
// the per-invocation budget silently becomes a per-PROCESS quota that fails
// every export once it runs out.
func TestPooledThreadResetsItsStepCounter(t *testing.T) {
	withWallClock(t, time.Minute) // steps are the subject; the clock must not decide
	// ~2.1M steps per invocation, so six of them on one pooled thread are over
	// the 10M budget if the counter carries over.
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

// A thread whose invocation was CANCELLED goes back in the pool, and
// starlark-go's cancellation is a latch: without the Uncancel on the way out
// of the pool, one runaway batch would fail every later batch on that thread
// with a stale reason.
func TestPooledThreadSurvivesACancellation(t *testing.T) {
	withWallClock(t, time.Minute) // the latch is the subject; the clock must not decide
	// ONE program, so the second batch is served by the very thread the first
	// one's cancellation latched. A script that only runs away on a marked
	// record is what makes the second batch's success meaningful.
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

// One compiled program serves every concurrent export, and the guards it was
// compiled with are shared by all of them: the budget has to be the THREAD's,
// or two busy pipelines would spend one ceiling between them (and race on it —
// this is a -race case as much as a semantic one).
func TestConcurrentInvocationsHaveIndependentBudgets(t *testing.T) {
	// A third of the allocation budget per invocation: three concurrent runs
	// sharing one counter would trip it, three independent ones cannot.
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

// withFakeClock replaces the budget's clock with one that advances by step on
// every reading. budget.reset takes the first reading, so the FIRST overtime
// check a script reaches already sees one full step of elapsed time — set step
// above the budget and the first checkpoint cancels, deterministically.
//
// Package-global like withWallClock, which is safe here because nothing in this
// package calls t.Parallel.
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

// --- print ---

// print() is in the universe, reachable from every script, and with
// Thread.Print unset starlark-go writes it with fmt.Fprintln(os.Stderr):
// unstructured, unthrottled lines injected raw into the agent's own log stream
// — which the agent then collects, the feedback loop log()'s throttle exists
// to prevent. One in-cluster minute measured 68 such lines against 17 throttled
// log() ones.
func TestPrintGoesToTheThrottledScriptLog(t *testing.T) {
	var logged bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logged, nil)))
	t.Cleanup(func() { slog.SetDefault(old) })
	// The 1/s gate is per SIGNAL and process-wide, so a sibling test that
	// logged within the last second would otherwise swallow this line.
	scriptLogGates.logs = logdedupe.Throttle{}
	t.Cleanup(func() { scriptLogGates.logs = logdedupe.Throttle{} })

	// Capture anything that reaches the raw stderr fallback.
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

// print() and log() share ONE throttle: the flood is what matters, not which
// spelling produced it.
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
	// And that one line is the PRINT — it came first and took the gate. With
	// print on its own path, log()'s line would be the only one here and the
	// prints would be 50 unthrottled lines somewhere else.
	if !strings.Contains(logged.String(), "output=p") {
		t.Fatalf("the throttled line is not print's: %q", logged.String())
	}
}

// Every thread this package creates carries Print: the compile-time one is the
// one that would otherwise print during module evaluation, on a path with no
// export goroutine to attribute it to.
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

// The script log is throttled in how OFTEN it writes and — until this — not in
// how MUCH: `log(r.body)` wrote the whole body, up to the 16 MiB ingest cap,
// once a second per signal, into the agent's own log stream (collected, and
// rotated by the kubelet at 10Mi). Every door a script's text leaves through —
// log(), print(), and the error a fail() raises, which reaches the runtime
// Warn, the hook Warn and the producer's own failure line — is clipped.
func TestScriptTextInTheAgentLogIsClipped(t *testing.T) {
	var logged bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logged, nil)))
	t.Cleanup(func() { slog.SetDefault(old) })
	// The clip plus its mark, and slack for the handler's own quoting (a
	// rendered list carries `"`, which the text handler escapes).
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
	// Short output is untouched.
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

// --- the bound has to bind BEFORE the allocation ---

// allocatedBy runs f and reports how many bytes it allocated, and whether that
// figure means anything. The gap these cases are about is three orders of
// magnitude wide (a few MiB against gigabytes), so a coarse ceiling is a stable
// assertion rather than a machine-dependent one — but under -race the
// detector's own bookkeeping swamps it (the findall case measured 1,592 MiB
// against a 128 MiB ceiling), so there the REFUSAL is still asserted and only
// the size claim is skipped.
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

// str() and repr() RENDER their input, so the element-COUNT check the other
// materialisers rely on is not a bound on their result: `str([body] * 200)` is
// a legal 200-element sequence built from two individually legal values, and
// it renders to 200 copies of the body. The after-the-fact charge could only
// refuse it once the string existed — measured at 1.57 GiB allocated before
// the refusal fired, which is exactly the OOM this layer exists to prevent.
func TestRenderingMaterialisersRefuseBeforeTheyAllocate(t *testing.T) {
	for _, name := range []string{"str", "repr"} {
		t.Run(name, func(t *testing.T) {
			var err error
			grew, measured := allocatedBy(func() {
				err = runBody(t, fmt.Sprintf("s = \"x\" * (1<<20)\nl = [s] * 200\n_x = %s(l)\n", name))
			})
			mustContain(t, err, "limit for one value")
			// The operands themselves are ~1 MiB; anything near the ~200 MiB
			// result means the refusal came after the render.
			if measured && grew > 64<<20 {
				t.Fatalf("refused only after allocating %d MiB — the bound must be predictive, not a charge", grew>>20)
			}
		})
	}
}

// The projection walks nested containers, so wrapping the same operands one
// level deeper is not a way past it.
func TestNestedRenderIsBoundedToo(t *testing.T) {
	mustContain(t, runBody(t, "s = \"x\" * (1<<20)\ninner = [s] * 32\nouter = [inner] * 32\n_x = str(outer)\n"), "limit for one value")
}

// A cyclic value has no size at all; the projection must terminate on it
// rather than recurse, and the render itself still works (starlark prints the
// cycle as [...]).
func TestRenderProjectionTerminatesOnACycle(t *testing.T) {
	if got := evalToAttr(t, "a = []\na.append(a)\nfor r in batch:\n    r.attributes[\"out\"] = str(a)\n"); got != "[[...]]" {
		t.Fatalf("str(cyclic list) = %q, want \"[[...]]\"", got)
	}
}

// ...and the bound must not refuse the renders a real script does.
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

// --- the wall clock is EVERY builtin's, not most of them ---

// limits.go promises the wall clock is "checked between interpreter steps via
// OnMaxSteps and on entry to every builtin this package defines, because a
// script can spend minutes inside a handful of O(n) steps". Three verbs broke
// it by discarding the *starlark.Thread in their signature, which also put
// them out of reach of the allocation budget — and the next verb written
// beside them would have inherited the omission by copying the shape.
func TestEveryBuiltinChecksTheWallClockOnEntry(t *testing.T) {
	withWallClock(t, 25*time.Millisecond)
	for _, tc := range []struct{ name, body string }{
		{"route", "for r in batch:\n    r.route(\"tenant-a\")\n"},
		{"emit_metric", "for r in batch:\n    r.emit_metric(\"m\", 1)\n"},
		{"log", "log(\"hello\")\n"},
		// The already-covered ones, so a regression in the shared helper is
		// caught by the same test as a regression in one verb.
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

// emit_metric's labels are the one script-built value that reached a Go
// allocation with no bound at all: the dict is built by uncharged setitem, and
// a non-string value is RENDERED, which is str()'s amplifier under another
// name.
func TestEmitMetricLabelsAreCharged(t *testing.T) {
	mustContain(t, runBody(t,
		"s = \"x\" * (1<<20)\nl = [s] * 200\nfor r in batch:\n    r.emit_metric(\"m\", 1, {\"k\": l})\n"),
		"limit for one value")
}

// A label rendered once less than a per-value limit of the invocation budget
// is left must be projected against what IS left before it is built. The walk
// stops at that ceiling, so its truncated figure passes the per-value check;
// str() and log() then refuse on the budget, and emit_metric used to render
// first and refuse afterwards — measured at 923 MiB allocated for a label the
// other two refused after 120.
func TestEmitMetricLabelIsProjectedAgainstTheBudgetLeft(t *testing.T) {
	// 120 MiB of the 128 MiB budget spent and kept alive, then a label that
	// renders ~100 MiB.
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

// print() and fail() render their arguments exactly as str() does — print into
// the agent's own (collected) log stream, fail into an error text that is then
// wrapped and logged — and neither was shadowed, so `print([body] * 64)` built
// and logged a 64 MiB line and `fail(l)` a 40 MiB error while str() of the same
// value was refused after a megabyte. Module level matters most: Compile runs
// it at every startup and every reload, before there is a last-good program.
func TestPrintAndFailRendersAreProjected(t *testing.T) {
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(io.Discard, nil)))
	t.Cleanup(func() { slog.SetDefault(old) })
	for _, name := range []string{"print", "fail"} {
		for _, level := range []string{"transform()", "module level"} {
			t.Run(name+" at "+level, func(t *testing.T) {
				// The gate must be open, or print() suppresses the call
				// before there is anything to project.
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
	// The shadows change nothing a legal call sees: fail's text is the
	// universe builtin's, byte for byte, and print still reaches the log.
	mustContain(t, runBody(t, "fail(\"boom\", [1, \"x\"], sep=\"|\")\n"), `fail: boom|[1, "x"]`)
	if err := runBody(t, "print(\"a\", [1], b\"z\", sep=\"-\")\n"); err != nil {
		t.Fatalf("an ordinary print was refused: %v", err)
	}
}

// The projection has to follow a value all the way down. It used to stop at
// depth 4 and charge everything below a byte, so wrapping an amplified list in
// four brackets took it past every predictive check: str() allocated ~1.5 GiB
// before the after-the-fact charge fired, and log() of the same value was never
// refused at all. Past maxRenderDepth it now refuses rather than guesses.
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
	// Past the depth ceiling the render is refused, whatever the leaves hold;
	// below it, a deep but small value renders as usual.
	deep := func(n int) string {
		return fmt.Sprintf("x = 1\nfor _i in range(%d):\n    x = [x]\n", n)
	}
	mustContain(t, runBody(t, deep(maxRenderDepth+1)+"_x = str(x)\n"), "nests containers more than")
	if got := evalToAttr(t, deep(maxRenderDepth-1)+"for r in batch:\n    r.attributes[\"out\"] = str(len(str(x)))\n"); got != fmt.Sprint(2*(maxRenderDepth-1)+1) {
		t.Fatalf("a %d-deep one-element list rendered to %s bytes", maxRenderDepth-1, got)
	}
}

// A bignum renders as its decimal digits, not as one byte: 64 references to
// one ~1M-bit integer render ~20 MB, over the per-value limit, and used to be
// projected at 64 bytes and rendered in full — seconds of decimal conversion
// inside ONE interpreter step, past the wall clock that cannot interrupt it.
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

// repr() quotes a string, writing a control or invalid byte as \xNN — four
// bytes for one — so a projection charging len(s) let repr() of a 5 MiB body
// of control bytes build 20 MiB past a 16 MiB per-value limit.
func TestReprOfEscapedBytesIsProjectedAtItsQuotedSize(t *testing.T) {
	mustContain(t, runBody(t, "for r in batch:\n    r.body = \"\\x01\" * (5<<20)\n    _x = repr(r.body)\n"), "limit for one value")
	// str() of a string is the string itself, so the same body is legal there.
	if err := runBody(t, "for r in batch:\n    r.body = \"\\x01\" * (5<<20)\n    _x = str(r.body)\n"); err != nil {
		t.Fatalf("str() of a 5 MiB string was refused: %v", err)
	}
}

// renderSize mirrors writeValue case for case, so it must agree with the real
// render EXACTLY — never below it (a refusal that lets an over-limit value
// through) and never above it (a refusal of a value that fits). The one
// deliberate exception is a bignum, whose digit count is a lower bound.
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
	// A bignum's projection is a LOWER bound, and a tight one.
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

// A host view that is a Sequence — a metric's datapoints, a sampled trace's
// spans — or starlark's own range renders as its String(), a constant name or
// `range(n)`, never as its elements. A walk over "every Sequence/Indexable"
// projected datapoints of 1000 points at 3002 bytes where the render is
// "datapoints", minted a view per point to do it, and refused
// `str([range(1<<20)] * 6)` as an 18 MB string when it renders to ~100 bytes.
// Only starlark's own containers are walked; everything else is measured by
// the String() writeValue itself calls.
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
	// Measuring a view must not walk it: no per-point view is minted.
	if !testrace.Enabled {
		if allocs := testing.AllocsPerRun(20, func() { renderSize(dp, math.MaxInt64) }); allocs != 0 {
			t.Errorf("renderSize of a 10000-point datapoints view allocated %v times; it must not walk the points", allocs)
		}
	}
	// And at the script level, the render the old walk refused.
	if got := evalToAttr(t, "for r in batch:\n    r.attributes[\"out\"] = str(len(str([range(1<<20)] * 6)))\n"); got != fmt.Sprint(len("[]")+6*len("range(1048576)")+5*len(", ")) {
		t.Fatalf("str([range(1<<20)] * 6) rendered to %s bytes", got)
	}
}
