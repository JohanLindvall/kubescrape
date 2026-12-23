// SPDX-License-Identifier: MIT

package transform

import (
	"fmt"
	"testing"
	"time"

	"go.starlark.net/starlark"
)

// The cost of a zip row grows with its columns, so each argument being within
// the element limit says nothing about the result.
func TestZipAndEnumerateRefuseBeforeTheyAllocate(t *testing.T) {
	for _, tc := range []struct{ name, body string }{
		{"zip", "_x = zip(*([range(1<<20)] * 16))\n"},
		// Appending "" is charged but copies nothing, so it spends the budget for free.
		{"enumerate", "s = \"x\" * (16<<20)\n_t = [s + \"\" for _i in range(5)]\n_x = enumerate(range(1<<20))\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var err error
			grew, measured := allocatedBy(func() { err = runBody(t, tc.body) })
			mustContain(t, err, "in one invocation")
			if measured && grew > 40<<20 {
				t.Fatalf("refused only after allocating %d MiB", grew>>20)
			}
		})
	}
}

// A source without a length gives the element check nothing to read, so the
// walk itself has to stop.
func TestSourcesWithoutALengthStopAtTheElementLimit(t *testing.T) {
	sources := map[string]string{
		"codepoints":     `("x" * %d).codepoints()`,
		"codepoint_ords": `("x" * %d).codepoint_ords()`,
		"bytes.elems":    `bytes("x" * %d).elems()`,
	}
	calls := map[string]string{
		"list": "list(%s)", "tuple": "tuple(%s)", "sorted": "sorted(%s)", "reversed": "reversed(%s)",
		"zip": "zip(%s)", "enumerate": "enumerate(%s)", "sorted by keyword": "sorted(iterable=%s)",
	}
	for srcName, src := range sources {
		for callName, call := range calls {
			t.Run(callName+"/"+srcName, func(t *testing.T) {
				withWallClock(t, time.Minute) // the element limit is the subject
				var err error
				body := "_x = " + fmt.Sprintf(call, fmt.Sprintf(src, 4<<20)) + "\n"
				grew, measured := allocatedBy(func() { err = runBody(t, body) })
				mustContain(t, err, "element limit")
				if measured && grew > 200<<20 {
					t.Fatalf("refused only after allocating %d MiB", grew>>20)
				}
			})
		}
	}
}

// Many columns reach the allocation budget long before the element limit.
func TestZipOfSourcesWithoutALengthStopsAtTheBudget(t *testing.T) {
	var err error
	grew, measured := allocatedBy(func() {
		err = runBody(t, "s = \"x\" * (1<<20)\n_x = zip(*[s.codepoint_ords() for _i in range(64)])\n")
	})
	mustContain(t, err, "in one invocation")
	if measured && grew > 200<<20 {
		t.Fatalf("refused only after allocating %d MiB", grew>>20)
	}
}

func TestSourcesWithoutALengthWithinTheLimitsAreUnchanged(t *testing.T) {
	for _, tc := range []struct{ expr, want string }{
		{`list("abc".codepoints())`, `["a", "b", "c"]`},
		{`tuple("abc".codepoint_ords())`, `(97, 98, 99)`},
		{`sorted("cab".codepoints(), reverse=True)`, `["c", "b", "a"]`},
		{`sorted(iterable="cab".codepoints())`, `["a", "b", "c"]`},
		{`reversed("abc".codepoints())`, `["c", "b", "a"]`},
		{`enumerate(b"ab".elems(), 5)`, `[(5, 97), (6, 98)]`},
		{`zip("abc".codepoints(), [1, 2])`, `[("a", 1), ("b", 2)]`},
		{`list("".codepoints())`, `[]`},
		{`str("ab".codepoints())`, `"ab".codepoints()`},
		{`len(set(("x" * (2<<20)).codepoints()))`, `1`},
		// The rows are what is limited, not the longest column.
		{`len(zip(("x" * (2<<20)).codepoint_ords(), range(1000)))`, `1000`},
		{fmt.Sprintf(`len(list(("x" * %d).codepoint_ords()))`, maxSeqElems), "1048576"},
	} {
		if got := evalToAttr(t, "for r in batch:\n    r.attributes[\"out\"] = str("+tc.expr+")\n"); got != tc.want {
			t.Errorf("%s = %q, want %q", tc.expr, got, tc.want)
		}
	}
	mustContain(t, runBody(t, "_x = zip(\"a\".codepoints(), 5)\n"), "zip: argument #2 is not iterable: int")
}

// longSequence stands in for a host sequence, the only kind that can hold more
// than the element limit.
type longSequence struct{ starlark.Sequence }

func (longSequence) Len() int { return maxSeqElems + 1 }

func TestOverLongSequenceIsRefusedByKeywordToo(t *testing.T) {
	src := longSequence{starlark.NewList(nil)}
	sorted := boundedMaterialiser("sorted")
	_, err := starlark.Call(&starlark.Thread{}, sorted, starlark.Tuple{src}, nil)
	mustContain(t, err, "1048577 elements")
	_, err = starlark.Call(&starlark.Thread{}, sorted, nil, []starlark.Tuple{{starlark.String("iterable"), src}})
	mustContain(t, err, "1048577 elements")
}
