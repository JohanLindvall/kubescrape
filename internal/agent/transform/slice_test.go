// SPDX-License-Identifier: MIT

package transform

import (
	"fmt"
	"testing"
	"time"
)

func TestListCopiesBySlicingAreRefusedLikeListCalls(t *testing.T) {
	withWallClock(t, time.Minute) // the charge is the subject
	loop := func(n int, expr string) string {
		return fmt.Sprintf("x = list(range(1<<20))\nfor _i in range(%d):\n    _y = %s\n", n, expr)
	}
	for _, expr := range []string{"list(x)", "x[:]", "x[0:]", "x[::1]", "x[::-1]"} {
		t.Run(expr, func(t *testing.T) {
			// 1Mi references are 16 MiB: x and seven copies are exactly the budget.
			if err := runBody(t, loop(7, expr)); err != nil {
				t.Fatalf("seven copies: %v", err)
			}
			mustContain(t, runBody(t, loop(8, expr)), "in one invocation")
		})
	}
	var err error
	grew, measured := allocatedBy(func() { err = runBody(t, loop(40, "x[:]")) })
	mustContain(t, err, "in one invocation")
	if measured && grew > 200<<20 {
		t.Fatalf("refused only after allocating %d MiB", grew>>20)
	}
}

// A step makes a string, bytes or tuple copy; without one the slice shares its
// operand's memory.
func TestSteppedSlicesAreChargedAndSharedOnesAreFree(t *testing.T) {
	withWallClock(t, time.Minute) // the charge is the subject
	loop := func(build, slice string) string {
		return "x = " + build + "\nfor _i in range(8):\n    _y = x[" + slice + "]\n"
	}
	for _, build := range []string{
		`"x" * (16<<20)`,
		`b"x" * (16<<20)`,
		"(0,) * (1<<20)",
	} {
		t.Run(build, func(t *testing.T) {
			mustContain(t, runBody(t, loop(build, "::-1")), "in one invocation")
			if err := runBody(t, loop(build, "1:")); err != nil {
				t.Fatalf("a slice that copies nothing was charged: %v", err)
			}
		})
	}
	if err := runBody(t, loop("range(1<<20)", "::-1")); err != nil {
		t.Fatalf("slicing a range builds nothing: %v", err)
	}
}

func TestSlicesKeepTheirMeaning(t *testing.T) {
	for _, tc := range []struct{ expr, want string }{
		{`"hello"[1:3]`, "el"},
		{`"hello"[-3:]`, "llo"},
		{`"hello"[::-1]`, "olleh"},
		{`"hello"[1:99][1:]`, "llo"},
		{`b"hello"[::2]`, "hlo"},
		{"[1, 2, 3, 4][1:3]", "[2, 3]"},
		{"[1, 2, 3, 4][3:0:-2]", "[4, 2]"},
		{"[1, 2][5:]", "[]"},
		{"(1, 2, 3)[:2]", "(1, 2)"},
		{"range(10)[2:8:3]", "range(2, 8, 3)"},
		{"[1, 2, 3, 4][0 + 1:2 * 2][0]", "2"},
		{`{"el": 7}["hello"[1:3]]`, "7"},
	} {
		t.Run(tc.expr, func(t *testing.T) {
			if got := evalToAttr(t, augBody("out = "+tc.expr)); got != tc.want {
				t.Fatalf("got %q, want %q", got, tc.want)
			}
		})
	}
	if got := evalToAttr(t, augBody("a = [1, 2]\nb = a[:]\nb.append(3)\nout = a")); got != "[1, 2]" {
		t.Fatalf("a copied list aliases its operand: %s", got)
	}
	if got := evalToAttr(t, augBody("d = {\"el\": 1}\nd[\"hello\"[1:3]] += 2\nout = d[\"el\"]")); got != "3" {
		t.Fatalf("a sliced key in an augmented target: got %s", got)
	}
	mustContain(t, runBody(t, "_x = \"a\"[::0]\n"), "zero is not a valid slice step")
	mustContain(t, runBody(t, "_x = 5[1:2]\n"), "invalid slice operand int")
	mustContain(t, runBody(t, "a = [1]\na[0:1] = [2]\n"), "a slice is not an assignment target")
}
