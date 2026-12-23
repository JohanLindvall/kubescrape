// SPDX-License-Identifier: MIT

package transform

import "testing"

// int() of a long string is one quadratic Starlark step that neither the step
// limit nor the wall clock can interrupt, so it must be refused before the
// parse.
func TestBoundedIntRejectsLongString(t *testing.T) {
	if err := runBody(t, `x = int("123456789")`); err != nil {
		t.Fatalf("int of a short numeric string errored: %v", err)
	}
	err := runBody(t, `x = int("9" * 100000)`)
	mustContain(t, err, "character")
}

// The builtin is int(x, base=10), so the guard must also cover the keyword
// form.
func TestBoundedIntRejectsLongStringViaKeyword(t *testing.T) {
	err := runBody(t, `x = int(x = "9" * 100000)`)
	mustContain(t, err, "character")
}

func TestBoundedIntKeepsOrdinaryConversions(t *testing.T) {
	for _, body := range []string{
		`x = int("ff", 16)`,
		`x = int(3.7)`,
		`x = int(True)`,
		`x = int("123")`,
		`x = int(x = "123")`,
		`x = int("7f", base = 16)`,
	} {
		if err := runBody(t, body); err != nil {
			t.Errorf("%s errored: %v", body, err)
		}
	}
}
