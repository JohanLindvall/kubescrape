// SPDX-License-Identifier: MIT

package attrs

import (
	"errors"
	"regexp/syntax"
	"runtime"
	"strings"
	"testing"
	"time"
)

func wantErrLarge(t *testing.T, err error) {
	t.Helper()
	var syn *syntax.Error
	if !errors.As(err, &syn) || syn.Code != syntax.ErrLarge {
		t.Errorf("refused as ErrLarge = false, want true (refused at all: %v)", err != nil)
	}
}

func TestTemplateRegexRetainingUnicodeTablesIsRefused(t *testing.T) {
	_, err := cachedRegexp("x" + strings.Repeat(`\pL`, 2700))
	wantErrLarge(t, err)
	// Few enough to parse, but their tables are over the program limit.
	_, err = cachedRegexp(strings.Repeat(`\pL`, 120))
	wantErrLarge(t, err)
}

func TestTemplateRegexSlowToParseIsRefusedBeforeParsing(t *testing.T) {
	start := time.Now()
	_, err := cachedRegexp("(?i)" + strings.Repeat(`[B-\x{1E942}]`, 500))
	wantErrLarge(t, err)
	// Parsing it takes seconds; costing it takes well under a millisecond.
	if d := time.Since(start); d > 500*time.Millisecond {
		t.Errorf("the refusal took %s: the pattern was parsed", d)
	}
}

func TestRealisticTemplateRegexesAreAccepted(t *testing.T) {
	for _, pat := range []string{
		`(?i)[\x00-\x1f]`, `[\pL\pN_]+`, `^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$`, `\w{1000}`,
	} {
		if _, err := cachedRegexp(pat); err != nil {
			t.Errorf("%q was refused: %v", pat, err)
		}
	}
}

func TestAnchoredTemplateRegexRetainsLittle(t *testing.T) {
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	re, err := cachedRegexp(`^\pL{980}$`)
	if err != nil {
		t.Fatal(err)
	}
	runtime.GC()
	runtime.ReadMemStats(&after)
	if got := int64(after.HeapAlloc) - int64(before.HeapAlloc); got > 1<<20 {
		t.Errorf("the compiled pattern retains %d bytes, want under 1 MiB", got)
	}
	runtime.KeepAlive(re)
}
