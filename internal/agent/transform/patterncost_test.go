// SPDX-License-Identifier: MIT

package transform

import (
	"runtime"
	"strings"
	"testing"
	"time"
)

func TestPatternRetainingUnicodeTablesIsRefused(t *testing.T) {
	resetPatternCache()
	_, err := compiledPattern("x" + strings.Repeat(`\pL`, 2700))
	mustContain(t, err, "too slow to parse")
	// Few enough to parse, but their tables are over the program limit.
	_, err = compiledPattern(strings.Repeat(`\pL`, 120))
	mustContain(t, err, "instructions")
}

func TestPatternSlowToParseIsRefusedBeforeParsing(t *testing.T) {
	resetPatternCache()
	pat := "(?i)" + strings.Repeat(`[B-\x{1E942}]`, 500)
	start := time.Now()
	err := runBody(t, "_x = re.match(\""+strings.ReplaceAll(pat, `\`, `\\`)+"\", \"a\")\n")
	mustContain(t, err, "too slow to parse")
	// Parsing it takes seconds; costing it takes well under a millisecond.
	if d := time.Since(start); d > 500*time.Millisecond {
		t.Errorf("the refusal took %s: the pattern was parsed", d)
	}
}

func TestRealisticClassPatternsAreAccepted(t *testing.T) {
	resetPatternCache()
	for _, pat := range []string{
		`(?i)[\x00-\x1f]`,
		`(?i)[\x{1F300}-\x{1F5FF}\x{1F600}-\x{1F64F}\x{1F680}-\x{1F6FF}]`,
		`[\pL\pN_]+`,
		`^[\p{L}\p{N}_]{1,63}$`,
		`\w{1000}`,
	} {
		if _, err := compiledPattern(pat); err != nil {
			t.Errorf("%q was refused: %v", pat, err)
		}
	}
}

func TestAnchoredPatternRetainsLittle(t *testing.T) {
	resetPatternCache()
	t.Cleanup(resetPatternCache)
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	re, err := compiledPattern(`^\pL{980}$`)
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
