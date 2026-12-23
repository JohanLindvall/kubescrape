// SPDX-License-Identifier: MIT

package main

import (
	"flag"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
)

// TestMain fails the package when a test leaves a flag value changed, since that
// silently reconfigures every later test and makes results depend on order.
// flag.Parse runs first so go test's own flags hold their final values.
func TestMain(m *testing.M) {
	flag.Parse()
	before := flagValues()
	code := m.Run()
	if code == 0 {
		after := flagValues()
		var leaked []string
		for name, was := range before {
			if now, ok := after[name]; ok && now != was {
				leaked = append(leaked, fmt.Sprintf("-%s: %q -> %q", name, was, now))
			}
		}
		if len(leaked) > 0 {
			slices.Sort(leaked)
			fmt.Fprintf(os.Stderr, "FAIL: tests left %d flag value(s) changed; later tests then run against a reconfigured agent (restore what a test writes, in t.Cleanup):\n  %s\n",
				len(leaked), strings.Join(leaked, "\n  "))
			code = 1
		}
	}
	os.Exit(code)
}

func flagValues() map[string]string {
	out := map[string]string{}
	flag.VisitAll(func(f *flag.Flag) {
		if !strings.HasPrefix(f.Name, "test.") {
			out[f.Name] = f.Value.String()
		}
	})
	return out
}
