// SPDX-License-Identifier: MIT

package otlpexport

// Operators copy a remediation hint into the DaemonSet args, and a flag that
// neither binary registers makes the fleet exit 2. The guard scans the
// package's source, comments included, rather than Diagnose's outputs, so new
// hints are covered too.

import (
	"flag"
	"os"
	"regexp"
	"sort"
	"strings"
	"testing"

	"github.com/JohanLindvall/kubescrape/internal/cli"
)

// perBinaryOTLPFlags are the -otlp-* flags one binary registers beside the
// shared block, in mains this package cannot import.
// TestFlagsAreMentionedInConfigurationDoc covers a rename there.
var perBinaryOTLPFlags = map[string]string{
	"otlp-retry-attempts": "kubescrape-agent",
	"otlp-retry-backoff":  "kubescrape-agent",
	"otlp-max-send-bytes": "kubescrape-agent",
	"otlp-header":         "kubescrape",
}

func TestEveryOTLPFlagThisPackageNamesIsRegistered(t *testing.T) {
	fs := flag.NewFlagSet("otlp", flag.ContinueOnError)
	cli.RegisterOTLPFlags(fs, "")
	registered := func(name string) bool {
		if fs.Lookup(name) != nil {
			return true
		}
		_, ok := perBinaryOTLPFlags[name]
		return ok
	}

	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	flagToken := regexp.MustCompile(`-otlp-[a-z0-9-]*[a-z0-9]`)
	seen := map[string][]string{}
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		src, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		for _, tok := range flagToken.FindAllString(string(src), -1) {
			seen[tok[1:]] = append(seen[tok[1:]], name)
		}
	}
	if len(seen) == 0 {
		t.Fatal("found no -otlp-* token in the package source; the scan is not reading what it thinks it is")
	}
	var bad []string
	for name, files := range seen {
		if !registered(name) {
			bad = append(bad, "-"+name+" (in "+strings.Join(files, ", ")+")")
		}
	}
	sort.Strings(bad)
	for _, b := range bad {
		t.Errorf("the package names %s, which neither binary registers — an operator copying it gets `flag provided but not defined`", b)
	}
}
