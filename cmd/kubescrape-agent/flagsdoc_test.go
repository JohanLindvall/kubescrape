// SPDX-License-Identifier: MIT

package main

import (
	"flag"
	"os"
	"testing"

	"github.com/JohanLindvall/kubescrape/internal/docscheck"
)

// harnessFlags are this test binary's own flags, which the docs do not cover.
var harnessFlags = []string{"update-flags-doc", "update-config-schema"}

var updateFlagsDoc = flag.Bool("update-flags-doc", false, "rewrite this binary's generated section of docs/FLAGS.md")

const (
	flagsDocPath   = "../../docs/FLAGS.md"
	flagsBeginMark = "<!-- BEGIN GENERATED: kubescrape-agent flags -->"
	flagsEndMark   = "<!-- END GENERATED: kubescrape-agent flags -->"
)

// The agent's section of docs/FLAGS.md is generated from the registered flags.
func TestFlagsDocIsCurrent(t *testing.T) {
	doc, err := os.ReadFile(flagsDocPath)
	if err != nil {
		t.Fatal(err)
	}
	table := docscheck.FlagTable(flag.CommandLine, harnessFlags...)
	want, err := docscheck.ReplaceSection(string(doc), flagsBeginMark, flagsEndMark, table)
	if err != nil {
		t.Fatal(err)
	}
	if want == string(doc) {
		return
	}
	if *updateFlagsDoc {
		if err := os.WriteFile(flagsDocPath, []byte(want), 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	t.Errorf("docs/FLAGS.md is stale for kubescrape-agent; regenerate with:\n  go test ./cmd/kubescrape-agent -run TestFlagsDocIsCurrent -update-flags-doc")
}

// A flag only in the generated inventory is one an operator cannot learn about.
func TestFlagsAreMentionedInConfigurationDoc(t *testing.T) {
	doc, err := docscheck.ConfigurationGuide("../../docs")
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range docscheck.DocumentedFlags(flag.CommandLine, harnessFlags...) {
		if !docscheck.FlagMentioned(doc, f.Name) {
			t.Errorf("-%s is not mentioned anywhere in docs/CONFIGURATION*.md", f.Name)
		}
	}
}
