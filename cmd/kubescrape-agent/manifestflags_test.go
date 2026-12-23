// SPDX-License-Identifier: MIT

package main

import (
	"flag"
	"testing"

	"github.com/JohanLindvall/kubescrape/internal/manifestcheck"
)

// A manifest that passes an unknown flag makes every pod exit 2 at startup.
func TestManifestFlagsAreDefined(t *testing.T) {
	byFile, err := manifestcheck.Flags(manifestcheck.Dirs, true)
	if err != nil {
		t.Fatal(err)
	}
	if len(byFile) == 0 {
		t.Fatal("no agent manifests found; the check would pass vacuously")
	}
	for path, names := range byFile {
		for _, name := range names {
			if flag.Lookup(name) == nil {
				t.Errorf("%s passes -%s, which kubescrape-agent does not define: every pod would exit 2 at startup", path, name)
			}
		}
	}
}

// Uncommenting an offered flag (`#- -journald`) is the documented way to enable a
// pipeline, so the offers must name real flags too.
func TestManifestFlagOffersAreDefined(t *testing.T) {
	byFile, err := manifestcheck.OfferedFlags(manifestcheck.Dirs, true)
	if err != nil {
		t.Fatal(err)
	}
	// deploy/ offers every opt-in per-node pipeline, so finding none means the scan
	// no longer matches the form.
	if len(byFile) == 0 {
		t.Fatal("no commented-out flag offers found in the agent manifests; the check would pass vacuously")
	}
	for path, names := range byFile {
		for _, name := range names {
			if flag.Lookup(name) == nil {
				t.Errorf("%s offers -%s (commented out), which kubescrape-agent does not define: "+
					"uncommenting it, as the docs say to, would make every pod exit 2 at startup", path, name)
			}
		}
	}
}

// The source scan reads templates line by line and misses flags emitted by a loop
// or a computed define; the rendered goldens show what the pod receives.
func TestRenderedChartFlagsAreDefined(t *testing.T) {
	byFile, err := manifestcheck.Flags(manifestcheck.RenderedDirs, true)
	if err != nil {
		t.Fatal(err)
	}
	if len(byFile) == 0 {
		t.Fatal("no agent documents found in the chart goldens; the check would pass vacuously")
	}
	for path, names := range byFile {
		for _, name := range names {
			if flag.Lookup(name) == nil {
				t.Errorf("%s renders -%s, which kubescrape-agent does not define: every pod would exit 2 at startup", path, name)
			}
		}
	}
}
