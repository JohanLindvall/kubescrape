// SPDX-License-Identifier: MIT

package main

import (
	"flag"
	"testing"

	"github.com/JohanLindvall/kubescrape/internal/manifestcheck"
)

// A manifest that passes an unknown flag stops the service at startup, and with
// it every agent's attribution.
func TestManifestFlagsAreDefined(t *testing.T) {
	byFile, err := manifestcheck.Flags(manifestcheck.Dirs, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(byFile) == 0 {
		t.Fatal("no metadata-service manifests found; the check would pass vacuously")
	}
	for path, names := range byFile {
		for _, name := range names {
			if flag.Lookup(name) == nil {
				t.Errorf("%s passes -%s, which kubescrape does not define: the service would exit 2 at startup", path, name)
			}
		}
	}
}

// Uncommenting an offered flag is how an operator enables it. The service
// manifests may have no offers, so finding none is not an error.
func TestManifestFlagOffersAreDefined(t *testing.T) {
	byFile, err := manifestcheck.OfferedFlags(manifestcheck.Dirs, false)
	if err != nil {
		t.Fatal(err)
	}
	for path, names := range byFile {
		for _, name := range names {
			if flag.Lookup(name) == nil {
				t.Errorf("%s offers -%s (commented out), which kubescrape does not define: "+
					"uncommenting it would make the service exit 2 at startup", path, name)
			}
		}
	}
}

// The rendered goldens include flags emitted by a loop or a computed define,
// which the source scan misses.
func TestRenderedChartFlagsAreDefined(t *testing.T) {
	byFile, err := manifestcheck.Flags(manifestcheck.RenderedDirs, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(byFile) == 0 {
		t.Fatal("no metadata-service documents found in the chart goldens; the check would pass vacuously")
	}
	for path, names := range byFile {
		for _, name := range names {
			if flag.Lookup(name) == nil {
				t.Errorf("%s renders -%s, which kubescrape does not define: the service would exit 2 at startup", path, name)
			}
		}
	}
}
