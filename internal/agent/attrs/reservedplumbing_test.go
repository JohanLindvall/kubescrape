// SPDX-License-Identifier: MIT

package attrs_test

// Pins attrs.ReservedPlumbing's literal keys to the real markers. It is an external test
// package because route and transform depend on attrs.

import (
	"testing"

	"github.com/JohanLindvall/kubescrape/internal/agent/attrs"
	"github.com/JohanLindvall/kubescrape/internal/agent/route"
	"github.com/JohanLindvall/kubescrape/internal/agent/transform"
)

func TestReservedPlumbingMatchesTheMarkers(t *testing.T) {
	for _, k := range []string{route.ScriptMarker, transform.DropMarker} {
		if !attrs.ReservedPlumbing(k) {
			t.Errorf("attrs.ReservedPlumbing(%q) = false; the marker is not covered by the reserved set", k)
		}
	}
	// Exactly those two, so a new marker forces a deliberate addition here.
	got := attrs.ReservedPlumbingKeys()
	want := map[string]bool{route.ScriptMarker: true, transform.DropMarker: true}
	if len(got) != len(want) {
		t.Fatalf("ReservedPlumbingKeys() = %v; want exactly %v", got, want)
	}
	for _, k := range got {
		if !want[k] {
			t.Errorf("ReservedPlumbingKeys() has unexpected key %q — pin it to its marker here", k)
		}
	}
}
