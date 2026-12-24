// SPDX-License-Identifier: MIT

package tailsample

import (
	"strings"
	"testing"
)

// "none" is the metric label for the unattributed default drop, so a policy of that
// name would conflate its decisions with those.
func TestPolicyNamedNoneIsRefused(t *testing.T) {
	// Pinned as a literal: dashboards select policy="none".
	if NoPolicyLabel != "none" {
		t.Fatalf("NoPolicyLabel = %q; the documented default-drop label is \"none\"", NoPolicyLabel)
	}
	_, err := New(Config{Policies: []PolicyConfig{{
		Name: NoPolicyLabel, Type: TypeAlwaysSample,
	}}})
	if err == nil {
		t.Fatalf("a policy named %q was accepted; it collides with the default-drop metric label", NoPolicyLabel)
	}
	if !strings.Contains(err.Error(), "reserved") {
		t.Errorf("error %q should explain that %q is reserved", err, NoPolicyLabel)
	}
}
