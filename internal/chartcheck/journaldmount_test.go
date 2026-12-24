// SPDX-License-Identifier: MIT

package chartcheck

import (
	"regexp"
	"strings"
	"testing"
)

// Anchored with `$` and not a newline, since the document can end on this line.
var machineIDHostPath = regexp.MustCompile(`(?m)^\s*path: /etc/machine-id\n\s*type: File\s*$`)

// libsystemd reads a persistent /var/log/journal/<id> only if <id> is the
// container's own machine id, and the image has no /etc/machine-id. Without the
// mount the reader opens the journal, reports ready and exports nothing. kind's
// journal is volatile, so the e2e test cannot catch that. `type: File`, because an
// empty id fails like an absent one and FileOrCreate would create an empty file.
func TestJournaldMountsCoverBothJournalLayouts(t *testing.T) {
	helm := helmBin(t)

	off, err := helmTemplate(helm, "monitoring")
	if err != nil {
		t.Fatalf("helm template failed: %v\n%s", err, off)
	}
	if doc := agentDaemonSet(t, string(off)); strings.Contains(doc, "machine-id") {
		t.Error("the machine-id mount renders with agent.journald.enabled unset; it exists for the journal reader and nothing else")
	}

	on, err := helmTemplate(helm, "monitoring", "--set", "agent.journald.enabled=true")
	if err != nil {
		t.Fatalf("helm template with journald failed: %v\n%s", err, on)
	}
	doc := agentDaemonSet(t, string(on))

	for _, want := range []string{
		// The volatile journal, which is read whatever the machine id.
		"mountPath: /run/log/journal",
		"path: /run/log/journal",
		// What makes the persistent journal readable.
		"mountPath: /etc/machine-id",
		"path: /etc/machine-id",
	} {
		if !strings.Contains(doc, want) {
			t.Errorf("agent.journald.enabled did not render %q — a node with the journal layout it covers "+
				"would start the reader, report ready and export nothing, with no counter moving", want)
		}
	}
	if !strings.Contains(doc, "mountPath: /var/log") {
		t.Error("the /var/log mount is gone; it is what carries the persistent journal")
	}
	if !machineIDHostPath.MatchString(doc) {
		t.Error("the machine-id hostPath does not declare `type: File` — an empty or fabricated " +
			"/etc/machine-id fails sd_id128_get_machine() exactly as an absent one does, so a " +
			"FileOrCreate here hides the very failure the mount exists to fix")
	}
}
