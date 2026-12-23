// SPDX-License-Identifier: MIT

package chartcheck

import (
	"regexp"
	"strings"
	"testing"

	"github.com/JohanLindvall/kubescrape/internal/manifestcheck"
)

// -cgroup-stats-root and the hostPath mount must name the same path: a configured
// root with no cgroup hierarchy behind it is fatal in the agent. The default is
// /host/sys/fs/cgroup because internal/cli reads the agent's own memory limit from
// /sys/fs/cgroup, and a mount over that would hide it: the agent would run without
// a soft memory limit.
func TestCgroupStatsRootDrivesItsMount(t *testing.T) {
	helm := helmBin(t)
	for _, root := range []string{"", "/host/sys/fs/cgroup", "/run/cgroup2"} {
		args := []string{"--set", "agent.cgroupStats.enabled=true"}
		want := "/host/sys/fs/cgroup"
		if root != "" {
			args = append(args, "--set", "agent.cgroupStats.root="+root)
			want = root
		}
		out, err := helmTemplate(helm, "monitoring", args...)
		if err != nil {
			t.Fatalf("helm template with root=%q failed: %v\n%s", root, err, out)
		}
		doc := agentDaemonSet(t, string(out))

		if !strings.Contains(doc, "- -cgroup-stats-root="+want+"\n") {
			t.Errorf("root=%q did not render -cgroup-stats-root=%s", root, want)
		}
		for _, m := range volumeMountPaths(doc) {
			if m == "/sys/fs/cgroup" || m == "/sys/fs/cgroup/" {
				t.Errorf("root=%q: a volumeMount targets the container's own /sys/fs/cgroup, which hides its memory limit from the GOMEMLIMIT reader", root)
			}
		}
		mounts := cgroupMountPaths(doc)
		if len(mounts) != 1 {
			t.Fatalf("root=%q rendered %d cgroup volumeMounts (%v), want exactly 1", root, len(mounts), mounts)
		}
		if mounts[0] != want {
			t.Errorf("root=%q mounts the host hierarchy at %s but tells the agent to read %s: "+
				"the flag and the mount must name the same path or the pipeline refuses to start on every node",
				root, mounts[0], want)
		}
		// The host side is always the node's own hierarchy.
		if !strings.Contains(doc, "path: /sys/fs/cgroup") {
			t.Errorf("root=%q: the hostPath is no longer the node's /sys/fs/cgroup", root)
		}
	}
}

var mountPathRe = regexp.MustCompile(`(?m)^\s*mountPath: (\S+)`)

func volumeMountPaths(doc string) []string {
	var out []string
	for _, m := range mountPathRe.FindAllStringSubmatch(doc, -1) {
		out = append(out, m[1])
	}
	return out
}

// Matches only the volumeMount named cgroup.
var cgroupMountRe = regexp.MustCompile(`(?m)^\s*- name: cgroup\n\s*mountPath: (\S+)`)

func cgroupMountPaths(doc string) []string {
	var out []string
	for _, m := range cgroupMountRe.FindAllStringSubmatch(doc, -1) {
		out = append(out, m[1])
	}
	return out
}

// agentDaemonSet returns the one rendered DaemonSet, so an assertion about the
// agent cannot match the singleton Deployment or the trace tier.
func agentDaemonSet(t *testing.T, rendered string) string {
	t.Helper()
	var found []string
	for _, doc := range manifestcheck.Documents(rendered) {
		if strings.Contains(doc, "kind: DaemonSet") {
			found = append(found, doc)
		}
	}
	if len(found) != 1 {
		t.Fatalf("found %d DaemonSet documents, want 1", len(found))
	}
	return found[0]
}
