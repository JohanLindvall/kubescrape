// SPDX-License-Identifier: MIT

package owners

import (
	"os"
	"strings"
	"testing"
)

// Main wires one metadata informer per AllGVRs entry. One that the ClusterRole does
// not grant never syncs, so /readyz answers 503 forever; both shipped ClusterRoles
// must therefore grant every entry.
var clusterRoleManifests = []string{
	"../../deploy/kubernetes.yaml",
	"../../charts/kubescrape/templates/service.yaml",
}

func TestClusterRolesGrantEveryOwnerGVR(t *testing.T) {
	for _, path := range clusterRoleManifests {
		granted := clusterRoleResources(t, path)
		if len(granted) == 0 {
			t.Fatalf("%s: no ClusterRole rules found — the parser or the manifest moved", path)
		}
		for _, gvr := range AllGVRs {
			if !granted[gvr.Resource] {
				t.Errorf("owners.AllGVRs gained %q: add it to the ClusterRole in %s", gvr.Resource, path)
			}
		}
	}
}

// clusterRoleResources collects every resource named by a `resources: [...]` line of
// a ClusterRole document. It parses text because the chart file is a Helm template,
// and skips commented-out rules, which grant nothing.
func clusterRoleResources(t *testing.T, path string) map[string]bool {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading %s: %v", path, err)
	}
	out := map[string]bool{}
	for doc := range strings.SplitSeq(string(b), "\n---") {
		if !isClusterRole(doc) {
			continue
		}
		for line := range strings.SplitSeq(doc, "\n") {
			line = strings.TrimSpace(line)
			if strings.HasPrefix(line, "#") {
				continue
			}
			line = strings.TrimPrefix(line, "- ")
			rest, ok := strings.CutPrefix(line, "resources:")
			if !ok {
				continue
			}
			for item := range strings.SplitSeq(strings.Trim(strings.TrimSpace(rest), "[]"), ",") {
				if name := strings.Trim(strings.TrimSpace(item), `"'`); name != "" {
					out[name] = true
				}
			}
		}
	}
	return out
}

// isClusterRole matches the whole line: a "kind: ClusterRoleBinding" grants nothing.
func isClusterRole(doc string) bool {
	for line := range strings.SplitSeq(doc, "\n") {
		if strings.TrimSpace(line) == "kind: ClusterRole" {
			return true
		}
	}
	return false
}
