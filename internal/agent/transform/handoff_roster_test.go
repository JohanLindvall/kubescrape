// SPDX-License-Identifier: MIT

package transform

import (
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

// The roster in handoff.go ("Who hands off" / "Who must NOT hand off") claims
// to be exhaustive, so this pins the marks per file. When a count moves, verify
// the new marker's failure path, add it to that list, then update the map. Per
// file, because marks in main.go belong to several packages. Handoff and
// Consumed are counted apart because Consumed also promises that no retry runs
// the script over these records again, which lets a failed forward count its
// drops.
var handoffMarkers = map[string]struct {
	handoff, consumed int
	roster            []string
}{
	"internal/agent/promscrape/scraper.go": {0, 1, []string{"agent/promscrape"}},
	"internal/agent/promscrape/session.go": {0, 1, []string{"agent/promscrape"}},
	"internal/agent/promscrape/summary.go": {0, 1, []string{"agent/promscrape"}},
	"internal/agent/cumagg/cumagg.go":      {0, 1, []string{"agent/cumagg"}},
	// The sender retransmits the same records: Handoff, never Consumed.
	"internal/agent/otlpingest/server.go": {2, 0, []string{"agent/otlpingest"}},
	// Marked at the call site, which knows the retry policy. obs.Registry and
	// the cgroup sampler are Consumed; the logMetrics set is a plain Handoff,
	// because a failed chunk's samples are kept and come back as the same
	// points.
	"cmd/kubescrape-agent/main.go": {2, 4, []string{"internal/metrics", "agent/cgroupstats"}},
}

func TestHandoffRosterNamesEveryProducerThatMarks(t *testing.T) {
	root := moduleRoot(t)

	type marks struct{ handoff, consumed int }
	got := map[string]marks{}
	err := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			// Dot-directories hold .git and nested worktrees.
			if path != root && strings.HasPrefix(d.Name(), ".") {
				return filepath.SkipDir
			}
			switch d.Name() {
			case "vendor", "bin", "hack":
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		b, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		m := marks{strings.Count(string(b), "transform.Handoff("), strings.Count(string(b), "transform.Consumed(")}
		if m.handoff+m.consumed > 0 {
			rel, _ := filepath.Rel(root, path)
			got[filepath.ToSlash(rel)] = m
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	for file, n := range got {
		want, ok := handoffMarkers[file]
		if !ok {
			t.Errorf("%s marks transform.Handoff/Consumed (%d/%d site(s)) and is not in the roster map: "+
				"verify its FAILURE path (does a retry rebuild from source, is the payload never read "+
				"back, and — for Consumed — does no retry bring these records back to the script?), "+
				"add it to handoff.go's \"Who hands off\" list, then add it here", file, n.handoff, n.consumed)
			continue
		}
		if n.handoff != want.handoff || n.consumed != want.consumed {
			t.Errorf("%s has %d Handoff and %d Consumed marks, the roster map expects %d and %d: a marker "+
				"was added, removed or changed kind — re-read handoff.go's list and update both",
				file, n.handoff, n.consumed, want.handoff, want.consumed)
		}
	}
	for file := range handoffMarkers {
		if _, ok := got[file]; !ok {
			t.Errorf("%s no longer marks transform.Handoff; drop it from the roster map (and from "+
				"handoff.go's list if nothing else in its package marks)", file)
		}
	}

	// The roster must name every producer those marks belong to.
	list := handsOffSection(t, root)
	seen := map[string]bool{}
	for _, m := range handoffMarkers {
		for _, name := range m.roster {
			if seen[name] {
				continue
			}
			seen[name] = true
			if !strings.Contains(list, name) {
				t.Errorf("handoff.go's \"Who hands off\" list does not name %q, which marks Handoff; "+
					"a roster that is short an entry is worse than no roster, because it is read as "+
					"proof the missing producer was checked", name)
			}
		}
	}
	names := make([]string, 0, len(seen))
	for n := range seen {
		names = append(names, n)
	}
	sort.Strings(names)
	t.Logf("roster covers %v across %d marking files", names, len(got))
}

// handsOffSection returns the text of handoff.go's "Who hands off" list.
func handsOffSection(t *testing.T, root string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(root, "internal", "agent", "transform", "handoff.go"))
	if err != nil {
		t.Fatal(err)
	}
	doc := string(b)
	start := strings.Index(doc, "Who hands off")
	end := strings.Index(doc, "Who must NOT hand off")
	if start < 0 || end < 0 || end < start {
		t.Fatal("handoff.go no longer carries the \"Who hands off\" / \"Who must NOT hand off\" pair; " +
			"the roster is the contract's only record that each marker was checked")
	}
	return doc[start:end]
}

// moduleRoot walks up from the test's directory to the module root.
func moduleRoot(t *testing.T) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatal("no go.mod above the test's working directory")
		}
		dir = parent
	}
}
