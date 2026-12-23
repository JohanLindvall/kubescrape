// SPDX-License-Identifier: MIT

package cgroupstats

import (
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// Both snapshots are taken in init() because obs.Registry is a PROCESS GLOBAL that
// other tests in the package move. Package-level initialisers run before any
// init(), so the first is the state a plain IMPORT leaves behind, as in an agent
// with -cgroup-stats off, and the second the state ONE New leaves behind.
var (
	cgroupSeriesAtInit   []string
	cgroupPointsAfterNew map[string][]string
	cgroupSnapshotErr    error
)

func init() {
	cgroupSeriesAtInit = flatten(cgroupPoints())
	cgroupSnapshotErr = buildSnapshotSampler()
	cgroupPointsAfterNew = cgroupPoints()
}

// cgroupPoints maps every kubescrape_cgroup_* family obs REGISTERS to the series it
// currently publishes. A registered family that publishes nothing is present with
// no entries.
func cgroupPoints() map[string][]string {
	out := map[string][]string{}
	for _, s := range obs.Registry.Dump() {
		if !strings.HasPrefix(s.Name, "kubescrape_cgroup_") {
			continue
		}
		pts := out[s.Name]
		for _, p := range s.Points {
			lbl := ""
			for _, kv := range p.Labels {
				lbl += " " + kv[0] + "=" + kv[1]
			}
			pts = append(pts, s.Name+lbl)
		}
		out[s.Name] = pts
	}
	return out
}

func flatten(m map[string][]string) []string {
	var out []string
	for _, pts := range m {
		out = append(out, pts...)
	}
	slices.Sort(out)
	return out
}

// buildSnapshotSampler constructs exactly one Sampler over an empty hierarchy. It
// runs from init(), where there is no *testing.T for the harness.
func buildSnapshotSampler() error {
	root, err := os.MkdirTemp("", "cgroupstats-registration")
	if err != nil {
		return err
	}
	defer func() { _ = os.RemoveAll(root) }()
	if err := os.WriteFile(filepath.Join(root, controllersFile), []byte("cpu memory pids\n"), 0o644); err != nil {
		return err
	}
	s, err := New(Config{
		Root:     root,
		Resolver: &fakeResolver{},
		Logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		return err
	}
	s.closeAll()
	return nil
}

// A metric family is published exactly when its feature RUNS, so a published 0
// means "on and finding nothing", never "off". BINDING a label set publishes its
// series at zero, so the bindings must not live in a package-level var block: every
// agent imports this package.
func TestNoCgroupSeriesArePublishedUntilASamplerExists(t *testing.T) {
	if len(cgroupSeriesAtInit) != 0 {
		t.Errorf("importing this package published %d kubescrape_cgroup_* series at 0 with no sampler in the process:\n\t%s\n"+
			"Bind the obs label values in New (see the counters type), not in a package-level var block.",
			len(cgroupSeriesAtInit), strings.Join(cgroupSeriesAtInit, "\n\t"))
	}
}

// Once a sampler EXISTS, every outcome it can produce is published at 0 straight
// away. The outcomes are checked against the obs registrations, not only a list,
// so a new cgroup counter, labeled or not, fails here until New publishes it.
func TestASamplerPublishesEveryOutcomeItCanProduce(t *testing.T) {
	if cgroupSnapshotErr != nil {
		t.Fatalf("building the one-sampler snapshot: %v", cgroupSnapshotErr)
	}
	want := []string{
		`kubescrape_cgroup_read_errors_total file=cpu.stat`,
		`kubescrape_cgroup_read_errors_total file=memory.current`,
		`kubescrape_cgroup_read_errors_total file=memory.stat`,
		`kubescrape_cgroup_unresolved_total outcome=pending`,
		`kubescrape_cgroup_unresolved_total outcome=unreachable`,
		`kubescrape_cgroup_unresolved_total outcome=abandoned`,
		`kubescrape_cgroup_unresolved_total outcome=export`,
		`kubescrape_cgroup_containers_capped_total cap=tracked`,
		`kubescrape_cgroup_containers_capped_total cap=pending`,
		`kubescrape_cgroup_discovery_errors_total scope=root`,
		`kubescrape_cgroup_discovery_errors_total scope=subtree`,
		`kubescrape_cgroup_windows_dropped_total reason=unresolved`,
		`kubescrape_cgroup_windows_dropped_total reason=export_failed`,
		`kubescrape_cgroup_windows_dropped_total reason=too_short`,
		`kubescrape_cgroup_held_windows_total outcome=held`,
		`kubescrape_cgroup_held_windows_total outcome=expired`,
	}
	got := map[string]bool{}
	for _, s := range flatten(cgroupPointsAfterNew) {
		got[s] = true
	}
	for _, w := range want {
		if !got[w] {
			t.Errorf("%s is not published by a running sampler", w)
		}
	}

	// Every kubescrape_cgroup_* family obs REGISTERS must have a point once a
	// sampler exists. Registration alone publishes nothing, so a family with none
	// cannot be told from a pipeline that is off.
	names := make([]string, 0, len(cgroupPointsAfterNew))
	for name := range cgroupPointsAfterNew {
		names = append(names, name)
	}
	slices.Sort(names)
	for _, name := range names {
		if len(cgroupPointsAfterNew[name]) == 0 {
			t.Errorf("%s is registered but publishes nothing with a sampler running: "+
				"a rare outcome's family then appears only when it first occurs, so absent and healthy read alike. "+
				"Bind its label values (or, for an unlabeled counter, Add(0)) in newCounters.", name)
		}
	}
}
