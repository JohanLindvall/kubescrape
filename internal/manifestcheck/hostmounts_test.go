// SPDX-License-Identifier: MIT

package manifestcheck

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"
)

// A flag says what to run; a host mount says whether it can read anything. Without
// the journal mounted, -journald starts, reports ready and exports nothing, so the
// failure is invisible.
//
// The rule is therefore parity plus co-occurrence: a host-path pipeline offered by
// any per-node agent manifest must be offered by all of them, and within each the
// flag and its mount must both be live or both be commented out.
//
// A mount is two entries, the hostPath volume and a volumeMount naming it, and only
// those lines count: both manifests also name the paths in prose.
//
// A flag may need more than one host path, one row each.
type hostPathPipeline struct {
	flag     string // the bare flag name, no dashes
	hostPath string
	why      string
}

var hostPathPipelines = []hostPathPipeline{
	{
		flag:     "journald",
		hostPath: "/run/log/journal",
		why: "volatile journals (systemd Storage=volatile, or auto on a node with no /var/log/journal) live only under /run/log/journal, " +
			"which the /var/log mount does not cover; without it the reader starts, waits and exports nothing",
	},
	{
		flag:     "journald",
		hostPath: "/etc/machine-id",
		why: "a persistent journal (/var/log/journal/<id>, the Debian/Ubuntu/RHEL default) is opened under SD_JOURNAL_LOCAL_ONLY only when <id> " +
			"is the container's own machine id, and the image ships none; without it the reader starts, waits and exports nothing",
	},
	{
		flag:     "cgroup-stats",
		hostPath: "/sys/fs/cgroup",
		why: "the agent's own /sys/fs/cgroup shows only its OWN cgroup (a container gets a cgroup namespace), so without the host's hierarchy " +
			"bind-mounted in, discovery finds no pod cgroups and the sampler exports nothing on every node",
	},
}

// manifestDirs is Dirs resolved from this package. The strings are repeated so that
// moving either package fails loudly in ManifestFiles.
var manifestDirs = []string{"../../charts/kubescrape/templates", "../../deploy"}

// mention records whether something appears in a manifest at all and whether
// any occurrence of it is live (not inside a YAML comment).
type mention struct{ seen, live bool }

// hostMountProblems judges one per-node agent document for one pipeline: whether it
// offers the flag, and every way the flag and its host mount disagree.
func hostMountProblems(doc string, p hostPathPipeline) (offered bool, problems []string) {
	flag := flagMention(doc, p.flag)
	if !flag.seen {
		return false, nil
	}
	vol, mnt := hostMount(doc, p.hostPath)
	for _, part := range []struct {
		what string
		m    mention
	}{
		{"a hostPath volume with path " + p.hostPath, vol},
		{"a volumeMount of that volume", mnt},
	} {
		switch {
		case !part.m.seen:
			problems = append(problems, fmt.Sprintf("offers -%s but has no %s: %s. Add the volume and its mount (commented out beside the flag is fine)",
				p.flag, part.what, p.why))
		case part.m.live != flag.live:
			problems = append(problems, fmt.Sprintf("has -%s %s while %s is %s: %s",
				p.flag, liveness(flag.live), part.what, liveness(part.m.live), p.why))
		}
	}
	return true, problems
}

// hostMountViolations is the whole verdict over a set of documents: each one's
// problems, plus a pipeline that no document offers or that only some do.
func hostMountViolations(docs map[string]string, pipelines []hostPathPipeline) []string {
	paths := keys(docs)
	sort.Strings(paths)
	var out []string
	for _, p := range pipelines {
		var offering []string
		for _, path := range paths {
			offered, problems := hostMountProblems(docs[path], p)
			if offered {
				offering = append(offering, path)
			}
			for _, problem := range problems {
				out = append(out, path+" "+problem)
			}
		}
		if len(offering) == 0 {
			out = append(out, fmt.Sprintf("no per-node agent manifest offers -%s at all; if the pipeline was removed, drop it from hostPathPipelines", p.flag))
			continue
		}
		if len(offering) != len(docs) {
			out = append(out, fmt.Sprintf("-%s is offered by %v but not by the other per-node agent manifests (%v): the chart and the raw manifests are two install paths for the SAME DaemonSet, "+
				"and the one that does not mention it leaves an operator adding the flag by hand with no mount — %s",
				p.flag, offering, missing(docs, offering), p.why))
		}
	}
	return out
}

func TestPerNodeAgentManifestsCarryTheirHostMounts(t *testing.T) {
	docs := agentDaemonSetDocs(t, manifestDirs...)
	// Without both shipped install paths every assertion below is vacuous.
	if len(docs) < 2 {
		t.Fatalf("found %d per-node agent DaemonSet documents (%v); the chart's and deploy/'s are both expected", len(docs), keys(docs))
	}
	for _, v := range hostMountViolations(docs, hostPathPipelines) {
		t.Error(v)
	}
}

// A commented-out flag is not passed. Extracting it would assert a manifest against
// a pipeline it does not run, or let a comment stand in for a live flag.
func TestACommentedOfferIsNotReadAsAPassedFlag(t *testing.T) {
	byFile, err := Flags(manifestDirs, true)
	if err != nil {
		t.Fatal(err)
	}
	if len(byFile) == 0 {
		t.Fatal("Flags found no agent manifests; the assertions below would be vacuous")
	}
	for key, doc := range agentDaemonSetDocs(t, manifestDirs...) {
		path, _, _ := strings.Cut(key, "#")
		for _, p := range hostPathPipelines {
			m := flagMention(doc, p.flag)
			if !m.seen || m.live {
				continue
			}
			for _, name := range byFile[path] {
				if name == p.flag {
					t.Errorf("%s only OFFERS -%s (commented out) but Flags reports it as passed", path, p.flag)
				}
			}
		}
	}
}

// agentDaemonSetDocs returns the DaemonSet documents under dirs running the agent
// binary, keyed by "<path>#<document index>". Go-template comments are stripped,
// since their prose must not stand in for a mount or a flag. The singleton
// Deployment reads no node-local path, so it is left out.
func agentDaemonSetDocs(t *testing.T, dirs ...string) map[string]string {
	t.Helper()
	out := map[string]string{}
	// The same walk Flags uses, so subdirectories and .yml files are covered.
	paths, err := ManifestFiles(dirs...)
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range paths {
		b, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("reading %s: %v", path, err)
		}
		for i, doc := range Documents(stripTemplateComments(string(b))) {
			if !isAgentDoc(doc) || !isKind(doc, "DaemonSet") {
				continue
			}
			out[fmt.Sprintf("%s#%d", path, i)] = doc
		}
	}
	return out
}

// isKind matches the whole kind line. It parses text because the chart file is a Helm
// template, which is not YAML.
func isKind(doc, kind string) bool {
	for line := range strings.SplitSeq(doc, "\n") {
		if strings.TrimSpace(line) == "kind: "+kind {
			return true
		}
	}
	return false
}

// flagMention reports whether the doc names exactly this flag in an args list:
// `-journald-dir` must not stand in for `-journald`.
func flagMention(doc, name string) mention {
	var m mention
	for _, g := range argEntry.FindAllStringSubmatch(doc, -1) {
		if g[3] != name {
			continue
		}
		m.seen = true
		if g[1] == "" {
			m.live = true
		}
	}
	return m
}

// nameEntry matches a list entry's `- name: X` line, live or commented out. It ties a
// volumeMount to its volume.
var nameEntry = regexp.MustCompile(`^[ \t]*(?:#[ \t]*)?-[ \t]+name:[ \t]*(\S+)[ \t]*$`)

// mountEntry matches a volume's `path:` line or a volumeMount's `mountPath:`
// line, live or commented out, with an optional list marker.
var mountEntry = regexp.MustCompile(`^[ \t]*(#[ \t]*)?(?:-[ \t]+)?(mountPath|path):[ \t]*(.*?)[ \t]*$`)

// hostMount reports the hostPath volume whose path is exactly hostPath, and the
// volumeMount of that volume, each live or commented out. The mount is found through
// the volume's name because the mount point need not be the host path.
func hostMount(doc, hostPath string) (volume, mount mention) {
	volumes := map[string]bool{}
	type mountLine struct {
		name string
		live bool
	}
	var mounts []mountLine
	name := ""
	for line := range strings.SplitSeq(doc, "\n") {
		if m := nameEntry.FindStringSubmatch(line); m != nil {
			name = m[1]
			continue
		}
		m := mountEntry.FindStringSubmatch(line)
		if m == nil {
			continue
		}
		live := m[1] == ""
		switch m[2] {
		case "path":
			if strings.Trim(m[3], `"'`) == hostPath {
				volume.seen = true
				volume.live = volume.live || live
				volumes[name] = true
			}
		case "mountPath":
			mounts = append(mounts, mountLine{name, live})
		}
	}
	for _, ml := range mounts {
		if volumes[ml.name] {
			mount.seen = true
			mount.live = mount.live || ml.live
		}
	}
	return volume, mount
}

func liveness(live bool) string {
	if live {
		return "enabled"
	}
	return "commented out"
}

func keys(m map[string]string) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}

func missing(all map[string]string, have []string) []string {
	got := map[string]bool{}
	for _, h := range have {
		got[h] = true
	}
	var out []string
	for k := range all {
		if !got[k] {
			out = append(out, k)
		}
	}
	return out
}

// The fixture pieces the discrimination tests assemble per-node agent DaemonSet
// documents from: a head ending in an open args list, and the /run/log/journal volume
// and mount, each live or commented out.
const (
	head           = "apiVersion: apps/v1\nkind: DaemonSet\nspec:\n  template:\n    spec:\n      containers:\n        - name: agent\n          command: [\"" + AgentCommand + "\"]\n          args:\n"
	liveMount      = "          volumeMounts:\n            - name: runlogjournal\n              mountPath: /run/log/journal\n"
	commentedMount = "          volumeMounts:\n            #- name: runlogjournal\n            #  mountPath: /run/log/journal\n"
	liveVolume     = "      volumes:\n        - name: runlogjournal\n          hostPath:\n            path: /run/log/journal\n"
	commentedVol   = "      volumes:\n        #- name: runlogjournal\n        #  hostPath:\n        #    path: /run/log/journal\n"
)

// journal is the one-row pipeline the fixtures are judged against.
var journal = hostPathPipeline{flag: "journald", hostPath: "/run/log/journal", why: "test"}

func TestHostMountGuardCatchesAFlagWithoutItsMount(t *testing.T) {
	for _, tc := range []struct {
		name, doc    string
		wantOffered  bool
		wantProblems int
	}{
		{
			name:         "flag offered, no mount anywhere",
			doc:          head + "            #- -journald\n",
			wantOffered:  true,
			wantProblems: 2,
		},
		{
			name:         "flag live, mount and volume still commented out",
			doc:          head + "            - -journald\n" + commentedMount + commentedVol,
			wantOffered:  true,
			wantProblems: 2,
		},
		{
			name:        "both commented out: a clean offer",
			doc:         head + "            #- -journald\n" + commentedMount + commentedVol,
			wantOffered: true,
		},
		{
			name:        "all live",
			doc:         head + "            - -journald\n" + liveMount + liveVolume,
			wantOffered: true,
		},
		{
			name:         "volume kept, its mount deleted",
			doc:          head + "            - -journald\n" + liveVolume,
			wantOffered:  true,
			wantProblems: 1,
		},
		{
			name:         "a mount of a DIFFERENT volume does not count",
			doc:          head + "            - -journald\n          volumeMounts:\n            - name: varlog\n              mountPath: /run/log/journal\n" + liveVolume,
			wantOffered:  true,
			wantProblems: 1,
		},
		{
			name: "prose alone is not a mount",
			doc: head + "            #- -journald\n" +
				"            # A volatile journal lives only under /run/log/journal, which\n" +
				"            # the mountPath: below would cover if it were still here.\n",
			wantOffered:  true,
			wantProblems: 2,
		},
		{
			name: "a template comment is not a mount either",
			// Unstripped, these lines would read as a LIVE volume and mount.
			doc: stripTemplateComments(head + "            - -journald\n" +
				"            {{- /* what the enabled branch renders:\n" +
				"            - name: runlogjournal\n" +
				"              mountPath: /run/log/journal\n" +
				"        - name: runlogjournal\n" +
				"          hostPath:\n" +
				"            path: /run/log/journal\n" +
				"            */}}\n"),
			wantOffered:  true,
			wantProblems: 2,
		},
		{
			name: "-journald-dir alone is a different flag and offers nothing",
			doc:  head + "            - -journald-dir=/run/log/journal\n",
		},
		{
			// YAML strips the quotes, so this runs the pipeline as a bare flag does.
			name:         "a quoted flag is a flag",
			doc:          head + "            - \"-journald\"\n",
			wantOffered:  true,
			wantProblems: 2,
		},
		{
			name:         "a single-quoted GNU-spelled flag is a flag",
			doc:          head + "            - '--journald'\n",
			wantOffered:  true,
			wantProblems: 2,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if !isKind(tc.doc, "DaemonSet") || !isAgentDoc(tc.doc) {
				t.Fatal("fixture is not recognised as a per-node agent document")
			}
			offered, problems := hostMountProblems(tc.doc, journal)
			if offered != tc.wantOffered || len(problems) != tc.wantProblems {
				t.Errorf("offered=%v problems=%d %q, want offered=%v problems=%d", offered, len(problems), problems, tc.wantOffered, tc.wantProblems)
			}
		})
	}
}

// The shipped manifest without its volume and mount lines: the prose that still names
// every path must not satisfy the guard.
func TestHostMountGuardFiresOnTheShippedManifestWithItsMountsDeleted(t *testing.T) {
	var deploy string
	for key, doc := range agentDaemonSetDocs(t, manifestDirs...) {
		if strings.Contains(key, "deploy") {
			deploy = doc
		}
	}
	if deploy == "" {
		t.Fatal("deploy/agent.yaml's DaemonSet was not found")
	}
	for _, p := range hostPathPipelines {
		if _, problems := hostMountProblems(deploy, p); len(problems) != 0 {
			t.Fatalf("fixture: the shipped manifest already fails for %s: %v", p.hostPath, problems)
		}
		var kept []string
		for line := range strings.SplitSeq(deploy, "\n") {
			if m := mountEntry.FindStringSubmatch(line); m != nil && strings.Contains(m[3], strings.TrimPrefix(p.hostPath, "/")) {
				continue // the volume's path: line and the mount's mountPath: line
			}
			kept = append(kept, line)
		}
		stripped := strings.Join(kept, "\n")
		if !strings.Contains(stripped, p.hostPath) {
			t.Fatalf("fixture: no prose names %s once its entries are gone, so this does not reproduce the vacuous pass", p.hostPath)
		}
		if _, problems := hostMountProblems(stripped, p); len(problems) == 0 {
			t.Errorf("deploy/agent.yaml with every volume and mount line for %s deleted still passes the host-mount guard", p.hostPath)
		}
	}
}

// The cross-document rules, which the shipped tree cannot exercise negatively because
// it satisfies them.
func TestHostMountGuardRequiresParityAcrossAgentManifests(t *testing.T) {
	var (
		cleanOffer = head + "            #- -journald\n" + commentedMount + commentedVol
		liveOffer  = head + "            - -journald\n" + liveMount + liveVolume
		noOffer    = head + "            - -logs\n"
	)
	for _, tc := range []struct {
		name string
		docs map[string]string
		want int
	}{
		{"every document offers it, commented out", map[string]string{"chart#0": cleanOffer, "deploy#0": cleanOffer}, 0},
		{"one live, one commented out", map[string]string{"chart#0": liveOffer, "deploy#0": cleanOffer}, 0},
		{"only one install path offers it", map[string]string{"chart#0": liveOffer, "deploy#0": noOffer}, 1},
		{"no install path offers it", map[string]string{"chart#0": noOffer, "deploy#0": noOffer}, 1},
		{
			// Both rules fire: the offering document lacks its mount, and the other does
			// not offer the flag.
			"the one offer is also missing its mount",
			map[string]string{"chart#0": head + "            - -journald\n", "deploy#0": noOffer},
			3,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := hostMountViolations(tc.docs, []hostPathPipeline{journal}); len(got) != tc.want {
				t.Errorf("hostMountViolations = %d %q, want %d", len(got), got, tc.want)
			}
		})
	}
}

// Keyed by path alone, the second document would hide the first, which is the broken
// one here.
func TestTwoAgentDaemonSetsInOneFileAreBothChecked(t *testing.T) {
	dir := t.TempDir()
	broken := head + "            - -journald\n"
	clean := head + "            #- -journald\n" + commentedMount + commentedVol
	if err := os.WriteFile(filepath.Join(dir, "two.yaml"), []byte(broken+"---\n"+clean), 0o600); err != nil {
		t.Fatal(err)
	}
	docs := agentDaemonSetDocs(t, dir)
	if len(docs) != 2 {
		t.Fatalf("agentDaemonSetDocs found %d documents %v in a file holding two agent DaemonSets", len(docs), keys(docs))
	}
	if got := hostMountViolations(docs, []hostPathPipeline{journal}); len(got) != 2 {
		t.Errorf("hostMountViolations = %d %q, want the first document's 2 problems (no volume, no mount)", len(got), got)
	}
}
