// SPDX-License-Identifier: MIT

package chartcheck

import (
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"sigs.k8s.io/yaml"

	"github.com/JohanLindvall/kubescrape/internal/manifestcheck"
)

// The singleton uses one ConfigMap and one Lease, so every verb but `create` must
// be scoped to those names. An unscoped `update` would reach the agent-config
// ConfigMap in the same namespace, and with it where every agent sends its logs.
// The names must equal those the same manifest passes in flags, or the binary's
// defaults. `create` is exempt because RBAC ignores resourceNames on it, and create
// alone cannot change an object that exists.
var scopedEventsResources = []struct {
	resource string // the RBAC resource whose get/update must be name-scoped
	flag     string // the flag naming the ONE object the code touches
}{
	{resource: "configmaps", flag: "events-position-configmap"},
	{resource: "leases", flag: "events-lease"},
}

type rbacRule struct {
	APIGroups     []string `json:"apiGroups"`
	Resources     []string `json:"resources"`
	Verbs         []string `json:"verbs"`
	ResourceNames []string `json:"resourceNames"`
}

type rbacDoc struct {
	Kind  string     `json:"kind"`
	Rules []rbacRule `json:"rules"`
}

// eventsFlagValue returns the value the manifest passes to -flag, in either dash
// spelling and quoted or not, or else the documented default. Missing a spelling
// would judge the Role against a name the manifest does not use.
func eventsFlagValue(t *testing.T, manifest, flag string) string {
	t.Helper()
	re := regexp.MustCompile(`(?m)^\s*-\s+["']?--?` + regexp.QuoteMeta(flag) + `=([^\s"']+)["']?\s*$`)
	if m := re.FindStringSubmatch(manifest); m != nil {
		return m[1]
	}
	return flagDefaultFromDocs(t, flag)
}

func TestEventsFlagValueReadsEverySpelling(t *testing.T) {
	for _, line := range []string{
		"            - -events-lease=custom-lease",
		"            - --events-lease=custom-lease",
		`            - "-events-lease=custom-lease"`,
		`            - '--events-lease=custom-lease'`,
	} {
		if got := eventsFlagValue(t, "args:\n"+line+"\n", "events-lease"); got != "custom-lease" {
			t.Errorf("%s: eventsFlagValue = %q, want %q", strings.TrimSpace(line), got, "custom-lease")
		}
	}
}

// assertEventsRBACIsScoped requires every Role rule with a verb beyond `create` on
// the two resources to carry exactly the name the manifest's flags give.
func assertEventsRBACIsScoped(t *testing.T, where, manifest string) {
	t.Helper()
	checked := 0
	for _, doc := range manifestcheck.Documents(manifest) {
		var d rbacDoc
		if err := yaml.Unmarshal([]byte(doc), &d); err != nil {
			continue // not a Kubernetes object (helm's leading comment block, say)
		}
		if d.Kind != "Role" && d.Kind != "ClusterRole" {
			continue
		}
		for _, rule := range d.Rules {
			for _, want := range scopedEventsResources {
				if !slices.Contains(rule.Resources, want.resource) {
					continue
				}
				beyondCreate := false
				for _, v := range rule.Verbs {
					if v != "create" {
						beyondCreate = true
					}
				}
				if !beyondCreate {
					continue // the unscoped create rule
				}
				checked++
				name := eventsFlagValue(t, manifest, want.flag)
				if len(rule.ResourceNames) != 1 || rule.ResourceNames[0] != name {
					t.Errorf("%s: %s rule with verbs %v on %q has resourceNames %v, want exactly [%q] — "+
						"the code names one %s (-%s) and nothing else, and an unscoped write reaches every "+
						"other ConfigMap/Lease in the namespace, the agent-config ConfigMap included",
						where, d.Kind, rule.Verbs, want.resource, rule.ResourceNames, name, want.resource, want.flag)
				}
			}
		}
	}
	// Zero rules checked would be a green test that asserts nothing.
	if checked != len(scopedEventsResources) {
		t.Errorf("%s: checked %d name-scoped rules, want %d (one per resource in scopedEventsResources); "+
			"the Role's shape has changed and this guard no longer sees it", where, checked, len(scopedEventsResources))
	}
}

// The events reader only lists and watches core/v1 Events. `get` or an
// events.k8s.io rule would be a grant nothing uses, which misleads an operator who
// manages RBAC by hand.
func assertEventsClusterRoleReadsOnlyWhatTheReaderReads(t *testing.T, where, manifest string) {
	t.Helper()
	seen := 0
	for _, doc := range manifestcheck.Documents(manifest) {
		var d rbacDoc
		if err := yaml.Unmarshal([]byte(doc), &d); err != nil {
			continue
		}
		if d.Kind != "ClusterRole" {
			continue
		}
		for _, rule := range d.Rules {
			if !slices.Contains(rule.Resources, "events") {
				continue
			}
			seen++
			if !slices.Contains(rule.APIGroups, "") || len(rule.APIGroups) != 1 {
				t.Errorf("%s: ClusterRole rule on events has apiGroups %v, want exactly [\"\"] — "+
					"the reader uses CoreV1() and never EventsV1(), so an events.k8s.io grant is "+
					"unexercised and misdescribes which representation is read",
					where, rule.APIGroups)
			}
			if !equalSets(rule.Verbs, []string{"list", "watch"}) {
				t.Errorf("%s: ClusterRole rule on events has verbs %v, want exactly [list watch] — "+
					"the reader does one LIST (paginated on a relist) plus one WATCH and no "+
					"single-object Get; `get` here is a grant nothing exercises",
					where, rule.Verbs)
			}
		}
	}
	// More or fewer rules means the scan no longer sees the grant.
	if seen != 1 {
		t.Errorf("%s: found %d ClusterRole rules granting `events`, want 1; the events singleton's "+
			"one cluster-wide grant has changed shape and this guard no longer sees it", where, seen)
	}
}

// equalSets compares two verb lists, ignoring order.
func equalSets(got, want []string) bool {
	if len(got) != len(want) {
		return false
	}
	for _, w := range want {
		if !slices.Contains(got, w) {
			return false
		}
	}
	return true
}

// Non-default names, so that a hardcoded resourceNames fails.
func TestEventsRoleScopesWritesToTheObjectsTheFlagsName(t *testing.T) {
	helm := helmBin(t)
	out, err := helmTemplate(helm, "monitoring",
		"--set", "events.enabled=true",
		"--set", "events.leaseName=custom-leader-lease",
		"--set", "events.positionConfigMap=custom-position-cm",
	)
	if err != nil {
		t.Fatalf("helm template failed: %v\n%s", err, out)
	}
	assertEventsRBACIsScoped(t, "rendered chart (events.enabled)", string(out))
	assertEventsClusterRoleReadsOnlyWhatTheReaderReads(t, "rendered chart (events.enabled)", string(out))
}

// deploy/events.yaml passes neither flag, so it is judged against the binary's
// defaults.
func TestDeployEventsRoleScopesWritesLikeTheChart(t *testing.T) {
	t.Parallel()
	path := filepath.Join("..", "..", "deploy", "events.yaml")
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading %s: %v", path, err)
	}
	assertEventsRBACIsScoped(t, path, string(b))
	assertEventsClusterRoleReadsOnlyWhatTheReaderReads(t, path, string(b))
	// The chart's values and the flag defaults are separate copies of the same names.
	values, err := os.ReadFile(filepath.Join(chartDir, "values.yaml"))
	if err != nil {
		t.Fatalf("reading values.yaml: %v", err)
	}
	for _, want := range scopedEventsResources {
		def := flagDefaultFromDocs(t, want.flag)
		if !strings.Contains(string(values), ": "+def) {
			t.Errorf("charts/kubescrape/values.yaml no longer defaults to %q, the binary's default for -%s "+
				"that deploy/events.yaml's resourceNames rely on; the two install paths have drifted", def, want.flag)
		}
	}
}
