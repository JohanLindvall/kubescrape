// SPDX-License-Identifier: MIT

package tailer

import "testing"

// Namespaces are read from the CRI filename at discovery, so a non-matching file is never
// opened. A logs.rules drop would first pay for reading and parsing it.
func TestSourceNamespaceSelection(t *testing.T) {
	cases := []struct {
		name string
		src  Source
		ns   string
		want bool
	}{
		{"no config accepts all", Source{Containerd: true}, "anything", true},
		{"allowlist match", Source{Containerd: true, Namespaces: []string{"team-*"}}, "team-a", true},
		{"allowlist miss", Source{Containerd: true, Namespaces: []string{"team-*"}}, "kube-system", false},
		{"exact allow", Source{Containerd: true, Namespaces: []string{"prod"}}, "prod", true},
		{"denylist wins over allow", Source{
			Containerd:        true,
			Namespaces:        []string{"team-*"},
			ExcludeNamespaces: []string{"team-scratch"},
		}, "team-scratch", false},
		{"denylist only", Source{Containerd: true, ExcludeNamespaces: []string{"kube-*"}}, "kube-system", false},
		{"denylist only, unrelated ns", Source{Containerd: true, ExcludeNamespaces: []string{"kube-*"}}, "prod", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cs := compileSources([]Source{tc.src}, "/var/log/containers", true)[0]
			if got := !cs.deniesNamespace(tc.ns) && cs.allowsNamespace(tc.ns); got != tc.want {
				t.Fatalf("accepts(%q) = %v, want %v", tc.ns, got, tc.want)
			}
		})
	}
}

// Pod labels are known only once metadata resolves: the file is tracked but never read.
func TestSourceLabelSelector(t *testing.T) {
	cs := compileSources([]Source{{
		Containerd: true,
		Selector:   map[string]string{"logging": "true", "tier": "web"},
	}}, "/var/log/containers", true)[0]

	if !cs.wantLabels(map[string]string{"logging": "true", "tier": "web", "extra": "x"}) {
		t.Error("a pod matching every selector key must be collected")
	}
	if cs.wantLabels(map[string]string{"logging": "true"}) {
		t.Error("a pod missing a selector key must not be collected")
	}
	if cs.wantLabels(map[string]string{"logging": "false", "tier": "web"}) {
		t.Error("a pod with a differing value must not be collected")
	}
	if cs.wantLabels(nil) {
		t.Error("a pod with no labels must not match a non-empty selector")
	}

	none := compileSources([]Source{{Containerd: true}}, "/var/log/containers", true)[0]
	if !none.wantLabels(nil) {
		t.Error("an empty selector must accept every pod")
	}
}

// The label must be present: a missing key reads as "", so an empty selector value would
// otherwise match every pod without the label.
func TestSourceSelectorEmptyValueRequiresThePresentLabel(t *testing.T) {
	cs := compileSources([]Source{{
		Containerd: true,
		Selector:   map[string]string{"tenant": ""},
	}}, "/var/log/containers", true)[0]

	if cs.wantLabels(nil) {
		t.Error("a pod with NO labels must not match selector {tenant: \"\"}")
	}
	if cs.wantLabels(map[string]string{"other": "x"}) {
		t.Error("a pod lacking the selector key must not match selector {tenant: \"\"}")
	}
	if !cs.wantLabels(map[string]string{"tenant": ""}) {
		t.Error("a pod that genuinely carries tenant=\"\" must match")
	}
	if cs.wantLabels(map[string]string{"tenant": "acme"}) {
		t.Error("a pod with a different value must not match")
	}

	// The same in a multi-key selector.
	both := compileSources([]Source{{
		Containerd: true,
		Selector:   map[string]string{"app": "api", "tenant": ""},
	}}, "/var/log/containers", true)[0]
	if both.wantLabels(map[string]string{"app": "api"}) {
		t.Error("the empty-valued selector key must still require presence")
	}
	if !both.wantLabels(map[string]string{"app": "api", "tenant": ""}) {
		t.Error("both keys present and equal must match")
	}
}

// path.Match fails for every input on a malformed pattern, which reads as "no match":
// unvalidated, a typo would silently collect nothing.
func TestInvalidNamespacePatternRejected(t *testing.T) {
	for _, s := range []Source{
		{Name: "a", Include: []string{"/var/log/containers/*.log"}, Containerd: true, Namespaces: []string{"prod["}},
		{Name: "b", Include: []string{"/var/log/containers/*.log"}, Containerd: true, ExcludeNamespaces: []string{"kube-["}},
	} {
		if _, err := ValidateSources([]Source{s}); err == nil {
			t.Errorf("source %q: an invalid namespace pattern must be rejected at startup", s.Name)
		}
	}
	if _, err := ValidateSources([]Source{{
		Name: "ok", Include: []string{"/var/log/containers/*.log"}, Containerd: true,
		Namespaces: []string{"team-*", "prod"},
	}}); err != nil {
		t.Errorf("valid patterns rejected: %v", err)
	}
}
