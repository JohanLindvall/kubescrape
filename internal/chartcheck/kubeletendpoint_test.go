// SPDX-License-Identifier: MIT

package chartcheck

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// The manifests pass https://$(NODE_IP):10250. Brackets around the variable would
// fix IPv6 nodes and break IPv4 ones ("[10.0.0.5]" is an invalid IP-literal), so
// the agent adds them once it sees the expanded value. A literal IPv6 host in an
// operator's own values does need brackets; only the variable is checked.
func TestKubeletEndpointIsNotStaticallyBracketedAroundTheEnvVar(t *testing.T) {
	helm := helmBin(t)
	out, err := helmTemplate(helm, "monitoring", "--show-only", "templates/agent.yaml")
	if err != nil {
		t.Fatalf("helm template failed: %v\n%s", err, out)
	}
	deploy, err := os.ReadFile(filepath.Join("..", "..", "deploy", "agent.yaml"))
	if err != nil {
		t.Fatalf("reading deploy/agent.yaml: %v", err)
	}

	arg := regexp.MustCompile(`(?m)^\s*-\s+-kubelet-endpoint=(\S+)\s*$`)
	surfaces := map[string]string{
		"rendered chart":    string(out),
		"deploy/agent.yaml": string(deploy),
	}
	values := map[string]string{}
	for name, body := range surfaces {
		m := arg.FindStringSubmatch(body)
		if m == nil {
			t.Fatalf("%s passes no -kubelet-endpoint; the default that this guard is about has moved", name)
		}
		values[name] = m[1]
		if strings.Contains(m[1], "[$(") || strings.Contains(m[1], "[${") {
			t.Errorf("%s renders -kubelet-endpoint=%s: bracketing the env-var expansion makes the URL "+
				"`https://[10.0.0.5]:10250` on an IPv4 cluster, which Go rejects as an invalid IP-literal. "+
				"One static value cannot serve both families — the agent brackets the host itself.", name, m[1])
		}
	}
	if a, b := values["rendered chart"], values["deploy/agent.yaml"]; a != b {
		t.Errorf("-kubelet-endpoint differs between the install paths: chart %q, deploy/agent.yaml %q — "+
			"an IPv6 caveat fixed in one and not the other is exactly the drift this pins", a, b)
	}
}
