// SPDX-License-Identifier: MIT

package chartcheck

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/yaml"

	"github.com/JohanLindvall/kubescrape/internal/manifestcheck"
)

// renderedPods returns the pod template of every rendered workload, keyed
// "<kind>/<name>".
func renderedPods(t *testing.T, rendered string) map[string]corev1.PodSpec {
	t.Helper()
	pods := map[string]corev1.PodSpec{}
	for _, doc := range manifestcheck.Documents(rendered) {
		var w struct {
			Kind     string `json:"kind"`
			Metadata struct {
				Name string `json:"name"`
			} `json:"metadata"`
			Spec struct {
				Template struct {
					Spec corev1.PodSpec `json:"spec"`
				} `json:"template"`
			} `json:"spec"`
		}
		if err := yaml.Unmarshal([]byte(doc), &w); err != nil {
			t.Fatalf("unmarshal: %v\n%s", err, doc)
		}
		switch w.Kind {
		case "DaemonSet", "Deployment", "StatefulSet":
			pods[w.Kind+"/"+w.Metadata.Name] = w.Spec.Template.Spec
		}
	}
	return pods
}

func agentBinaryPods(pods map[string]corev1.PodSpec) map[string]corev1.PodSpec {
	out := map[string]corev1.PodSpec{}
	for key, spec := range pods {
		for _, c := range spec.Containers {
			if slices.Contains(c.Command, manifestcheck.AgentCommand) {
				out[key] = spec
			}
		}
	}
	return out
}

func writeValues(t *testing.T, text string) string {
	t.Helper()
	f := filepath.Join(t.TempDir(), "values.yaml")
	if err := os.WriteFile(f, []byte(text), 0o600); err != nil {
		t.Fatal(err)
	}
	return f
}

// -transforms-file works on every workload that runs the agent binary, so each
// must be able to mount the file; the agent refuses to start if it is missing.
func TestEveryAgentBinaryWorkloadMountsItsExtraVolumes(t *testing.T) {
	helm := helmBin(t)
	// The singleton gets no other volume here, so its volume list must not depend on
	// one.
	const transforms = `
  extraArgs: ["-transforms-file=/etc/kubescrape/transforms/transforms.yaml"]
  extraVolumes:
    - {name: transforms, configMap: {name: my-transforms}}
  extraVolumeMounts:
    - {name: transforms, mountPath: /etc/kubescrape/transforms, readOnly: true}
`
	f := writeValues(t, "agent:"+transforms+
		"events:\n  enabled: true"+transforms+
		"serviceGraph:\n  enabled: true\n  tokenSecret: {name: sg-token}"+transforms)
	out, err := helmTemplate(helm, "monitoring", "-f", f)
	if err != nil {
		t.Fatalf("helm template failed: %v\n%s", err, out)
	}
	pods := agentBinaryPods(renderedPods(t, string(out)))
	if len(pods) != 3 {
		t.Fatalf("rendered %d agent-binary workloads, want 3 (the DaemonSet, the events singleton, the trace tier)", len(pods))
	}
	for key, spec := range pods {
		vol := slices.IndexFunc(spec.Volumes, func(v corev1.Volume) bool {
			return v.Name == "transforms" && v.ConfigMap != nil && v.ConfigMap.Name == "my-transforms"
		})
		if vol < 0 {
			t.Errorf("%s: no `transforms` ConfigMap volume; its extraVolumes were not rendered", key)
		}
		c := spec.Containers[0]
		mount := slices.IndexFunc(c.VolumeMounts, func(m corev1.VolumeMount) bool {
			return m.Name == "transforms" && m.MountPath == "/etc/kubescrape/transforms" && m.ReadOnly
		})
		if mount < 0 {
			t.Errorf("%s: no `transforms` mount at /etc/kubescrape/transforms; its extraVolumeMounts were not rendered", key)
		}
		if !slices.Contains(c.Args, "-transforms-file=/etc/kubescrape/transforms/transforms.yaml") {
			t.Errorf("%s: -transforms-file from extraArgs was not rendered", key)
		}
	}
}

const (
	configArg       = "-config=/etc/kubescrape/config/config.yaml"
	configMountPath = "/etc/kubescrape/config"
)

// -config without its mount is a CrashLoopBackOff, and a mount without the flag is
// config nothing reads. They must agree per workload: totals over the whole render
// could cancel out.
func TestEveryConfigFlagHasItsMount(t *testing.T) {
	helm := helmBin(t)
	fixtures, err := filepath.Glob(filepath.Join("testdata", "values", "*.yaml"))
	if err != nil || len(fixtures) == 0 {
		t.Fatalf("no value fixtures under testdata/values (err=%v)", err)
	}
	on := []string{"--set", "events.enabled=true", "--set", "serviceGraph.enabled=true",
		"--set", "serviceGraph.tokenSecret.name=sg-token"}
	cases := map[string][]string{}
	for _, f := range fixtures {
		cases["fixture "+filepath.Base(f)] = []string{"-f", f}
	}
	for _, set := range []string{
		"",
		"agent.staticAttrs.foo=bar",
		"networkPolicy.enabled=true",
		"agent.ingest.enabled=true,networkPolicy.enabled=true",
		"service.scrapeAuthSecrets=true,service.scrapeAuthToken.existingSecret=tok",
		"service.scrapeAuthSecrets=true,service.scrapeAuthToken.value=tok",
		"events.enabled=false,azure.enabled=true,agent.staticAttrs.foo=bar",
	} {
		if set == "" {
			cases["defaults"] = nil
			continue
		}
		cases["--set "+set] = []string{"--set", set}
	}
	configMap := releaseName + "-agent-config"
	for name, args := range cases {
		out, err := helmTemplate(helm, "monitoring", slices.Concat(on, args)...)
		if err != nil {
			t.Fatalf("%s: helm template failed: %v\n%s", name, err, out)
		}
		pods := renderedPods(t, string(out))
		withFlag := 0
		for key, spec := range pods {
			var flag, mount bool
			for _, c := range spec.Containers {
				flag = flag || slices.Contains(c.Args, configArg)
				mount = mount || slices.ContainsFunc(c.VolumeMounts, func(m corev1.VolumeMount) bool {
					return m.Name == "config" && m.MountPath == configMountPath
				})
			}
			volume := slices.ContainsFunc(spec.Volumes, func(v corev1.Volume) bool {
				return v.Name == "config" && v.ConfigMap != nil && v.ConfigMap.Name == configMap
			})
			if flag != mount || flag != volume {
				t.Errorf("%s: %s renders %s=%v, a `config` mount at %s=%v and the %s volume=%v — all three or none",
					name, key, configArg, flag, configMountPath, mount, configMap, volume)
			}
			if flag {
				withFlag++
			}
		}
		// staticAttrs always renders a config, and every agent-binary workload reads it.
		if strings.Contains(name, "staticAttrs") {
			if want := len(agentBinaryPods(pods)); withFlag != want || want == 0 {
				t.Errorf("%s: %d workloads render %s, want every agent-binary workload (%d)", name, withFlag, configArg, want)
			}
		}
	}
}

// The agent refuses an empty consumer group, so the render must too, before the
// rollout starts.
func TestEmptyAzureConsumerGroupIsRefusedAtTemplateTime(t *testing.T) {
	helm := helmBin(t)
	base := []string{"--set", "azure.enabled=true", "--set", "azure.eventhub.namespace=myns.servicebus.windows.net"}
	if out, err := helmTemplate(helm, "monitoring", base...); err != nil {
		t.Fatalf("the default group was refused: %v\n%s", err, out)
	}
	out, err := helmTemplate(helm, "monitoring", append(base, "--set-string", "azure.eventhub.group=")...)
	if err == nil {
		t.Fatalf("azure.eventhub.group=\"\" rendered; the agent refuses an empty group at startup:\n%s", out)
	}
	if !strings.Contains(string(out), jsonPointer("azure.eventhub.group")) {
		t.Errorf("the refusal does not name azure.eventhub.group: %s", out)
	}
}

// An empty key means the Secret's `token` key. Rendered as is, the flag would name
// the mount directory and every token read would fail.
func TestEmptySecretKeysFallBackToTheTokenKey(t *testing.T) {
	helm := helmBin(t)
	out := renderAllWorkloads(t, helm,
		"agent.otlp.bearerTokenSecret.name=otlp", "agent.otlp.bearerTokenSecret.key=",
		"service.otlp.bearerTokenSecret.name=otlp", "service.otlp.bearerTokenSecret.key=",
		"service.scrapeAuthSecrets=true", "service.scrapeAuthToken.value=tok", "service.scrapeAuthToken.key=",
		"agent.debug.tokenSecret.name=dbg", "agent.debug.tokenSecret.key=",
		"serviceGraph.tokenSecret.key=")
	seen := map[string]int{}
	for key, spec := range renderedPods(t, out) {
		for _, arg := range spec.Containers[0].Args {
			name, value, ok := strings.Cut(strings.TrimPrefix(arg, "-"), "=")
			if !ok || !strings.HasSuffix(name, "token-file") {
				continue
			}
			seen[name]++
			if !strings.HasSuffix(value, "/token") {
				t.Errorf("%s: -%s=%s; an empty key must name the `token` key, not the mount directory", key, name, value)
			}
		}
	}
	for name, want := range map[string]int{
		"otlp-bearer-token-file":   4,
		"scrape-auth-token-file":   2,
		"debug-token-file":         3,
		"service-graph-token-file": 1,
	} {
		if seen[name] != want {
			t.Errorf("-%s rendered on %d workloads, want %d", name, seen[name], want)
		}
	}
}
