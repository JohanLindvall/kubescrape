// SPDX-License-Identifier: MIT

// Package chartcheck renders the Helm chart and pins its template logic, with one
// golden file per value fixture and with rules a regenerated golden cannot relax.
//
// It needs the helm version pinned in hack/helm-version (`make helm-lint`
// installs it), because rendered whitespace differs between helm versions. Without
// it the tests skip, or fail under CI. Regenerate the goldens after an intended
// template change with:
//
//	go test ./internal/chartcheck -run TestChartGolden -update-chart-golden
//
// A fixture must pin everything nondeterministic, such as the scrape-auth token,
// which the chart otherwise generates at random.
package chartcheck

import (
	"bytes"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

var updateChartGolden = flag.Bool("update-chart-golden", false, "rewrite testdata/golden from the current chart")

// pinnedHelmVersion reads the version that hack/ensure-helm.sh installs.
func pinnedHelmVersion() (string, error) {
	b, err := os.ReadFile(filepath.Join("..", "..", "hack", "helm-version"))
	if err != nil {
		return "", fmt.Errorf("reading the helm pin: %w", err)
	}
	v := strings.TrimSpace(string(b))
	if v == "" {
		return "", errors.New("hack/helm-version is empty")
	}
	return v, nil
}

// helmVersion returns a helm binary's version without the "+gSHA" build suffix.
func helmVersion(bin string) (string, error) {
	out, err := exec.Command(bin, "version", "--short").Output()
	if err != nil {
		return "", err
	}
	v, _, _ := strings.Cut(strings.TrimSpace(string(out)), "+")
	return v, nil
}

type helmResolution struct {
	path   string // the pinned binary; "" when none was found
	want   string // the pinned version
	detail string // what was found instead, for the skip or failure message
	err    error  // the pin itself could not be read
}

// findHelm looks for the pinned helm once per test binary; helmBin decides per
// test whether to skip or fail.
var findHelm = sync.OnceValue(func() helmResolution {
	want, err := pinnedHelmVersion()
	if err != nil {
		return helmResolution{err: err}
	}
	var candidates []string
	if p, err := filepath.Abs("../../hack/bin/helm"); err == nil {
		if _, statErr := os.Stat(p); statErr == nil {
			candidates = append(candidates, p)
		}
	}
	if p, err := exec.LookPath("helm"); err == nil {
		candidates = append(candidates, p)
	}
	// A helm from anywhere is fine, but only at the pinned version.
	var found []string
	for _, p := range candidates {
		got, err := helmVersion(p)
		if err != nil {
			continue
		}
		if got == want {
			return helmResolution{path: p, want: want}
		}
		found = append(found, p+" ("+got+")")
	}
	detail := "no helm binary found (hack/bin/helm or PATH)"
	if len(found) > 0 {
		detail = "found " + strings.Join(found, ", ") + " but the goldens are recorded under " + want
	}
	return helmResolution{want: want, detail: detail}
})

func helmBin(t *testing.T) string {
	t.Helper()
	r := findHelm()
	if r.err != nil {
		t.Fatal(r.err)
	}
	if r.path != "" {
		return r.path
	}
	// CI must fail and not skip: a green check there is read as coverage. GitHub
	// Actions sets CI=true.
	if os.Getenv("CI") != "" {
		t.Fatal("chart golden guard needs helm " + r.want + ": " + r.detail +
			" — bootstrap it with hack/ensure-helm.sh (see .github/workflows/ci.yml)")
	}
	t.Skip("chart golden guard needs helm " + r.want + ": " + r.detail +
		"; run `make helm-lint` once to bootstrap it")
	return ""
}

const chartDir = "../../charts/kubescrape"

const releaseName = "kubescrape"

// helmTemplate renders the chart into namespace ns. The output is combined, so a
// refusal's reason is in it.
func helmTemplate(helm, ns string, args ...string) ([]byte, error) {
	full := append([]string{"template", releaseName, chartDir, "--namespace", ns}, args...)
	return exec.Command(helm, full...).CombinedOutput()
}

func TestChartGolden(t *testing.T) {
	helm := helmBin(t)
	fixtures, err := filepath.Glob(filepath.Join("testdata", "values", "*.yaml"))
	if err != nil || len(fixtures) == 0 {
		t.Fatalf("no value fixtures under testdata/values (err=%v)", err)
	}
	for _, fixture := range fixtures {
		name := strings.TrimSuffix(filepath.Base(fixture), ".yaml")
		t.Run(name, func(t *testing.T) {
			// The release name and namespace are part of the rendered output.
			out, err := helmTemplate(helm, "monitoring", "-f", fixture)
			if err != nil {
				t.Fatalf("helm template failed: %v\n%s", err, out)
			}
			golden := filepath.Join("testdata", "golden", name+".yaml")
			if *updateChartGolden {
				if err := os.MkdirAll(filepath.Dir(golden), 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(golden, out, 0o644); err != nil {
					t.Fatal(err)
				}
				return
			}
			want, err := os.ReadFile(golden)
			if err != nil {
				t.Fatalf("%v — regenerate with: go test ./internal/chartcheck -run TestChartGolden -update-chart-golden", err)
			}
			if !bytes.Equal(out, want) {
				t.Errorf("rendered chart differs from %s:\n%s\nIf the change is intended, regenerate with: go test ./internal/chartcheck -run TestChartGolden -update-chart-golden",
					golden, unifiedDiff(t, want, out))
			}
		})
	}
}

func unifiedDiff(t *testing.T, want, got []byte) string {
	t.Helper()
	dir := t.TempDir()
	wantPath := filepath.Join(dir, "want.yaml")
	gotPath := filepath.Join(dir, "got.yaml")
	if os.WriteFile(wantPath, want, 0o600) != nil || os.WriteFile(gotPath, got, 0o600) != nil {
		return "(diff unavailable)"
	}
	out, _ := exec.Command("diff", "-u", wantPath, gotPath).CombinedOutput()
	if len(out) == 0 {
		return "(files differ but diff produced no output)"
	}
	const maxDiff = 8000
	if len(out) > maxDiff {
		return string(out[:maxDiff]) + "\n… (diff truncated)"
	}
	return string(out)
}

// An unknown key must be refused, not ignored. That legal values are accepted is
// covered by the fixtures, which is why everything.yaml sets a non-empty
// nodeSelector and affinity and a fractional logs rate.
func TestValuesSchemaRejectsUnknownKeys(t *testing.T) {
	helm := helmBin(t)
	for _, set := range []string{
		"agent.ingest.grpcMaxRecvByte=1", // the typo the schema exists for
		"agent.injest.enabled=true",
		"servceGraph.enabled=true",
	} {
		out, err := helmTemplate(helm, "monitoring", "--set", set)
		if err == nil {
			t.Errorf("--set %s rendered fine; the schema should have refused it", set)
		} else if !strings.Contains(string(out), "Additional property") && !strings.Contains(string(out), "additional propert") {
			t.Errorf("--set %s failed for another reason: %s", set, out)
		}
	}
}

// The binary refuses to run the trace tier without a token, so the render must
// fail and name the value.
func TestServiceGraphWithoutTokenIsRefusedAtRender(t *testing.T) {
	helm := helmBin(t)

	out, err := helmTemplate(helm, "monitoring", "--set", "serviceGraph.enabled=true")
	if err == nil {
		t.Errorf("serviceGraph.enabled with no tokenSecret.name rendered fine; the binary refuses that flag list, so this is a CrashLoop shipped as a successful install:\n%s", out)
	} else if !strings.Contains(string(out), "serviceGraph.tokenSecret.name") {
		t.Errorf("the refusal does not name the value an operator has to set: %s", out)
	}

	if out, err := helmTemplate(helm, "monitoring",
		"--set", "serviceGraph.enabled=true",
		"--set", "serviceGraph.tokenSecret.name=kubescrape-service-graph"); err != nil {
		t.Errorf("naming a tokenSecret must render: %v\n%s", err, out)
	}
}

// helm's int64 parses "3MiB" to 0, which the agent reads as "no bound". The schema
// refuses it, and so must the template, because a parent chart's schema does not
// apply in subchart use.
func TestLogsMetricsMaxBytesRejectsHumanSizes(t *testing.T) {
	helm := helmBin(t)
	for _, extra := range [][]string{
		nil,                          // the schema pattern refuses it
		{"--skip-schema-validation"}, // the template guard refuses it
	} {
		out, err := helmTemplate(helm, "monitoring", append([]string{"--set", "agent.logsMetrics.maxBytes=3MiB"}, extra...)...)
		if err == nil {
			t.Errorf("maxBytes=3MiB rendered fine (extra flags %v); it must be refused, not parsed to 0:\n%s", extra, out)
		} else if !strings.Contains(string(out), "maxBytes") {
			t.Errorf("the refusal (extra flags %v) does not name maxBytes: %s", extra, out)
		}
	}
}
