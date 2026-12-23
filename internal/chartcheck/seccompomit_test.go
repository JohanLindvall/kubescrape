// SPDX-License-Identifier: MIT

package chartcheck

import (
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// An operator whose policy forbids seccompProfile must set it to `null`. helm
// merges a user's `{}` into the chart's default map, so that omits nothing, and
// without an error. Both halves are pinned because `{}` is what a reader would
// try first.
func TestSeccompProfileIsOmittedByNullNotEmptyMap(t *testing.T) {
	helm := helmBin(t)
	const on = "serviceGraph.enabled=true,serviceGraph.tokenSecret.name=sg,events.enabled=true"

	render := func(t *testing.T, valuesYAML string) string {
		t.Helper()
		dir := t.TempDir()
		f := filepath.Join(dir, "values.yaml")
		if err := os.WriteFile(f, []byte(valuesYAML), 0o600); err != nil {
			t.Fatal(err)
		}
		out, err := helmTemplate(helm, "monitoring", "--set", on, "-f", f)
		if err != nil {
			t.Fatalf("helm template with %q failed: %v\n%s", valuesYAML, err, out)
		}
		return string(out)
	}

	if n := strings.Count(render(t, "{}\n"), "seccompProfile:"); n != 4 {
		t.Fatalf("the default renders seccompProfile on %d workloads, want 4 "+
			"(agent DaemonSet, metadata service, events singleton, trace tier)", n)
	}

	if got := render(t, "seccompProfile: null\n"); strings.Contains(got, "seccompProfile:") {
		t.Error("`seccompProfile: null` still rendered the field: the one documented way to " +
			"omit it does not omit it, and an operator whose admission policy refuses the " +
			"field has no way to satisfy it through values")
	}

	// If helm stops merging maps, the advice in values.yaml and _helpers.tpl is wrong.
	if n := strings.Count(render(t, "seccompProfile: {}\n"), "seccompProfile:"); n != 4 {
		t.Errorf("`seccompProfile: {}` rendered the field on %d workloads, want 4: helm no "+
			"longer coalesces an empty user map onto the chart default, so the "+
			"`null, NOT {}` comments in values.yaml and _helpers.tpl "+
			"(kubescrape.podSecurityContext) are now misleading and must be updated", n)
	}
}

// seccompCarriers are the files that must carry the instruction. The scan for
// wrong advice reads every file in the chart.
var seccompCarriers = []string{
	"values.yaml",
	"templates/_helpers.tpl",
}

// wrongSeccompAdvice returns every file under root that says to omit
// seccompProfile with `{}`.
func wrongSeccompAdvice(root string) ([]string, error) {
	var bad []string
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		b, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		text := string(b)
		if strings.Contains(text, "`seccompProfile: {}` to omit") || strings.Contains(text, "Set to `{}`") {
			bad = append(bad, path)
		}
		return nil
	})
	return bad, err
}

// The documentation must match what the renders above prove. This half needs no
// helm.
func TestSeccompDocumentationSaysNullNotEmptyMap(t *testing.T) {
	bad, err := wrongSeccompAdvice(chartDir)
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range bad {
		t.Errorf("%s tells the operator to omit the seccompProfile with `{}`, which "+
			"TestSeccompProfileIsOmittedByNullNotEmptyMap proves does nothing (helm coalesces "+
			"the empty map onto the chart default). It must say `null`", path)
	}
	for _, rel := range seccompCarriers {
		b, err := os.ReadFile(filepath.Join(chartDir, rel))
		if err != nil {
			t.Fatal(err)
		}
		if text := string(b); !strings.Contains(text, "seccompProfile") || !strings.Contains(text, "`null`") {
			t.Errorf("%s no longer tells the operator to omit seccompProfile with `null`; if the instruction moved, move it in seccompCarriers", rel)
		}
	}
}

// Wrong advice must be found in a file that nobody listed.
func TestSeccompDocumentationScanReadsEveryFileInTheChart(t *testing.T) {
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "templates", "extra"), 0o700); err != nil {
		t.Fatal(err)
	}
	newTemplate := filepath.Join(root, "templates", "extra", "worker.yaml")
	for path, text := range map[string]string{
		filepath.Join(root, "values.yaml"): "# seccompProfile: set to `null` to omit it.\n",
		newTemplate:                        "{{- /* seccompProfile: Set to `{}` in values to omit it. */}}\n",
	} {
		if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	bad, err := wrongSeccompAdvice(root)
	if err != nil {
		t.Fatal(err)
	}
	if len(bad) != 1 || bad[0] != newTemplate {
		t.Errorf("wrongSeccompAdvice = %q, want exactly [%s]", bad, newTemplate)
	}
}
