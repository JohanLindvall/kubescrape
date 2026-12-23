// SPDX-License-Identifier: MIT

// Tests for the -test-config harness (testconfig.go).
package main

import (
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeFile(t *testing.T, dir, name, content string) string {
	t.Helper()
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

// The harness runs scrub, enrich, rules and metrics in the tailer's order.
func TestRunConfigTests(t *testing.T) {
	dir := t.TempDir()
	cfgPath := writeFile(t, dir, "config.yaml", `
logScrubbing:
  builtin: [defaults]
logs:
  sources:
    - name: containerd
      include: ["/var/log/containers/*.log"]
      containerd: true
  rules:
    - action: drop
      matchRegexp: ["__line__=GET /healthz"]
logMetrics:
  metrics:
    - name: errors_total
      value: "1"
      match: ["level=error"]
`)
	cfg, err := loadAgentConfig(cfgPath)
	if err != nil {
		t.Fatal(err)
	}

	pass := writeFile(t, dir, "tests.yaml", `
tests:
  - name: health checks dropped
    line: 'GET /healthz 200 OK'
    expect:
      kept: false
  - name: bearer scrubbed and error counted
    line: 'level=error msg="x" auth="Bearer abc123token"'
    expect:
      kept: true
      severity: error
      body: 'level=error msg="x" auth="Bearer [REDACTED]"'
      metrics: [errors_total]
`)
	if err := runConfigTestsFor(t, *cfg, "", pass); err != nil {
		t.Fatalf("passing cases failed: %v", err)
	}

	fail := writeFile(t, dir, "fail.yaml", `
tests:
  - name: wrong expectation
    line: 'GET /healthz 200 OK'
    expect:
      kept: true
`)
	err = runConfigTestsFor(t, *cfg, "", fail)
	if err == nil || !strings.Contains(err.Error(), "1 of 1") {
		t.Fatalf("want a 1-of-1 failure, got %v", err)
	}
}

// Line assertions are evaluated on a pass without rules, so a case can assert
// both how a record parses and that it is dropped.
func TestRunConfigTestsAssertsOnDroppedRecords(t *testing.T) {
	dir := t.TempDir()
	cfgPath := writeFile(t, dir, "config.yaml", `
logs:
  sources:
    - name: containerd
      include: ["/var/log/containers/*.log"]
      containerd: true
  rules:
    - action: drop
      match: ["__severity__=error"]
`)
	cfg, err := loadAgentConfig(cfgPath)
	if err != nil {
		t.Fatal(err)
	}
	tests := writeFile(t, dir, "tests.yaml", `
tests:
  - name: dropped but still asserted
    line: 'level=error msg="boom"'
    expect:
      kept: false
      severity: error
      body: 'level=error msg="boom"'
`)
	if err := runConfigTestsFor(t, *cfg, "", tests); err != nil {
		t.Fatalf("severity/body assertions must hold for a dropped record: %v", err)
	}
}

// The harness must wire the emitter for emit_metric as run() does. The rule
// matches no line, so only the script can have produced the series.
func TestRunConfigTestsEvaluatesEmitMetric(t *testing.T) {
	dir := t.TempDir()
	cfgPath := writeFile(t, dir, "config.yaml", `
logMetrics:
  metrics:
    - name: script_lines_total
      type: gauge
      action: inc
      match: ["__line__=no line looks like this"]
`)
	cfg, err := loadAgentConfig(cfgPath)
	if err != nil {
		t.Fatal(err)
	}
	transforms := writeFile(t, dir, "transforms.yaml", "logs: |\n"+
		"  def transform(batch):\n"+
		"      for r in batch:\n"+
		"          r.emit_metric(\"script_lines_total\", 1)\n")
	tests := writeFile(t, dir, "tests.yaml", `
tests:
  - name: plain line survives and the script's metric fires
    line: "hello world"
    expect:
      kept: true
      metrics: [script_lines_total]
`)
	if err := runConfigTestsFor(t, *cfg, transforms, tests); err != nil {
		t.Fatalf("emit_metric must be evaluated by -test-config, and its series assertable: %v", err)
	}
}

// runConfigTestsFor compiles cfg as run() does and runs the cases on the result.
func runConfigTestsFor(t *testing.T, cfg agentConfig, transformsFile, testsFile string) error {
	t.Helper()
	cc, err := compileConfig(cfg, transformsFile)
	if err != nil {
		t.Fatalf("compileConfig: %v", err)
	}
	return runConfigTests(cfg, cc, testsFile, slog.Default())
}
