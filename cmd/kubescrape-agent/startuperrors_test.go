// SPDX-License-Identifier: MIT

package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// Each resource run() acquires at startup must refuse to start when it is unusable,
// naming itself. It needs a child process, since run() parses the real flags.
func TestStartRefusesAnUnusableResource(t *testing.T) {
	dir := t.TempDir()
	notADir := writeFile(t, dir, "file", "x")
	missing := filepath.Join(dir, "missing")
	// spool returns a -buffer-dir in which signal's directory is a file.
	spool := func(signal string) string {
		d := t.TempDir()
		writeFile(t, d, signal, "x")
		return "-buffer-dir=" + d
	}
	tier := []string{
		"-service-graph", "-service-graph-listen=127.0.0.1:0", "-service-graph-token-file=" + notADir,
		"-config=" + writeFile(t, dir, "tail.yaml", "tailSampling:\n  policies:\n    - {name: all, type: alwaysSample}\n"),
	}
	for _, tc := range []struct {
		name string
		args []string
		want string
	}{
		{"positions", []string{"-positions-file=" + filepath.Join(notADir, "p.json")}, "positions file: "},
		{"scrape auth token", []string{"-scrape-auth-token-file=" + missing}, "reading -scrape-auth-token-file: "},
		{"log buffer", []string{spool("logs")}, "log buffer: "},
		{"metric buffer", []string{spool("metrics")}, "metric buffer: "},
		{"trace buffer", append([]string{spool("traces")}, tier...), "trace buffer: "},
		{"debug token", []string{"-listen=127.0.0.1:0", "-debug-token-file=" + missing}, "-debug-token-file: "},
	} {
		t.Run(tc.name, func(t *testing.T) {
			argv := append([]string{
				"-node-name=test-node", "-metadata-endpoint=http://127.0.0.1:1", "-otlp-endpoint=127.0.0.1:1", "-otlp-insecure",
				"-listen=", "-metrics-listen=", "-pprof-listen=", "-logs=false", "-metrics=false", "-self-metrics-interval=0",
			}, tc.args...)
			cmd := exec.Command(os.Args[0], "-test.run=TestCheckConfigChild")
			cmd.Env = append(os.Environ(), checkConfigArgsEnv+"="+strings.Join(argv, " "))
			out, err := cmd.CombinedOutput()
			if err == nil {
				t.Fatalf("started with %v:\n%s", tc.args, out)
			}
			// The child prints run()'s error last, on a line of its own.
			lines := strings.Split(strings.TrimSpace(string(out)), "\n")
			if got := lines[len(lines)-1]; !strings.HasPrefix(got, tc.want) {
				t.Errorf("error = %q, want it to start with %q:\n%s", got, tc.want, out)
			}
		})
	}
}
