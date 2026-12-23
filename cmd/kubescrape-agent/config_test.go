// SPDX-License-Identifier: MIT

package main

import (
	"bytes"
	"log/slog"
	"reflect"
	"strings"
	"testing"

	"github.com/JohanLindvall/kubescrape/internal/agent/otlpexport"
)

// Some export rules are only checkable after the per-signal merge, so
// -check-config must validate the merged destinations BuildExporter builds.
func TestCheckConfigValidatesMergedExportDestinations(t *testing.T) {
	for _, tc := range []struct {
		name string
		cfg  agentConfig
		want string
	}{
		{
			// TLS material on a destination that inherits plaintext gRPC from the flags.
			name: "ca file on an inherited plaintext destination",
			cfg: agentConfig{Export: &otlpexport.ExportConfig{
				Logs: &otlpexport.ExportOverride{Endpoint: "loki:4317", CAFile: "/etc/ca.pem"},
			}},
			want: "export.logs",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := validateConfig(tc.cfg, "")
			if err == nil {
				t.Fatal("-check-config accepted a config a real start refuses")
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error %q does not name the offending destination (%q)", err, tc.want)
			}
		})
	}
}

// An unprinted section reads as "not configured" to the operator.
func TestSummaryPrintsEveryDeclaredSection(t *testing.T) {
	cfg := agentConfig{}
	v := reflect.ValueOf(&cfg).Elem()
	for i := range v.NumField() {
		f := v.Field(i)
		if f.Kind() != reflect.Pointer {
			t.Fatalf("field %q is not a pointer; a section's presence is its nil-ness",
				v.Type().Field(i).Name)
		}
		f.Set(reflect.New(f.Type().Elem()))
	}

	var buf bytes.Buffer
	printConfigSummary(cfg, slog.New(slog.NewTextHandler(&buf, nil)))
	for name := range strings.SplitSeq(configSections(), ", ") {
		if !strings.Contains(buf.String(), name) {
			t.Errorf("section %q is declared but missing from the -check-config summary:\n%s", name, buf.String())
		}
	}
	if len(presentSections(agentConfig{})) != 0 {
		t.Fatal("an empty config reported sections")
	}
}
