// SPDX-License-Identifier: MIT

package cli

import (
	"flag"
	"reflect"
	"testing"
)

// Both binaries register these flags, so one dropped or renamed disappears from
// both, and a manifest that still passes it stops the process at startup.
func TestSharedFlagBlocksRegisterThePinnedSet(t *testing.T) {
	fs := flag.NewFlagSet("shared", flag.ContinueOnError)
	RegisterOTLPFlags(fs, "endpoint help")
	RegisterObsFlags(fs, "agent", "the debug/health surface")

	want := map[string]string{ // name -> default, as flag.DefValue renders it
		"otlp-endpoint":                 "otel-collector.monitoring:4317",
		"otlp-protocol":                 "grpc",
		"otlp-compression":              "gzip",
		"otlp-compression-level":        "0",
		"otlp-insecure":                 "true",
		"otlp-tls-insecure-skip-verify": "false",
		"otlp-tls-ca-file":              "",
		"otlp-bearer-token-file":        "",
		"otlp-timeout":                  "15s",
		"metrics-listen":                ":9090",
		"pprof-listen":                  "",
		"self-metrics-interval":         "1m0s",
		"log-level":                     "info",
	}
	for name, def := range want {
		f := fs.Lookup(name)
		if f == nil {
			t.Errorf("shared flag -%s is not registered", name)
			continue
		}
		if f.DefValue != def {
			t.Errorf("-%s default = %q, want %q", name, f.DefValue, def)
		}
	}
	n := 0
	fs.VisitAll(func(f *flag.Flag) {
		n++
		if _, ok := want[f.Name]; !ok {
			t.Errorf("unexpected shared flag -%s; add it to the pinned set (and to docs) deliberately", f.Name)
		}
	})
	if n != len(want) {
		t.Errorf("registered %d shared flags, want %d", n, len(want))
	}
}

// The startup line must report every flag of the block, or an exporter that skips
// certificate verification would not say so.
func TestOTLPSummaryAttrsReportEveryFlag(t *testing.T) {
	fs := flag.NewFlagSet("shared", flag.ContinueOnError)
	f := RegisterOTLPFlags(fs, "endpoint help")
	// Distinct values, so a skipped field cannot hide behind an equal one.
	for name, val := range map[string]string{
		"otlp-tls-ca-file": "/ca.pem", "otlp-bearer-token-file": "/token",
		"otlp-insecure": "false", "otlp-tls-insecure-skip-verify": "true", "otlp-compression-level": "5",
	} {
		if err := fs.Set(name, val); err != nil {
			t.Fatal(err)
		}
	}
	attrs := f.SummaryAttrs()
	if len(attrs)%2 != 0 {
		t.Fatalf("SummaryAttrs is not key/value pairs: %v", attrs)
	}
	got := map[string]any{}
	for i := 0; i < len(attrs); i += 2 {
		k, ok := attrs[i].(string)
		if !ok {
			t.Fatalf("key %v is not a string", attrs[i])
		}
		if _, dup := got[k]; dup {
			t.Errorf("key %q reported twice", k)
		}
		got[k] = attrs[i+1]
	}
	v := reflect.ValueOf(*f)
	if len(got) != v.NumField() {
		t.Errorf("SummaryAttrs reports %d keys for the %d flags of OTLPFlags: %v", len(got), v.NumField(), got)
	}
	for i := 0; i < v.NumField(); i++ {
		want := v.Field(i).Elem().Interface()
		found := false
		for _, val := range got {
			if reflect.TypeOf(val) == reflect.TypeOf(want) && reflect.DeepEqual(val, want) {
				found = true
			}
		}
		if !found {
			t.Errorf("OTLPFlags.%s (%v) is not reported by SummaryAttrs", v.Type().Field(i).Name, want)
		}
	}
}
