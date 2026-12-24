// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"flag"
	"strings"
	"testing"
)

// In every tag combination the flag exists, and enabling a pipeline that was
// compiled out is a validateConfig error naming the tag. The expectation comes
// from the production constants, so each build checks the branch it has.
func TestExcludedPipelinesRefusedByValidateConfig(t *testing.T) {
	for _, p := range optionalPipelines() {
		t.Run(p.tag, func(t *testing.T) {
			old := *p.on
			defer func() { *p.on = old }()
			*p.on = true
			// validateAzureFlags, inside validateConfig, also needs something to consume.
			oldNS := *azureNamespace
			defer func() { *azureNamespace = oldNS }()
			*azureNamespace = "example.servicebus.windows.net"

			err := validateConfig(agentConfig{}, "")
			if p.built {
				if err != nil {
					t.Fatalf("-%s rejected in a build that contains the %s: %v", p.flag, p.what, err)
				}
				return
			}
			if err == nil {
				t.Fatalf("-%s accepted in a build compiled without the %s: the pipeline would silently collect nothing", p.flag, p.what)
			}
			// Actionable from the log line alone.
			for _, want := range []string{"-" + p.flag, p.tag, "make build"} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("refusal %q does not mention %q", err, want)
				}
			}
		})
	}
}

// Stubs take their wording from the registry. This also anchors the helper in
// builds where every pipeline is compiled in and no stub calls it.
func TestStubErrorsMatchTheRegistry(t *testing.T) {
	for _, p := range optionalPipelines() {
		got, want := excludedPipelineErrorFor(p.tag).Error(), excludedPipelineError(p.flag, p.tag, p.what).Error()
		if got != want {
			t.Errorf("excludedPipelineErrorFor(%q) = %q, want %q", p.tag, got, want)
		}
	}
	if err := excludedPipelineErrorFor("no-such-tag"); err == nil {
		t.Error("an unregistered tag must still produce an error, never nil")
	}
}

// optionalPipelineFlags is every flag of a build-tag-gated pipeline. It keeps them
// referenced in builds without the tag, where the `unused` linter would otherwise
// ask to delete flags the shipped manifests pass.
func optionalPipelineFlags() map[string]any {
	return map[string]any{
		"journald":                              journaldOn,
		"journald-dir":                          journaldDir,
		"journald-units":                        journaldUnits,
		"journald-batch-size":                   journaldBatch,
		"journald-max-batch-bytes":              journaldBytes,
		"journald-flush-interval":               journaldFlush,
		"azure-diagnostics":                     azureOn,
		"azure-eventhub-namespace":              azureNamespace,
		"azure-eventhub-topics":                 azureTopics,
		"azure-eventhub-group":                  azureGroup,
		"azure-eventhub-connection-string-file": azureConnFile,
		"azure-client-id":                       azureClientID,
		"azure-tenant-id":                       azureTenantID,
		"azure-start":                           azureStart,
		"azure-metric-prefix":                   azurePrefix,
		"events":                                eventsOn,
		"events-namespace":                      eventsNamespace,
		"events-start":                          eventsStart,
		"events-batch-size":                     eventsBatch,
		"events-flush-interval":                 eventsFlush,
		"events-position-interval":              eventsPersist,
		"events-position-configmap":             eventsConfigMap,
		"events-lease":                          eventsLease,
		"events-lease-namespace":                eventsLeaseNS,
		"kubeconfig":                            kubeconfig,
	}
}

// A build variant may drop a pipeline's code but never its flags: the shipped
// manifests pass them, and an unknown flag exits 2 without naming a build tag.
func TestOptionalPipelineFlagsExist(t *testing.T) {
	anchored := optionalPipelineFlags()
	if len(anchored) < 15 {
		t.Fatalf("only %d optional-pipeline flags anchored; the list has gone stale", len(anchored))
	}
	for name, v := range anchored {
		if v == nil {
			t.Errorf("-%s is anchored as a nil variable", name)
		}
		if flag.Lookup(name) == nil {
			t.Errorf("-%s is not defined in this build variant: enabling the pipeline would exit 2 instead of explaining itself", name)
		}
	}
}

// validateConfig refuses first; the start path must refuse too, since a stub
// that silently succeeded would collect nothing.
func TestExcludedPipelinesRefusedAtStart(t *testing.T) {
	p := &pipelines{}
	starts := map[string]func(context.Context) error{
		"journald":          p.startJournald,
		"azure-diagnostics": p.startAzure,
		"events":            p.startEvents,
	}
	for _, op := range optionalPipelines() {
		if op.built {
			continue // starting the real thing needs the whole process
		}
		old := *op.on
		*op.on = true
		err := starts[op.flag](context.Background())
		*op.on = old
		if err == nil {
			t.Errorf("start%s succeeded in a build without it", op.what)
		}
	}
}

// A variant binary starts normally as long as nothing asks for what it lacks.
func TestUnsetExcludedPipelinesAreFine(t *testing.T) {
	if err := validateConfig(agentConfig{}, ""); err != nil {
		t.Fatalf("a default config must validate in every build variant: %v", err)
	}
	p := &pipelines{}
	if err := p.startJournald(context.Background()); err != nil {
		t.Fatalf("startJournald with -journald=false: %v", err)
	}
	if err := p.startAzure(context.Background()); err != nil {
		t.Fatalf("startAzure with -azure-diagnostics=false: %v", err)
	}
	if err := p.startEvents(context.Background()); err != nil {
		t.Fatalf("startEvents with -events=false: %v", err)
	}
}

// This string is how an operator tells which pipelines a binary contains.
func TestBuiltPipelinesNamesTheTags(t *testing.T) {
	got := builtPipelines()
	for _, p := range optionalPipelines() {
		if p.built != strings.Contains(got, p.tag) {
			t.Errorf("builtPipelines() = %q; %s built=%v", got, p.tag, p.built)
		}
	}
	if got == "" {
		t.Error("builtPipelines() must never be empty; a tag-less build reports (none)")
	}
}

// One ConfigMap is shared across differently built binaries and decoding is
// strict, so no config section may belong to a build tag.
func TestConfigParsesInEveryVariant(t *testing.T) {
	const y = `
logs:
  rules:
    - action: drop
      match: ["__severity__=debug"]
logMetrics:
  metrics:
    - name: errors
      type: counter
      value: "1"
      matchRegexp: ["__line__=ERROR"]
logScrubbing:
  builtin: [defaults]
`
	cfg, err := loadAgentConfig(writeFile(t, t.TempDir(), "agent.yaml", y))
	if err != nil {
		t.Fatalf("the shared config must decode in every build variant: %v", err)
	}
	if cfg.Logs == nil || cfg.LogMetrics == nil || cfg.LogScrubbing == nil {
		t.Fatalf("sections lost in decode: %+v", cfg)
	}
	if err := validateConfig(*cfg, ""); err != nil {
		t.Fatalf("the shared config must validate in every build variant: %v", err)
	}
}
