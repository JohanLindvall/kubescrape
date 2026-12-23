// SPDX-License-Identifier: MIT

package main

import (
	"fmt"
	"strings"
)

// Optional-compilation build tags. Three pipelines are heavy and not wanted by
// every deployment:
//
//   - journald needs cgo and libsystemd; without it the agent links statically.
//   - azure links a Kafka client.
//   - events links k8s.io/client-go, more than half of the binary.
//
// The Makefile's TAGS turns all three on; a bare `go build` has none of them. Hence
// the startup line and -check-config name the pipelines this binary contains.
//
// Each pipeline lives in a tagged file pair, so that a build without the tag never
// imports its package. No shared package may import client-go either (see
// internal/cli/kubecfg).
//
// The flags stay defined in every build, and no config section belongs to one of
// these pipelines, so every build accepts the shipped manifests and the shared
// config file. Only enabling an absent pipeline fails, with an error naming the
// tag.

// optionalPipeline is one build-tag-gated pipeline.
type optionalPipeline struct {
	on    *bool
	flag  string
	tag   string
	built bool
	what  string
}

func optionalPipelines() []optionalPipeline {
	return []optionalPipeline{
		{journaldOn, "journald", "journald", journaldBuilt, "systemd journal reader"},
		{azureOn, "azure-diagnostics", "azure", azureBuilt, "Azure diagnostics consumer"},
		{eventsOn, "events", "events", eventsBuilt, "Kubernetes events reader"},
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
	}
}

// checkExcludedPipelines refuses a flag asking for a pipeline this binary was
// not built with.
func checkExcludedPipelines() error {
	for _, p := range optionalPipelines() {
		if *p.on && !p.built {
			return excludedPipelineError(p.flag, p.tag, p.what)
		}
	}
	return nil
}

// excludedPipelineErrorFor is excludedPipelineError for the stubs, looked up by
// tag so that their wording cannot drift.
func excludedPipelineErrorFor(tag string) error {
	for _, p := range optionalPipelines() {
		if p.tag == tag {
			return excludedPipelineError(p.flag, p.tag, p.what)
		}
	}
	return fmt.Errorf("no optional pipeline is tagged %q", tag) // unreachable: every stub names a registered tag
}

func excludedPipelineError(flagName, tag, what string) error {
	return fmt.Errorf("-%s is set, but this kubescrape-agent was built WITHOUT the %q build tag, so the %s is not compiled into it: "+
		"either drop -%s, or use an agent built with the tag (`make build` / `make image` default to TAGS=journald,azure,events and contain every pipeline; a bare `go build` contains none of them)",
		flagName, tag, what, flagName)
}

// builtPipelines lists the optional pipelines this binary contains.
func builtPipelines() string {
	var out []string
	for _, p := range optionalPipelines() {
		if p.built {
			out = append(out, p.tag)
		}
	}
	if len(out) == 0 {
		return "(none)"
	}
	return strings.Join(out, ",")
}
