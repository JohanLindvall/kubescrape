// SPDX-License-Identifier: MIT

//go:build !azure

package main

import "context"

// azureBuilt is false without the `azure` build tag. This file must not import
// internal/agent/azurediag, which would link the Kafka client.
const azureBuilt = false

// validateAzureFlags has nothing to check: checkExcludedPipelines refuses the
// pipeline. An invalid -azure-start without -azure-diagnostics is not diagnosed.
func validateAzureFlags() error { return nil }

// startAzure is unreachable in practice: validateConfig raises the same error first.
func (p *pipelines) startAzure(context.Context) error {
	if !*azureOn {
		return nil
	}
	return excludedPipelineErrorFor("azure")
}
