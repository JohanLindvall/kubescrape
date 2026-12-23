// SPDX-License-Identifier: MIT

//go:build !events

package main

import "context"

// eventsBuilt is false without the `events` build tag. This file must not import
// internal/agent/events or internal/leader, which would link the Kubernetes
// client.
const eventsBuilt = false

// validateEventsFlags has nothing to check: checkExcludedPipelines refuses the
// pipeline. An invalid -events-start without -events is not diagnosed.
func validateEventsFlags() error { return nil }

// startEvents is unreachable in practice: validateConfig raises the same error
// first.
func (p *pipelines) startEvents(context.Context) error {
	if !*eventsOn {
		return nil
	}
	return excludedPipelineErrorFor("events")
}
