// SPDX-License-Identifier: MIT

//go:build !journald

package main

import "context"

// journaldBuilt is false without the `journald` build tag. This file must not
// import internal/agent/journald, the agent's one cgo dependency: without it the
// binary builds with CGO_ENABLED=0 and links statically.
const journaldBuilt = false

// startJournald is unreachable in practice: validateConfig raises the same error
// first.
func (p *pipelines) startJournald(context.Context) error {
	if !*journaldOn {
		return nil
	}
	return excludedPipelineErrorFor("journald")
}
