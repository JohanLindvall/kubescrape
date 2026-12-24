// SPDX-License-Identifier: MIT

package logchain

import "go.opentelemetry.io/collector/pdata/plog"

// Pending is a retained batch's converted OTLP payload.
//
// It is rendered at most once per batch: conversion observes log-metrics, so
// converting per export attempt would inflate them during an outage. converted
// is a flag because an all-dropped batch legitimately has zero records.
//
// Discard it in exactly two situations, always with its batch: when the batch is
// settled, and on a restart that will re-read the batch. A stale payload would
// be exported in place of the next batch, whose cursor is then committed: silent
// loss. A restart that cannot re-read must keep both and retry.
type Pending struct {
	payload   plog.Logs
	converted bool
}

// Render returns the batch's payload, converting only on the first call.
func (p *Pending) Render(convert func() plog.Logs) plog.Logs {
	if !p.converted {
		p.payload = convert()
		p.converted = true
	}
	return p.payload
}

// Discard drops the payload; see Pending for when that is legal.
func (p *Pending) Discard() {
	p.payload = plog.NewLogs()
	p.converted = false
}
