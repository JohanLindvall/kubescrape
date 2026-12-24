// SPDX-License-Identifier: MIT

package cumagg

import (
	"context"

	"go.opentelemetry.io/collector/pdata/ptrace"
)

type tracesExporter interface {
	ExportTraces(ctx context.Context, td ptrace.Traces) error
}

// Tap forwards each batch to Inner and passes it to Consume only on success: the
// sender re-pushes a failed batch, which would otherwise count twice in the
// cumulative series. (A retry after a lost ack still double-counts.)
type Tap struct {
	Inner   tracesExporter
	Consume func(ptrace.Traces)
}

func (t *Tap) ExportTraces(ctx context.Context, td ptrace.Traces) error {
	if err := t.Inner.ExportTraces(ctx, td); err != nil {
		return err
	}
	t.Consume(td)
	return nil
}
