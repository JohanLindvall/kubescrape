// SPDX-License-Identifier: MIT

package tracesample

import (
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"

	"github.com/JohanLindvall/kubescrape/internal/agent/tracehash"
)

// SpanKept and TraceKept let the aggregators above this sampler avoid exemplars
// that link to a dropped trace. Both run per span or per request: they must be
// safe for concurrent use and allocate nothing.

// SpanKept reports whether sp would ship, guard rails included. The rate cap is
// left out: asking it would spend a token on spans that may never ship.
func (s *Sampler) SpanKept(sp ptrace.Span) bool { return s.keep(sp) }

// TraceKept is the probability decision alone, for a caller holding only the id.
// It errs toward false when a guard rail rescued part of the trace: a missing
// exemplar is harmless, a dead link is not.
func (s *Sampler) TraceKept(id pcommon.TraceID) bool { return tracehash.Keep(id, s.threshold) }
