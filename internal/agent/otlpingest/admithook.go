// SPDX-License-Identifier: MIT

package otlpingest

// The operator's ingest admission hook, not admission control (admit.go), which
// bounds what the receiver holds.

import (
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/ptrace"

	"github.com/JohanLindvall/kubescrape/internal/obs"
)

// admitLogs/admitMetrics/admitTraces apply ServerConfig.Admit per pushed
// resource: a rejected resource is removed and counted, and the push is still
// acked. They must run after the reserved strip, or the hook reads an unverified
// identity claim, and before enrichment, so a rejected sender costs no lookup.
func (s *Server) admitLogs(ld plog.Logs) {
	if s.cfg.Admit == nil {
		return
	}
	ld.ResourceLogs().RemoveIf(func(rl plog.ResourceLogs) bool {
		if s.cfg.Admit(rl.Resource().Attributes()) {
			return false
		}
		obs.IngestAdmissionRejected.Inc()
		return true
	})
}

func (s *Server) admitMetrics(md pmetric.Metrics) {
	if s.cfg.Admit == nil {
		return
	}
	md.ResourceMetrics().RemoveIf(func(rm pmetric.ResourceMetrics) bool {
		if s.cfg.Admit(rm.Resource().Attributes()) {
			return false
		}
		obs.IngestAdmissionRejected.Inc()
		return true
	})
}

func (s *Server) admitTraces(td ptrace.Traces) {
	if s.cfg.Admit == nil {
		return
	}
	td.ResourceSpans().RemoveIf(func(rs ptrace.ResourceSpans) bool {
		if s.cfg.Admit(rs.Resource().Attributes()) {
			return false
		}
		obs.IngestAdmissionRejected.Inc()
		return true
	})
}
