// SPDX-License-Identifier: MIT

package promscrape

// The once-per-process configuration complaints (warnOnce) and the identity they
// are keyed by (warnTarget). A scrape failure re-warns instead (allowRepeatingWarn).

import (
	"github.com/JohanLindvall/kubescrape/internal/clip"
	"github.com/JohanLindvall/kubescrape/pkg/kubemeta"
)

// maxWarnKeys bounds the dedupe table. Past it further keys are suppressed, and
// that is said once; see internal/logdedupe for why not cleared.
const maxWarnKeys = 1024

// warnOnce logs a per-key message at most once per process: until the operator
// edits a CR there is nothing new to say.
//
// THE KEY RULE is a security boundary: build a key from IDENTITY (warnTarget, the
// kubelet endpoint, a pipeline name), never from content a target supplies. Entries
// never expire and a full table suppresses every new key, so whoever controls key
// bytes could mint maxWarnKeys keys and silence all later warnings, an
// unreadable kubelet token's included, for the life of the agent. Content still
// goes on the line, through clipForLog.
//
// Accepted residual: an owner object that is itself per-run (an Argo Workflow) is
// still named by warnTarget, because the operator's fix is on that object. Filling
// the table takes maxWarnKeys distinct such workloads that each also trigger a
// complaint.
func (s *Scraper) warnOnce(key, msg string, args ...any) {
	allow, saturated := s.warned.Allow(key)
	if saturated {
		s.log.Warn("scrape warning dedupe table is full; further distinct warnings are suppressed",
			"keys", maxWarnKeys)
	}
	if allow {
		s.log.Warn(msg, args...)
	}
}

// maxLoggedValueBytes bounds one target-supplied value on a log line.
const maxLoggedValueBytes = 96

// clipForLog renders a target-supplied value for a log attribute, cut on a rune
// boundary.
func clipForLog(v string) string { return clip.Ellipsis(v, maxLoggedValueBytes) }

// warnTarget identifies a target for warnOnce by the configuration that produced
// it, never by its URL: that embeds the pod IP, so every pod restart would grow the
// table and warn again.
func warnTarget(t kubemeta.ScrapeTarget) string {
	if t.Monitor != "" {
		return t.Source + ":" + t.Monitor // "ns/name" of the ServiceMonitor/PodMonitor
	}
	if t.Service != nil {
		return t.Source + ":" + t.Service.Namespace + "/" + t.Service.Name
	}
	// The last owner is the workload root: a Deployment rather than its
	// per-revision ReplicaSet, so a rollout does not mint a new key.
	if n := len(t.Pod.Owners); n > 0 {
		o := t.Pod.Owners[n-1]
		return t.Source + ":" + t.Pod.Namespace + "/" + o.Kind + "/" + o.Name
	}
	// A bare pod has no object outliving it, so it is keyed by namespace alone:
	// its name would let a stream of owner-less pods fill the table (see warnOnce).
	return t.Source + ":" + t.Pod.Namespace
}
